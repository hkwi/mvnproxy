package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

type accessEvent struct {
	Time               string  `json:"time"`
	Message            string  `json:"msg"`
	Method             string  `json:"method"`
	Path               string  `json:"path"`
	Status             int     `json:"status"`
	Bytes              int64   `json:"bytes"`
	Duration           float64 `json:"duration_ms"`
	Cache              string  `json:"cache"`
	Aborted            bool    `json:"aborted"`
	RateLimitSource    string  `json:"rate_limit_source"`
	CooldownRejections uint64  `json:"cooldown_rejections"`
}

func TestAccessLogJSONLines(t *testing.T) {
	var logs bytes.Buffer
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			return
		case "/metrics":
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		case "/repository/public/busy.pom":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("busy"))
		default:
			w.Header().Set("X-Cache", "HIT")
			_, _ = w.Write([]byte("data"))
		}
	})
	handler := withAccessLog(next, slog.New(slog.NewJSONHandler(&logs, nil)))
	for _, tc := range []struct{ method, target string }{
		{http.MethodGet, "/repository/public/busy.pom?token=synthetic-query-secret"},
		{http.MethodHead, "/repository/public/example%20file.jar"},
		{http.MethodGet, "/healthz"},
		{http.MethodGet, "/metrics"},
		{http.MethodPost, "/metrics"},
	} {
		req := httptest.NewRequest(tc.method, tc.target, nil)
		req.Header.Set("Authorization", "Bearer synthetic-header-secret")
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}
	if strings.Contains(logs.String(), "synthetic-") {
		t.Fatal("request credentials or query leaked into access logs")
	}
	lines := bytes.Split(bytes.TrimSuffix(logs.Bytes(), []byte("\n")), []byte("\n"))
	want := []accessEvent{
		{Method: "GET", Path: "/repository/public/busy.pom", Status: 503, Bytes: 4},
		{Method: "HEAD", Path: "/repository/public/example%20file.jar", Status: 200, Cache: "HIT"},
		{Method: "POST", Path: "/metrics", Status: 405},
	}
	if len(lines) != len(want) || !bytes.HasSuffix(logs.Bytes(), []byte("\n")) {
		t.Fatalf("expected three JSON lines, got %q", logs.String())
	}
	for i, line := range lines {
		var event accessEvent
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
		if event.Message != "http access" || event.Time == "" || event.Duration < 0 {
			t.Errorf("line %d: invalid log metadata: %+v", i, event)
		}
		event.Message, event.Time, event.Duration = "", "", 0
		if event != want[i] {
			t.Errorf("line %d = %+v; want %+v", i, event, want[i])
		}
	}
}

func TestRateLimitedAccessLog(t *testing.T) {
	const path = route + "net/example/tools/maven-metadata.xml"
	for _, tc := range []struct {
		name, cacheControl, staleReason string
	}{
		{"cache miss", "", "no_cached_entry"},
		{"revalidation required", "no-cache, must-revalidate", "cache_control_requires_revalidation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var upstreamCalls atomic.Int64
			up := remote(t, func(w http.ResponseWriter, r *http.Request) {
				if upstreamCalls.Add(1) == 1 && tc.cacheControl != "" {
					w.Header().Set("Cache-Control", tc.cacheControl)
					_, _ = w.Write([]byte("<metadata/>"))
					return
				}
				w.Header().Set("Retry-After", "60")
				w.WriteHeader(http.StatusTooManyRequests)
			})
			p, _, _ := launch(t, testConfig(t, up))
			var logs bytes.Buffer
			h := withAccessLog(p, slog.New(slog.NewJSONHandler(&logs, nil)))

			if tc.cacheControl != "" {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
				if w.Code != http.StatusOK {
					t.Fatalf("cache seed: status=%d; want 200", w.Code)
				}
				logs.Reset()
			}

			for _, want := range []struct {
				method, source, breaker string
				rejections              uint64
			}{
				{http.MethodGet, "upstream", "", 0},
				{http.MethodHead, "circuit_breaker", "open", 1},
				{http.MethodGet, "circuit_breaker", "open", 2},
			} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(want.method, path, nil))
				headers := w.Result().Header
				if w.Code != http.StatusTooManyRequests || headers.Get("Retry-After") == "" ||
					headers.Get("X-Mvnproxy-Circuit-Breaker") != want.breaker || headers.Get("X-Cache") != "" {
					t.Fatalf("%s: status=%d headers=%v; want 429, not STALE", want.method, w.Code, headers)
				}

				var event struct {
					accessEvent
					Resolution []resolutionStep `json:"resolution"`
				}
				if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
					t.Fatal(err)
				}
				logs.Reset()
				if event.Message != "http access" || event.Method != want.method || event.Path != path ||
					event.Status != http.StatusTooManyRequests || event.RateLimitSource != want.source ||
					event.CooldownRejections != want.rejections {
					t.Errorf("unexpected 429 access log: %+v", event)
				}
				positive, negative, actual, blocked := false, false, false, false
				for _, step := range event.Resolution {
					switch step.Event {
					case "stale_decision":
						switch step.CacheKind {
						case "positive":
							positive = step.Outcome == "refused" && step.Reason == tc.staleReason && step.CacheControl == tc.cacheControl
						case "negative":
							negative = step.Outcome == "refused" && step.Reason == "no_cached_entry"
						}
					case "upstream_response":
						actual = step.Origin == up && step.Status == http.StatusTooManyRequests
					case "upstream_not_sent":
						blocked = step.Reason == "cooldown" && step.Rejections == want.rejections
					}
				}
				if !positive || !negative || actual != (want.rejections == 0) || blocked != (want.rejections != 0) {
					t.Errorf("unexpected resolution: %+v", event.Resolution)
				}
			}
			calls := int64(1)
			if tc.cacheControl != "" {
				calls++
			}
			if got := upstreamCalls.Load(); got != calls {
				t.Errorf("upstream calls=%d; want %d", got, calls)
			}
		})
	}
}

func TestAccessLogMirrorAndRedirectResolution(t *testing.T) {
	const redirected = route + "example.pom"
	const absent = route + "absent.pom"
	dest := remote(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("example"))
	})
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/example.pom" {
			http.Redirect(w, r, dest+"/artifact.pom?token=synthetic-redirect-secret", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request to primary: %s", r.URL.Path)
		w.WriteHeader(http.StatusBadGateway)
	})
	p, _, _ := launch(t, testConfig(t, up, hostConfig{
		Mirrors: []string{hostOf(mirror)}, RedirectOrigins: []string{dest},
	}))
	var logs bytes.Buffer
	h := withAccessLog(p, slog.New(slog.NewJSONHandler(&logs, nil)))

	type upstreamResponse struct {
		origin string
		status int
	}
	for _, tc := range []struct {
		path                  string
		status                int
		responses             []upstreamResponse
		wantRedirect, wantHit bool
	}{
		{path: redirected, status: http.StatusOK, responses: []upstreamResponse{{mirror, 302}, {dest, 200}}, wantRedirect: true},
		{path: redirected, status: http.StatusOK, responses: []upstreamResponse{{mirror, 302}}, wantRedirect: true, wantHit: true},
		{path: absent, status: http.StatusNotFound, responses: []upstreamResponse{{mirror, 404}}},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if w.Code != tc.status {
			t.Fatalf("%s: status=%d; want %d", tc.path, w.Code, tc.status)
		}
		if strings.Contains(logs.String(), "synthetic-redirect-secret") {
			t.Fatal("redirect query leaked into access log")
		}
		var event struct {
			Resolution []resolutionStep `json:"resolution"`
		}
		if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
			t.Fatal(err)
		}
		logs.Reset()
		if len(event.Resolution) == 0 || event.Resolution[0].Route != "mirror_first" ||
			event.Resolution[0].Positive != "missing" || event.Resolution[0].Negative != "missing" {
			t.Fatalf("no cold mirror-first plan for %s: %+v", tc.path, event.Resolution)
		}
		count := 0
		redirectedToDest, hit := false, false
		for _, step := range event.Resolution {
			switch step.Event {
			case "upstream_response":
				if count >= len(tc.responses) || step.Origin != tc.responses[count].origin || step.Status != tc.responses[count].status {
					t.Errorf("unexpected upstream response: %+v", step)
				}
				count++
			case "redirect":
				redirectedToDest = step.Origin == mirror && step.ToOrigin == dest && step.Route == "origin" && step.Status == http.StatusFound
			case "cache_hit":
				hit = step.Host == hostOf(dest)
			}
		}
		if count != len(tc.responses) || redirectedToDest != tc.wantRedirect || hit != tc.wantHit {
			t.Errorf("%s: unexpected resolution: %+v", tc.path, event.Resolution)
		}
	}
}

func TestAccessLogPreservesFlushAndRecordsAbort(t *testing.T) {
	var logs bytes.Buffer
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("partial"))
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("flush: %v", err)
		}
		panic(http.ErrAbortHandler)
	})
	handler := withAccessLog(next, slog.New(slog.NewJSONHandler(&logs, nil)))
	w := httptest.NewRecorder()
	func() {
		defer func() {
			if got := recover(); got != http.ErrAbortHandler {
				t.Errorf("panic = %v; want ErrAbortHandler", got)
			}
		}()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/repository/public/widget.jar", nil))
	}()
	if !w.Flushed || w.Body.String() != "partial" {
		t.Fatalf("unexpected streamed response: flushed=%v, body=%q", w.Flushed, w.Body.String())
	}
	var event accessEvent
	if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
		t.Fatal(err)
	}
	if event.Status != http.StatusOK || event.Bytes != int64(len("partial")) || !event.Aborted {
		t.Errorf("unexpected abort event: %+v", event)
	}
}
