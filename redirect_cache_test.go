package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

func TestRedirectCacheRateLimitedStaleWindow(t *testing.T) {
	for _, tc := range []struct {
		control string
		stale   bool
	}{
		{control: "max-age=0", stale: true},
		{control: "max-age=0, must-revalidate"},
		{control: "max-age=600, no-cache"},
		{control: "s-maxage=0"},
	} {
		t.Run(tc.control, func(t *testing.T) {
			var heads, gets, downloads atomic.Int64
			dest := remote(t, func(w http.ResponseWriter, r *http.Request) {
				downloads.Add(1)
				fmt.Fprint(w, "artifact")
			})
			src := remote(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					heads.Add(1)
					w.Header().Set("Retry-After", "60")
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				gets.Add(1)
				w.Header().Set("Cache-Control", tc.control)
				http.Redirect(w, r, dest+"/"+object, http.StatusSeeOther)
			})
			disabled, enabled := duration(0), duration(72*time.Hour)
			c := testConfig(t, src, hostConfig{
				RedirectOrigins: []string{dest}, StaleIfError: &disabled, StaleIfRateLimited: &enabled,
			})
			p, base, client := launch(t, c)
			body(t, request(t, client, http.MethodGet, base+route+object, nil), http.StatusOK)
			var logs bytes.Buffer
			h := withAccessLog(p, slog.New(slog.NewJSONHandler(&logs, nil)))
			for i, method := range []string{http.MethodGet, http.MethodHead} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(method, route+object, nil))
				want := http.StatusTooManyRequests
				if tc.stale {
					want = http.StatusOK
				}
				if w.Code != want {
					t.Fatalf("%s: status %d, want %d", method, w.Code, want)
				}
				var event struct {
					Resolution []resolutionStep `json:"resolution"`
				}
				if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
					t.Fatal(err)
				}
				logs.Reset()
				probed, blocked, decision, routeUsed := false, false, false, false
				for _, step := range event.Resolution {
					switch step.Event {
					case "upstream_response":
						probed = step.Method == http.MethodHead && step.Origin == src && step.Status == http.StatusTooManyRequests
					case "upstream_not_sent":
						blocked = step.Method == http.MethodHead && step.Origin == src && step.Reason == "cooldown"
					case "stale_decision":
						if step.CacheKind == "redirect" {
							decision = step.Status == http.StatusSeeOther && step.CauseStatus == http.StatusTooManyRequests &&
								step.CacheControl == tc.control && (step.Outcome == "used") == tc.stale
						}
					case "redirect_cache_used":
						routeUsed = step.Outcome == "stale" && step.Host == hostOf(dest)
					}
				}
				if probed != (i == 0) || blocked != (i != 0) || !decision || routeUsed != tc.stale {
					t.Fatalf("%s: unexpected resolution: %+v", method, event.Resolution)
				}
			}
			if gets.Load() != 1 || heads.Load() != 1 || downloads.Load() != 1 {
				t.Fatalf("GET=%d HEAD=%d downloads=%d", gets.Load(), heads.Load(), downloads.Load())
			}
		})
	}
}

func TestRedirectCacheSharesStorageAndReusesDestination(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared=%t", shared), func(t *testing.T) {
			var sources, destinations atomic.Int64
			dest := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				destinations.Add(1)
				fmt.Fprint(w, "artifact")
			})
			portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
				sources.Add(1)
				w.Header().Set("Cache-Control", "max-age=3600")
				http.Redirect(w, r, dest+"/"+object, http.StatusSeeOther)
			})
			c := testConfig(t, portal, hostConfig{RedirectOrigins: []string{dest}})
			if shared {
				_, c.S3Cache = testS3(t)
			}
			p, base, client := launch(t, c)
			body(t, request(t, client, http.MethodGet, base+route+object, nil), http.StatusOK)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			p.awaitWorkers(ctx)
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
			if shared {
				c.CacheDir = t.TempDir()
			}
			p, base, client = launch(t, c)
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				res := request(t, client, method, base+route+object, nil)
				got := body(t, res, http.StatusOK)
				if method == http.MethodGet && got != "artifact" || res.Header.Get("X-Cache") != "HIT" {
					t.Fatalf("%s: body=%q, headers=%v", method, got, res.Header)
				}
			}
			if sources.Load() != 1 || destinations.Load() != 1 || p.metrics.redirectCacheHits.Load() != 2 {
				t.Fatalf("source=%d destination=%d hits=%d", sources.Load(), destinations.Load(), p.metrics.redirectCacheHits.Load())
			}
		})
	}
}

func TestRedirectCacheHEADRevalidation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		headStatus int
		changed    bool
		wantGET    int64
	}{
		{"same location", http.StatusSeeOther, false, 1},
		{"different location", http.StatusSeeOther, true, 1},
		{"HEAD unsupported", http.StatusMethodNotAllowed, true, 2},
		{"rate limited", http.StatusTooManyRequests, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const first, second = "/old.jar", "/new.jar"
			var gets, heads, downloads atomic.Int64
			dest := remote(t, func(w http.ResponseWriter, r *http.Request) {
				downloads.Add(1)
				fmt.Fprint(w, r.URL.Path)
			})
			src := remote(t, func(w http.ResponseWriter, r *http.Request) {
				location := first
				if r.Method == http.MethodHead {
					heads.Add(1)
					if tc.headStatus != http.StatusSeeOther {
						w.WriteHeader(tc.headStatus)
						return
					}
				} else if gets.Add(1) == 1 {
					w.Header().Set("Cache-Control", "max-age=0")
					http.Redirect(w, r, dest+first, http.StatusSeeOther)
					return
				}
				if tc.changed {
					location = second
				}
				w.Header().Set("Cache-Control", "max-age=3600")
				http.Redirect(w, r, dest+location, http.StatusSeeOther)
			})
			_, base, client := launch(t, testConfig(t, src, hostConfig{RedirectOrigins: []string{dest}}))
			if got := body(t, request(t, client, http.MethodGet, base+route+object, nil), 200); got != first {
				t.Fatalf("initial body=%q", got)
			}
			wantPath, wantDownloads := first, int64(1)
			if tc.changed {
				wantPath, wantDownloads = second, 2
			}
			for range 2 {
				res := request(t, client, http.MethodGet, base+route+object, nil)
				if tc.headStatus == http.StatusTooManyRequests {
					body(t, res, http.StatusTooManyRequests)
				} else if got := body(t, res, 200); got != wantPath {
					t.Fatalf("body=%q, want %q", got, wantPath)
				}
			}
			if gets.Load() != tc.wantGET || heads.Load() != 1 || downloads.Load() != wantDownloads {
				t.Fatalf("GET=%d HEAD=%d downloads=%d", gets.Load(), heads.Load(), downloads.Load())
			}
		})
	}
}

func TestRedirectFreshness(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	const policy = time.Hour
	for _, tc := range []struct {
		code         int
		control, age string
		ttl          time.Duration
		cacheable    bool
	}{
		{303, "", "", 0, false},
		{301, "", "", policy, true},
		{303, "public", "", policy, true},
		{303, "max-age=7200", "", policy, true},
		{303, "max-age=1800, s-maxage=300", "60", 4 * time.Minute, true},
		{303, "max-age=30", "60", 0, true},
		{303, "max-age=3600, no-cache", "", 0, true},
		{303, "max-age=1, max-age=60", "", 0, false},
		{303, `extension="field,public,field"`, "", 0, false},
	} {
		resp := &http.Response{StatusCode: tc.code, Header: make(http.Header)}
		resp.Header.Set("Cache-Control", tc.control)
		resp.Header.Set("Age", tc.age)
		if got, ok := redirectFreshness(resp, now, policy); got != tc.ttl || ok != tc.cacheable {
			t.Errorf("%d %q Age=%q: got (%v, %t), want (%v, %t)", tc.code, tc.control, tc.age, got, ok, tc.ttl, tc.cacheable)
		}
	}
}

func TestRedirectCacheDoesNotStorePrivateOrQueryLocations(t *testing.T) {
	for _, tc := range []struct{ control, query string }{
		{"max-age=600, private", ""},
		{"max-age=600, no-store", ""},
		{"max-age=600", "token=synthetic"},
	} {
		resp := &http.Response{StatusCode: http.StatusSeeOther, Header: make(http.Header)}
		resp.Header.Set("Cache-Control", tc.control)
		next := &url.URL{Scheme: "https", Host: "example.test", Path: "/artifact", RawQuery: tc.query}
		if got := redirectRecordFor(resp, next, "source", "endpoint", time.Hour); got.RedirectURL != "" {
			t.Errorf("unexpected stored redirect with control=%q, query=%t", tc.control, tc.query != "")
		}
	}
}
