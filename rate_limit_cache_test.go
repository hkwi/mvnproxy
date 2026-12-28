package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestPositiveCacheRateLimitedStaleWindow(t *testing.T) {
	const object = "org/example/tools/maven-metadata.xml"
	for _, tc := range []struct {
		name, control, reason string
		age                   time.Duration
		upstream              int
	}{
		{name: "429 beyond ordinary window", age: 50 * time.Hour, upstream: 429},
		{name: "429 beyond configured window", age: 97 * time.Hour, upstream: 429, reason: "stale_window_expired"},
		{name: "503 does not get extra time", age: 50 * time.Hour, upstream: 503, reason: "stale_window_expired"},
		{name: "429 respects upstream directive", age: 50 * time.Hour, upstream: 429,
			control: "must-revalidate", reason: "cache_control_requires_revalidation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			up := remote(t, func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.Header().Set("Cache-Control", tc.control)
					_, _ = w.Write([]byte("<metadata/>"))
					return
				}
				w.WriteHeader(tc.upstream)
			})
			c := testConfig(t, up)
			window := duration(72 * time.Hour)
			c.hosts[hostOf(up)].StaleIfRateLimited = &window
			p, base, client := launch(t, c)
			body(t, request(t, client, http.MethodGet, base+route+object, nil), http.StatusOK)

			r := p.hostNames.forHost(hostOf(up)).resolver
			key := r.objectKey(object)
			entry := p.open(key)
			if entry.file == nil {
				t.Fatal("missing seeded cache entry")
			}
			entry.file.Close()
			stored := time.Now().Add(-tc.age).Truncate(time.Second)
			entry.meta.StoredAt = stored
			file, err := os.OpenFile(filepath.Join(p.cache.dir, key), os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			err = writeRecord(file, entry.meta)
			file.Close()
			if err != nil {
				t.Fatal(err)
			}

			var logs bytes.Buffer
			h := withAccessLog(p, slog.New(slog.NewJSONHandler(&logs, nil)))
			failureStatus := tc.upstream
			if tc.upstream == http.StatusServiceUnavailable {
				failureStatus = http.StatusBadGateway
			}
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(method, route+object, nil))
				want, cache, outcome := failureStatus, "", "refused"
				if tc.reason == "" {
					want, cache, outcome = http.StatusOK, "STALE", "used"
				}
				if w.Code != want || w.Header().Get("X-Cache") != cache {
					t.Fatalf("%s: status=%d cache=%q; want %d, %q", method, w.Code, w.Header().Get("X-Cache"), want, cache)
				}
				if cache == "STALE" && method == http.MethodGet && w.Body.String() != "<metadata/>" {
					t.Fatalf("unexpected cached body: %q", w.Body.String())
				}
				var event struct {
					Resolution []resolutionStep `json:"resolution"`
				}
				if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
					t.Fatal(err)
				}
				logs.Reset()
				switch {
				case len(event.Resolution) == 0, event.Resolution[0].Route != "origin_only",
					event.Resolution[0].Positive != "needs_revalidation",
					event.Resolution[0].Reason != "mutable_cached_object":
					t.Fatalf("unexpected source plan: %+v", event.Resolution)
				}
				found := false
				for _, step := range event.Resolution {
					if step.Event != "stale_decision" || step.CacheKind != "positive" {
						continue
					}
					policy := "stale_if_rate_limited"
					if tc.upstream != http.StatusTooManyRequests {
						policy = "stale_if_error"
					}
					found = step.Outcome == outcome && step.Reason == tc.reason && step.CauseStatus == failureStatus &&
						step.Policy == policy && step.CacheAge != nil && *step.CacheAge >= int64(tc.age/time.Second) &&
						step.CacheControl == tc.control
				}
				if !found {
					t.Fatalf("missing positive stale decision: %+v", event.Resolution)
				}
			}
			entry = p.open(key)
			if entry.file == nil {
				t.Fatal("stale handling deleted the cached entry")
			}
			entry.file.Close()
			if !entry.meta.StoredAt.Equal(stored) {
				t.Fatalf("stale handling changed stored_at: got %v, want %v", entry.meta.StoredAt, stored)
			}
		})
	}
}
