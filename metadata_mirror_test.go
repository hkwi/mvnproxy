package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

const cachedMetadata = "<metadata>cached</metadata>"

func seedMetadataForRevalidation(t *testing.T, p *proxy, authority, object string, age time.Duration) string {
	t.Helper()
	host := p.hostNames.forHost(hostOf(authority))
	r := host.resolver
	key := r.objectKey(object)
	sourceURL := host.authorityEndpoint().objectURL(object)
	f, err := p.cache.staging()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte(cachedMetadata), headerSize); err != nil {
		t.Fatal(err)
	}
	if err := p.cache.commit(f, key, record{
		Source: r.sourceID, Target: digest(sourceURL.String()), Endpoint: r.authority.id,
		StoredAt: time.Now().Add(-age), Length: int64(len(cachedMetadata)), ETag: `"authority"`,
	}); err != nil {
		t.Fatal(err)
	}
	return key
}

func TestMetadataMirrorFallbackOnOrigin429(t *testing.T) {
	const first = "org/example/first/maven-metadata.xml"
	const second = "org/example/second/maven-metadata.xml"
	const updated = "<metadata>mirror</metadata>"
	var authorityCalls, mirrorCalls atomic.Int64
	authority := remote(t, func(w http.ResponseWriter, r *http.Request) {
		authorityCalls.Add(1)
		if r.Header.Get("If-None-Match") != `"authority"` {
			t.Error("authority did not receive its own cache validator")
		}
		w.WriteHeader(http.StatusTooManyRequests)
	})
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls.Add(1)
		if r.Header.Get("If-None-Match") != "" {
			t.Error("authority cache validator was sent to the mirror")
		}
		w.Header().Set("ETag", `"mirror"`)
		fmt.Fprint(w, updated)
	})
	p, _, _ := launch(t, testConfig(t, authority, hostConfig{Mirrors: []string{hostOf(mirror)}}))
	seedMetadataForRevalidation(t, p, authority, first, 50*time.Hour)
	seedMetadataForRevalidation(t, p, authority, second, 50*time.Hour)

	var logs bytes.Buffer
	h := withAccessLog(p, slog.New(slog.NewJSONHandler(&logs, nil)))
	for _, tc := range []struct {
		method, object, cache, wantBody string
		fallback, blocked               bool
	}{
		{http.MethodGet, first, "MISS", updated, true, false},
		{http.MethodGet, first, "HIT", updated, false, false},
		{http.MethodHead, second, "MISS", "", true, true},
		{http.MethodGet, second, "MISS", updated, true, true},
	} {
		logs.Reset()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, route+tc.object, nil))
		if w.Code != http.StatusOK || w.Body.String() != tc.wantBody || w.Header().Get("X-Cache") != tc.cache ||
			w.Header().Get("ETag") != `"mirror"` || w.Header().Get("Retry-After") != "" {
			t.Fatalf("%s %s: status=%d headers=%v body=%q", tc.method, tc.object, w.Code, w.Header(), w.Body.String())
		}
		var event struct {
			Resolution []resolutionStep `json:"resolution"`
		}
		if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
			t.Fatal(err)
		}
		var fallback, blocked bool
		for _, step := range event.Resolution {
			fallback = fallback || (step.Event == "source_selected" && step.Host == hostOf(mirror) &&
				step.Role == "mirror" && step.Reason == "origin_rate_limited")
			blocked = blocked || (step.Event == "upstream_not_sent" && step.Reason == "cooldown")
		}
		if fallback != tc.fallback || blocked != tc.blocked {
			t.Fatalf("%s %s: unexpected resolution: %+v", tc.method, tc.object, event.Resolution)
		}
	}
	if authorityCalls.Load() != 1 || mirrorCalls.Load() != 3 {
		t.Fatalf("authority called %d times, mirror called %d times", authorityCalls.Load(), mirrorCalls.Load())
	}
}

func TestMetadataMirrorFallbackUsesNormalCachePolicy(t *testing.T) {
	const metadata = "org/example/tools/maven-metadata.xml"
	for _, tc := range []struct {
		name, object         string
		age                  time.Duration
		origin, mirror, want int
		wantMirror           int64
	}{
		{"mirror miss is a normal 404", metadata, 25 * time.Hour, 429, 404, 404, 1},
		{"mirror failure with eligible stale", metadata, 25 * time.Hour, 429, 503, 200, 1},
		{"mirror failure with expired stale", metadata, 50 * time.Hour, 429, 503, 429, 1},
		{"mirror redirect back to origin", metadata, 50 * time.Hour, 429, 302, 429, 1},
		{"origin error other than 429", metadata, 50 * time.Hour, 503, 200, 502, 0},
		{"metadata checksum is excluded", metadata + ".sha1", 50 * time.Hour, 429, 200, 429, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var authorityCalls, mirrorCalls atomic.Int64
			authority := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				authorityCalls.Add(1)
				w.Header().Set("Retry-After", "120")
				w.WriteHeader(tc.origin)
			})
			mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
				mirrorCalls.Add(1)
				if tc.mirror == http.StatusFound {
					http.Redirect(w, r, authority+r.URL.Path, tc.mirror)
					return
				}
				w.WriteHeader(tc.mirror)
			})
			p, base, client := launch(t, testConfig(t, authority, hostConfig{Mirrors: []string{hostOf(mirror)}}))
			key := seedMetadataForRevalidation(t, p, authority, tc.object, tc.age)
			res := request(t, client, http.MethodGet, base+route+tc.object, nil)
			got := body(t, res, tc.want)
			if tc.want == http.StatusOK && (got != cachedMetadata || res.Header.Get("X-Cache") != "STALE") {
				t.Fatalf("expected stale cache, headers=%v body=%q", res.Header, got)
			}
			if tc.want == http.StatusTooManyRequests && (res.Header.Get("Retry-After") == "" ||
				res.Header.Get("X-Mvnproxy-Circuit-Breaker") != "") {
				t.Fatalf("expected the original upstream 429, headers=%v", res.Header)
			}
			if authorityCalls.Load() != 1 || mirrorCalls.Load() != tc.wantMirror {
				t.Fatalf("authority called %d times, mirror called %d times", authorityCalls.Load(), mirrorCalls.Load())
			}
			miss := p.negative.peek(key)
			entry := p.open(key)
			if entry.file != nil {
				defer entry.file.Close()
			}
			if tc.want == http.StatusNotFound {
				mirrorID := p.hostNames.forHost(hostOf(authority)).resolver.mirrors[0].id
				if miss.Until.IsZero() || miss.Endpoint != mirrorID || entry.file != nil {
					t.Fatal("mirror 404 did not follow the normal negative cache policy")
				}
				return
			}
			if !miss.Until.IsZero() {
				t.Fatal("upstream failure was cached as a miss")
			}
			if entry.file == nil {
				t.Fatal("upstream failure removed the cached body")
			}
		})
	}
}

func TestMetadataMirrorFallbackFollowsRedirect(t *testing.T) {
	const metadata = "org/example/tools/maven-metadata.xml"
	const updated = "<metadata>redirect</metadata>"
	authority := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	})
	destination := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, updated)
	})
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination+r.URL.Path, http.StatusFound)
	})
	p, base, client := launch(t, testConfig(t, authority, hostConfig{
		Mirrors: []string{hostOf(mirror)}, RedirectOrigins: []string{destination},
	}))
	seedMetadataForRevalidation(t, p, authority, metadata, 50*time.Hour)
	if got := body(t, request(t, client, http.MethodGet, base+route+metadata, nil), http.StatusOK); got != updated {
		t.Fatalf("got %q, want %q", got, updated)
	}
}
