package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNegativeStaleIfError(t *testing.T) {
	for _, tc := range []struct {
		name         string
		shared       bool
		age          time.Duration
		disabled     bool
		cacheControl string
		upstream     int
		stale        bool
		rateLimitTTL time.Duration
	}{
		{name: "disk 429", upstream: 429, stale: true},
		{name: "shared 429", shared: true, upstream: 429, stale: true},
		{name: "upstream 503", upstream: 503, stale: true},
		{name: "past stale window", age: 25 * time.Hour, upstream: 429},
		{name: "429 past ordinary stale window", age: 25 * time.Hour, upstream: 429, rateLimitTTL: 72 * time.Hour, stale: true},
		{name: "past 429 stale window", age: 73 * time.Hour, upstream: 429, rateLimitTTL: 72 * time.Hour},
		{name: "429 longer window still respects revalidation", age: 25 * time.Hour, upstream: 429, rateLimitTTL: 72 * time.Hour, cacheControl: "must-revalidate"},
		{name: "disabled", disabled: true, upstream: 429},
		{name: "must revalidate", cacheControl: "must-revalidate", upstream: 429},
		{name: "proxy revalidate", shared: true, cacheControl: "proxy-revalidate", upstream: 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			up := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) == 1 {
					w.Header().Set("Cache-Control", tc.cacheControl)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Retry-After", "60")
				w.WriteHeader(tc.upstream)
			})
			c := testConfig(t, up)
			if tc.disabled {
				zero := duration(0)
				c.hosts[hostOf(up)].StaleIfError = &zero
			}
			if tc.rateLimitTTL != 0 {
				window := duration(tc.rateLimitTTL)
				c.hosts[hostOf(up)].StaleIfRateLimited = &window
			}
			if tc.shared {
				_, c.S3Cache = testS3(t)
			}
			p, base, client := launch(t, c)
			body(t, request(t, client, "GET", base+route+object, nil), 404)

			ctx := context.Background()
			r := p.hostNames.forHost(hostOf(up)).resolver
			key := r.objectKey(object)
			snap, err := p.readCache(ctx, r, key)
			if err != nil || snap.miss.Until.IsZero() ||
				snap.miss.MustRevalidate != (tc.cacheControl != "") {
				t.Fatalf("negative cache entry = %+v, err=%v", snap.miss, err)
			}
			miss := snap.miss
			lifetime := miss.Until.Sub(miss.CheckedAt)
			miss.Until = time.Now().Add(-time.Minute - tc.age)
			miss.CheckedAt = miss.Until.Add(-lifetime)
			if tc.shared {
				if ok, err := p.shared.put(ctx, key, snap.etag, s3Record{Negative: &miss}, nil); !ok || err != nil {
					t.Fatalf("expire shared miss: stored=%v err=%v", ok, err)
				}
			} else {
				p.negative.store(key, miss, false)
			}

			var logs bytes.Buffer
			h := withAccessLog(p, slog.New(slog.NewJSONHandler(&logs, nil)))
			for _, method := range []string{"GET", "HEAD"} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(method, route+object, nil))
				res := w.Result()
				if tc.stale {
					body(t, res, 404)
					if res.Header.Get("X-Cache") != "STALE" || res.Header.Get("Warning") == "" ||
						res.Header.Get("Cache-Control") != "no-store" || res.Header.Get("Retry-After") != "" {
						t.Fatalf("%s: stale miss headers %v", method, res.Header)
					}
				} else {
					body(t, res, 429)
					if res.Header.Get("X-Cache") == "STALE" {
						t.Fatalf("%s: unexpected stale response", method)
					}
				}
				var event struct {
					Resolution []resolutionStep `json:"resolution"`
				}
				if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
					t.Fatal(err)
				}
				logs.Reset()
				if len(event.Resolution) == 0 || event.Resolution[0].Route != "origin_only" ||
					event.Resolution[0].Reason != "expired_negative_cache" || event.Resolution[0].Negative != "expired" {
					t.Fatalf("unexpected source plan: %+v", event.Resolution)
				}
				found := false
				for _, step := range event.Resolution {
					if step.Event == "stale_decision" && step.CacheKind == "negative" {
						found = step.Status == http.StatusNotFound && step.CacheAge != nil && (step.Outcome == "used") == tc.stale
					}
				}
				if !found {
					t.Fatalf("missing negative stale decision: %+v", event.Resolution)
				}
			}
			wantCalls := int64(2)
			if tc.upstream != 429 {
				wantCalls = 3
			}
			if got := calls.Load(); got != wantCalls {
				t.Fatalf("upstream calls = %d, want %d", got, wantCalls)
			}
			snap, err = p.readCache(ctx, r, key)
			if err != nil || !snap.miss.Until.Equal(miss.Until) || !snap.miss.CheckedAt.Equal(miss.CheckedAt) {
				t.Fatalf("stale handling rewrote the negative cache entry: %+v, err=%v", snap.miss, err)
			}
		})
	}
}

func TestPackagingDoesNotHidePresentJAR(t *testing.T) {
	const dir = "org/example/widget/1/widget-1"
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/" + dir + ".pom":
			fmt.Fprint(w, testPOM("1", "pom"))
		case "/" + dir + ".jar":
			fmt.Fprint(w, "present, even with pom packaging")
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(404)
		}
	})
	p, base, client := launch(t, testConfig(t, up))
	body(t, request(t, client, "GET", base+route+dir+".pom", nil), 200)
	if got := body(t, request(t, client, "GET", base+route+dir+".jar", nil), 200); got != "present, even with pom packaging" {
		t.Fatalf("jar was not fetched: %q", got)
	}
	if n := p.metrics.negativeExtended.Load(); n != 0 {
		t.Fatalf("%d unexpected extended misses", n)
	}
}

func TestPublishedReleaseMissesSurviveRestart(t *testing.T) {
	const group = "org/example/widget/"
	a := group + "1/widget-1"
	b := group + "2/widget-2"
	v := group + "3/widget-3"
	snapshot := group + "4-SNAPSHOT/widget-4-SNAPSHOT"
	var mu sync.Mutex
	calls := make(map[string]int)
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		object := strings.TrimPrefix(r.URL.Path, "/")
		mu.Lock()
		calls[object]++
		mu.Unlock()
		switch object {
		case a + ".pom":
			fmt.Fprint(w, testPOM("1", "pom"))
		case b + ".pom":
			fmt.Fprint(w, testPOM("2", "jar"))
		case snapshot + ".pom":
			fmt.Fprint(w, testPOM("4-SNAPSHOT", "pom"))
		default:
			w.WriteHeader(404)
		}
	})
	c := testConfig(t, up)
	p, base, client := launch(t, c)
	long := []string{a + ".jar", a + "-sources.jar", b + ".module", b + ".jar", b + "-distribution.tar.gz.sha256"}
	short := []string{v + ".module", snapshot + ".jar", group + "maven-metadata.xml"}
	for _, prefix := range []string{a, b, snapshot} {
		body(t, request(t, client, "GET", base+route+prefix+".pom", nil), 200)
	}
	for _, object := range append(append([]string{}, long...), short...) {
		body(t, request(t, client, "GET", base+route+object, nil), 404)
	}
	if n := p.metrics.negativeExtended.Load(); n != uint64(len(long)) {
		t.Fatalf("extended misses: %d, want %d", n, len(long))
	}
	checkAt := time.Now()
	u := p.hostNames.forHost(hostOf(up)).resolver
	saved, err := readNegative(filepath.Join(c.CacheDir, "negative", u.objectKey(a+".jar")))
	deadline := saved.Until
	if err != nil || deadline.Sub(checkAt) < 47*time.Hour || deadline.Sub(checkAt) > 48*time.Hour {
		t.Fatalf("expected 48 hour TTL, got %v (%v)", deadline.Sub(checkAt), err)
	}
	restarted, next, nextClient := launch(t, c)
	for _, path := range long {
		body(t, request(t, nextClient, "GET", next+route+path, nil), 404)
		if !restarted.negative.contains(u.objectKey(path), checkAt.Add(24*time.Hour)) {
			t.Fatalf("%q was not cached for the next daily batch", path)
		}
	}
	if restarted.negative.contains(u.objectKey(a+".jar"), deadline) {
		t.Fatal("hit extended the original expiry")
	}
	for _, path := range short {
		body(t, request(t, nextClient, "GET", next+route+path, nil), 404)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, path := range long {
		if n := calls[path]; n != 1 {
			t.Errorf("durable 404 for %s hit upstream %d times", path, n)
		}
	}
	for _, path := range short {
		if n := calls[path]; n != 2 {
			t.Errorf("ordinary 404 for %s hit upstream %d times", path, n)
		}
	}
	if n := calls[v+".pom"]; n != 0 {
		t.Errorf("classification fetched a POM: %d", n)
	}
}

func TestReleaseMissRequiresSameSourceAndNoUpstreamFailure(t *testing.T) {
	primary := remote(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) })
	second := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ".pom") {
			fmt.Fprint(w, testPOM("1", "pom"))
			return
		}
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(429)
	})
	c := testConfig(t, primary)
	const other = "/repository/other/"
	testOrigin(c, second, other, hostConfig{CAFile: c.hosts[hostOf(primary)].CAFile})
	p, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+other+"org/example/widget/1/widget-1.pom", nil), 200)
	body(t, request(t, client, "GET", base+route+object, nil), 404)
	body(t, request(t, client, "GET", base+other+object, nil), 429)
	if n := p.metrics.negativeExtended.Load(); n != 0 {
		t.Fatalf("extended a miss using a different origin's POM or an upstream error: %d", n)
	}
	a, b := p.hostNames.forHost(hostOf(primary)).resolver, p.hostNames.forHost(hostOf(second)).resolver
	if !p.negative.contains(a.objectKey(object), time.Now()) ||
		p.negative.contains(b.objectKey(object), time.Now()) {
		t.Fatal("did not distinguish confirmed 404 from a rate limit")
	}
}

func TestOrdinaryMissesDoNotDisplaceDurableMisses(t *testing.T) {
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	c.MaxNegative = 2
	d, err := openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	m := &metrics{}
	n, err := openNegativeCache(c, d.stage, slog.New(slog.NewTextHandler(io.Discard, nil)), m)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	release, short1, short2 := digest("release"), digest("short1"), digest("short2")
	n.store(release, absence{Until: now.Add(48 * time.Hour), Endpoint: "test-origin"}, true)
	n.store(short1, absence{Until: now.Add(5 * time.Minute), Endpoint: "test-origin"}, false)
	n.store(short2, absence{Until: now.Add(5 * time.Minute), Endpoint: "test-origin"}, false)
	if n.contains(short1, now) || !n.contains(short2, now) || !n.contains(release, now) {
		t.Fatal("unexpected eviction")
	}
	if n.contains(release, now.Add(48*time.Hour)) {
		t.Fatal("expired entry served")
	}
	if m.negativeExpired.Load() != 1 || m.negativeEvicted.Load() != 1 {
		t.Fatal("expiry and eviction metrics are not distinct")
	}
}

func testPOM(version, packaging string) string {
	return `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><groupId>org.example</groupId><artifactId>widget</artifactId><version>` +
		version + "</version><packaging>" + packaging + "</packaging></project>"
}

func TestCapacityReclaimsExpiredDurableRecords(t *testing.T) {
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	c.MaxNegative = 1
	d, err := openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	m := &metrics{}
	n, err := openNegativeCache(c, d.stage, slog.New(slog.NewTextHandler(io.Discard, nil)), m)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	release, short := digest("release"), digest("short")
	n.store(release, absence{Until: now.Add(-time.Hour), Endpoint: "test-origin"}, true)
	n.store(short, absence{Until: now.Add(5 * time.Minute), Endpoint: "test-origin"}, false)
	if !n.contains(short, now) || n.contains(release, now) ||
		m.negativeExpired.Load() != 1 || m.negativeEvicted.Load() != 0 {
		t.Fatal("expired record was not reclaimed before eviction")
	}
}

func TestNegativeCacheDiscardsRecordsWithoutProvenance(t *testing.T) {
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	n := filepath.Join(c.CacheDir, "negative")
	if err := os.Mkdir(n, 0700); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)
	legacy := []string{until, `{"until":"` + until + `"}`}
	var files []string
	for _, contents := range legacy {
		file := filepath.Join(n, digest(contents))
		if err := os.WriteFile(file, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		files = append(files, file)
	}
	cache, err := openNegativeCache(c, c.CacheDir, slog.New(slog.NewTextHandler(io.Discard, nil)), &metrics{})
	if err != nil {
		t.Fatal(err)
	}
	if len(cache.items) != 0 {
		t.Fatal("a record without provenance occupied negative cache capacity")
	}
	for _, file := range files {
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Fatalf("record was not removed: %s: %v", file, err)
		}
	}
}

func TestFreshVersionIndexIsReleaseEvidence(t *testing.T) {
	const index = "org/example/widget/maven-metadata.xml"
	const listed = "org/example/widget/1/widget-1-sources.jar"
	const unlisted = "org/example/widget/2/widget-2-sources.jar"
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/" + index:
			fmt.Fprint(w, `<metadata><groupId>org.example</groupId><artifactId>widget</artifactId><versioning><versions><version>1</version></versions></versioning></metadata>`)
		case "/" + listed, "/" + unlisted:
			w.WriteHeader(404)
		default:
			t.Errorf("unexpected upstream request: %s", r.URL.Path)
			w.WriteHeader(404)
		}
	})
	t.Run("only listed version", func(t *testing.T) {
		c := testConfig(t, up)
		p, base, client := launch(t, c)
		body(t, request(t, client, "GET", base+route+index, nil), 200)
		body(t, request(t, client, "GET", base+route+listed, nil), 404)
		body(t, request(t, client, "GET", base+route+unlisted, nil), 404)
		src := p.hostNames.forHost(hostOf(up)).resolver
		tomorrow := time.Now().Add(24 * time.Hour)
		if !p.negative.contains(src.objectKey(listed), tomorrow) ||
			p.negative.contains(src.objectKey(unlisted), tomorrow) {
			t.Fatal("classification did not require that the version be listed")
		}
		if p.metrics.negativeDurable.Load() != 1 {
			t.Fatal("expected one persisted release miss")
		}
	})
	t.Run("expired metadata is not evidence", func(t *testing.T) {
		p, base, client := launch(t, testConfig(t, up))
		body(t, request(t, client, "GET", base+route+index, nil), 200)
		r := p.hostNames.forHost(hostOf(up)).resolver
		setCachedObjectAge(t, p, r.objectKey(index), 25*time.Hour)
		body(t, request(t, client, "GET", base+route+listed, nil), 404)
		if p.metrics.negativeDurable.Load() != 0 {
			t.Fatal("stale metadata was taken as release evidence")
		}
	})
}

func TestOptionalPolicyForUnverifiedReleases(t *testing.T) {
	const release = "org/example/widget/1/widget-1-release.zip"
	const snapshot = "org/example/widget/1-SNAPSHOT/widget-1-20260817.101112-1.zip"
	const metadata = "org/example/widget/maven-metadata.xml.sha1"
	up := remote(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) })
	for _, tc := range []struct {
		name            string
		ttl             duration
		cached, durable bool
	}{
		{"durable for configured 48 hours", duration(48 * time.Hour), true, true},
		{"zero disables only unverified release misses", 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConfig(t, up, hostConfig{NormalCache: &normalCacheConfig{UnverifiedReleaseNegativeTTL: &tc.ttl}})
			p, base, client := launch(t, c)
			for _, v := range []string{release, snapshot, metadata} {
				body(t, request(t, client, "GET", base+route+v, nil), 404)
			}
			src := p.hostNames.forHost(hostOf(up)).resolver
			now := time.Now()
			if p.negative.contains(src.objectKey(release), now) != tc.cached ||
				!p.negative.contains(src.objectKey(snapshot), now) ||
				!p.negative.contains(src.objectKey(metadata), now) {
				t.Fatal("unverified policy applied to wrong path class")
			}
			other, _, _ := launch(t, c)
			if other.negative.contains(src.objectKey(release), now.Add(24*time.Hour)) != tc.durable ||
				other.negative.contains(src.objectKey(snapshot), now) ||
				other.negative.contains(src.objectKey(metadata), now) {
				t.Fatal("unverified policy persisted wrong path class")
			}
		})
	}
}
