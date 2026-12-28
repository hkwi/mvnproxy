package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func checkCacheAgeMetric(t *testing.T, cache *diskCache, name string, since time.Time) {
	t.Helper()
	var minAge, maxAge int64
	if !since.IsZero() {
		minAge = int64(time.Since(since) / time.Second)
	}
	w := httptest.NewRecorder()
	(&metrics{}).serve(w, cache, 0)
	if !since.IsZero() {
		maxAge = int64(time.Since(since) / time.Second)
	}
	text := w.Body.String()
	if !strings.Contains(text, "# TYPE "+name+" gauge\n") {
		t.Fatalf("missing %s gauge type in metrics:\n%s", name, text)
	}
	_, value, ok := strings.Cut(text, "\n"+name+" ")
	if !ok {
		t.Fatalf("missing %s in metrics:\n%s", name, text)
	}
	value, _, _ = strings.Cut(value, "\n")
	age, err := strconv.ParseInt(value, 10, 64)
	if err != nil || age < minAge || age > maxAge {
		t.Fatalf("%s=%q; want %d to %d seconds", name, value, minAge, maxAge)
	}
}

func commitTestCacheObject(t *testing.T, cache *diskCache, object string, storedAt time.Time) {
	t.Helper()
	f, err := cache.staging()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte("x"), headerSize); err != nil {
		t.Fatal(err)
	}
	if err := cache.commit(f, digest(object), record{StoredAt: storedAt, Length: 1}); err != nil {
		t.Fatal(err)
	}
}

func TestOldestCacheEntryAgeMetric(t *testing.T) {
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	c.MaxObjectBytes = 1
	c.MaxCacheBytes = 2 * (headerSize + c.MaxObjectBytes)
	cache, err := openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	checkAge := func(oldest time.Time) {
		t.Helper()
		checkCacheAgeMetric(t, cache, "maven_proxy_cache_oldest_entry_age_seconds", oldest)
	}
	put := func(object string, storedAt time.Time) {
		t.Helper()
		commitTestCacheObject(t, cache, object, storedAt)
	}
	start := time.Now().Add(-5 * time.Hour)
	checkAge(time.Time{})
	put("recent", start.Add(3*time.Hour))
	put("old", start)
	checkAge(start)
	put("new", start.Add(time.Hour))
	checkAge(start)
	put("newest", start.Add(2*time.Hour))
	checkAge(start.Add(time.Hour))
	cache, err = openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	checkAge(start.Add(time.Hour))
	put("new", start.Add(3*time.Hour))
	checkAge(start.Add(2 * time.Hour))
	for _, object := range []string{"new", "newest"} {
		if err := cache.invalidate(digest(object)); err != nil {
			t.Fatal(err)
		}
	}
	checkAge(time.Time{})
}

func TestLongestCacheIdleMetricTracksUseWithoutRefreshingStoredAge(t *testing.T) {
	const idleMetric = "maven_proxy_cache_longest_idle_seconds"
	const ageMetric = "maven_proxy_cache_oldest_entry_age_seconds"
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	cache, err := openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	checkCacheAgeMetric(t, cache, idleMetric, time.Time{})
	start := time.Now().Add(-5 * time.Hour)
	oldWrite, newWrite := start.Add(time.Hour), start.Add(2*time.Hour)
	for object, writtenAt := range map[string]time.Time{"old.jar": oldWrite, "new.jar": newWrite} {
		commitTestCacheObject(t, cache, object, writtenAt.Add(-time.Hour))
		if err := os.Chtimes(filepath.Join(cache.dir, digest(object)), writtenAt, writtenAt); err != nil {
			t.Fatal(err)
		}
	}
	cache, err = openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	checkCacheAgeMetric(t, cache, idleMetric, oldWrite)
	checkCacheAgeMetric(t, cache, ageMetric, start)
	entry, err := cache.open(digest("old.jar"))
	if err != nil {
		t.Fatal(err)
	}
	defer entry.file.Close()
	w := httptest.NewRecorder()
	serveEntry(w, httptest.NewRequest(http.MethodHead, "/old.jar", nil), "old.jar", entry, "HIT")
	if w.Code != http.StatusOK {
		t.Fatalf("cached HEAD status=%d", w.Code)
	}
	checkCacheAgeMetric(t, cache, idleMetric, newWrite)
	checkCacheAgeMetric(t, cache, ageMetric, start)
	cache, err = openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	checkCacheAgeMetric(t, cache, idleMetric, oldWrite)
}

func TestServingReplacedCacheFileDoesNotPromoteReplacement(t *testing.T) {
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	c.MaxEntries = 2
	cache, err := openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	storedAt := time.Now()
	commitTestCacheObject(t, cache, "first.jar", storedAt)
	old, err := cache.open(digest("first.jar"))
	if err != nil {
		t.Fatal(err)
	}
	defer old.file.Close()
	commitTestCacheObject(t, cache, "first.jar", storedAt)
	commitTestCacheObject(t, cache, "second.jar", storedAt)
	w := httptest.NewRecorder()
	serveEntry(w, httptest.NewRequest(http.MethodGet, "/first.jar", nil), "first.jar", old, "HIT")
	if w.Code != http.StatusOK || w.Body.String() != "x" {
		t.Fatalf("serving the open cache file: status=%d body=%q", w.Code, w.Body.String())
	}
	commitTestCacheObject(t, cache, "third.jar", storedAt)
	if _, err := os.Stat(filepath.Join(cache.dir, digest("first.jar"))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the replacement should still be least recently used, stat error=%v", err)
	}
}

func TestResponseMetricsAndCircuitBreakerLog(t *testing.T) {
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect.jar":
			http.Redirect(w, r, "/object.jar", http.StatusFound)
		case "/object.jar", "/other/object.jar":
			w.WriteHeader(http.StatusOK)
		case "/unavailable.jar":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	other := remote(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	const instanceID = "test-cache-instance"
	c := testConfig(t, up, hostConfig{InstanceID: instanceID, Mirrors: []string{hostOf(mirror)}})
	testOrigin(c, other, "/repository/other/", hostConfig{CAFile: c.hosts[hostOf(up)].CAFile})
	var logs bytes.Buffer
	p, err := newProxy(context.Background(), c, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.closeIdleConnections)
	if err := p.openStorage(); err != nil {
		t.Fatal(err)
	}

	do := func(method, path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != want {
			t.Fatalf("%s %s: status=%d; want %d", method, path, w.Code, want)
		}
		return w
	}
	do(http.MethodHead, route+"redirect.jar", http.StatusOK)
	do(http.MethodHead, route+"absent.jar", http.StatusNotFound)
	do(http.MethodHead, route+"unavailable.jar", http.StatusTooManyRequests)
	do(http.MethodHead, "/repository/other/object.jar", http.StatusOK)
	text := do(http.MethodGet, "/metrics", http.StatusOK).Body.String()
	if strings.Contains(text, instanceID) {
		t.Fatal("the cache instance ID appeared in metrics")
	}
	for _, want := range []string{
		`maven_proxy_upstream_responses_total{code="429",upstream="host:` + hostOf(up) + `",origin="` + mirror + `"} 1`,
		`maven_proxy_upstream_responses_total{code="302",upstream="host:` + hostOf(up) + `",origin="` + up + `"} 1`,
		`maven_proxy_upstream_responses_total{code="200",upstream="host:` + hostOf(up) + `",origin="` + up + `"} 1`,
		`maven_proxy_upstream_responses_total{code="200",upstream="host:` + hostOf(other) + `",origin="` + other + `"} 1`,
		`maven_proxy_upstream_responses_total{code="404",upstream="host:` + hostOf(up) + `",origin="` + up + `"} 1`,
		`maven_proxy_upstream_responses_total{code="503",upstream="host:` + hostOf(up) + `",origin="` + up + `"} 1`,
		"maven_proxy_upstream_429_total 1",
	} {
		if !strings.Contains(text, want+"\n") {
			t.Errorf("missing %s in metrics:\n%s", want, text)
		}
	}
	opened := 0
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte{'\n'}) {
		var event struct {
			Message  string    `json:"msg"`
			Upstream string    `json:"upstream"`
			Origin   string    `json:"origin"`
			Status   int       `json:"status"`
			Opened   bool      `json:"circuit_breaker_opened"`
			ResumeAt time.Time `json:"resume_at"`
		}
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatal(err)
		}
		if event.Message != "upstream circuit breaker opened" {
			continue
		}
		opened++
		if event.Upstream != "host:"+hostOf(up) || event.Origin != mirror || event.Status != http.StatusTooManyRequests ||
			!event.Opened || !event.ResumeAt.After(time.Now()) {
			t.Errorf("unexpected log event: %+v", event)
		}
	}
	if opened != 1 {
		t.Errorf("wanted one circuit breaker opening, got %d", opened)
	}
}

func TestCooldownReportsOnlyOpeningTransition(t *testing.T) {
	var c cooldown
	now := time.Now()
	for i, after := range []time.Duration{0, time.Minute, 2 * time.Minute} {
		_, opened := c.pause(now, cooldownWindow{OpenedAt: now, MinUntil: now.Add(after)})
		if opened != (i == 1) {
			t.Fatal("expected only the start of a non-zero cooldown to count as opening")
		}
	}
}

func TestPendingFillsDoNotBlockAnotherOrigin(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int64
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte("synthetic artifact"))
	})
	other := remote(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("other artifact"))
	})
	defer unblock()
	c := testConfig(t, up)
	c.OriginConcurrent = 1
	c.QueueTimeout = duration(8 * time.Second)
	c.FetchTimeout = duration(10 * time.Second)
	testOrigin(c, other, "/repository/other/", hostConfig{CAFile: c.hosts[hostOf(up)].CAFile})
	p, _, _ := launch(t, c)
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	checkActive := func(want int) {
		t.Helper()
		text := get("/metrics").Body.String()
		if !strings.Contains(text, fmt.Sprintf("maven_proxy_active_fills %d\n", want)) {
			t.Errorf("expected %d active fills, got metrics:\n%s", want, text)
		}
	}
	const pending = 32
	done := make(chan int, pending)
	for i := range pending {
		go func() { done <- get(fmt.Sprintf("%sslow-%d.jar", route, i)).Code }()
	}
	await(t, started)
	for until := time.Now().Add(2 * time.Second); p.fillCount() < pending && time.Now().Before(until); {
		time.Sleep(time.Millisecond)
	}
	checkActive(pending)
	if n := calls.Load(); n != 1 {
		t.Fatalf("busy upstream got %d requests; want 1", n)
	}
	if w := get("/repository/other/object.jar"); w.Code != http.StatusOK || w.Body.String() != "other artifact" {
		t.Fatalf("free upstream: status=%d, body=%q", w.Code, w.Body.String())
	}

	unblock()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for range pending {
		select {
		case status := <-done:
			if status != http.StatusOK {
				t.Errorf("queued GET: status=%d; want 200", status)
			}
		case <-timer.C:
			t.Fatal("queued fills did not finish")
		}
	}
	p.workers.Wait()
	checkActive(0)
}
