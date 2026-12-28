package main

import (
	"bytes"
	"context"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const object = "org/example/widget/1/widget-1.jar"
const route = "/repository/public/"

func remote(t *testing.T, fn http.HandlerFunc) string {
	t.Helper()
	s := httptest.NewTLSServer(fn)
	t.Cleanup(s.Close)
	return s.URL
}

func hostOf(raw string) string { return strings.TrimPrefix(raw, "https://") }

func testConfig(t *testing.T, primary string, options ...hostConfig) config {
	t.Helper()
	c := defaultConfig()
	c.CacheDir = t.TempDir()
	c.FetchTimeout = duration(4 * time.Second)
	c.QueueTimeout = duration(150 * time.Millisecond)
	c.hosts = make(map[string]*hostConfig)
	h := hostConfig{}
	if len(options) != 0 {
		h = options[0]
	}
	if h.CAFile == "" {
		s := httptest.NewTLSServer(nil)
		s.Close()
		h.CAFile = testHostCA(t, s)
	}
	if h.Mounts == nil {
		h.Mounts = map[string]string{route: "/"}
	}
	c.hosts[hostOf(primary)] = &h
	return c
}

func testOrigin(c config, raw, mount string, options hostConfig) {
	options.Mounts = map[string]string{mount: "/"}
	c.hosts[hostOf(raw)] = &options
}

func launch(t *testing.T, c config) (*proxy, string, *http.Client) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	p, err := newProxy(ctx, c, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := p.openStorage(); err != nil {
		cancel()
		t.Fatal(err)
	}
	s := httptest.NewServer(p)
	t.Cleanup(func() { cancel(); s.Close(); p.closeIdleConnections() })
	client := s.Client()
	client.Timeout = 3 * time.Second
	return p, s.URL, client
}

func request(t *testing.T, c *http.Client, method, url string, h map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range h {
		req.Header.Set(k, v)
	}
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { res.Body.Close() })
	return res
}

func body(t *testing.T, res *http.Response, status int) string {
	t.Helper()
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != status {
		t.Fatalf("got status=%d body=%q err=%v; want status=%d", res.StatusCode, b, err, status)
	}
	return string(b)
}

func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out")
	}
}

func TestCacheEvictsLeastRecentlyServedObject(t *testing.T) {
	var calls atomic.Int64
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, "x")
	})
	c := testConfig(t, up, hostConfig{ImmutableReleases: true})
	c.MaxObjectBytes = 1
	c.MaxCacheBytes = 2 * (headerSize + c.MaxObjectBytes)
	p, base, client := launch(t, c)
	const second = "org/example/other/1/other-1.jar"
	const third = "org/example/other/2/other-2.jar"
	get := func(path, wantCache string) {
		t.Helper()
		res := request(t, client, http.MethodGet, base+route+path, nil)
		if got := body(t, res, http.StatusOK); got != "x" || res.Header.Get("X-Cache") != wantCache {
			t.Fatalf("GET %s: body=%q cache=%q; want x and %s", path, got, res.Header.Get("X-Cache"), wantCache)
		}
	}
	get(object, "MISS")
	get(second, "MISS")
	get(object, "HIT")
	host, path, ok := p.clientMounts.lookup(route + second)
	if !ok {
		t.Fatal("repository route missing")
	}
	entry, err := p.cache.open((originObject{host: host, path: path}).cacheKey())
	if err != nil {
		t.Fatal(err)
	}
	entry.file.Close()
	body(t, request(t, client, http.MethodGet, base+route+second, map[string]string{"Range": "bytes=10-"}), http.StatusRequestedRangeNotSatisfiable)
	get(third, "MISS")
	get(object, "HIT")
	get(second, "MISS")
	if n := calls.Load(); n != 4 {
		t.Fatalf("upstream requests=%d; want 4", n)
	}
}

func TestStreamingCoalescesAndPersists(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int64
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repo/"+object {
			t.Errorf("bad path: %s", r.URL.Path)
		}
		calls.Add(1)
		w.Header().Set("Content-Length", "8")
		w.Header().Set("ETag", `"demo"`)
		fmt.Fprint(w, "abcd")
		w.(http.Flusher).Flush()
		select {
		case <-release:
			fmt.Fprint(w, "efgh")
		case <-r.Context().Done():
		}
	})
	c := testConfig(t, up, hostConfig{Mounts: map[string]string{route: "/repo/"}})
	p, base, client := launch(t, c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", base+route+object, nil)
	if err != nil {
		t.Fatal(err)
	}
	first, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Body.Close()
	head := make([]byte, 4)
	if _, err := io.ReadFull(first.Body, head); err != nil || string(head) != "abcd" {
		t.Fatalf("stream first fragment: %q %v", head, err)
	}
	second := request(t, client, "GET", base+route+object, nil)
	if _, err := io.ReadFull(second.Body, head); err != nil || string(head) != "abcd" {
		t.Fatalf("coalesced first fragment: %q %v", head, err)
	}
	cancel()
	close(release)
	if got := body(t, second, 200); got != "efgh" || p.metrics.joined.Load() != 1 {
		t.Fatalf("coalesced remainder %q", got)
	}
	// Read the committed bytes using a fresh process-equivalent cache instance.
	_, again, client2 := launch(t, c)
	rangeRes := request(t, client2, "GET", again+route+object, map[string]string{"Range": "bytes=2-4"})
	if got := body(t, rangeRes, 206); got != "cde" || rangeRes.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("cache range=%q headers=%v", got, rangeRes.Header)
	}
	if got := body(t, request(t, client2, "GET", again+route+object, map[string]string{"If-None-Match": `"demo"`}), 304); got != "" {
		t.Fatalf("unexpected 304 body %q", got)
	}
	headRes := request(t, client2, "HEAD", again+route+object, nil)
	if got := body(t, headRes, 200); got != "" || headRes.ContentLength != 8 || calls.Load() != 1 {
		t.Fatalf("HEAD length=%d requests=%d", headRes.ContentLength, calls.Load())
	}
}

func TestRateLimitDoesNotRotateEgressOrAliases(t *testing.T) {
	var a, b atomic.Int64
	limited := remote(t, func(w http.ResponseWriter, r *http.Request) {
		a.Add(1)
		w.Header().Set("Retry-After", "8")
		w.WriteHeader(429)
	})
	unexpected := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.Add(1)
		w.WriteHeader(404)
	}))
	defer unexpected.Close()
	c := testConfig(t, limited, hostConfig{Proxies: []string{"direct", unexpected.URL}})
	c.hosts["alias.invalid"] = &hostConfig{SameAs: hostOf(limited)}
	_, base, client := launch(t, c)
	for i, attempt := range []struct{ method, path string }{
		{http.MethodGet, route + object},
		{http.MethodHead, route + "other.jar"},
		{http.MethodGet, "/alias.invalid/" + object},
	} {
		res := request(t, client, attempt.method, base+attempt.path, nil)
		seconds, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		body(t, res, 429)
		if seconds < 29 || seconds > 30 {
			t.Fatalf("bad Retry-After %d", seconds)
		}
		breaker := res.Header.Get("X-Mvnproxy-Circuit-Breaker")
		rejected := res.Header.Get("X-Mvnproxy-Cooldown-Rejections")
		if i == 0 {
			if breaker != "" || rejected != "" {
				t.Fatalf("upstream 429 has breaker headers: %v", res.Header)
			}
		} else if breaker != "open" || rejected != strconv.Itoa(i) {
			t.Fatalf("blocked attempt %d: expected open breaker and local count, got %v", i, res.Header)
		}
	}
	if a.Load() != 1 || b.Load() != 0 {
		t.Fatalf("cooldown bypass: first=%d second=%d", a.Load(), b.Load())
	}
}

func TestRateLimitUsesDefaultCooldownAsFloor(t *testing.T) {
	for _, tc := range []struct {
		name       string
		retryAfter string
		override   time.Duration
		want       time.Duration
	}{
		{"missing", "", 0, 30 * time.Second},
		{"invalid", "invalid", 12 * time.Second, 12 * time.Second},
		{"below floor", "10", 0, 30 * time.Second},
		{"below configured floor", "5", 12 * time.Second, 12 * time.Second},
		{"longer", "45", 0, 45 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int64
			up := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				if tc.retryAfter != "" {
					w.Header().Set("Retry-After", tc.retryAfter)
				}
				w.WriteHeader(http.StatusTooManyRequests)
			})
			c := testConfig(t, up)
			if tc.override != 0 {
				c.DefaultCooldown = duration(tc.override)
			}
			p, base, client := launch(t, c)
			before := time.Now()
			body(t, request(t, client, "HEAD", base+route+object, nil), 429)
			until := p.destinations[origin(httpsHost(hostOf(up)))].deadline()
			if until.Before(before.Add(tc.want)) || until.After(time.Now().Add(tc.want)) {
				t.Fatalf("cooldown deadline %v after request start; want about %v", until.Sub(before), tc.want)
			}
			body(t, request(t, client, "GET", base+route+"other.jar", nil), 429)
			if calls.Load() != 1 {
				t.Fatalf("upstream called %d times during cooldown, want 1", calls.Load())
			}
		})
	}
}

func TestCooldownBackoffDoesNotCountCacheHits(t *testing.T) {
	var calls atomic.Int64
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/"+object {
			fmt.Fprint(w, "cached content")
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
	})
	p, base, client := launch(t, testConfig(t, up))
	body(t, request(t, client, "GET", base+route+object, nil), 200)
	p.awaitWorkers(context.Background())
	body(t, request(t, client, "HEAD", base+route+"uncached.jar", nil), 429)
	g := p.destinations[origin(httpsHost(hostOf(up)))]
	initial := g.deadline()
	for range 99 {
		body(t, request(t, client, "HEAD", base+route+"uncached.jar", nil), 429)
	}
	res := request(t, client, "GET", base+route+object, nil)
	if got := body(t, res, 200); got != "cached content" || res.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("expected a cache hit during cooldown: %q, %v", got, res.Header)
	}
	if !g.deadline().Equal(initial) {
		t.Fatal("cache hit extended the cooldown")
	}
	body(t, request(t, client, "HEAD", base+route+"uncached.jar", nil), 429)
	if got := g.deadline(); !got.Equal(initial.Add(30*time.Second)) || calls.Load() != 2 {
		t.Fatalf("expected a 30 second extension without upstream requests, got deadline %v, calls %d", got, calls.Load())
	}
}

func TestTransportFailureCanUseNextEgress(t *testing.T) {
	var tried atomic.Int64
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tried.Add(1)
		if r.Method != http.MethodConnect {
			t.Errorf("expected a CONNECT to the HTTPS origin, got %s", r.Method)
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	}))
	defer broken.Close()
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "from next egress")
	})
	c := testConfig(t, up, hostConfig{Proxies: []string{broken.URL, "direct"}})
	_, base, client := launch(t, c)
	if got := body(t, request(t, client, "GET", base+route+object, nil), 200); got != "from next egress" || tried.Load() != 1 {
		t.Fatalf("egress failover returned %q, tried %d", got, tried.Load())
	}
}

func TestNegativeCacheOnlyAfterAuthoritativeMiss(t *testing.T) {
	var misses, mirrors atomic.Int64
	primary := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if misses.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(404)
	})
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrors.Add(1)
		w.WriteHeader(503)
	})
	c := testConfig(t, primary, hostConfig{Mirrors: []string{hostOf(mirror)},
		KnownAbsent: []string{`^org/example/widget/1/widget-1\.module$`}})
	p, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+route+"org/example/widget/1/widget-1.module", nil), 404)
	if misses.Load() != 0 || mirrors.Load() != 0 {
		t.Fatal("configured invariant reached upstream")
	}
	for _, code := range []int{502, 404, 404} {
		body(t, request(t, client, "GET", base+route+object, nil), code)
	}
	if misses.Load() != 2 || mirrors.Load() != 2 {
		t.Fatalf("negative cache calls %d and %d", misses.Load(), mirrors.Load())
	}
	u := p.hostNames.forHost(hostOf(primary)).resolver
	key := u.objectKey(object)
	a := p.negative.lookup(key, time.Now(), true)
	a.Until = time.Now().Add(-time.Second)
	p.negative.store(key, a, false)
	body(t, request(t, client, "GET", base+route+object, nil), 404)
	if misses.Load() != 3 || mirrors.Load() != 2 {
		t.Fatal("expired negative cache entry did not refetch from the primary only")
	}
}

func TestRedirectUsesDestinationConcurrencyLimit(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	releaseDestination := closeOnce(release)
	defer releaseDestination()
	var calls atomic.Int64
	dest := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			fmt.Fprint(w, "redirected")
		case <-r.Context().Done():
		}
	})
	src := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/direct.jar" {
			fmt.Fprint(w, "direct")
			return
		}
		http.Redirect(w, r, dest+r.URL.Path+"?opaque=1", 302)
	})
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c := testConfig(t, src, hostConfig{
		RedirectOrigins: []string{dest}, Mirrors: []string{hostOf(mirror)},
	})
	c.OriginConcurrent = 1
	_, base, client := launch(t, c)
	first := make(chan *http.Response, 1)
	errs := make(chan error, 1)
	go func() {
		res, err := client.Get(base + route + object)
		first <- res
		errs <- err
	}()
	await(t, started)
	if got := body(t, request(t, client, "GET", base+route+"direct.jar", nil), 200); got != "direct" {
		t.Fatalf("the busy redirect destination blocked an independent upstream request: %q", got)
	}
	second := request(t, client, "GET", base+route+"other.jar", nil)
	body(t, second, 503)
	releaseDestination()
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if got := body(t, <-first, 200); got != "redirected" || calls.Load() != 1 {
		t.Fatalf("redirect result %q, destination called %d", got, calls.Load())
	}
	c.hosts[hostOf(src)].RedirectOrigins = nil
	_, base, client = launch(t, c)
	body(t, request(t, client, "GET", base+route+"uncached.jar", nil), 502)
	if calls.Load() != 1 {
		t.Fatal("a redirect reached an unlisted origin")
	}
}

func TestStaleRevalidationAndCooldown(t *testing.T) {
	var seen atomic.Int64
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch seen.Add(1) {
		case 1:
			w.Header().Set("ETag", `"stable"`)
			fmt.Fprint(w, "<metadata/>")
		case 2:
			if v := r.Header.Get("If-None-Match"); v != `"stable"` {
				t.Errorf("upstream validator=%q", v)
			}
			w.WriteHeader(304)
		default:
			w.WriteHeader(429)
		}
	})
	c := testConfig(t, up)
	zero := duration(0)
	c.hosts[hostOf(up)].EagerCache = &eagerCacheConfig{MetadataTTL: &zero}
	p, base, client := launch(t, c)
	if err := p.eagerChecks.change(eagerCheck{ArtifactID: "widget"}, true); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		r := request(t, client, "GET", base+route+"org/example/widget/maven-metadata.xml", nil)
		if content := body(t, r, 200); content != "<metadata/>" || (i >= 2) != (r.Header.Get("X-Cache") == "STALE") {
			t.Fatalf("iteration %d, body=%q headers=%v", i, content, r.Header)
		}
	}
	if seen.Load() != 3 {
		t.Fatalf("upstream requests=%d", seen.Load())
	}
}

func TestPartialDownloadIsNotCached(t *testing.T) {
	var calls atomic.Int64
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "6")
		if calls.Add(1) == 1 {
			fmt.Fprint(w, "abc")
			w.(http.Flusher).Flush()
			return
		}
		fmt.Fprint(w, "abcdef")
	})
	_, base, client := launch(t, testConfig(t, up))
	r := request(t, client, "GET", base+route+object, nil)
	if r.StatusCode == 200 {
		if _, err := io.ReadAll(r.Body); err == nil {
			t.Fatal("a truncated stream appeared complete")
		}
	} else {
		body(t, r, 502)
	}
	r.Body.Close()
	if got := body(t, request(t, client, "GET", base+route+object, nil), 200); got != "abcdef" || calls.Load() != 2 {
		t.Fatalf("partial file cached: %q calls=%d", got, calls.Load())
	}
}

func TestRetryAfterForms(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	for header, expected := range map[string]time.Duration{
		"5": time.Minute, "0": time.Minute, "": time.Minute, "-1": time.Minute, "n/a": time.Minute,
		"90": 90 * time.Second,
		now.Add(90 * time.Second).Format(http.TimeFormat):  90 * time.Second,
		now.Add(25 * time.Second).Format(http.TimeFormat):  time.Minute,
		now.Add(-25 * time.Second).Format(http.TimeFormat): time.Minute,
	} {
		if got := retryDeadline(header, now, 36*time.Millisecond, time.Minute).Sub(now); got != expected {
			t.Errorf("%q: got %v, want %v", header, got, expected)
		}
	}
	if want := 90 * time.Second; retryDeadline("", now, want, time.Minute).Sub(now) != want {
		t.Fatal("fallback shortened the measured upstream wait")
	}
}

func TestConfigurationAndPublicPaths(t *testing.T) {
	for _, key := range []string{"unknown", "admin_token_env", "client_token_env"} {
		if _, err := decodeConfig(strings.NewReader(`{"` + key + `":"TEST_UNUSED"}`)); err == nil ||
			!strings.Contains(err.Error(), `unknown field "`+key+`"`) {
			t.Fatalf("expected %q to be rejected, got %v", key, err)
		}
	}
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Method != http.MethodHead {
			t.Errorf("unexpected upstream request %s %v", r.Method, r.Header)
		}
		w.Header().Set("Content-Length", "100")
	})
	_, base, client := launch(t, testConfig(t, up))
	body(t, request(t, client, "PUT", base+route+object, nil), 405)
	for _, p := range []string{"../file", "%2e%2e/file", "path%2Ffile", "x?y=1"} {
		body(t, request(t, client, "GET", base+route+p, nil), 400)
	}
	res := request(t, client, "HEAD", base+route+object, nil)
	if res.StatusCode != 200 || res.ContentLength != 100 {
		t.Fatalf("upstream HEAD: status=%d, length=%d", res.StatusCode, res.ContentLength)
	}
	metrics := request(t, client, "GET", base+"/metrics", nil)
	if out := body(t, metrics, 200); !bytes.Contains([]byte(out), []byte("maven_proxy_upstream_requests_total 1")) {
		t.Fatalf("metrics: %s", out)
	}
}

func TestHTTP2MultiplexesOneTLSConnection(t *testing.T) {
	const requests = 16
	var connections atomic.Int64
	started, release := make(chan struct{}, requests+1), make(chan struct{})
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("upstream negotiated %s", r.Proto)
		}
		if strings.HasSuffix(r.URL.Path, "/warm.pom") {
			fmt.Fprint(w, "warm")
			return
		}
		started <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-release:
			fmt.Fprint(w, "multiplexed")
		}
	}))
	s.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	s.EnableHTTP2 = true
	s.StartTLS()
	t.Cleanup(s.Close)
	ca := filepath.Join(t.TempDir(), "upstream.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	c := testConfig(t, s.URL, hostConfig{CAFile: ca})
	c.OriginTCPConns = 1
	_, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+route+"warm.pom", nil), 200)
	type outcome struct {
		res *http.Response
		err error
	}
	results := make(chan outcome, requests)
	for i := range requests {
		go func() {
			res, err := client.Get(base + route + fmt.Sprintf("%d.jar", i))
			results <- outcome{res, err}
		}()
	}
	for range requests {
		await(t, started)
	}
	body(t, request(t, client, "GET", base+route+"overflow.jar", nil), 503)
	close(release)
	for range requests {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		if b := body(t, result.res, 200); b != "multiplexed" {
			t.Fatalf("unexpected body %q", b)
		}
	}
	if n := connections.Load(); n != 1 {
		t.Fatalf("expected one multiplexed upstream TCP connection, got %d", n)
	}
}

func TestMirrorFallbackAndCacheEviction(t *testing.T) {
	var primaryCalls atomic.Int64
	src := remote(t, func(w http.ResponseWriter, r *http.Request) {
		primaryCalls.Add(1)
		w.WriteHeader(503)
	})
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.URL.Path)
	})
	c := testConfig(t, mirror, hostConfig{Mirrors: []string{hostOf(src)}})
	c.MaxEntries = 1
	_, base, client := launch(t, c)
	for _, p := range []string{"one.jar", "two.jar", "two.jar", "one.jar"} {
		if got := body(t, request(t, client, "GET", base+route+p, nil), 200); got != "/"+p {
			t.Fatalf("mirror fallback returned %q", got)
		}
	}
	if primaryCalls.Load() != 3 {
		t.Fatalf("unexpected upstream requests: %d", primaryCalls.Load())
	}
}
