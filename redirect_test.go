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
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

const portalRoute = "/repository/gradle-plugins/"

func TestCrossOriginRedirectLogs(t *testing.T) {
	serve := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	allowed := remote(t, serve)
	var registeredCalls atomic.Int64
	registered := remote(t, func(w http.ResponseWriter, r *http.Request) {
		registeredCalls.Add(1)
		serve(w, r)
	})
	const denied = "https://denied.invalid"
	const privatePath = "/nonpublic-artifact.jar"
	const privateQuery = "?token=synthetic-query-value"
	src := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/direct.jar":
			http.Redirect(w, r, allowed+privatePath+privateQuery, http.StatusFound)
		case "/registered.jar":
			http.Redirect(w, r, registered+"/maven2"+privatePath, http.StatusFound)
		case "/outside-root.jar":
			http.Redirect(w, r, registered+privatePath, http.StatusFound)
		case "/denied.jar":
			http.Redirect(w, r, denied+privatePath+privateQuery, http.StatusFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	c := testConfig(t, src, hostConfig{RedirectOrigins: []string{allowed, registered}})
	testOrigin(c, registered, "/repository/registered/", hostConfig{
		CAFile: c.hosts[hostOf(src)].CAFile, MavenPaths: []string{"/maven2/"},
	})
	var logs bytes.Buffer
	p, err := newProxy(context.Background(), c, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.closeIdleConnections)
	if err := p.openStorage(); err != nil {
		t.Fatal(err)
	}
	type entry struct {
		Message  string `json:"msg"`
		Level    string `json:"level"`
		Upstream string `json:"upstream"`
		Source   string `json:"from_origin"`
		Target   string `json:"origin"`
		Route    string `json:"route"`
		Status   int    `json:"status"`
		Hops     int    `json:"hops"`
	}
	for _, tc := range []struct {
		path, target, message, level, route string
		status                              int
	}{
		{"direct.jar", allowed, "upstream redirect accepted", "INFO", "origin", http.StatusOK},
		{"registered.jar", registered, "upstream redirect accepted", "INFO", "origin", http.StatusOK},
		{"outside-root.jar", registered, "redirect URL refused by origin resolver", "WARN", "", http.StatusBadGateway},
		{"denied.jar", denied + ":443", "redirect origin is not allowed", "WARN", "", http.StatusBadGateway},
	} {
		logs.Reset()
		resp := httptest.NewRecorder()
		p.ServeHTTP(resp, httptest.NewRequest(http.MethodHead, route+tc.path, nil))
		if resp.Code != tc.status {
			t.Fatalf("%s: got status %d, want %d", tc.path, resp.Code, tc.status)
		}
		if strings.Contains(logs.String(), privatePath) || strings.Contains(logs.String(), "synthetic-query-value") {
			t.Fatalf("redirect path or query leaked in logs: %s", logs.String())
		}
		var logged entry
		if err := json.Unmarshal(logs.Bytes(), &logged); err != nil {
			t.Fatalf("%s: expected one JSON log entry: %v (logs=%q)", tc.path, err, logs.String())
		}
		want := entry{Message: tc.message, Level: tc.level, Upstream: "host:" + hostOf(src), Source: src, Target: tc.target, Route: tc.route, Status: http.StatusFound, Hops: 1}
		if logged != want {
			t.Errorf("%s: got %+v, want %+v", tc.path, logged, want)
		}
	}
	if registeredCalls.Load() != 1 {
		t.Fatalf("registered origin was called %d times; only the allowed redirect should reach it", registeredCalls.Load())
	}
}

func routeConfig(t *testing.T, portal, canonical, preferred string) config {
	t.Helper()
	c := testConfig(t, canonical, hostConfig{
		Mirrors: []string{hostOf(preferred)}, Mounts: map[string]string{route: "/maven2/"},
		MavenPaths: []string{"/maven2/"},
	})
	testOrigin(c, portal, portalRoute, hostConfig{CAFile: c.hosts[hostOf(canonical)].CAFile})
	return c
}

func TestRoutedRedirectUsesCanonicalCacheAndMirror(t *testing.T) {
	var raw, mirrors, portals atomic.Int64
	canonical := remote(t, func(w http.ResponseWriter, r *http.Request) {
		raw.Add(1)
		w.WriteHeader(500)
	})
	preferred := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrors.Add(1)
		if r.URL.Path != "/maven2/"+object {
			t.Errorf("mirror received path %q", r.URL.Path)
		}
		fmt.Fprint(w, "from mirror")
	})
	portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
		portals.Add(1)
		http.Redirect(w, r, canonical+"/maven2/"+object, 302)
	})
	c := routeConfig(t, portal, canonical, preferred)
	p, base, client := launch(t, c)

	alias := "a/redirect/source/1/source-1.jar"
	if got := body(t, request(t, client, "GET", base+route+object, nil), 200); got != "from mirror" {
		t.Fatal(got)
	}
	res := request(t, client, "GET", base+portalRoute+alias, nil)
	if got := body(t, res, 200); got != "from mirror" || res.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("routed GET got %q, headers %v", got, res.Header)
	}
	res = request(t, client, "HEAD", base+portalRoute+alias, nil)
	if got := body(t, res, 200); got != "" || res.ContentLength != int64(len("from mirror")) || res.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("routed HEAD got %q length=%d headers=%v", got, res.ContentLength, res.Header)
	}
	if raw.Load() != 0 || mirrors.Load() != 1 || portals.Load() != 2 || p.metrics.routedRedirects.Load() != 2 {
		t.Fatalf("raw=%d mirror=%d portal=%d routed=%d", raw.Load(), mirrors.Load(), portals.Load(), p.metrics.routedRedirects.Load())
	}
	key := p.hostNames.forHost(hostOf(portal)).resolver.objectKey(alias)
	if entry := p.open(key); entry.file != nil {
		entry.file.Close()
		t.Fatal("routed content was stored under the alias")
	}
}

func TestRoutedRedirectCoalescesCanonicalFill(t *testing.T) {
	for _, portalFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("portal-first=%t", portalFirst), func(t *testing.T) {
			var calls atomic.Int64
			canonical := remote(t, func(w http.ResponseWriter, r *http.Request) {
				t.Error("redirect bypassed configured mirror")
				w.WriteHeader(500)
			})
			release := make(chan struct{})
			defer closeOnce(release)()
			preferred := remote(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Length", "8")
				fmt.Fprint(w, "abcd")
				w.(http.Flusher).Flush()
				select {
				case <-release:
					fmt.Fprint(w, "efgh")
				case <-r.Context().Done():
				}
			})
			portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, canonical+"/maven2/"+object, 302)
			})
			c := routeConfig(t, portal, canonical, preferred)
			first, second := route, portalRoute
			if portalFirst {
				first, second = portalRoute, route
			}
			p, base, client := launch(t, c)
			a := request(t, client, "GET", base+first+object, nil)
			start := make([]byte, 4)
			if _, err := io.ReadFull(a.Body, start); err != nil || string(start) != "abcd" {
				t.Fatalf("first reader got %q (%v)", start, err)
			}
			b := request(t, client, "GET", base+second+object, nil)
			if _, err := io.ReadFull(b.Body, start); err != nil || string(start) != "abcd" {
				t.Fatalf("second reader got %q (%v)", start, err)
			}
			close(release)
			for _, req := range []*http.Response{a, b} {
				if tail := body(t, req, 200); tail != "efgh" {
					t.Fatalf("stream remainder %q", tail)
				}
			}
			if calls.Load() != 1 || p.metrics.joined.Load() != 1 {
				t.Fatalf("mirror calls=%d coalesced=%d", calls.Load(), p.metrics.joined.Load())
			}
			direct := request(t, client, "GET", base+route+object, nil)
			if got := body(t, direct, 200); got != "abcdefgh" || direct.Header.Get("X-Cache") != "HIT" {
				t.Fatalf("canonical hit: body %q, headers %v", got, direct.Header)
			}
		})
	}
}

func closeOnce(c chan struct{}) func() {
	return func() {
		select {
		case <-c:
		default:
			close(c)
		}
	}
}

func TestRoutedRedirectUsesCanonicalFailurePolicy(t *testing.T) {
	for _, status := range []int{404, 429} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var calls atomic.Int64
			canonical := remote(t, func(w http.ResponseWriter, r *http.Request) {
				if status != 429 || calls.Load() != 1 {
					t.Error("redirect bypassed configured mirror")
				}
				w.Header().Set("Retry-After", "60")
				w.WriteHeader(429)
			})
			preferred := remote(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if status == 429 {
					w.Header().Set("Retry-After", "60")
				}
				w.WriteHeader(status)
			})
			portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, canonical+"/maven2/"+object, 302)
			})
			c := routeConfig(t, portal, canonical, preferred)
			_, base, client := launch(t, c)
			for _, prefix := range []string{portalRoute, route, portalRoute} {
				res := request(t, client, "GET", base+prefix+object, nil)
				body(t, res, status)
				if status == 429 && res.Header.Get("Retry-After") == "" {
					t.Fatal("routed cooldown did not carry Retry-After")
				}
			}
			if calls.Load() != 1 {
				t.Fatalf("mirror called %d times", calls.Load())
			}
		})
	}
}

func TestRedirectOnlyOriginOwnsCacheAndMetrics(t *testing.T) {
	var hits, misses atomic.Int64
	dest := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/" + object:
			hits.Add(1)
			fmt.Fprint(w, "from delivery host")
		case "/missing.jar":
			misses.Add(1)
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Errorf("unexpected request to delivery host: %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	redirect := func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, dest+r.URL.Path, http.StatusFound)
	}
	portal, other, denied := remote(t, redirect), remote(t, redirect), remote(t, redirect)
	c := testConfig(t, portal, hostConfig{RedirectOrigins: []string{dest}})
	ca := c.hosts[hostOf(portal)].CAFile
	testOrigin(c, other, "/other/", hostConfig{CAFile: ca, RedirectOrigins: []string{dest}})
	testOrigin(c, denied, "/denied/", hostConfig{CAFile: ca})
	p, base, client := launch(t, c)
	destRoute := "/" + hostOf(dest) + "/"

	body(t, request(t, client, "GET", base+destRoute+object, nil), 404)
	body(t, request(t, client, "GET", base+route+object, nil), 200)
	res := request(t, client, "GET", base+"/other/"+object, nil)
	if got := body(t, res, 200); got != "from delivery host" || res.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("delivery cache was not shared: body %q, headers %v", got, res.Header)
	}
	for _, prefix := range []string{route, "/other/"} {
		body(t, request(t, client, "GET", base+prefix+"missing.jar", nil), 404)
	}
	body(t, request(t, client, "GET", base+"/denied/"+object, nil), 502)
	body(t, request(t, client, "GET", base+destRoute+object, nil), 404)
	if hits.Load() != 1 || misses.Load() != 1 {
		t.Fatalf("delivery requests: hits=%d misses=%d", hits.Load(), misses.Load())
	}
	metrics := body(t, request(t, client, "GET", base+"/metrics", nil), 200)
	for _, code := range []int{200, 404} {
		want := fmt.Sprintf("maven_proxy_upstream_responses_total{code=%q,upstream=%q,origin=%q} 1",
			strconv.Itoa(code), "host:"+hostOf(dest), dest)
		if !strings.Contains(metrics, want+"\n") {
			t.Errorf("missing %s in metrics:\n%s", want, metrics)
		}
	}

	p.awaitWorkers(context.Background())
	c.hosts[hostOf(dest)] = &hostConfig{CAFile: ca}
	_, base, client = launch(t, c)
	res = request(t, client, "GET", base+destRoute+object, nil)
	if got := body(t, res, 200); got != "from delivery host" || res.Header.Get("X-Cache") != "HIT" || hits.Load() != 1 {
		t.Fatalf("public route did not reuse the delivery cache: body %q, headers %v, calls %d", got, res.Header, hits.Load())
	}
}

func TestAllowedRedirectKeepsQueryAcrossOriginRegistration(t *testing.T) {
	var calls atomic.Int64
	destinationPath := "/maven2/" + object
	canonical := remote(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.RawQuery {
		case "variant=first":
			fmt.Fprint(w, "first variant")
		case "variant=missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Errorf("unexpected authority request: %q", r.URL.RequestURI())
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	preferred := remote(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "mirror without query")
	})
	portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
		variant := strings.TrimPrefix(r.URL.Path, "/")
		http.Redirect(w, r, canonical+destinationPath+"?variant="+variant, http.StatusFound)
	})
	c := testConfig(t, portal, hostConfig{RedirectOrigins: []string{canonical}})
	p, base, client := launch(t, c)
	for range 2 {
		if got := body(t, request(t, client, "GET", base+route+"first", nil), 200); got != "first variant" {
			t.Fatal(got)
		}
		body(t, request(t, client, "GET", base+route+"missing", nil), 404)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected separately cached query results, got %d requests", calls.Load())
	}

	p.awaitWorkers(context.Background())
	authorityMount := "/" + hostOf(canonical) + "/"
	c.hosts[hostOf(canonical)] = &hostConfig{
		CAFile: c.hosts[hostOf(portal)].CAFile, MavenPaths: []string{"/maven2/"},
		Mirrors: []string{hostOf(preferred)},
	}
	_, base, client = launch(t, c)
	if got := body(t, request(t, client, "GET", base+authorityMount+"maven2/"+object, nil), 200); got != "mirror without query" {
		t.Fatal(got)
	}
	res := request(t, client, "GET", base+route+"first", nil)
	if got := body(t, res, 200); got != "first variant" || res.Header.Get("X-Cache") != "HIT" || calls.Load() != 2 {
		t.Fatalf("query cache was not retained after registration: body %q, headers %v, calls %d", got, res.Header, calls.Load())
	}
	body(t, request(t, client, "GET", base+route+"missing", nil), 404)
	if calls.Load() != 3 {
		t.Fatalf("the uncached query bypassed the delivery host: got %d total calls", calls.Load())
	}
}

func TestRedirectQueryRequiresExplicitPermission(t *testing.T) {
	reject := func(w http.ResponseWriter, r *http.Request) {
		t.Error("unapproved query reached an upstream")
		w.WriteHeader(http.StatusInternalServerError)
	}
	canonical, preferred := remote(t, reject), remote(t, reject)
	portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, canonical+"/maven2/"+object+"?variant=first", http.StatusFound)
	})
	c := routeConfig(t, portal, canonical, preferred)
	_, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+portalRoute+object, nil), 502)
}

func TestOriginURLResolution(t *testing.T) {
	c := defaultConfig()
	c.hosts = map[string]*hostConfig{
		"canonical.invalid": {MavenPaths: []string{"/maven2/"}, Mirrors: []string{"preferred.invalid"}},
		"alias.invalid":     {SameAs: "canonical.invalid"},
		"other.invalid:444": {MavenPaths: []string{"/maven2/"}},
	}
	_, urls := testHostRoutes(t, c)
	for _, tc := range []struct {
		url, name, path string
		matched         bool
	}{
		{"https://canonical.invalid/maven2/item.jar", "canonical.invalid", "maven2/item.jar", true},
		{"https://canonical.invalid:443/other/a.jar", "", "", true},
		{"https://alias.invalid/maven2/item.jar", "alias.invalid", "maven2/item.jar", true},
		{"https://preferred.invalid/m2/item.jar", "", "", false},
		{"https://canonical.invalid:444/maven2/a.jar", "", "", false},
		{"https://other.invalid:444/maven2/item.jar", "other.invalid:444", "maven2/item.jar", true},
		{"https://canonical.invalid/maven2/a%2Fb.jar", "", "", true},
	} {
		loc, err := url.Parse(tc.url)
		if err != nil {
			t.Fatal(err)
		}
		dest, matched := urls.redirect(loc, nil)
		if dest == nil {
			dest = &redirectedObject{}
		}
		if matched != tc.matched || dest.host.name != tc.name || dest.path != tc.path {
			t.Errorf("%s: routed to %+v (matched=%v)", tc.url, dest, matched)
		}
	}
	if urls.forHost("alias.invalid").resolver != urls.forHost("canonical.invalid").resolver {
		t.Fatal("the registered names do not share an origin instance")
	}
}

func TestRedirectLoopAcrossRepositories(t *testing.T) {
	var urlA, urlB string
	var a, b atomic.Int64
	ready := make(chan struct{})
	urlA = remote(t, func(w http.ResponseWriter, r *http.Request) {
		<-ready
		a.Add(1)
		http.Redirect(w, r, urlB+r.URL.Path, 302)
	})
	urlB = remote(t, func(w http.ResponseWriter, r *http.Request) {
		<-ready
		b.Add(1)
		http.Redirect(w, r, urlA+r.URL.Path, 302)
	})
	close(ready)
	c := testConfig(t, urlA)
	testOrigin(c, urlB, "/repository/second/", hostConfig{CAFile: c.hosts[hostOf(urlA)].CAFile})
	_, base, client := launch(t, c)
	for _, method := range []string{"GET", "HEAD"} {
		body(t, request(t, client, method, base+route+object, nil), 502)
	}
	if a.Load() != 2 || b.Load() != 2 {
		t.Fatalf("redirect loop made unexpected requests: a=%d b=%d", a.Load(), b.Load())
	}
}

func TestRedirectLoopBetweenConcurrentFills(t *testing.T) {
	var urlA, urlB string
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	defer closeOnce(release)()
	redirect := func(w http.ResponseWriter, r *http.Request, next string) {
		started <- struct{}{}
		select {
		case <-release:
			http.Redirect(w, r, next+r.URL.Path, 302)
		case <-r.Context().Done():
		}
	}
	ready := make(chan struct{})
	urlA = remote(t, func(w http.ResponseWriter, r *http.Request) { <-ready; redirect(w, r, urlB) })
	urlB = remote(t, func(w http.ResponseWriter, r *http.Request) { <-ready; redirect(w, r, urlA) })
	close(ready)
	c := testConfig(t, urlA)
	testOrigin(c, urlB, "/repository/second/", hostConfig{CAFile: c.hosts[hostOf(urlA)].CAFile})
	_, base, client := launch(t, c)
	results := make(chan error, 2)
	for _, prefix := range []string{route, "/repository/second/"} {
		go func() {
			r, err := client.Get(base + prefix + object)
			if err == nil {
				r.Body.Close()
				if r.StatusCode != 502 {
					err = fmt.Errorf("loop returned %d, want 502", r.StatusCode)
				}
			}
			results <- err
		}()
	}
	await(t, started)
	await(t, started)
	close(release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

func TestRepositoryRedirectsShareHopBudget(t *testing.T) {
	var contact atomic.Int64
	last := remote(t, func(w http.ResponseWriter, r *http.Request) {
		contact.Add(1)
		fmt.Fprint(w, "last")
	})
	middle := remote(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, last+r.URL.Path, 302)
	})
	first := remote(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, middle+r.URL.Path, 302)
	})
	c := testConfig(t, first)
	ca := c.hosts[hostOf(first)].CAFile
	testOrigin(c, middle, "/repository/middle/", hostConfig{CAFile: ca})
	testOrigin(c, last, "/repository/last/", hostConfig{CAFile: ca})
	c.MaxRedirects = 1
	_, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+route+object, nil), 502)
	body(t, request(t, client, "HEAD", base+route+object, nil), 502)
	if contact.Load() != 0 {
		t.Fatal("repository redirects bypassed the hop limit")
	}
	c.MaxRedirects = 2
	_, base, client = launch(t, c)
	if got := body(t, request(t, client, "GET", base+route+object, nil), 200); got != "last" {
		t.Fatal(got)
	}
}

func TestRedirectPreservesTheRequestedOriginName(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mirrorStatus int
		wantStatus   int
		wantOrigin   bool
		useOtherName bool
	}{
		{"mirror hit", 200, 200, false, true},
		{"mirror miss", 404, 404, false, true},
		{"mirror unavailable", 503, 200, true, true},
		{"mirror redirects to requested host", 302, 200, true, true},
		{"mirror redirects to another name", 302, 200, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mirrorCalls, firstCalls, otherCalls atomic.Int64
			authority := func(calls *atomic.Int64) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					if mirrorCalls.Load() != 1 || r.URL.Path != "/maven2/"+object {
						t.Errorf("origin contacted out of order or with wrong path: %s", r.URL.Path)
					}
					fmt.Fprint(w, "from origin")
				}
			}
			first := remote(t, authority(&firstCalls))
			other := remote(t, authority(&otherCalls))
			mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/maven2/"+object {
					t.Errorf("unexpected mirror request: %s %s", r.Method, r.URL.Path)
				}
				mirrorCalls.Add(1)
				if tc.mirrorStatus == 302 {
					http.Redirect(w, r, other+"/maven2/"+object, 302)
					return
				}
				w.WriteHeader(tc.mirrorStatus)
			})
			portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
				dest := other
				if strings.HasSuffix(r.URL.Path, "/first.jar") {
					dest = first
				}
				http.Redirect(w, r, dest+"/maven2/"+object, 302)
			})
			c := routeConfig(t, portal, first, mirror)
			c.hosts[hostOf(other)] = &hostConfig{SameAs: hostOf(first)}
			_, base, client := launch(t, c)
			start, next := portalRoute+"first.jar", portalRoute+"other.jar"
			wantFirst, wantOther := int64(0), int64(0)
			if tc.useOtherName {
				start, next = next, start
			}
			if tc.wantOrigin {
				if tc.useOtherName || tc.mirrorStatus == 302 {
					wantOther = 1
				} else {
					wantFirst = 1
				}
			}
			for _, loc := range []string{start, next, route + object} {
				body(t, request(t, client, "GET", base+loc, nil), tc.wantStatus)
			}
			if mirrorCalls.Load() != 1 || firstCalls.Load() != wantFirst || otherCalls.Load() != wantOther {
				t.Fatalf("mirror requests=%d first name=%d other name=%d", mirrorCalls.Load(), firstCalls.Load(), otherCalls.Load())
			}
		})
	}
}

func TestSourceCooldownAllowsOnlyIndependentFallback(t *testing.T) {
	var mirrorCalls, canonicalCalls atomic.Int64
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls.Add(1)
		if !strings.HasPrefix(r.URL.Path, "/maven2/") {
			t.Errorf("retried the rate-limited origin at %s", r.URL.Path)
		}
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(429)
	})
	alias := remote(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("tried a Central alias during cooldown")
		w.WriteHeader(500)
	})
	canonical := remote(t, func(w http.ResponseWriter, r *http.Request) {
		canonicalCalls.Add(1)
		switch {
		case strings.HasSuffix(r.URL.Path, "/missing.jar"):
			w.WriteHeader(404)
		case strings.HasSuffix(r.URL.Path, "/limited.jar"):
			w.Header().Set("Retry-After", "20")
			w.WriteHeader(429)
		default:
			fmt.Fprint(w, "canonical")
		}
	})
	c := testConfig(t, canonical, hostConfig{
		Mirrors: []string{hostOf(mirror)}, Mounts: map[string]string{route: "/maven2/"},
	})
	c.hosts[hostOf(alias)] = &hostConfig{SameAs: hostOf(canonical)}
	_, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+route+object, nil), 200)
	for range 2 {
		body(t, request(t, client, "GET", base+route+"missing.jar", nil), 404)
	}
	for range 2 {
		res := request(t, client, "GET", base+route+"limited.jar", nil)
		body(t, res, 429)
		seconds, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		if seconds < 28 || seconds > 30 {
			t.Fatalf("Retry-After = %q; want earliest source resumption", res.Header.Get("Retry-After"))
		}
	}
	if mirrorCalls.Load() != 1 || canonicalCalls.Load() != 3 {
		t.Fatalf("mirror requests=%d canonical requests=%d", mirrorCalls.Load(), canonicalCalls.Load())
	}
}

func TestCooldownBackoffOnRoutedRedirectDestination(t *testing.T) {
	var originCalls, redirectCalls atomic.Int64
	dest := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		originCalls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	})
	src := remote(t, func(w http.ResponseWriter, r *http.Request) {
		redirectCalls.Add(1)
		http.Redirect(w, r, dest+r.URL.Path, http.StatusFound)
	})
	p, _, _ := launch(t, testConfig(t, src, hostConfig{RedirectOrigins: []string{dest}}))
	head := func() *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest(http.MethodHead, route+object, nil))
		if w.Code != http.StatusTooManyRequests {
			t.Fatalf("got HTTP %d, want 429", w.Code)
		}
		return w
	}
	head()
	g := p.destinations[origin(httpsHost(hostOf(dest)))]
	initial := g.deadline()
	for range 99 {
		head()
	}
	if got := g.deadline(); !got.Equal(initial) {
		t.Fatalf("deadline changed before the 100th rejection: %v", got)
	}
	res := head()
	if seconds, _ := strconv.Atoi(res.Header().Get("Retry-After")); seconds < 59 || seconds > 60 {
		t.Fatalf("Retry-After = %q, want about 60 seconds", res.Header().Get("Retry-After"))
	}
	if originCalls.Load() != 1 || redirectCalls.Load() != 101 {
		t.Fatalf("unexpected routed requests: destination %d, source %d", originCalls.Load(), redirectCalls.Load())
	}
	if srcGate := p.destinations[origin(httpsHost(hostOf(src)))]; !srcGate.deadline().IsZero() {
		t.Fatalf("extended the redirect source instead of its destination: %v", srcGate.deadline())
	}
}
