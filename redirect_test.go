package main

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const portalRoute = "/repository/gradle-plugins/"

func routeConfig(t *testing.T, portal, canonical, preferred string, fallback bool) config {
	t.Helper()
	sources := []upstreamConfig{{URL: preferred + "/mirror"}}
	if fallback {
		sources = []upstreamConfig{{
			SourceURLs: []sourceURL{{URL: preferred + "/mirror"}, {URL: canonical + "/maven2"}},
		}}
	}
	c := testConfig(t, sources...)
	c.Upstreams["portal"] = upstreamConfig{URL: portal}
	if !fallback {
		r := c.Repositories["public"]
		r.LegacySourceURLs = []string{canonical + "/maven2"}
		c.Repositories["public"] = r
	}
	c.Repositories["gradle-plugins"] = repoConfig{Upstreams: []string{"portal"}}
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
		if r.URL.Path != "/mirror/"+object {
			t.Errorf("mirror received path %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "" {
			t.Error("portal credentials reached the mirror")
		}
		fmt.Fprint(w, "from mirror")
	})
	t.Setenv("TEST_PORTAL_TOKEN", "synthetic")
	portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
		portals.Add(1)
		if r.Header.Get("Authorization") != "Bearer synthetic" {
			t.Error("missing portal credentials")
		}
		http.Redirect(w, r, canonical+"/maven2/"+object, 302)
	})
	c := routeConfig(t, portal, canonical, preferred, true)
	u := c.Upstreams["portal"]
	u.BearerTokenEnv = "TEST_PORTAL_TOKEN"
	c.Upstreams["portal"] = u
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
	key := p.repositories["gradle-plugins"].objectKey(alias)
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
			c := routeConfig(t, portal, canonical, preferred, false)
			first, second := route, portalRoute
			if portalFirst {
				first, second = portalRoute, route
				c.MaxFills = 1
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
				t.Error("redirect bypassed configured mirror")
				w.WriteHeader(500)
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
			c := routeConfig(t, portal, canonical, preferred, false)
			if status == 429 {
				c.Upstreams["source-0"] = upstreamConfig{
					URL: preferred + "/mirror", Mirrors: []string{canonical + "/maven2"},
				}
			}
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

func TestRedirectRouteRejectsQueryEvenWhenOriginIsAllowed(t *testing.T) {
	canonical := remote(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("invalid redirect was dialed")
		w.WriteHeader(500)
	})
	preferred := remote(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("invalid redirect was routed")
		w.WriteHeader(500)
	})
	portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, canonical+"/maven2/"+object+"?opaque=1", 302)
	})
	c := routeConfig(t, portal, canonical, preferred, false)
	u := c.Upstreams["portal"]
	u.RedirectOrigins = []string{canonical}
	c.Upstreams["portal"] = u
	_, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+portalRoute+object, nil), 502)
}

func TestRepositoryURLResolution(t *testing.T) {
	c := testConfig(t, upstreamConfig{
		URL: "https://canonical.invalid/maven2", Mirrors: []string{"https://preferred.invalid/m2"},
	})
	c.Repositories["other"] = repoConfig{
		Upstreams:        c.Repositories["public"].Upstreams,
		LegacySourceURLs: []string{"https://canonical.invalid/maven2/nested/"},
	}
	public := c.Repositories["public"]
	public.LegacySourceURLs = []string{"https://canonical.invalid/maven2"}
	c.Repositories["public"] = public
	urls, err := compileRepositoryURLs(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		url, repo, path string
		matched         bool
	}{
		{"https://canonical.invalid/maven2/item.jar", "public", "item.jar", true},
		{"https://canonical.invalid:443/maven2/nested/a.jar", "other", "a.jar", true},
		{"https://preferred.invalid/m2/item.jar", "", "", true}, // ambiguous
		{"https://canonical.invalid/maven2-elsewhere/item.jar", "", "", false},
		{"https://canonical.invalid:444/maven2/item.jar", "", "", false},
		{"https://canonical.invalid/maven2/a%2Fb.jar", "", "", true},
	} {
		loc, err := url.Parse(tc.url)
		if err != nil {
			t.Fatal(err)
		}
		dest, matched := urls.lookup(loc)
		if dest == nil {
			dest = &redirectedObject{}
		}
		if matched != tc.matched || dest.repository != tc.repo || dest.path != tc.path {
			t.Errorf("%s: routed to %+v (matched=%v)", tc.url, dest, matched)
		}
	}
	other := c.Repositories["other"]
	other.LegacySourceURLs = append(other.LegacySourceURLs, public.LegacySourceURLs...)
	c.Repositories["other"] = other
	if err := c.validate(); err == nil || !strings.Contains(err.Error(), "claimed") {
		t.Fatalf("conflicting URL ownership accepted: %v", err)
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
	c := testConfig(t, upstreamConfig{URL: urlA}, upstreamConfig{URL: urlB})
	c.Repositories["public"] = repoConfig{Upstreams: []string{"source-0"}}
	c.Repositories["second"] = repoConfig{Upstreams: []string{"source-1"}}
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
	c := testConfig(t, upstreamConfig{URL: urlA}, upstreamConfig{URL: urlB})
	c.Repositories["public"] = repoConfig{Upstreams: []string{"source-0"}}
	c.Repositories["second"] = repoConfig{Upstreams: []string{"source-1"}}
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
	c := testConfig(t, upstreamConfig{URL: first}, upstreamConfig{URL: middle}, upstreamConfig{URL: last})
	c.Repositories["public"] = repoConfig{Upstreams: []string{"source-0"}}
	c.Repositories["middle"] = repoConfig{Upstreams: []string{"source-1"}}
	c.Repositories["last"] = repoConfig{Upstreams: []string{"source-2"}}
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

func TestOrderedSourceURLsPreserveEquivalentCache(t *testing.T) {
	var primaryCalls atomic.Int64
	primary := remote(t, func(w http.ResponseWriter, r *http.Request) {
		primaryCalls.Add(1)
		fmt.Fprint(w, "legacy cached")
	})
	secondary := remote(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("missed cache and contacted fallback")
		w.WriteHeader(502)
	})
	c := testConfig(t, upstreamConfig{URL: primary, Mirrors: []string{secondary}})
	before, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+route+object, nil), 200)
	c.Upstreams["source-0"] = upstreamConfig{SourceURLs: []sourceURL{
		{URL: primary, Aliases: []string{"https://equivalent.invalid/m2"}},
		{URL: secondary},
	}}
	after, base, client := launch(t, c)
	oldUp := before.repositories["public"].upstreams[0]
	newUp := after.repositories["public"].upstreams[0]
	if oldUp.negativeKey(object) != newUp.negativeKey(object) {
		t.Fatal("changing only source URL syntax discarded negative cache identity")
	}
	res := request(t, client, "GET", base+route+object, nil)
	if got := body(t, res, 200); got != "legacy cached" || res.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("migrated cache returned %q with headers %v", got, res.Header)
	}
	if primaryCalls.Load() != 1 {
		t.Fatalf("migration fetched %d times", primaryCalls.Load())
	}
}

func TestRejectsMixedOrEmptySourceURLs(t *testing.T) {
	for _, source := range []upstreamConfig{
		{SourceURLs: []sourceURL{}},
		{SourceURLs: []sourceURL{{URL: "https://first.invalid/m2"}}, URL: "https://second.invalid/m2"},
		{SourceURLs: []sourceURL{{URL: "https://first.invalid/m2"}}, PreferMirrors: true},
	} {
		if err := testConfig(t, source).validate(); err == nil || !strings.Contains(err.Error(), "source_urls") {
			t.Errorf("invalid source configuration accepted: %+v, err=%v", source, err)
		}
	}
}

func TestSourceURLAliasesAndMirrorOrder(t *testing.T) {
	for _, tc := range []struct {
		name           string
		mirrorStatus   int
		wantStatus     int
		canonicalCalls int64
	}{
		{"mirror hit", 200, 200, 0},
		{"mirror miss", 404, 404, 0},
		{"mirror unavailable", 503, 200, 1},
		{"mirror redirects to alias", 302, 200, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mirrorCalls, canonicalCalls atomic.Int64
			alias := remote(t, func(w http.ResponseWriter, r *http.Request) {
				t.Error("made a request to a redirect-only alias")
				w.WriteHeader(500)
			})
			mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/mirror/"+object {
					t.Errorf("unexpected mirror request: %s %s", r.Method, r.URL.Path)
				}
				if mirrorCalls.Add(1) > 1 && tc.mirrorStatus == 404 {
					fmt.Fprint(w, "now on mirror")
					return
				}
				if tc.mirrorStatus == 302 {
					http.Redirect(w, r, alias+"/m2/"+object, 302)
					return
				}
				w.WriteHeader(tc.mirrorStatus)
			})
			canonical := remote(t, func(w http.ResponseWriter, r *http.Request) {
				canonicalCalls.Add(1)
				if mirrorCalls.Load() != 1 || r.URL.Path != "/maven2/"+object {
					t.Errorf("canonical contacted out of order or with wrong path: %s", r.URL.Path)
				}
				fmt.Fprint(w, "canonical")
			})
			portal := remote(t, func(w http.ResponseWriter, r *http.Request) {
				dest := alias + "/m2"
				if strings.HasSuffix(r.URL.Path, "/canonical.jar") {
					dest = canonical + "/maven2"
				}
				http.Redirect(w, r, dest+"/"+object, 302)
			})
			c := testConfig(t, upstreamConfig{
				SourceURLs: []sourceURL{
					{URL: mirror + "/mirror"},
					{URL: canonical + "/maven2", Aliases: []string{alias + "/m2"}},
				},
				RedirectOrigins: []string{alias},
			})
			c.Upstreams["portal"] = upstreamConfig{URL: portal}
			c.Repositories["gradle-plugins"] = repoConfig{Upstreams: []string{"portal"}}
			p, base, client := launch(t, c)
			for _, loc := range []string{portalRoute + "alias.jar", portalRoute + "canonical.jar", route + object} {
				body(t, request(t, client, "GET", base+loc, nil), tc.wantStatus)
			}
			if mirrorCalls.Load() != 1 || canonicalCalls.Load() != tc.canonicalCalls {
				t.Fatalf("mirror requests=%d canonical requests=%d", mirrorCalls.Load(), canonicalCalls.Load())
			}
			if tc.mirrorStatus == 404 {
				up := p.repositories["public"].upstreams[0]
				p.negative.add(up.negativeKey(object), time.Now().Add(-time.Second), false)
				if got := body(t, request(t, client, "GET", base+route+object, nil), 200); got != "now on mirror" {
					t.Fatalf("after expiry got %q", got)
				}
				if mirrorCalls.Load() != 2 || canonicalCalls.Load() != 0 {
					t.Fatalf("after expiry mirror requests=%d canonical requests=%d", mirrorCalls.Load(), canonicalCalls.Load())
				}
			}
		})
	}
}

func TestSourceURLAliasValidation(t *testing.T) {
	for _, tc := range []struct {
		entry, err string
	}{
		{`{"url":"https://primary.invalid/m2","aliases":["https://alias.invalid/m2?x=y"]}`, "source URL alias"},
		{`{"url":"https://primary.invalid/m2","aliases":["https://fallback.invalid:443/m2/"]}`, "duplicate source URL alias"},
		{`{"url":"https://primary.invalid/m2","alias":["https://alias.invalid/m2"]}`, "unknown field"},
		{`null`, "source_urls entries"},
	} {
		json := `{"upstreams":{"primary":{"source_urls":[` + tc.entry + `,"https://fallback.invalid/m2"]}},"repositories":{"public":{"upstreams":["primary"]}}}`
		if _, err := readConfig(strings.NewReader(json)); err == nil || !strings.Contains(err.Error(), tc.err) {
			t.Errorf("source URL %s: got %v, expected %q", tc.entry, err, tc.err)
		}
	}
}

func TestSourceCooldownAllowsOnlyIndependentFallback(t *testing.T) {
	var mirrorCalls, canonicalCalls atomic.Int64
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls.Add(1)
		if !strings.HasPrefix(r.URL.Path, "/mirror/") {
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
	c := testConfig(t, upstreamConfig{SourceURLs: []sourceURL{
		{URL: mirror + "/mirror"},
		{URL: mirror + "/another-path"},
		{URL: canonical + "/maven2", Aliases: []string{alias + "/maven2"}},
	}})
	_, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+route+object, nil), 200)
	for range 2 {
		body(t, request(t, client, "GET", base+route+"missing.jar", nil), 404)
	}
	for range 2 {
		res := request(t, client, "GET", base+route+"limited.jar", nil)
		body(t, res, 429)
		seconds, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		if seconds < 18 || seconds > 20 {
			t.Fatalf("Retry-After = %q; want earliest source resumption", res.Header.Get("Retry-After"))
		}
	}
	if mirrorCalls.Load() != 1 || canonicalCalls.Load() != 3 {
		t.Fatalf("mirror requests=%d canonical requests=%d", mirrorCalls.Load(), canonicalCalls.Load())
	}
}
