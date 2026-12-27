package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	combinedMount = "/repository/combined/"
	secondMount   = "/repository/second/"
	releasePOM    = "org/example/widget/1/widget-1.pom"
)

func withCombinedTestMembers(c config) config {
	c.Combined = map[string]combinedRepositoryConfig{
		combinedMount: {Members: []string{route, secondMount}, Routing: pinReleaseGAV},
	}
	return c
}

func TestCombinedReleasePinsMavenRootAndCoalescesDiscovery(t *testing.T) {
	var authorityCalls, mirrorCalls, poms atomic.Int64
	var firstHasPOM atomic.Bool
	authority := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		authorityCalls.Add(1)
		http.Error(w, "unexpected authoritative request", http.StatusBadGateway)
	})
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/central/"+releasePOM {
			t.Errorf("mirror got %s %s", r.Method, r.URL.Path)
		}
		if firstHasPOM.Load() {
			fmt.Fprint(w, "<project/>")
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	})
	started, proceed := make(chan struct{}), make(chan struct{})
	releaseProbe := closeOnce(proceed)
	defer releaseProbe()
	member := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/plugins/") {
			t.Errorf("second member got path %s", r.URL.Path)
		}
		switch {
		case strings.HasSuffix(r.URL.Path, ".pom"):
			if poms.Add(1) == 1 {
				close(started)
				select {
				case <-proceed:
				case <-r.Context().Done():
				}
			}
			w.Header().Set("Cache-Control", "no-store")
			fmt.Fprint(w, "<project/>")
		case strings.HasSuffix(r.URL.Path, ".module"):
			w.WriteHeader(http.StatusNotFound)
		default:
			fmt.Fprint(w, "second")
		}
	})
	c := testConfig(t, authority, hostConfig{
		Mirrors: []string{hostOf(mirror)}, MavenPaths: []string{"/central/"},
		Mounts: map[string]string{route: "/central/"},
	})
	c.hosts[hostOf(member)] = &hostConfig{
		CAFile: c.hosts[hostOf(authority)].CAFile, MavenPaths: []string{"/plugins/"},
		Mounts: map[string]string{secondMount: "/plugins/"},
	}
	c = withCombinedTestMembers(c)
	p, base, client := launch(t, c)
	files := []struct {
		path, want string
		status     int
	}{
		{releasePOM, "<project/>", 200},
		{object, "second", 200},
		{object + ".sha1", "second", 200},
		{"org/example/widget/1/widget-1.module", "Not Found\n", 404},
	}
	type result struct {
		status int
		body   string
		err    error
	}
	results := make([]chan result, len(files))
	for i, file := range files {
		results[i] = make(chan result, 1)
		go func(ch chan result, path string) {
			resp, err := client.Get(base + combinedMount + path)
			if err != nil {
				ch <- result{err: err}
				return
			}
			defer resp.Body.Close()
			b, err := io.ReadAll(resp.Body)
			ch <- result{resp.StatusCode, string(b), err}
		}(results[i], file.path)
	}
	await(t, started)
	repo := p.combinedRepositories[0]
	deadline := time.Now().Add(time.Second)
	for {
		repo.mu.Lock()
		users := repo.searches[digest(releasePOM)].users
		repo.mu.Unlock()
		if users == len(files) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("all requests did not join the in-flight GAV lookup")
		}
		time.Sleep(time.Millisecond)
	}
	releaseProbe()
	for i, file := range files {
		got := <-results[i]
		if got.err != nil || got.status != file.status || got.body != file.want {
			t.Fatalf("%s: got %+v; want %d %q", file.path, got, file.status, file.want)
		}
	}
	if poms.Load() != 1 || mirrorCalls.Load() != 1 || authorityCalls.Load() != 0 {
		t.Fatalf("POM=%d mirror=%d authority=%d", poms.Load(), mirrorCalls.Load(), authorityCalls.Load())
	}
	body(t, request(t, client, "GET", base+secondMount+object, nil), 200)
	memberObject := mountObject(repo.members[1], object)
	if err := p.cache.invalidate(memberObject.cacheKey()); err != nil {
		t.Fatal(err)
	}
	// The chosen POM is no-store and the JAR was evicted. Only the GAV route can survive.
	firstHasPOM.Store(true)
	p.negative.forget(mountObject(repo.members[0], releasePOM).cacheKey())
	_, again, client2 := launch(t, c)
	if got := body(t, request(t, client2, "GET", again+combinedMount+object, nil), 200); got != "second" {
		t.Fatalf("restarted route got %q", got)
	}
	if poms.Load() != 1 || mirrorCalls.Load() != 1 {
		t.Fatal("an object eviction or restart triggered GAV discovery")
	}

	changed := c.Combined[combinedMount]
	changed.Members = []string{route}
	c.Combined = map[string]combinedRepositoryConfig{combinedMount: changed}
	_, reconfigured, client3 := launch(t, c)
	if got := body(t, request(t, client3, "GET", reconfigured+combinedMount+releasePOM, nil), 200); got != "<project/>" ||
		mirrorCalls.Load() != 2 {
		t.Fatal("changed membership used the old GAV assignment")
	}
}

func TestCombinedRevalidatesExpiredMirrorMissAtPinnedOrigin(t *testing.T) {
	var mirrorCalls, authorityCalls, otherCalls atomic.Int64
	authority := remote(t, func(w http.ResponseWriter, r *http.Request) {
		authorityCalls.Add(1)
		if r.URL.Path != "/"+object {
			t.Errorf("origin request %s; want %s", r.URL.Path, "/"+object)
		}
		fmt.Fprint(w, "artifact")
	})
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls.Add(1)
		if r.URL.Path == "/"+releasePOM {
			fmt.Fprint(w, "<project/>")
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	})
	other := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		otherCalls.Add(1)
		fmt.Fprint(w, "different repository")
	})
	c := testConfig(t, authority, hostConfig{Mirrors: []string{hostOf(mirror)}})
	testOrigin(c, other, secondMount, hostConfig{CAFile: c.hosts[hostOf(authority)].CAFile})
	c = withCombinedTestMembers(c)
	p, base, client := launch(t, c)
	for _, method := range []string{http.MethodHead, http.MethodGet, http.MethodHead} {
		body(t, request(t, client, method, base+combinedMount+object, nil), 404)
	}
	if mirrorCalls.Load() != 2 || authorityCalls.Load() != 0 || otherCalls.Load() != 0 {
		t.Fatalf("fresh miss: mirror=%d authority=%d other=%d", mirrorCalls.Load(), authorityCalls.Load(), otherCalls.Load())
	}
	key := mountObject(p.combinedRepositories[0].members[0], object).cacheKey()
	a := p.negative.peek(key)
	a.Until = time.Now().Add(-time.Second)
	p.negative.store(key, a, false)
	if got := body(t, request(t, client, "GET", base+combinedMount+object, nil), 200); got != "artifact" {
		t.Fatalf("after expiry: got %q", got)
	}
	if mirrorCalls.Load() != 2 || authorityCalls.Load() != 1 || otherCalls.Load() != 0 {
		t.Fatalf("expired miss: mirror=%d authority=%d other=%d", mirrorCalls.Load(), authorityCalls.Load(), otherCalls.Load())
	}
}

func TestCombinedDoesNotPinThroughUpstreamErrors(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var otherCalls atomic.Int64
			first := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", "30")
				w.WriteHeader(status)
			})
			other := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				otherCalls.Add(1)
				fmt.Fprint(w, "<project/>")
			})
			c := testConfig(t, first)
			testOrigin(c, other, secondMount, hostConfig{CAFile: c.hosts[hostOf(first)].CAFile})
			c = withCombinedTestMembers(c)
			p, base, client := launch(t, c)
			want := http.StatusBadGateway
			if status == http.StatusTooManyRequests {
				want = status
			}
			res := request(t, client, "GET", base+combinedMount+object, nil)
			body(t, res, want)
			if want == http.StatusTooManyRequests && res.Header.Get("Retry-After") == "" {
				t.Fatal("missing Retry-After")
			}
			routes, err := os.ReadDir(p.combinedRouteDir())
			if err != nil || len(routes) != 0 || otherCalls.Load() != 0 {
				t.Fatalf("failed search assigned a route or tried another member: %v %v calls=%d", routes, err, otherCalls.Load())
			}
		})
	}
}

func TestCombinedStalePOMDoesNotPickAnotherMember(t *testing.T) {
	var firstCalls, otherCalls atomic.Int64
	first := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		if firstCalls.Add(1) == 1 {
			w.WriteHeader(http.StatusNotFound)
		} else {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
		}
	})
	other := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		otherCalls.Add(1)
		fmt.Fprint(w, "<project/>")
	})
	c := testConfig(t, first)
	testOrigin(c, other, secondMount, hostConfig{CAFile: c.hosts[hostOf(first)].CAFile})
	p, base, client := launch(t, withCombinedTestMembers(c))
	body(t, request(t, client, "GET", base+route+releasePOM, nil), 404)
	key := mountObject(p.combinedRepositories[0].members[0], releasePOM).cacheKey()
	miss := p.negative.peek(key)
	miss.Until = time.Now().Add(-time.Second)
	p.negative.store(key, miss, false)

	res := request(t, client, "GET", base+combinedMount+object, nil)
	body(t, res, 404)
	if res.Header.Get("X-Cache") != "STALE" || firstCalls.Load() != 2 || otherCalls.Load() != 0 {
		t.Fatalf("cache=%q first=%d other=%d", res.Header.Get("X-Cache"), firstCalls.Load(), otherCalls.Load())
	}
}

func TestCombinedMutablePathsOnlyUseFirstMember(t *testing.T) {
	var firstCalls, otherCalls atomic.Int64
	first := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		w.WriteHeader(http.StatusNotFound)
	})
	other := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		otherCalls.Add(1)
		fmt.Fprint(w, "different repository")
	})
	c := testConfig(t, first)
	testOrigin(c, other, secondMount, hostConfig{CAFile: c.hosts[hostOf(first)].CAFile})
	p, base, client := launch(t, withCombinedTestMembers(c))
	for _, path := range []string{"org/example/widget/maven-metadata.xml", "org/example/widget/2-SNAPSHOT/widget-2-SNAPSHOT.jar"} {
		body(t, request(t, client, "GET", base+combinedMount+path, nil), 404)
	}
	routes, err := os.ReadDir(p.combinedRouteDir())
	if err != nil || len(routes) != 0 || firstCalls.Load() != 2 || otherCalls.Load() != 0 {
		t.Fatalf("mutable path routing: %v %v first=%d other=%d", routes, err, firstCalls.Load(), otherCalls.Load())
	}
}

func TestCombinedRepositoryCanPinFromSharedObjectCache(t *testing.T) {
	_, shared := testS3(t)
	var firstCalls, otherCalls atomic.Int64
	first := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		firstCalls.Add(1)
		w.WriteHeader(http.StatusNotFound)
	})
	other := remote(t, func(w http.ResponseWriter, r *http.Request) {
		otherCalls.Add(1)
		if r.URL.Path == "/"+releasePOM {
			fmt.Fprint(w, "<project/>")
		} else {
			fmt.Fprint(w, "artifact")
		}
	})
	c := testConfig(t, first)
	c.S3Cache = shared
	testOrigin(c, other, secondMount, hostConfig{CAFile: c.hosts[hostOf(first)].CAFile})
	_, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+route+releasePOM, nil), 404)
	body(t, request(t, client, "GET", base+secondMount+releasePOM, nil), 200)
	body(t, request(t, client, "GET", base+secondMount+object, nil), 200)

	c.CacheDir = t.TempDir()
	_, base, client = launch(t, withCombinedTestMembers(c))
	if got := body(t, request(t, client, "GET", base+combinedMount+releasePOM, nil), 200); got != "<project/>" {
		t.Fatalf("cached POM: %q", got)
	}
	if got := body(t, request(t, client, "GET", base+combinedMount+object, nil), 200); got != "artifact" {
		t.Fatalf("cached artifact: %q", got)
	}
	if firstCalls.Load() != 1 || otherCalls.Load() != 2 {
		t.Fatalf("combined lookup bypassed shared cache: first=%d other=%d", firstCalls.Load(), otherCalls.Load())
	}
}

func TestCompileCombinedRepositoriesRejectsInvalidMounts(t *testing.T) {
	c := defaultConfig()
	origins, err := compileOrigins(c.serverConfig, map[string]*hostConfig{
		"repo.invalid": {
			MavenPaths: []string{"/maven/"},
			Mounts: map[string]string{
				route:                  "/maven/",
				"/repository/same/":    "/maven/",
				"/repository/subtree/": "/maven/subtree/",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, config := range map[string]map[string]combinedRepositoryConfig{
		"invalid routing":  {combinedMount: {Members: []string{route}, Routing: "merge"}},
		"no members":       {combinedMount: {}},
		"unknown mount":    {combinedMount: {Members: []string{secondMount}}},
		"duplicate root":   {combinedMount: {Members: []string{route, "/repository/same/"}}},
		"not Maven root":   {combinedMount: {Members: []string{"/repository/subtree/"}}},
		"overlap origin":   {route + "nested/": {Members: []string{route}}},
		"overlap combined": {combinedMount: {Members: []string{route}}, combinedMount + "nested/": {Members: []string{route}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := compileCombinedRepositories(config, origins.mounts); err == nil {
				t.Fatal("invalid combined repository config accepted")
			}
		})
	}
}
