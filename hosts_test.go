package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func tlsHost(t *testing.T, handler http.HandlerFunc) (*httptest.Server, string) {
	t.Helper()
	s := httptest.NewTLSServer(handler)
	t.Cleanup(s.Close)
	return s, strings.TrimPrefix(s.URL, "https://")
}

func testHostCA(t *testing.T, servers ...*httptest.Server) string {
	t.Helper()
	var contents []byte
	for _, s := range servers {
		contents = append(contents, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})...)
	}
	file := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(file, contents, 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func testHostsConfig(t *testing.T, opts map[string]hostConfig, dir string) config {
	t.Helper()
	b, err := json.Marshal(opts)
	if err != nil {
		t.Fatal(err)
	}
	c := defaultConfig()
	c.CacheDir = dir
	hosts, err := readHosts(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	c.hosts = hosts
	return c
}

func testHostRoutes(t *testing.T, c config) (clientMounts, originNames) {
	t.Helper()
	routes, err := compileOrigins(c.serverConfig, c.hosts)
	if err != nil {
		t.Fatal(err)
	}
	return routes.mounts, routes.names
}

func TestHostEntriesShareCacheAndMirrorAtOriginLevel(t *testing.T) {
	const fallback = "org/example/widget/2/widget-2.jar"
	const missing = "org/example/widget/3/widget-3.jar"
	const alternate = "another-path/index.xml"
	var mirrorCalls, originCalls, portalCalls atomic.Int64
	mirrorSrv, mirror := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls.Add(1)
		switch r.URL.Path {
		case "/maven2/" + object:
			fmt.Fprint(w, "mirror artifact")
		case "/" + alternate:
			fmt.Fprint(w, "mirror other path")
		case "/maven2/" + fallback:
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/maven2/" + missing:
			w.WriteHeader(http.StatusNotFound)
		case "/maven2/" + metadataObject:
			fmt.Fprint(w, "mirror metadata")
		default:
			t.Errorf("unexpected mirror path %q", r.URL.Path)
			w.WriteHeader(500)
		}
	})
	originSrv, host := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		switch r.URL.Path {
		case "/maven2/" + fallback:
			fmt.Fprint(w, "origin artifact")
		case "/maven2/" + metadataObject:
			fmt.Fprint(w, "origin metadata")
		default:
			t.Errorf("unexpected origin path %q", r.URL.Path)
			w.WriteHeader(500)
		}
	})
	aliasSrv, alias := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("equivalent host was contacted at %q", r.URL.Path)
		w.WriteHeader(500)
	})
	portalSrv, portal := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		portalCalls.Add(1)
		http.Redirect(w, r, aliasSrv.URL+"/maven2/"+object, 302)
	})
	ca := testHostCA(t, mirrorSrv, originSrv, aliasSrv, portalSrv)
	c := testHostsConfig(t, map[string]hostConfig{
		host: {
			Mirrors: []string{mirror}, Mounts: map[string]string{"/repository/maven-public/": "/maven2/"},
			MavenPaths: []string{"/maven2/", "/another-path/"}, CAFile: ca, ImmutableReleases: true,
		},
		alias:  {SameAs: host},
		portal: {CAFile: ca, MavenPaths: []string{"/m2/"}},
	}, t.TempDir())
	mirrorURL, err := url.Parse(mirrorSrv.URL + "/maven2/" + object)
	if err != nil {
		t.Fatal(err)
	}
	_, upstreamRoutes := testHostRoutes(t, c)
	if _, matched := upstreamRoutes.redirect(mirrorURL, nil); matched {
		t.Fatal("configuring a mirror also registered it as an origin")
	}
	p, base, client := launch(t, c)
	const nexus = "/repository/maven-public/"
	for _, name := range []string{"/" + alias + "/maven2/" + object, "/" + host + "/maven2/" + object,
		nexus + object, "/" + portal + "/m2/" + object} {
		if got := body(t, request(t, client, "GET", base+name, nil), 200); got != "mirror artifact" {
			t.Fatalf("%s: got %q", name, got)
		}
	}
	if got := body(t, request(t, client, "GET", base+"/"+host+"/"+alternate, nil), 200); got != "mirror other path" {
		t.Fatal(got)
	}
	if got := body(t, request(t, client, "GET", base+nexus+fallback, nil), 200); got != "origin artifact" {
		t.Fatal(got)
	}
	for _, name := range []string{nexus + missing, "/" + host + "/maven2/" + missing, "/" + alias + "/maven2/" + missing} {
		body(t, request(t, client, "GET", base+name, nil), 404)
	}
	body(t, request(t, client, "GET", base+"/mirror-not-registered.invalid/"+object, nil), 404)
	if mirrorCalls.Load() != 4 || originCalls.Load() != 1 || portalCalls.Load() != 1 {
		t.Fatalf("mirror=%d origin=%d portal=%d", mirrorCalls.Load(), originCalls.Load(), portalCalls.Load())
	}
	if err := p.eagerChecks.change(eagerCheck{GroupID: "org.example", ArtifactID: "widget"}, true); err != nil {
		t.Fatal(err)
	}
	if got := body(t, request(t, client, "GET", base+"/"+host+"/maven2/"+metadataObject, nil), 200); got != "origin metadata" {
		t.Fatal(got)
	}
	if mirrorCalls.Load() != 5 || originCalls.Load() != 2 {
		t.Fatalf("mirror=%d origin=%d", mirrorCalls.Load(), originCalls.Load())
	}
}

func TestOriginFileCanBeUsedWithoutServerConfig(t *testing.T) {
	dir := t.TempDir()
	origins := filepath.Join(dir, "origins.json")
	server := filepath.Join(dir, "server.json")
	if err := os.WriteFile(origins, []byte(`{"origin.invalid": {}}`), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := loadConfig("", origins)
	if err != nil || c.Listen != defaultConfig().Listen {
		t.Fatalf("host-only config: listen=%q err=%v", c.Listen, err)
	}
	if err := os.WriteFile(server, []byte(`{"listen":"127.0.0.1:8081"}`), 0600); err != nil {
		t.Fatal(err)
	}
	c, err = loadConfig(server, origins)
	if err != nil || c.Listen != "127.0.0.1:8081" {
		t.Fatalf("combined config: listen=%q err=%v", c.Listen, err)
	}
}

func TestNamesShareStateButFetchUsingTheRequestedName(t *testing.T) {
	var firstCalls, secondCalls atomic.Int64
	firstSrv, first := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		firstCalls.Add(1)
		if r.URL.Path != "/first.jar" {
			t.Errorf("unexpected request at the first name: %s", r.URL.Path)
		}
		fmt.Fprint(w, "first")
	})
	secondSrv, second := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		secondCalls.Add(1)
		switch r.URL.Path {
		case "/second.jar":
			fmt.Fprint(w, "second")
		case "/missing.jar":
			w.WriteHeader(http.StatusNotFound)
		case "/limited.jar":
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			t.Errorf("unexpected request at the second name: %s", r.URL.Path)
			w.WriteHeader(http.StatusBadGateway)
		}
	})
	c := testHostsConfig(t, map[string]hostConfig{
		first:  {CAFile: testHostCA(t, firstSrv, secondSrv)},
		second: {SameAs: first},
	}, t.TempDir())
	p, base, client := launch(t, c)
	a, b := p.hostNames.forHost(first), p.hostNames.forHost(second)
	if a.resolver != b.resolver || a.name == b.name || len(p.instances) != 1 {
		t.Fatal("the two names must refer to one instance")
	}
	get := func(host, object string, status int) (*http.Response, string) {
		t.Helper()
		res := request(t, client, "GET", base+"/"+host+"/"+object, nil)
		return res, body(t, res, status)
	}
	if _, got := get(first, "first.jar", 200); got != "first" {
		t.Fatal(got)
	}
	if _, got := get(second, "second.jar", 200); got != "second" {
		t.Fatal(got)
	}
	if hit, got := get(first, "second.jar", 200); got != "second" || hit.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("expected a shared cache hit, got %q with %q", got, hit.Header.Get("X-Cache"))
	}
	get(second, "missing.jar", 404)
	get(first, "missing.jar", 404)
	get(second, "limited.jar", 429)
	get(first, "uncached.jar", 429)
	if firstCalls.Load() != 1 || secondCalls.Load() != 3 {
		t.Fatalf("unexpected origin requests: first=%d second=%d", firstCalls.Load(), secondCalls.Load())
	}
}

func TestAddingHostMountAndMirrorPreservesOriginCache(t *testing.T) {
	var originCalls atomic.Int64
	originSrv, host := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		fmt.Fprint(w, "origin artifact")
	})
	mirrorSrv, mirror := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("cache hit should not have contacted the new mirror")
		w.WriteHeader(500)
	})
	ca := testHostCA(t, originSrv, mirrorSrv)
	dir := t.TempDir()
	opts := map[string]hostConfig{host: {CAFile: ca, MavenPaths: []string{"/maven2/"}}}
	_, base, client := launch(t, testHostsConfig(t, opts, dir))
	body(t, request(t, client, "GET", base+"/"+host+"/maven2/"+object, nil), 200)
	opts[host] = hostConfig{CAFile: ca, MavenPaths: []string{"/maven2/"}, Mirrors: []string{mirror}, Mounts: map[string]string{"/repository/new/": "/maven2/"}}
	_, next, other := launch(t, testHostsConfig(t, opts, dir))
	res := request(t, other, "GET", next+"/repository/new/"+object, nil)
	if got := body(t, res, 200); got != "origin artifact" || res.Header.Get("X-Cache") != "HIT" || originCalls.Load() != 1 {
		t.Fatalf("got %q, X-Cache=%s, origin calls=%d", got, res.Header.Get("X-Cache"), originCalls.Load())
	}
}

func TestMovingSharedSettingsBetweenNamesPreservesCache(t *testing.T) {
	var firstCalls, secondCalls atomic.Int64
	firstSrv, first := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		firstCalls.Add(1)
		fmt.Fprint(w, "from first name")
	})
	secondSrv, second := tlsHost(t, func(w http.ResponseWriter, r *http.Request) {
		secondCalls.Add(1)
		fmt.Fprint(w, "from second name")
	})
	ca := testHostCA(t, firstSrv, secondSrv)
	dir := t.TempDir()
	a, base, client := launch(t, testHostsConfig(t, map[string]hostConfig{
		first: {CAFile: ca}, second: {SameAs: first},
	}, dir))
	body(t, request(t, client, "GET", base+"/"+first+"/"+object, nil), 200)

	b, next, nextClient := launch(t, testHostsConfig(t, map[string]hostConfig{
		first: {SameAs: second}, second: {CAFile: ca},
	}, dir))
	before := a.hostNames.forHost(first).resolver
	after := b.hostNames.forHost(second).resolver
	if before.metricName != after.metricName || before.objectKey(object) != after.objectKey(object) || before.authority.id != after.authority.id {
		t.Fatal("moving the shared settings changed the instance's metrics or cache provenance")
	}
	res := request(t, nextClient, "GET", next+"/"+second+"/"+object, nil)
	if got := body(t, res, 200); got != "from first name" || res.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("cache was not reused: body=%q X-Cache=%q", got, res.Header.Get("X-Cache"))
	}
	if got := body(t, request(t, nextClient, "GET", next+"/"+second+"/uncached.jar", nil), 200); got != "from second name" {
		t.Fatalf("uncached request did not use the selected hostname: %q", got)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("unexpected origin requests: first=%d second=%d", firstCalls.Load(), secondCalls.Load())
	}
}

func TestExplicitInstanceIDSurvivesHostnameChanges(t *testing.T) {
	build := func(json, name string) originHost {
		t.Helper()
		c := defaultConfig()
		var err error
		c.hosts, err = readHosts(strings.NewReader(json))
		if err != nil {
			t.Fatal(err)
		}
		_, names := testHostRoutes(t, c)
		return names.forHost(name)
	}
	before := build(`{"old.invalid":{"instance_id":"private"}}`, "old.invalid")
	after := build(`{"new.invalid":{"instance_id":"private"},"another.invalid":{"same_as":"new.invalid"}}`, "new.invalid")
	a, b := before.resolver, after.resolver
	if a.cacheKey != b.cacheKey || a.sourceID != b.sourceID || a.authority.id != b.authority.id {
		t.Fatal("hostname change altered the cache identity of the explicitly named instance")
	}
	if a.metricName != "host:old.invalid" || b.metricName != "host:another.invalid" {
		t.Fatalf("metric labels did not follow configured hostnames: %q, %q", a.metricName, b.metricName)
	}
	if dest := after.authorityEndpoint().objectURL(object); dest.Host != "new.invalid" {
		t.Fatalf("instance identity changed the fetch hostname: %q", dest.Host)
	}
}

func TestHostConfigRejectsInvalidOriginsAndMounts(t *testing.T) {
	for _, tc := range []struct{ json, diagnostic string }{
		{`{"domain.invalid":{"same_as":"missing.invalid"}}`, "unknown same_as"},
		{`{"a.invalid":{"same_as":"b.invalid"},"b.invalid":{"same_as":"a.invalid"}}`, "cycle"},
		{`{"a.invalid":{},"b.invalid":{"same_as":"a.invalid","normal_cache":{"negative_ttl":"24h"}}}`, "cannot be combined"},
		{`{"a.invalid":{},"b.invalid":{"same_as":"a.invalid","immutable_releases":false}}`, "cannot be combined"},
		{`{"a.invalid":{},"b.invalid":{"same_as":"a.invalid","mirrors":[]}}`, "cannot be combined"},
		{`{"a.invalid":{"concurrency":8}}`, `unknown field "concurrency"`},
		{`{"a.invalid":{"maven_paths":[]}}`, "maven_paths must contain at least one repository root"},
		{`{"a.invalid":{"maven_paths":["repo/"]}}`, "invalid maven_paths entry"},
		{`{"a.invalid":{"instance_id":"bad/id"}}`, "must be a lowercase DNS label"},
		{`{"a.invalid":{"instance_id":"test","maven_paths":["/"]},"b.invalid":{"instance_id":"test","maven_paths":["/"]}}`, "duplicate instance_id"},
		{`{"a.invalid":{"maven_paths":["/maven2/"],"redirect_origins":["http://redirect.invalid"]}}`, "expected HTTPS URL"},
		{`{"a.invalid":{"source_urls":[]}}`, "unknown field"},
		{`{"a.invalid":{"upstreams":[]}}`, "unknown field"},
		{`{"a.invalid":{"username":"example"}}`, `unknown field "username"`},
		{`{"a.invalid":{"password_env":"TEST_UNUSED"}}`, `unknown field "password_env"`},
		{`{"a.invalid":{"bearer_token_env":"TEST_UNUSED"}}`, `unknown field "bearer_token_env"`},
		{`{"a.invalid":{},"b.invalid":{"same_as":"a.invalid","mirrors":["c.invalid"]}}`, "cannot be combined"},
		{`{"https://domain.invalid":{}}`, "invalid origin"},
		{`{"a.invalid":{"maven_paths":["/maven2/"],"mirrors":["b.invalid"]},"b.invalid":{"same_as":"a.invalid"}}`, "equivalent mirror"},
		{`{"a.invalid":{"maven_paths":["/maven2/"],"mounts":{"/eager-checks/":"/maven2/"}}}`, "reserved client mount"},
		{`{"a.invalid":{"maven_paths":["/maven2/"],"mounts":{"/a.invalid/shadow/":"/maven2/"}}}`, "overlaps a host"},
		{`{"a.invalid":{"maven_paths":["/maven2/"],"mounts":{"/repositories/a/":"/maven2/"}},"b.invalid":{"maven_paths":["/"],"mounts":{"/repositories/a":"/"}}}`, "duplicate client mount"},
		{`{"a.invalid":{"maven_paths":["/"],"mounts":{"/nexus/":"https://other.invalid/"}}}`, "invalid mount"},
	} {
		c := defaultConfig()
		hosts, err := readHosts(strings.NewReader(tc.json))
		if err == nil {
			c.hosts = hosts
			_, err = newProxy(context.Background(), c, slog.New(slog.NewTextHandler(io.Discard, nil)))
		}
		if err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
			t.Errorf("configuration %s: got %v; want %q", tc.json, err, tc.diagnostic)
		}
	}
}

func TestMavenPathsGateCacheAndUpstream(t *testing.T) {
	var calls atomic.Int64
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, r.URL.Path)
	})
	host := hostOf(up)
	const alias = "cache-alias.invalid"
	const blockedSubtree = "blocked/"
	c := testConfig(t, up, hostConfig{
		Mounts: map[string]string{
			route: "/maven2/", "/repository/blocked/": "/" + blockedSubtree,
		},
	})
	c.hosts[alias] = &hostConfig{SameAs: host}
	_, base, client := launch(t, c)
	if got := body(t, request(t, client, "GET", base+"/"+host+"/"+blockedSubtree+object, nil), 200); got != "/"+blockedSubtree+object {
		t.Fatal(got)
	}

	c.hosts[host].MavenPaths = []string{"/maven2/", "/snapshots/"}
	p, next, other := launch(t, c)
	entry := p.open(p.hostNames.forHost(host).resolver.objectKey(blockedSubtree + object))
	if entry.file == nil {
		t.Fatal("test requires an existing cache entry in the now-denied subtree")
	}
	entry.file.Close()

	for _, path := range []string{
		"/" + host + "/" + blockedSubtree + object,
		"/" + alias + "/" + blockedSubtree + object,
		"/repository/blocked/" + object,
		"/" + host + "/maven20/" + object,
	} {
		for _, method := range []string{"GET", "HEAD"} {
			body(t, request(t, other, method, next+path, nil), 404)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("a denied path reached the origin, calls=%d", calls.Load())
	}
	for _, tc := range []struct{ path, want string }{
		{route + object, "/maven2/" + object},
		{"/" + host + "/snapshots/" + object, "/snapshots/" + object},
		{"/" + alias + "/maven2/" + object, "/maven2/" + object},
	} {
		if got := body(t, request(t, other, "GET", next+tc.path, nil), 200); got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.path, got, tc.want)
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("expected separate cache fills for the two allowed roots, calls=%d", calls.Load())
	}
}
