package main

import (
	"bytes"
	"encoding/json"
	"encoding/pem"
	"fmt"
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
	if err := c.addHosts(hosts); err != nil {
		t.Fatal(err)
	}
	return c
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
			MavenPaths: []string{"/maven2/"}, CAFile: ca, ImmutableReleases: true,
		},
		alias:  {SameAs: host},
		portal: {CAFile: ca},
	}, t.TempDir())
	mirrorURL, err := url.Parse(mirrorSrv.URL + "/maven2/" + object)
	if err != nil {
		t.Fatal(err)
	}
	upstreamRoutes, err := compileRepositoryURLs(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, matched := upstreamRoutes.lookup(mirrorURL); matched {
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
	opts := map[string]hostConfig{host: {CAFile: ca}}
	_, base, client := launch(t, testHostsConfig(t, opts, dir))
	body(t, request(t, client, "GET", base+"/"+host+"/maven2/"+object, nil), 200)
	opts[host] = hostConfig{CAFile: ca, Mirrors: []string{mirror}, Mounts: map[string]string{"/repository/new/": "/maven2/"}}
	_, next, other := launch(t, testHostsConfig(t, opts, dir))
	res := request(t, other, "GET", next+"/repository/new/"+object, nil)
	if got := body(t, res, 200); got != "origin artifact" || res.Header.Get("X-Cache") != "HIT" || originCalls.Load() != 1 {
		t.Fatalf("got %q, X-Cache=%s, origin calls=%d", got, res.Header.Get("X-Cache"), originCalls.Load())
	}
}

func TestHostConfigRejectsInvalidOriginsAndMounts(t *testing.T) {
	for _, tc := range []struct{ json, diagnostic string }{
		{`{"domain.invalid":{"same_as":"missing.invalid"}}`, "unknown same_as"},
		{`{"a.invalid":{"same_as":"b.invalid"},"b.invalid":{"same_as":"a.invalid"}}`, "cycle"},
		{`{"a.invalid":{},"b.invalid":{"same_as":"a.invalid","mirrors":["c.invalid"]}}`, "cannot be combined"},
		{`{"https://domain.invalid":{}}`, "invalid origin"},
		{`{"a.invalid":{"mirrors":["b.invalid"]},"b.invalid":{"same_as":"a.invalid"}}`, "equivalent mirror"},
		{`{"a.invalid":{"mounts":{"/admin/eager-checks/":"/maven2/"}}}`, "reserved client mount"},
		{`{"a.invalid":{"mounts":{"/a.invalid/shadow/":"/maven2/"}}}`, "overlaps a host"},
		{`{"a.invalid":{"mounts":{"/repositories/a/":"/maven2/"}},"b.invalid":{"mounts":{"/repositories/a":"/"}}}`, "duplicate client mount"},
		{`{"a.invalid":{"mounts":{"/nexus/":"https://other.invalid/"}}}`, "invalid mount"},
	} {
		c := defaultConfig()
		hosts, err := readHosts(strings.NewReader(tc.json))
		if err == nil {
			err = c.addHosts(hosts)
		}
		if err == nil {
			err = c.validate()
		}
		if err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
			t.Errorf("configuration %s: got %v; want %q", tc.json, err, tc.diagnostic)
		}
	}
}
