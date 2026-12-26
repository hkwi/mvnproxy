package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const metadataObject = "org/example/widget/maven-metadata.xml"

func eagerCheckConfig(t *testing.T, mirror, authority string) config {
	t.Helper()
	t.Setenv("TEST_FRESHNESS_ADMIN", "test-admin")
	c := testConfig(t, upstreamConfig{ImmutableReleases: true, SourceURLs: []sourceURL{
		{URL: mirror}, {URL: authority, Origin: true},
	}})
	c.AdminTokenEnv = "TEST_FRESHNESS_ADMIN"
	return c
}

func changeEagerCheck(t *testing.T, client *http.Client, base, method, rule, token string, want int) {
	t.Helper()
	req, err := http.NewRequest(method, base+"/admin/eager-checks", strings.NewReader(rule))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body(t, res, want)
}

func TestEagerChecksApplyAcrossRepositories(t *testing.T) {
	var mirrorCalls, originCalls atomic.Int64
	const laterFixed = "org/example/widget/4/widget-4.jar"
	const snapshotMetadata = "org/example/widget/5-SNAPSHOT/maven-metadata.xml"
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls.Add(1)
		switch r.URL.Path {
		case "/" + metadataObject, "/" + snapshotMetadata:
			w.Header().Set("Last-Modified", "Fri, 25 Dec 2026 01:00:00 GMT")
			fmt.Fprint(w, "mirror metadata")
		case "/" + object, "/" + laterFixed:
			fmt.Fprint(w, "fixed artifact")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	authority := remote(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		if r.Header.Get("If-Modified-Since") != "" || r.Header.Get("If-None-Match") != "" {
			t.Error("sent mirror validators to origin")
		}
		switch r.URL.Path {
		case "/" + metadataObject, "/" + snapshotMetadata:
			w.Header().Set("ETag", `"origin"`)
			fmt.Fprint(w, "origin metadata")
		case "/org/example/widget/2/widget-2.jar":
			fmt.Fprint(w, "new artifact")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	c := eagerCheckConfig(t, mirror, authority)
	c.Repositories["other"] = c.Repositories["public"]
	t.Setenv("TEST_CLIENT_FRESHNESS", "test-client")
	c.ClientTokenEnv = "TEST_CLIENT_FRESHNESS"
	p, base, client := launch(t, c)
	get := func(path string, code int) string {
		t.Helper()
		return body(t, request(t, client, "GET", base+route+path, map[string]string{"Authorization": "Bearer test-client"}), code)
	}
	const rule = `{"group_id":"org.example","artifact_id":"widget"}`
	changeEagerCheck(t, client, base, "PUT", rule, "test-client", 401)
	changeEagerCheck(t, client, base, "PUT", `{"artifact_id":"widget","url":"https://external.invalid"}`, "test-admin", 400)
	changeEagerCheck(t, client, base, "PUT", `{"repository":"public","artifact_id":"widget"}`, "test-admin", 400)
	if get(metadataObject, 200) != "mirror metadata" || get(object, 200) != "fixed artifact" {
		t.Fatal("ordinary requests did not use the mirror")
	}
	const newer = "org/example/widget/2/widget-2.jar"
	get(newer, 404)
	changeEagerCheck(t, client, base, "PUT", rule, "test-admin", 204)
	if mirrorCalls.Load() != 3 || originCalls.Load() != 0 {
		t.Fatal("registration caused an upstream request")
	}
	for range 2 {
		if get(metadataObject, 200) != "origin metadata" || get(newer, 200) != "new artifact" ||
			get(object, 200) != "fixed artifact" || get(laterFixed, 200) != "fixed artifact" ||
			get(snapshotMetadata, 200) != "origin metadata" {
			t.Fatal("registered requests used the wrong confirmed state")
		}
	}
	const ungauged = "com/other/widget/2/widget-2.jar"
	const missing = "org/example/widget/3/widget-3.jar"
	get(ungauged, 404)
	get(missing, 404)
	get(missing, 404)
	res := request(t, client, "GET", base+"/repository/other/"+metadataObject, map[string]string{"Authorization": "Bearer test-client"})
	if got := body(t, res, 200); got != "origin metadata" {
		t.Fatalf("registration did not apply to the other repository: %q", got)
	}
	if mirrorCalls.Load() != 8 || originCalls.Load() != 5 {
		t.Fatalf("mirror=%d origin=%d", mirrorCalls.Load(), originCalls.Load())
	}
	repo := p.repositories["public"]
	u := repo.upstreams[0]
	if a := p.negative.lookup(u.negativeKey(missing), time.Now(), true); a.Endpoint != u.authority.id {
		t.Fatal("negative cache was not confirmed by the origin")
	}
	e := p.open(repo.objectKey(metadataObject))
	if e.file == nil {
		t.Fatal("metadata was not cached")
	}
	e.file.Close()
	if e.meta.Endpoint != u.authority.id {
		t.Fatal("positive cache was not confirmed by the origin")
	}
	_, next, other := launch(t, c)
	list := body(t, request(t, other, "GET", next+"/admin/eager-checks", map[string]string{"Authorization": "Bearer test-admin"}), 200)
	if strings.TrimSpace(list) != "["+rule+"]" {
		t.Fatalf("unexpected registrations after restart: %s", list)
	}
	changeEagerCheck(t, other, next, "DELETE", rule, "test-admin", 204)
	list = body(t, request(t, other, "GET", next+"/admin/eager-checks", map[string]string{"Authorization": "Bearer test-admin"}), 200)
	if strings.TrimSpace(list) != "[]" {
		t.Fatalf("rule remained after deletion: %s", list)
	}
}

func TestEagerChecksLoadOldRegistrationsWithoutRepository(t *testing.T) {
	dir := t.TempDir()
	const old = `[{"repository":"public","artifact_id":"widget"},{"repository":"other","artifact_id":"widget"}]`
	if err := os.WriteFile(filepath.Join(dir, "freshness.json"), []byte(old), 0600); err != nil {
		t.Fatal(err)
	}
	reg, err := openEagerCheckRegistry(dir, dir)
	if err != nil {
		t.Fatal(err)
	}
	if rules := reg.list(); len(rules) != 1 || rules[0] != (eagerCheck{ArtifactID: "widget"}) {
		t.Fatalf("old registrations were not merged: %+v", rules)
	}
	if !reg.matches(classifyMavenPath(object)) {
		t.Fatal("old registration did not match the artifact")
	}
	if err := reg.change(eagerCheck{ArtifactID: "widget"}, false); err != nil {
		t.Fatal(err)
	}
	reopened, err := openEagerCheckRegistry(dir, dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(reopened.list()) != 0 {
		t.Fatal("removed registration returned after reopening")
	}
}

func TestExpiryRechecksTheRequestedFileAtOrigin(t *testing.T) {
	var mirrored, checked atomic.Int64
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrored.Add(1)
		w.WriteHeader(http.StatusNotFound)
	})
	authority := remote(t, func(w http.ResponseWriter, r *http.Request) {
		checked.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/"+object {
			t.Errorf("unexpected check: %s %s", r.Method, r.URL.Path)
		}
		io.WriteString(w, "available")
	})
	p, base, client := launch(t, eagerCheckConfig(t, mirror, authority))
	body(t, request(t, client, "GET", base+route+object, nil), 404)
	u := p.repositories["public"].upstreams[0]
	key := u.negativeKey(object)
	a := p.negative.lookup(key, time.Now(), true)
	if a.Endpoint != u.endpoints[0].id {
		t.Fatal("first miss was not mirror-confirmed")
	}
	a.Until = time.Now().Add(-time.Second)
	p.negative.store(key, a, false)
	if got := body(t, request(t, client, "GET", base+route+object, nil), 200); got != "available" {
		t.Fatal(got)
	}
	if mirrored.Load() != 1 || checked.Load() != 1 {
		t.Fatalf("mirror=%d origin=%d", mirrored.Load(), checked.Load())
	}
	if a := p.negative.lookup(key, time.Now(), true); !a.Until.IsZero() {
		t.Fatal("obsolete negative cache survived a success")
	}
}

func TestMetadataRevalidationUsesOnlyOriginValidators(t *testing.T) {
	var mirrored, checked atomic.Int64
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrored.Add(1)
		w.Header().Set("ETag", `"mirror"`)
		fmt.Fprint(w, "mirror metadata")
	})
	authority := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch checked.Add(1) {
		case 1:
			if r.Header.Get("If-None-Match") != "" {
				t.Error("sent a mirror validator to origin")
			}
			w.Header().Set("ETag", `"origin"`)
			fmt.Fprint(w, "origin metadata")
		case 2:
			if r.Header.Get("If-None-Match") != `"origin"` {
				t.Error("did not use the valid origin ETag")
			}
			w.WriteHeader(http.StatusNotModified)
		default:
			t.Error("unexpected origin request")
			w.WriteHeader(http.StatusBadGateway)
		}
	})
	c := eagerCheckConfig(t, mirror, authority)
	r := c.Repositories["public"]
	zero := duration(0)
	r.MetadataTTL = &zero
	c.Repositories["public"] = r
	p, base, client := launch(t, c)
	for _, want := range []string{"mirror metadata", "origin metadata", "origin metadata"} {
		if got := body(t, request(t, client, "GET", base+route+metadataObject, nil), 200); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	repo := p.repositories["public"]
	e := p.open(repo.objectKey(metadataObject))
	if e.file == nil {
		t.Fatal("metadata was not cached")
	}
	e.file.Close()
	if e.meta.Endpoint != repo.upstreams[0].authority.id || mirrored.Load() != 1 || checked.Load() != 2 {
		t.Fatalf("mirror=%d origin=%d, endpoint=%q", mirrored.Load(), checked.Load(), e.meta.Endpoint)
	}
}
