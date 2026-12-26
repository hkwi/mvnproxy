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

const (
	metadataObject      = "org/example/widget/maven-metadata.xml"
	testEagerChecksPath = "/eager-checks"
)

func eagerCheckConfig(t *testing.T, mirror, authority string) config {
	t.Helper()
	return testConfig(t, authority, hostConfig{ImmutableReleases: true, Mirrors: []string{hostOf(mirror)}})
}

func changeEagerCheck(t *testing.T, client *http.Client, base, method, rule string, want int) {
	t.Helper()
	req, err := http.NewRequest(method, base+testEagerChecksPath, strings.NewReader(rule))
	if err != nil {
		t.Fatal(err)
	}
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
	secondAuthority := remote(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		fmt.Fprint(w, "origin metadata")
	})
	testOrigin(c, secondAuthority, "/repository/other/", hostConfig{
		CAFile: c.hosts[hostOf(authority)].CAFile, Mirrors: []string{hostOf(mirror)},
	})
	p, base, client := launch(t, c)
	get := func(path string, code int) string {
		t.Helper()
		return body(t, request(t, client, "GET", base+route+path, nil), code)
	}
	const rule = `{"group_id":"org.example","artifact_id":"widget"}`
	changeEagerCheck(t, client, base, "PUT", `{"artifact_id":"widget","url":"https://external.invalid"}`, 400)
	changeEagerCheck(t, client, base, "PUT", `{"repository":"public","artifact_id":"widget"}`, 400)
	if get(metadataObject, 200) != "mirror metadata" || get(object, 200) != "fixed artifact" {
		t.Fatal("ordinary requests did not use the mirror")
	}
	const newer = "org/example/widget/2/widget-2.jar"
	get(newer, 404)
	changeEagerCheck(t, client, base, "PUT", rule, 204)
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
	res := request(t, client, "GET", base+"/repository/other/"+metadataObject, nil)
	if got := body(t, res, 200); got != "origin metadata" {
		t.Fatalf("registration did not apply to the other repository: %q", got)
	}
	if mirrorCalls.Load() != 8 || originCalls.Load() != 5 {
		t.Fatalf("mirror=%d origin=%d", mirrorCalls.Load(), originCalls.Load())
	}
	repo := p.hostNames.forHost(hostOf(authority)).resolver
	u := repo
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
	list := body(t, request(t, other, "GET", next+testEagerChecksPath, nil), 200)
	if strings.TrimSpace(list) != "["+rule+"]" {
		t.Fatalf("unexpected registrations after restart: %s", list)
	}
	changeEagerCheck(t, other, next, "DELETE", rule, 204)
	list = body(t, request(t, other, "GET", next+testEagerChecksPath, nil), 200)
	if strings.TrimSpace(list) != "[]" {
		t.Fatalf("rule remained after deletion: %s", list)
	}
}

func TestEagerChecksRejectRepositoryInStoredRules(t *testing.T) {
	dir := t.TempDir()
	const old = `[{"repository":"public","artifact_id":"widget"}]`
	if err := os.WriteFile(filepath.Join(dir, "eager-checks.json"), []byte(old), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openEagerCheckRegistry(dir, dir); err == nil || !strings.Contains(err.Error(), `unknown field "repository"`) {
		t.Fatalf("expected the obsolete repository field to be rejected, got %v", err)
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
	u := p.hostNames.forHost(hostOf(authority)).resolver
	key := u.negativeKey(object)
	a := p.negative.lookup(key, time.Now(), true)
	if a.Endpoint != u.mirrors[0].id {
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
	zero := duration(0)
	c.hosts[hostOf(authority)].EagerCache = &eagerCacheConfig{MetadataTTL: &zero}
	p, base, client := launch(t, c)
	for i, want := range []string{"mirror metadata", "origin metadata", "origin metadata"} {
		if i == 1 {
			changeEagerCheck(t, client, base, "PUT", `{"artifact_id":"widget"}`, 204)
		}
		if got := body(t, request(t, client, "GET", base+route+metadataObject, nil), 200); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	repo := p.hostNames.forHost(hostOf(authority)).resolver
	e := p.open(repo.objectKey(metadataObject))
	if e.file == nil {
		t.Fatal("metadata was not cached")
	}
	e.file.Close()
	if e.meta.Endpoint != repo.authority.id || mirrored.Load() != 1 || checked.Load() != 2 {
		t.Fatalf("mirror=%d origin=%d, endpoint=%q", mirrored.Load(), checked.Load(), e.meta.Endpoint)
	}
}

func setCachedObjectAge(t *testing.T, p *proxy, key string, age time.Duration) {
	t.Helper()
	entry := p.open(key)
	if entry.file == nil {
		t.Fatal("object was not cached")
	}
	entry.file.Close()
	f, err := os.OpenFile(filepath.Join(p.cache.dir, key), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	entry.meta.StoredAt = time.Now().Add(-age)
	if err := writeRecord(f, entry.meta); err != nil {
		t.Fatal(err)
	}
}

func TestEagerTTLDoesNotShortenNormalCache(t *testing.T) {
	for _, tc := range []struct {
		object string
		ttl    time.Duration
		status int
	}{
		{metadataObject, 8 * time.Minute, http.StatusOK},
		{"org/example/widget/2-SNAPSHOT/widget-2-SNAPSHOT.jar", 2 * time.Minute, http.StatusOK},
		{object, 4 * time.Minute, http.StatusNotFound},
	} {
		t.Run(tc.object, func(t *testing.T) {
			var mirrored, checked atomic.Int64
			mirror := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				mirrored.Add(1)
				w.WriteHeader(tc.status)
				fmt.Fprint(w, "mirror")
			})
			authority := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				checked.Add(1)
				w.WriteHeader(tc.status)
				fmt.Fprint(w, "origin")
			})
			c := eagerCheckConfig(t, mirror, authority)
			metadata, snapshot, negative := duration(8*time.Minute), duration(2*time.Minute), duration(4*time.Minute)
			c.hosts[hostOf(authority)].EagerCache = &eagerCacheConfig{
				MetadataTTL: &metadata, SnapshotTTL: &snapshot, NegativeTTL: &negative,
			}
			p, base, client := launch(t, c)
			r := p.hostNames.forHost(hostOf(authority)).resolver
			get := func(originCalls int64) {
				t.Helper()
				body(t, request(t, client, "GET", base+route+tc.object, nil), tc.status)
				if mirrored.Load() != 1 || checked.Load() != originCalls {
					t.Fatalf("mirror=%d origin=%d; want 1 and %d", mirrored.Load(), checked.Load(), originCalls)
				}
			}
			age := func(d time.Duration) {
				t.Helper()
				if tc.status == http.StatusOK {
					setCachedObjectAge(t, p, r.objectKey(tc.object), d)
					return
				}
				key := r.negativeKey(tc.object)
				now := time.Now()
				a := p.negative.lookup(key, now, true)
				if a.Endpoint != r.authority.id || a.Until.Sub(a.CheckedAt) != 24*time.Hour {
					t.Fatalf("negative cache did not keep origin provenance and the normal TTL: %+v", a)
				}
				a.CheckedAt = now.Add(-d)
				a.Until = a.CheckedAt.Add(24 * time.Hour)
				p.negative.store(key, a, false)
			}
			const rule = `{"artifact_id":"widget"}`
			get(0)
			changeEagerCheck(t, client, base, "PUT", rule, 204)
			get(1) // A mirror-derived result is checked immediately.
			age(tc.ttl - 30*time.Second)
			get(1)
			age(tc.ttl + 30*time.Second)
			get(2)
			age(23 * time.Hour)
			changeEagerCheck(t, client, base, "DELETE", rule, 204)
			get(2)
			age(25 * time.Hour)
			get(3) // Normal expiry rechecks only the origin.
		})
	}
}
