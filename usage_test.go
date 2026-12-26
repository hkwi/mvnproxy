package main

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRepositoryUsageRollsOverAfter24Hours(t *testing.T) {
	var usage repositoryUsage
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	usage.add(start)
	usage.add(start.Add(time.Minute))
	usage.add(start.Add(time.Minute))
	if total, recent := usage.counts(start.Add(24*time.Hour - time.Minute)); total != 3 || recent != 3 {
		t.Fatalf("before rollover: total=%d recent=%d", total, recent)
	}
	at := start.Add(24 * time.Hour)
	usage.add(at)
	if total, recent := usage.counts(at); total != 4 || recent != 3 {
		t.Fatalf("after rollover: total=%d recent=%d", total, recent)
	}
	if total, recent := usage.counts(at.Add(24 * time.Hour)); total != 4 || recent != 0 {
		t.Fatalf("after inactivity: total=%d recent=%d", total, recent)
	}
}

func TestRepositoryUsageMetrics(t *testing.T) {
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/missing.jar" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fmt.Fprint(w, "synthetic artifact")
	})
	c := testConfig(t, up, hostConfig{Mounts: map[string]string{route: "/", "/alias/": "/"}})
	_, base, client := launch(t, c)
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", route + object, 200},
		{"GET", "/alias/" + object, 200},
		{"GET", route + "org/example/widget/1/widget-1.pom", 200},
		{"GET", route + object + ".sha1", 200},
		{"GET", route + "org/example/widget/maven-metadata.xml", 200},
		{"HEAD", route + "org/example/widget/2/widget-2.jar", 200},
		{"GET", route + "missing.jar", 404},
		{"PUT", route + object, 405},
		{"GET", "/unregistered/" + object, 404},
		{"GET", "/healthz", 200},
		{"GET", "/eager-checks", 200},
		{"GET", "/user_request/eager-checks", 404},
		{"GET", "/admin/eager-checks", 404},
	} {
		body(t, request(t, client, tc.method, base+tc.path, nil), tc.status)
	}
	for range 2 {
		text := body(t, request(t, client, "GET", base+"/metrics", nil), 200)
		for _, want := range []string{
			"maven_proxy_repository_requests_total 8",
			"maven_proxy_repository_requests_24h 8",
			"maven_proxy_cached_components 1",
			"maven_proxy_cached_unclassified_objects 0",
		} {
			if !strings.Contains(text, want+"\n") {
				t.Errorf("missing %q in:\n%s", want, text)
			}
		}
	}
}

func TestCachedComponentCountsSurvivePruningAndRestart(t *testing.T) {
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	c.MaxEntries = 3
	cache, err := openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	repo := originResolver{cacheKey: "repository", mavenPaths: []string{""}}
	const pom = "org/example/widget/1/widget-1.pom"
	const other = "org/example/widget/2/widget-2.jar"
	seq := 0
	put := func(object, component string) {
		t.Helper()
		f, err := cache.staging()
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.WriteAt([]byte("x"), headerSize); err != nil {
			t.Fatal(err)
		}
		seq++
		meta := record{StoredAt: time.Now().Add(time.Duration(seq) * time.Second), Length: 1, ComponentID: component}
		if err := cache.commit(f, repo.objectKey(object), meta); err != nil {
			t.Fatal(err)
		}
	}
	check := func(wantComponents, wantUnclassified int) {
		t.Helper()
		if components, unclassified := cache.componentCounts(); components != wantComponents || unclassified != wantUnclassified {
			t.Fatalf("components=%d unclassified=%d; want %d %d", components, unclassified, wantComponents, wantUnclassified)
		}
	}
	put(object, repo.componentID(object))
	put(pom, repo.componentID(pom))
	put("legacy.jar", "")
	check(1, 1)
	put(other, repo.componentID(other))
	check(2, 1)
	if err := cache.invalidate(repo.objectKey(pom)); err != nil {
		t.Fatal(err)
	}
	check(1, 1)
	put("org/example/widget/maven-metadata.xml", noCachedComponent)

	cache, err = openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	check(1, 1)
}

func TestComponentIdentitySeparatesMavenRootsAndSnapshotVersions(t *testing.T) {
	r := originResolver{cacheKey: "one", mavenPaths: []string{"maven2/", "other/"}}
	const snapshot = "org/example/widget/1-SNAPSHOT/widget-1-20260101.000001-1"
	id := r.componentID("maven2/" + snapshot + ".jar")
	if id == noCachedComponent || id != r.componentID("maven2/"+snapshot+"-sources.jar") {
		t.Fatal("one timestamped SNAPSHOT has more than one component key")
	}
	for _, different := range []string{
		r.componentID("other/" + snapshot + ".jar"),
		r.componentID("maven2/org/example/widget/1-SNAPSHOT/widget-1-20260101.000001-2.jar"),
		r.componentID("maven2/org/example/widget/1-SNAPSHOT/widget-1-SNAPSHOT.jar"),
	} {
		if different == id || different == noCachedComponent {
			t.Fatal("different Maven roots or versions did not produce distinct components")
		}
	}
	if got := r.componentID("maven2/org/example/widget/1-SNAPSHOT/maven-metadata.xml"); got != noCachedComponent {
		t.Fatal("metadata was counted as a component")
	}
}
