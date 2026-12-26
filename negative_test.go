package main

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPackagingDoesNotHidePresentJAR(t *testing.T) {
	const dir = "org/example/widget/1/widget-1"
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/" + dir + ".pom":
			fmt.Fprint(w, testPOM("1", "pom"))
		case "/" + dir + ".jar":
			fmt.Fprint(w, "present, even with pom packaging")
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(404)
		}
	})
	p, base, client := launch(t, testConfig(t, up))
	body(t, request(t, client, "GET", base+route+dir+".pom", nil), 200)
	if got := body(t, request(t, client, "GET", base+route+dir+".jar", nil), 200); got != "present, even with pom packaging" {
		t.Fatalf("jar was not fetched: %q", got)
	}
	if n := p.metrics.negativeExtended.Load(); n != 0 {
		t.Fatalf("%d unexpected extended misses", n)
	}
}

func TestPublishedReleaseMissesSurviveRestart(t *testing.T) {
	const group = "org/example/widget/"
	a := group + "1/widget-1"
	b := group + "2/widget-2"
	v := group + "3/widget-3"
	snapshot := group + "4-SNAPSHOT/widget-4-SNAPSHOT"
	var mu sync.Mutex
	calls := make(map[string]int)
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		object := strings.TrimPrefix(r.URL.Path, "/")
		mu.Lock()
		calls[object]++
		mu.Unlock()
		switch object {
		case a + ".pom":
			fmt.Fprint(w, testPOM("1", "pom"))
		case b + ".pom":
			fmt.Fprint(w, testPOM("2", "jar"))
		case snapshot + ".pom":
			fmt.Fprint(w, testPOM("4-SNAPSHOT", "pom"))
		default:
			w.WriteHeader(404)
		}
	})
	c := testConfig(t, up)
	p, base, client := launch(t, c)
	long := []string{a + ".jar", a + "-sources.jar", b + ".module", b + ".jar", b + "-distribution.tar.gz.sha256"}
	short := []string{v + ".module", snapshot + ".jar", group + "maven-metadata.xml"}
	for _, prefix := range []string{a, b, snapshot} {
		body(t, request(t, client, "GET", base+route+prefix+".pom", nil), 200)
	}
	for _, object := range append(append([]string{}, long...), short...) {
		body(t, request(t, client, "GET", base+route+object, nil), 404)
	}
	if n := p.metrics.negativeExtended.Load(); n != uint64(len(long)) {
		t.Fatalf("extended misses: %d, want %d", n, len(long))
	}
	checkAt := time.Now()
	u := p.hostNames.forHost(hostOf(up)).resolver
	saved, err := readNegative(filepath.Join(c.CacheDir, "negative", u.negativeKey(a+".jar")))
	deadline := saved.Until
	if err != nil || deadline.Sub(checkAt) < 47*time.Hour || deadline.Sub(checkAt) > 48*time.Hour {
		t.Fatalf("expected 48 hour TTL, got %v (%v)", deadline.Sub(checkAt), err)
	}
	restarted, next, nextClient := launch(t, c)
	for _, path := range long {
		body(t, request(t, nextClient, "GET", next+route+path, nil), 404)
		if !restarted.negative.contains(u.negativeKey(path), checkAt.Add(24*time.Hour)) {
			t.Fatalf("%q was not cached for the next daily batch", path)
		}
	}
	if restarted.negative.contains(u.negativeKey(a+".jar"), deadline) {
		t.Fatal("hit extended the original expiry")
	}
	for _, path := range short {
		body(t, request(t, nextClient, "GET", next+route+path, nil), 404)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, path := range long {
		if n := calls[path]; n != 1 {
			t.Errorf("durable 404 for %s hit upstream %d times", path, n)
		}
	}
	for _, path := range short {
		if n := calls[path]; n != 2 {
			t.Errorf("ordinary 404 for %s hit upstream %d times", path, n)
		}
	}
	if n := calls[v+".pom"]; n != 0 {
		t.Errorf("classification fetched a POM: %d", n)
	}
}

func TestReleaseMissRequiresSameSourceAndNoUpstreamFailure(t *testing.T) {
	primary := remote(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) })
	second := remote(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ".pom") {
			fmt.Fprint(w, testPOM("1", "pom"))
			return
		}
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(429)
	})
	c := testConfig(t, primary)
	const other = "/repository/other/"
	testOrigin(c, second, other, hostConfig{CAFile: c.hosts[hostOf(primary)].CAFile})
	p, base, client := launch(t, c)
	body(t, request(t, client, "GET", base+other+"org/example/widget/1/widget-1.pom", nil), 200)
	body(t, request(t, client, "GET", base+route+object, nil), 404)
	body(t, request(t, client, "GET", base+other+object, nil), 429)
	if n := p.metrics.negativeExtended.Load(); n != 0 {
		t.Fatalf("extended a miss using a different origin's POM or an upstream error: %d", n)
	}
	a, b := p.hostNames.forHost(hostOf(primary)).resolver, p.hostNames.forHost(hostOf(second)).resolver
	if !p.negative.contains(a.negativeKey(object), time.Now()) ||
		p.negative.contains(b.negativeKey(object), time.Now()) {
		t.Fatal("did not distinguish confirmed 404 from a rate limit")
	}
}

func TestOrdinaryMissesDoNotDisplaceDurableMisses(t *testing.T) {
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	c.MaxNegative = 2
	d, err := openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	m := &metrics{}
	n, err := openNegativeCache(c, d.stage, slog.New(slog.NewTextHandler(io.Discard, nil)), m)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	release, short1, short2 := digest("release"), digest("short1"), digest("short2")
	n.add(release, now.Add(48*time.Hour), true)
	n.add(short1, now.Add(5*time.Minute), false)
	n.add(short2, now.Add(5*time.Minute), false)
	if n.contains(short1, now) || !n.contains(short2, now) || !n.contains(release, now) {
		t.Fatal("unexpected eviction")
	}
	if n.contains(release, now.Add(48*time.Hour)) {
		t.Fatal("expired entry served")
	}
	if m.negativeExpired.Load() != 1 || m.negativeEvicted.Load() != 1 {
		t.Fatal("expiry and eviction metrics are not distinct")
	}
}

func testPOM(version, packaging string) string {
	return `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><groupId>org.example</groupId><artifactId>widget</artifactId><version>` +
		version + "</version><packaging>" + packaging + "</packaging></project>"
}

func TestCapacityReclaimsExpiredDurableRecords(t *testing.T) {
	c := defaultServerConfig()
	c.CacheDir = t.TempDir()
	c.MaxNegative = 1
	d, err := openCache(c)
	if err != nil {
		t.Fatal(err)
	}
	m := &metrics{}
	n, err := openNegativeCache(c, d.stage, slog.New(slog.NewTextHandler(io.Discard, nil)), m)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	release, short := digest("release"), digest("short")
	n.add(release, now.Add(-time.Hour), true)
	n.add(short, now.Add(5*time.Minute), false)
	if !n.contains(short, now) || n.contains(release, now) ||
		m.negativeExpired.Load() != 1 || m.negativeEvicted.Load() != 0 {
		t.Fatal("expired record was not reclaimed before eviction")
	}
}

func TestFreshVersionIndexIsReleaseEvidence(t *testing.T) {
	const index = "org/example/widget/maven-metadata.xml"
	const listed = "org/example/widget/1/widget-1-sources.jar"
	const unlisted = "org/example/widget/2/widget-2-sources.jar"
	up := remote(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/" + index:
			fmt.Fprint(w, `<metadata><groupId>org.example</groupId><artifactId>widget</artifactId><versioning><versions><version>1</version></versions></versioning></metadata>`)
		case "/" + listed, "/" + unlisted:
			w.WriteHeader(404)
		default:
			t.Errorf("unexpected upstream request: %s", r.URL.Path)
			w.WriteHeader(404)
		}
	})
	t.Run("only listed version", func(t *testing.T) {
		c := testConfig(t, up)
		p, base, client := launch(t, c)
		body(t, request(t, client, "GET", base+route+index, nil), 200)
		body(t, request(t, client, "GET", base+route+listed, nil), 404)
		body(t, request(t, client, "GET", base+route+unlisted, nil), 404)
		src := p.hostNames.forHost(hostOf(up)).resolver
		tomorrow := time.Now().Add(24 * time.Hour)
		if !p.negative.contains(src.negativeKey(listed), tomorrow) ||
			p.negative.contains(src.negativeKey(unlisted), tomorrow) {
			t.Fatal("classification did not require that the version be listed")
		}
		if p.metrics.negativeDurable.Load() != 1 {
			t.Fatal("expected one persisted release miss")
		}
	})
	t.Run("always revalidated metadata is not evidence", func(t *testing.T) {
		c := testConfig(t, up)
		immediate := duration(0)
		c.hosts[hostOf(up)].MetadataTTL = &immediate
		p, base, client := launch(t, c)
		body(t, request(t, client, "GET", base+route+index, nil), 200)
		body(t, request(t, client, "GET", base+route+listed, nil), 404)
		if p.metrics.negativeDurable.Load() != 0 {
			t.Fatal("stale metadata was taken as release evidence")
		}
	})
}

func TestOptionalPolicyForUnverifiedReleases(t *testing.T) {
	const release = "org/example/widget/1/widget-1-release.zip"
	const snapshot = "org/example/widget/1-SNAPSHOT/widget-1-20260817.101112-1.zip"
	const metadata = "org/example/widget/maven-metadata.xml.sha1"
	up := remote(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) })
	for _, tc := range []struct {
		name            string
		ttl             duration
		cached, durable bool
	}{
		{"durable for configured 48 hours", duration(48 * time.Hour), true, true},
		{"zero disables only unverified release misses", 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConfig(t, up, hostConfig{UnverifiedReleaseNegativeTTL: &tc.ttl})
			p, base, client := launch(t, c)
			for _, v := range []string{release, snapshot, metadata} {
				body(t, request(t, client, "GET", base+route+v, nil), 404)
			}
			src := p.hostNames.forHost(hostOf(up)).resolver
			now := time.Now()
			if p.negative.contains(src.negativeKey(release), now) != tc.cached ||
				!p.negative.contains(src.negativeKey(snapshot), now) ||
				!p.negative.contains(src.negativeKey(metadata), now) {
				t.Fatal("unverified policy applied to wrong path class")
			}
			other, _, _ := launch(t, c)
			if other.negative.contains(src.negativeKey(release), now.Add(24*time.Hour)) != tc.durable ||
				other.negative.contains(src.negativeKey(snapshot), now) ||
				other.negative.contains(src.negativeKey(metadata), now) {
				t.Fatal("unverified policy persisted wrong path class")
			}
		})
	}
}
