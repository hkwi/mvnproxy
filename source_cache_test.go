package main

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func sourceCacheConfig(t *testing.T, primary, mirror string) config {
	t.Helper()
	c := testConfig(t, primary, hostConfig{
		Mirrors: []string{hostOf(mirror)}, MavenPaths: []string{"/maven2/"},
		Mounts: map[string]string{route: "/maven2/"},
	})
	testOrigin(c, mirror, "/repository/mirror/", hostConfig{
		CAFile: c.hosts[hostOf(primary)].CAFile, MavenPaths: []string{"/maven2/"},
	})
	return c
}

func TestMirrorResultIsSharedWithIndependentOrigin(t *testing.T) {
	for _, mirrorFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("mirror-first=%t", mirrorFirst), func(t *testing.T) {
			var hits, misses atomic.Int64
			mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/missing.jar") {
					misses.Add(1)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				hits.Add(1)
				fmt.Fprint(w, "artifact")
			})
			primary := remote(t, func(w http.ResponseWriter, _ *http.Request) {
				t.Error("primary was contacted after a successful mirror lookup")
				w.WriteHeader(http.StatusBadGateway)
			})
			c := sourceCacheConfig(t, primary, mirror)
			direct := "/" + hostOf(mirror) + "/maven2/"
			first, second := route, direct
			if !mirrorFirst {
				first, second = second, first
			}
			_, base, client := launch(t, c)
			if r := request(t, client, "GET", base+first+object, nil); body(t, r, 200) != "artifact" || r.Header.Get("X-Cache") != "MISS" {
				t.Fatal("first GET was not a fill")
			}
			body(t, request(t, client, "GET", base+first+"missing.jar", nil), 404)

			// Read the shared positive entry from disk after reopening the cache.
			_, next, nextClient := launch(t, c)
			head := request(t, nextClient, "HEAD", next+second+object, nil)
			body(t, head, 200)
			if head.Header.Get("X-Cache") != "HIT" || head.ContentLength != 8 {
				t.Fatal("HEAD did not use the shared cache")
			}
			if r := request(t, nextClient, "GET", next+second+object, nil); body(t, r, 200) != "artifact" || r.Header.Get("X-Cache") != "HIT" {
				t.Fatal("GET did not use the shared cache")
			}

			// Ordinary negative entries are in memory, so use the original process.
			for range 2 {
				body(t, request(t, client, "GET", base+second+"missing.jar", nil), 404)
			}
			if hits.Load() != 1 || misses.Load() != 1 {
				t.Fatalf("same upstream fetched %d successes and %d misses; want 1 each", hits.Load(), misses.Load())
			}
		})
	}
}

func TestSharedCacheKeepsProvenanceAndRecheckPolicy(t *testing.T) {
	for _, eager := range []bool{false, true} {
		t.Run(fmt.Sprintf("eager=%t", eager), func(t *testing.T) {
			var mirrorCalls, primaryCalls atomic.Int64
			mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
				mirrorCalls.Add(1)
				if r.URL.Path != "/maven2/"+metadataObject {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("ETag", `"mirror"`)
				fmt.Fprint(w, "mirror metadata")
			})
			primary := remote(t, func(w http.ResponseWriter, r *http.Request) {
				primaryCalls.Add(1)
				if r.Header.Get("If-None-Match") != "" {
					t.Error("sent a mirror validator to the primary")
				}
				fmt.Fprint(w, "from primary")
			})
			p, base, client := launch(t, sourceCacheConfig(t, primary, mirror))
			direct := "/" + hostOf(mirror) + "/maven2/"
			missPath := "org/example/widget/2/widget-2.jar"
			body(t, request(t, client, "GET", base+direct+metadataObject, nil), 200)
			body(t, request(t, client, "GET", base+direct+missPath, nil), 404)
			body(t, request(t, client, "GET", base+route+metadataObject, nil), 200)
			body(t, request(t, client, "GET", base+route+missPath, nil), 404)
			if mirrorCalls.Load() != 2 || primaryCalls.Load() != 0 {
				t.Fatal("the initial responses were not shared")
			}

			r := p.hostNames.forHost(hostOf(primary)).resolver
			from := p.hostNames.forHost(hostOf(mirror)).resolver
			metadata := "maven2/" + metadataObject
			missing := "maven2/" + missPath
			entry := p.open(r.objectKey(metadata))
			donor := p.open(from.objectKey(metadata))
			if entry.file == nil || donor.file == nil {
				t.Fatal("expected both route records")
			}
			entry.file.Close()
			donor.file.Close()
			if entry.meta.Endpoint != r.mirrors[0].id || !entry.meta.StoredAt.Equal(donor.meta.StoredAt) {
				t.Fatalf("the borrowed hit was not recorded at its original time as mirror-derived: %+v", entry.meta)
			}
			a, b := p.negative.peek(r.negativeKey(missing)), p.negative.peek(from.negativeKey(missing))
			if a.Endpoint != r.mirrors[0].id || a.CheckedAt.IsZero() || !a.CheckedAt.Equal(b.CheckedAt) || !a.Until.Equal(a.CheckedAt.Add(24*time.Hour)) {
				t.Fatalf("the borrowed miss was not recorded at its original time as mirror-derived: %+v", a)
			}
			if eager {
				if err := p.eagerChecks.change(eagerCheck{ArtifactID: "widget"}, true); err != nil {
					t.Fatal(err)
				}
			} else {
				setCachedObjectAge(t, p, r.objectKey(metadata), 25*time.Hour)
				a.Until = time.Now().Add(-time.Second)
				p.negative.store(r.negativeKey(missing), a, false)
			}
			for _, path := range []string{metadataObject, missPath} {
				if got := body(t, request(t, client, "GET", base+route+path, nil), 200); got != "from primary" {
					t.Fatalf("recheck did not use the primary: %q", got)
				}
			}
			if mirrorCalls.Load() != 2 || primaryCalls.Load() != 2 {
				t.Fatalf("mirror=%d primary=%d; want 2 each", mirrorCalls.Load(), primaryCalls.Load())
			}
		})
	}
}

func TestSharedSourceUsesReceivingRouteTTL(t *testing.T) {
	var mirrorCalls atomic.Int64
	mirror := remote(t, func(w http.ResponseWriter, r *http.Request) {
		mirrorCalls.Add(1)
		if strings.HasSuffix(r.URL.Path, "/missing.jar") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fmt.Fprint(w, "metadata")
	})
	primary := remote(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the receiving route had not yet cached the mirror result")
		w.WriteHeader(http.StatusBadGateway)
	})
	c := sourceCacheConfig(t, primary, mirror)
	long := duration(72 * time.Hour)
	c.hosts[hostOf(mirror)].NormalCache = &normalCacheConfig{MetadataTTL: &long, NegativeTTL: &long}
	p, base, client := launch(t, c)
	direct := "/" + hostOf(mirror) + "/maven2/"
	body(t, request(t, client, "GET", base+direct+metadataObject, nil), 200)
	body(t, request(t, client, "GET", base+direct+"missing.jar", nil), 404)

	donor := p.hostNames.forHost(hostOf(mirror)).resolver
	setCachedObjectAge(t, p, donor.objectKey("maven2/"+metadataObject), 36*time.Hour)
	key := donor.negativeKey("maven2/missing.jar")
	a := p.negative.peek(key)
	a.CheckedAt = time.Now().Add(-36 * time.Hour)
	a.Until = a.CheckedAt.Add(time.Duration(long))
	p.negative.store(key, a, false)
	if res := request(t, client, "GET", base+route+metadataObject, nil); body(t, res, 200) != "metadata" || res.Header.Get("X-Cache") != "MISS" {
		t.Fatal("metadata past the receiving route's TTL was reused")
	}
	body(t, request(t, client, "GET", base+route+"missing.jar", nil), 404)
	if mirrorCalls.Load() != 4 {
		t.Fatalf("mirror requests=%d; want 4, including both checks for the shorter TTL", mirrorCalls.Load())
	}
}
