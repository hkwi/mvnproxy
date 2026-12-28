package main

import (
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestCacheEvictionResidenceMetrics(t *testing.T) {
	for _, reason := range []string{"bytes", "entries"} {
		t.Run(reason, func(t *testing.T) {
			c := defaultServerConfig()
			c.CacheDir = t.TempDir()
			c.MaxObjectBytes = 1
			const itemBytes = headerSize + 1
			cache, err := openCache(c)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			commitTestCacheObject(t, cache, "old.jar", now.Add(-48*time.Hour))
			commitTestCacheObject(t, cache, "recent.jar", now)
			writtenAt := now.Add(-20 * time.Minute)
			if err := os.Chtimes(filepath.Join(cache.dir, digest("old.jar")), writtenAt, writtenAt); err != nil {
				t.Fatal(err)
			}
			other := "bytes"
			if reason == "bytes" {
				c.MaxCacheBytes = itemBytes
				other = "entries"
			} else {
				c.MaxEntries = 1
			}
			cache, err = openCache(c)
			if err != nil {
				t.Fatal(err)
			}
			check := func(wants ...string) {
				t.Helper()
				w := httptest.NewRecorder()
				(&metrics{}).serve(w, cache, 0)
				for _, want := range wants {
					if !strings.Contains("\n"+w.Body.String(), "\n"+want+"\n") {
						t.Errorf("metrics missing %q:\n%s", want, w.Body.String())
					}
				}
			}
			const residence = "maven_proxy_cache_eviction_residence_seconds"
			check("# TYPE "+residence+" histogram",
				fmt.Sprintf("maven_proxy_cache_bytes %d", itemBytes),
				fmt.Sprintf("maven_proxy_cache_max_bytes %d", c.MaxCacheBytes),
				fmt.Sprintf(`%s_bucket{reason=%q,le="900"} 0`, residence, reason),
				fmt.Sprintf(`%s_bucket{reason=%q,le="3600"} 1`, residence, reason),
				fmt.Sprintf(`%s_bucket{reason=%q,le="+Inf"} 1`, residence, reason),
				fmt.Sprintf(`%s_count{reason=%q} 1`, residence, reason),
				fmt.Sprintf(`%s_count{reason=%q} 0`, residence, other))

			commitTestCacheObject(t, cache, "next.jar", now)
			if err := cache.invalidate(digest("next.jar")); err != nil {
				t.Fatal(err)
			}
			check("maven_proxy_cache_bytes 0",
				fmt.Sprintf(`%s_count{reason=%q} 2`, residence, reason),
				fmt.Sprintf(`%s_count{reason=%q} 0`, residence, other))
		})
	}
}

func TestCacheDiskFullMetric(t *testing.T) {
	var cache diskCache
	cache.observeWriteError(&os.PathError{Op: "write", Path: "artifact.jar", Err: syscall.ENOSPC})
	cache.observeWriteError(syscall.EDQUOT)
	cache.observeWriteError(os.ErrPermission)
	cache.observeWriteError(nil)
	w := httptest.NewRecorder()
	(&metrics{}).serve(w, &cache, 0)
	const want = "\nmaven_proxy_cache_disk_full_total 2\n"
	if !strings.Contains(w.Body.String(), want) {
		t.Fatalf("metrics missing %q:\n%s", want, w.Body.String())
	}
}
