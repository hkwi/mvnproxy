package main

import (
	"strings"
	"testing"
	"time"
)

func TestNormalCacheRejectsShortTTLs(t *testing.T) {
	for _, option := range []struct {
		key          string
		zeroDisables bool
	}{
		{"release_ttl", false},
		{"metadata_ttl", false},
		{"snapshot_ttl", false},
		{"negative_ttl", false},
		{"release_negative_ttl", true},
		{"unverified_release_negative_ttl", true},
	} {
		for _, value := range []string{"0s", "23h59m59s", "24h"} {
			t.Run(option.key+"/"+value, func(t *testing.T) {
				hosts, err := readHosts(strings.NewReader(`{"repo.invalid":{"normal_cache":{"` + option.key + `":"` + value + `"}}}`))
				if err != nil {
					t.Fatal(err)
				}
				_, err = compileOrigins(defaultServerConfig(), hosts)
				valid := value == "24h" || value == "0s" && option.zeroDisables
				if valid && err != nil {
					t.Fatal(err)
				}
				if !valid && (err == nil || !strings.Contains(err.Error(), "normal_cache."+option.key+" must be at least 24h")) {
					t.Fatalf("expected minimum TTL error, got %v", err)
				}
			})
		}
	}
}

func TestCachePolicyDefaults(t *testing.T) {
	normal, err := (*normalCacheConfig)(nil).compile()
	if err != nil {
		t.Fatal(err)
	}
	if normal.release != 168*time.Hour || normal.metadata != 24*time.Hour || normal.snapshot != 24*time.Hour ||
		normal.negative.ordinary != 24*time.Hour || normal.negative.published != 48*time.Hour || normal.negative.unverifiedSet {
		t.Fatalf("unexpected normal defaults: %+v", normal)
	}
	eager := (*eagerCacheConfig)(nil).compile()
	if eager.metadata != 5*time.Minute || eager.snapshot != time.Minute || eager.negative != 5*time.Minute {
		t.Fatalf("unexpected eager defaults: %+v", eager)
	}
	_, err = readHosts(strings.NewReader(`{"repo.invalid":{"negative_ttl":"24h"}}`))
	if err == nil || !strings.Contains(err.Error(), `unknown field "negative_ttl"`) {
		t.Fatalf("expected the old top-level option to be rejected, got %v", err)
	}
}
