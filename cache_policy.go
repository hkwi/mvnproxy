package main

import (
	"fmt"
	"time"
)

const minNormalTTL = 24 * time.Hour

type normalCacheConfig struct {
	ReleaseTTL                   *duration `json:"release_ttl,omitempty"`
	MetadataTTL                  *duration `json:"metadata_ttl,omitempty"`
	SnapshotTTL                  *duration `json:"snapshot_ttl,omitempty"`
	NegativeTTL                  *duration `json:"negative_ttl,omitempty"`
	ReleaseNegativeTTL           *duration `json:"release_negative_ttl,omitempty"`
	UnverifiedReleaseNegativeTTL *duration `json:"unverified_release_negative_ttl,omitempty"`
	NegativeRevalidation         string    `json:"negative_revalidation,omitempty"`
}

type eagerCacheConfig struct {
	MetadataTTL *duration `json:"metadata_ttl,omitempty"`
	SnapshotTTL *duration `json:"snapshot_ttl,omitempty"`
	NegativeTTL *duration `json:"negative_ttl,omitempty"`
}

type normalCachePolicy struct {
	release, metadata, snapshot time.Duration
	negative                    negativePolicy
	mirrorFirstForMisses        bool
}

type eagerCachePolicy struct {
	metadata, snapshot, negative time.Duration
}

func (c *normalCacheConfig) compile() (normalCachePolicy, error) {
	if c == nil {
		c = &normalCacheConfig{}
	}
	if c.NegativeRevalidation != "" && c.NegativeRevalidation != "origin" && c.NegativeRevalidation != "mirror-first" {
		return normalCachePolicy{}, fmt.Errorf("normal_cache.negative_revalidation must be origin or mirror-first")
	}
	for _, option := range []struct {
		name         string
		value        *duration
		zeroDisables bool
	}{
		{"release_ttl", c.ReleaseTTL, false},
		{"metadata_ttl", c.MetadataTTL, false},
		{"snapshot_ttl", c.SnapshotTTL, false},
		{"negative_ttl", c.NegativeTTL, false},
		{"release_negative_ttl", c.ReleaseNegativeTTL, true},
		{"unverified_release_negative_ttl", c.UnverifiedReleaseNegativeTTL, true},
	} {
		if option.value != nil && (!option.zeroDisables || *option.value != 0) && time.Duration(*option.value) < minNormalTTL {
			return normalCachePolicy{}, fmt.Errorf("normal_cache.%s must be at least 24h", option.name)
		}
	}
	return normalCachePolicy{
		release:              ttl(c.ReleaseTTL, 7*24*time.Hour),
		metadata:             ttl(c.MetadataTTL, minNormalTTL),
		snapshot:             ttl(c.SnapshotTTL, minNormalTTL),
		negative:             newNegativePolicy(*c),
		mirrorFirstForMisses: c.NegativeRevalidation == "mirror-first",
	}, nil
}

func (c *eagerCacheConfig) compile() eagerCachePolicy {
	if c == nil {
		c = &eagerCacheConfig{}
	}
	return eagerCachePolicy{
		metadata: ttl(c.MetadataTTL, 5*time.Minute),
		snapshot: ttl(c.SnapshotTTL, time.Minute),
		negative: ttl(c.NegativeTTL, 5*time.Minute),
	}
}

func (r *originResolver) lifetime(m mavenPath, eager bool) time.Duration {
	switch m.kind {
	case mavenMetadata:
		if eager {
			return min(r.normalCache.metadata, r.eagerCache.metadata)
		}
		return r.normalCache.metadata
	case mavenSnapshot:
		if eager {
			return min(r.normalCache.snapshot, r.eagerCache.snapshot)
		}
		return r.normalCache.snapshot
	default:
		return r.normalCache.release
	}
}
