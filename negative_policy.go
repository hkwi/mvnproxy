package main

import (
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"strings"
	"time"
)

type negativePolicy struct {
	ordinary, published, unverified time.Duration
	unverifiedSet                   bool
}

func newNegativePolicy(c normalCacheConfig) negativePolicy {
	return negativePolicy{
		ordinary:      ttl(c.NegativeTTL, minNormalTTL),
		published:     ttl(c.ReleaseNegativeTTL, 48*time.Hour),
		unverified:    ttl(c.UnverifiedReleaseNegativeTTL, 0),
		unverifiedSet: c.UnverifiedReleaseNegativeTTL != nil,
	}
}

func (p *proxy) negativeLifetime(ctx context.Context, target originObject) (time.Duration, bool) {
	policy := target.host.resolver.normalCache.negative
	life, durable := policy.ordinary, false
	if m := target.mavenPath(); m.kind == mavenRelease && (policy.published > 0 || policy.unverifiedSet) {
		if p.hasReleaseEvidence(ctx, target, m) {
			if policy.published > 0 {
				life, durable = policy.published, true
			}
		} else if policy.unverifiedSet {
			life, durable = policy.unverified, true
		}
	}
	return life, durable
}

func (p *proxy) cacheableMiss(ctx context.Context, target originObject, result upstreamResult) (*absence, bool) {
	if result.endpoint == "" || result.target == "" || result.checkedAt.IsZero() {
		return nil, false
	}
	life, durable := p.negativeLifetime(ctx, target)
	until := result.checkedAt.Add(life)
	if life <= 0 || !time.Now().Before(until) {
		return nil, false
	}
	if life > target.host.resolver.normalCache.negative.ordinary {
		p.metrics.negativeExtended.Add(1)
	}
	return &absence{
		CheckedAt: result.checkedAt, Until: until, Endpoint: result.endpoint, Target: result.target,
		MustRevalidate: result.mustRevalidate,
	}, durable
}

func (p *proxy) withStaleMiss(ctx context.Context, host originHost, miss absence, fail failure) failure {
	r := host.resolver
	var reason string
	switch {
	case miss.Until.IsZero():
		reason = "no_cached_entry"
	case !r.hasEndpoint(miss.Endpoint):
		reason = "invalid_cache_endpoint"
	case miss.MustRevalidate:
		reason = "cache_control_requires_revalidation"
	case time.Now().Before(miss.Until):
		reason = "negative_entry_still_fresh"
	default:
		reason = r.staleRefusalUntil(miss.Until, fail)
	}
	host.logStaleDecision(ctx, "negative", http.StatusNotFound, miss.CheckedAt, fail, staleRefusal{reason: reason})
	if reason != "" {
		return fail
	}
	p.metrics.negativeHits.Add(1)
	return failure{status: http.StatusNotFound, stale: true}
}

func (p *proxy) rememberMiss(ctx context.Context, target originObject, key string, result upstreamResult) {
	if a, durable := p.cacheableMiss(ctx, target, result); a != nil {
		p.negative.store(key, *a, durable)
	}
}

func (p *proxy) hasReleaseEvidence(ctx context.Context, target originObject, m mavenPath) bool {
	c := m.release
	var pom struct {
		XMLName  xml.Name `xml:"project"`
		Group    string   `xml:"groupId"`
		Artifact string   `xml:"artifactId"`
		Version  string   `xml:"version"`
		Parent   struct {
			Group   string `xml:"groupId"`
			Version string `xml:"version"`
		} `xml:"parent"`
	}
	if p.readReleaseEvidence(ctx, target, m.base+c.pomPath(), 0, &pom) {
		if pom.Group == "" {
			pom.Group = pom.Parent.Group
		}
		if pom.Version == "" {
			pom.Version = pom.Parent.Version
		}
		if strings.TrimSpace(pom.Group) == c.groupID() && strings.TrimSpace(pom.Artifact) == c.artifact &&
			strings.TrimSpace(pom.Version) == c.version {
			return true
		}
	}
	var metadata struct {
		XMLName  xml.Name `xml:"metadata"`
		Group    string   `xml:"groupId"`
		Artifact string   `xml:"artifactId"`
		Versions []string `xml:"versioning>versions>version"`
	}
	if !p.readReleaseEvidence(ctx, target, m.base+c.metadataPath(), target.host.resolver.normalCache.metadata, &metadata) ||
		strings.TrimSpace(metadata.Group) != c.groupID() || strings.TrimSpace(metadata.Artifact) != c.artifact {
		return false
	}
	for _, v := range metadata.Versions {
		if strings.TrimSpace(v) == c.version {
			return true
		}
	}
	return false
}

func (p *proxy) readReleaseEvidence(ctx context.Context, target originObject, object string, maxAge time.Duration, dest any) bool {
	target.path = object
	snap, err := p.readCache(ctx, target.host.resolver, target.cacheKey())
	entry := snap.entry
	if err != nil || entry.file == nil {
		return false
	}
	defer entry.file.Close()
	const maxEvidenceBytes = 1 << 20
	if !target.host.resolver.accepts(entry.meta) || entry.meta.Length < 1 || entry.meta.Length > maxEvidenceBytes ||
		maxAge > 0 && !isFresh(entry.meta, maxAge) {
		return false
	}
	data, err := io.ReadAll(io.NewSectionReader(entry.file, headerSize, entry.meta.Length))
	return err == nil && xml.Unmarshal(data, dest) == nil
}
