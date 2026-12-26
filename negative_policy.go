package main

import (
	"encoding/xml"
	"io"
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

func (p *proxy) negativeLifetime(target originObject) (time.Duration, bool) {
	policy := target.host.resolver.normalCache.negative
	life, durable := policy.ordinary, false
	if m := target.mavenPath(); m.kind == mavenRelease && (policy.published > 0 || policy.unverifiedSet) {
		if p.hasReleaseEvidence(target, m) {
			if policy.published > 0 {
				life, durable = policy.published, true
			}
		} else if policy.unverifiedSet {
			life, durable = policy.unverified, true
		}
	}
	return life, durable
}

func (p *proxy) rememberMiss(target originObject, key string, result upstreamResult) {
	if result.endpoint == "" || result.target == "" || result.checkedAt.IsZero() {
		return
	}
	life, durable := p.negativeLifetime(target)
	until := result.checkedAt.Add(life)
	if life <= 0 || !time.Now().Before(until) {
		return
	}
	if life > target.host.resolver.normalCache.negative.ordinary {
		p.metrics.negativeExtended.Add(1)
	}
	p.negative.store(key, absence{
		CheckedAt: result.checkedAt, Until: until, Endpoint: result.endpoint, Target: result.target,
	}, durable)
}

func (p *proxy) hasReleaseEvidence(target originObject, m mavenPath) bool {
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
	if p.readReleaseEvidence(target, m.base+c.pomPath(), 0, &pom) {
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
	if !p.readReleaseEvidence(target, m.base+c.metadataPath(), target.host.resolver.normalCache.metadata, &metadata) ||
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

func (p *proxy) readReleaseEvidence(target originObject, object string, maxAge time.Duration, dest any) bool {
	target.path = object
	entry, err := p.cache.open(target.cacheKey())
	if err != nil {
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
