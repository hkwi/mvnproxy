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

func newNegativePolicy(c upstreamConfig) negativePolicy {
	ordinary := ttl(c.NegativeTTL, 5*time.Minute)
	return negativePolicy{
		ordinary:      ordinary,
		published:     ttl(c.ReleaseNegativeTTL, 48*time.Hour),
		unverified:    ttl(c.UnverifiedReleaseNegativeTTL, 0),
		unverifiedSet: c.UnverifiedReleaseNegativeTTL != nil,
	}
}

func (u *upstream) negativeKey(object string) string {
	return digest(u.negativeScope + "\x00" + object)
}

func (p *proxy) rememberMiss(r repository, u *upstream, object, key, endpoint string) {
	policy := u.negative
	if policy.ordinary <= 0 {
		return
	}
	life, durable := policy.ordinary, false
	if m := r.mavenPath(object); m.kind == mavenRelease && (policy.published > 0 || policy.unverifiedSet) {
		if p.hasReleaseEvidence(r, u, m) {
			if policy.published > 0 {
				life, durable = policy.published, true
			}
		} else if policy.unverifiedSet {
			life, durable = policy.unverified, true
		}
	}
	if life <= 0 {
		return
	}
	if life > policy.ordinary {
		p.metrics.negativeExtended.Add(1)
	}
	p.negative.store(key, absence{Until: time.Now().Add(life), Endpoint: endpoint}, durable)
}

func (p *proxy) hasReleaseEvidence(r repository, u *upstream, m mavenPath) bool {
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
	if p.readReleaseEvidence(r, u, m.base+c.pomPath(), 0, &pom) {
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
	if r.metadataTTL <= 0 || !p.readReleaseEvidence(r, u, m.base+c.metadataPath(), r.metadataTTL, &metadata) ||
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

func (p *proxy) readReleaseEvidence(r repository, u *upstream, object string, freshness time.Duration, dest any) bool {
	entry, err := p.cache.open(r.objectKey(object))
	if err != nil {
		return false
	}
	defer entry.file.Close()
	const maxEvidenceBytes = 1 << 20
	if entry.meta.Source != u.name || !r.accepts(entry.meta) || entry.meta.Length < 1 || entry.meta.Length > maxEvidenceBytes ||
		freshness > 0 && !isFresh(entry.meta, freshness) {
		return false
	}
	data, err := io.ReadAll(io.NewSectionReader(entry.file, headerSize, entry.meta.Length))
	return err == nil && xml.Unmarshal(data, dest) == nil
}
