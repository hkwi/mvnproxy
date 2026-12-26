package main

import (
	"net/http"
	"time"
)

type sourcePeerKey struct {
	host, egressScope string
}

func indexSourcePeers(routes originRouting) map[sourcePeerKey][]*originResolver {
	peers := make(map[sourcePeerKey][]*originResolver)
	add := func(host string, r *originResolver) {
		key := sourcePeerKey{host, r.egressScope}
		peers[key] = append(peers[key], r)
	}
	for _, host := range routes.names {
		add(host.name, host.resolver)
	}
	for _, r := range routes.instances {
		for _, mirror := range r.mirrors {
			add(mirror.name, r)
		}
	}
	return peers
}

func (p *proxy) reuseSource(r *originResolver, source sourceEndpoint, object string, eager bool) upstreamResult {
	peers := p.sourcePeers[sourcePeerKey{source.name, r.egressScope}]
	if len(peers) < 2 {
		return upstreamResult{}
	}

	url := source.objectURL(object)
	target := digest(url.String())
	var hit diskEntry
	var miss absence
	for _, peer := range peers {
		if peer == r {
			continue
		}
		key := peer.objectKey(object)
		a := p.negative.peek(key)
		if a.Target == target && peer.hasEndpoint(a.Endpoint) && a.CheckedAt.After(miss.CheckedAt) {
			miss = a
		}
		entry := p.openFor(peer, key)
		if entry.file == nil {
			continue
		}
		if entry.meta.Target != target || !entry.meta.StoredAt.After(hit.meta.StoredAt) {
			entry.file.Close()
			continue
		}
		if hit.file != nil {
			hit.file.Close()
		}
		hit = entry
	}

	eager = eager && source.id == r.authority.id
	if !miss.CheckedAt.IsZero() && !miss.CheckedAt.Before(hit.meta.StoredAt) {
		if hit.file != nil {
			hit.file.Close()
		}
		life, _ := p.negativeLifetime(r, object)
		if eager {
			life = min(life, r.eagerCache.negative)
		}
		if life > 0 && time.Now().Before(miss.CheckedAt.Add(life)) {
			return upstreamResult{
				target: target, endpoint: source.id, checkedAt: miss.CheckedAt, cachedMiss: true,
				failure: failure{status: http.StatusNotFound},
			}
		}
		return upstreamResult{}
	}

	if hit.file == nil {
		return upstreamResult{}
	}
	if !r.freshPositive(r.mavenPath(object), hit.meta, eager) {
		hit.file.Close()
		return upstreamResult{}
	}
	hit.meta.Source = r.sourceID
	hit.meta.Endpoint = source.id
	return upstreamResult{cached: hit, target: target, endpoint: source.id}
}
