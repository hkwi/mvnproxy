package main

import (
	"context"
	"net/http"
	"slices"
	"time"
)

type sourcePeerKey struct {
	host, egressScope string
}

func indexSourcePeers(routes originRouting) map[sourcePeerKey][]*originResolver {
	peers := make(map[sourcePeerKey][]*originResolver)
	add := func(host, scope string, r *originResolver) {
		key := sourcePeerKey{host, scope}
		if !slices.Contains(peers[key], r) {
			peers[key] = append(peers[key], r)
		}
	}
	for _, host := range routes.names {
		if !host.redirectOnly {
			add(host.name, host.resolver.egressScope, host.resolver)
		}
	}
	for _, r := range routes.instances {
		for _, mirror := range r.mirrors {
			add(mirror.name, r.egressScope, r)
		}
		for address := range r.redirects {
			if target := routes.names[address]; target.redirectOnly {
				add(target.name, r.egressScope, target.resolver)
			}
		}
	}
	return peers
}

func (p *proxy) reuseSource(ctx context.Context, object originObject, source sourceEndpoint, eager bool) upstreamResult {
	r := object.host.resolver
	scope := object.egress().egressScope
	peers := p.sourcePeers[sourcePeerKey{source.name, scope}]
	if len(peers) < 2 {
		return upstreamResult{}
	}

	url := source.objectURL(object.path)
	target := digest(url.String())
	var hit diskEntry
	var miss absence
	for _, peer := range peers {
		if peer == r {
			continue
		}
		key := peer.objectKeyThrough(object.path, scope)
		var a absence
		var entry diskEntry
		if p.shared != nil {
			snap, err := p.readCache(ctx, peer, key)
			if err != nil {
				if hit.file != nil {
					hit.file.Close()
				}
				return upstreamResult{failure: storageUnavailable}
			}
			a, entry = snap.miss, snap.entry
		} else {
			a, entry = p.negative.peek(key), p.openFor(peer, key)
		}
		if a.Target == target && peer.hasEndpoint(a.Endpoint) && a.CheckedAt.After(miss.CheckedAt) {
			miss = a
		}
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
		life, _ := p.negativeLifetime(ctx, object)
		if eager {
			life = min(life, r.eagerCache.negative)
		}
		if life > 0 && time.Now().Before(miss.CheckedAt.Add(life)) {
			return upstreamResult{
				target: target, endpoint: source.id, checkedAt: miss.CheckedAt, cachedMiss: true,
				mustRevalidate: miss.MustRevalidate,
				failure:        failure{status: http.StatusNotFound},
			}
		}
		return upstreamResult{}
	}

	if hit.file == nil {
		return upstreamResult{}
	}
	if !r.freshPositive(object.mavenPath(), hit.meta, eager) {
		hit.file.Close()
		return upstreamResult{}
	}
	hit.meta.Source = r.sourceID
	hit.meta.Endpoint = source.id
	return upstreamResult{cached: hit, target: target, endpoint: source.id}
}
