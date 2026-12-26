package main

import (
	"net/url"
	"strings"
)

type originHost struct {
	name         string
	resolver     *originResolver
	redirectOnly bool
}

type originNames map[string]originHost

func (names originNames) forHost(host string) originHost {
	return names[origin(httpsHost(host))]
}

type originObject struct {
	host     originHost
	path     string
	exactURL *url.URL
	delivery *originResolver
}

func (o originObject) egress() *originResolver {
	if o.delivery != nil {
		return o.delivery
	}
	return o.host.resolver
}

func (o originObject) mavenPath() mavenPath {
	if o.exactURL != nil {
		return mavenPath{}
	}
	return o.host.resolver.mavenPath(o.path)
}

func (o originObject) cacheKey() string {
	object := o.path
	if o.exactURL != nil {
		object = "delivery-url\x00" + o.exactURL.String()
	}
	return o.host.resolver.objectKeyThrough(object, o.egress().egressScope)
}

func (o originObject) fillKey() string {
	key := o.cacheKey()
	if o.delivery != nil {
		return digest(key + "\x00" + o.delivery.sourceID)
	}
	return key
}

func (o originObject) redirectPolicy(address string) *originResolver {
	if o.delivery != nil && o.delivery.redirects[address] {
		return o.delivery
	}
	if o.host.resolver.redirects[address] {
		return o.host.resolver
	}
	return nil
}

type redirectedObject struct {
	originObject
	hops int
}

func httpsHost(host string) *url.URL {
	return &url.URL{Scheme: "https", Host: host}
}

func (names originNames) redirect(target *url.URL, policy *originResolver) (*redirectedObject, bool) {
	host, found := names[origin(target)]
	if !found || (host.redirectOnly && policy == nil) {
		return nil, false
	}
	object := strings.TrimPrefix(target.Path, "/")
	valid := validPath(object)
	opaque := target.RawPath != "" || target.RawQuery != "" || target.ForceQuery || !valid
	if opaque && policy == nil {
		return nil, true
	}
	root, allowed := host.resolver.matchMavenRoot(object)
	if !allowed || (root != "" && (!valid || !strings.HasPrefix(target.EscapedPath(), "/"+root))) {
		return nil, true
	}
	route := &redirectedObject{originObject: originObject{host: host, path: object}}
	if host.redirectOnly {
		route.delivery = policy
	}
	if opaque {
		exact := *target
		exact.Fragment, exact.RawFragment = "", ""
		route.exactURL = &exact
	}
	return route, true
}
