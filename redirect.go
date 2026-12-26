package main

import (
	"net/url"
	"strings"
)

type originHost struct {
	name     string
	resolver *originResolver
}

type originNames map[string]originHost

func (names originNames) forHost(host string) originHost {
	return names[origin(httpsHost(host))]
}

type redirectedObject struct {
	host originHost
	path string
	hops int
}

func httpsHost(host string) *url.URL {
	return &url.URL{Scheme: "https", Host: host}
}

func (names originNames) redirect(target *url.URL) (*redirectedObject, bool) {
	host, registered := names[origin(target)]
	if !registered {
		return nil, false
	}
	path := strings.TrimPrefix(target.Path, "/")
	if target.RawPath != "" || target.RawQuery != "" || target.ForceQuery || !validPath(path) {
		return nil, true
	}
	if _, allowed := host.resolver.matchMavenRoot(path); !allowed {
		return nil, true
	}
	return &redirectedObject{host: host, path: path}, true
}
