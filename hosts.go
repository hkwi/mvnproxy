package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

type hostConfig struct {
	SameAs             string             `json:"same_as,omitempty"`
	InstanceID         string             `json:"instance_id,omitempty"`
	Mirrors            []string           `json:"mirrors,omitempty"`
	Mounts             map[string]string  `json:"mounts,omitempty"`
	MavenPaths         []string           `json:"maven_paths,omitempty"`
	RedirectOrigins    []string           `json:"redirect_origins,omitempty"`
	CAFile             string             `json:"ca_file,omitempty"`
	Proxies            []string           `json:"proxies,omitempty"`
	ImmutableReleases  bool               `json:"immutable_releases,omitempty"`
	Include            []string           `json:"include,omitempty"`
	Exclude            []string           `json:"exclude,omitempty"`
	KnownAbsent        []string           `json:"known_absent,omitempty"`
	NormalCache        *normalCacheConfig `json:"normal_cache,omitempty"`
	EagerCache         *eagerCacheConfig  `json:"eager_cache,omitempty"`
	StaleIfError       *duration          `json:"stale_if_error,omitempty"`
	StaleIfRateLimited *duration          `json:"stale_if_rate_limited,omitempty"`
}

const (
	centralHost  = "repo.maven.apache.org"
	centralAlias = "repo1.maven.org"
	centralMount = "/repository/maven-public/"
	centralPath  = "/maven2/"
)

func withBuiltinHosts(hosts map[string]*hostConfig) map[string]*hostConfig {
	if hosts == nil {
		hosts = make(map[string]*hostConfig)
	}
	if _, configured := hosts[centralHost]; !configured {
		central := &hostConfig{
			Mirrors:    []string{"maven-central.storage.googleapis.com"},
			MavenPaths: []string{centralPath}, ImmutableReleases: true,
		}
		if !hasConfiguredCentralMount(hosts) {
			central.Mounts = map[string]string{centralMount: centralPath}
		}
		hosts[centralHost] = central
	}
	if _, configured := hosts[centralAlias]; !configured {
		hosts[centralAlias] = &hostConfig{SameAs: centralHost}
	}
	return hosts
}

func hasConfiguredCentralMount(hosts map[string]*hostConfig) bool {
	for _, host := range hosts {
		if host == nil {
			continue
		}
		for path := range host.Mounts {
			if prefix, ok := directoryPrefix(path); ok && prefix == centralMount {
				return true
			}
		}
	}
	return false
}

var dnsLabel = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

func validHostKey(key string) bool {
	host := key
	if strings.Contains(key, ":") {
		var port string
		var err error
		host, port, err = net.SplitHostPort(key)
		n, numErr := strconv.Atoi(port)
		if err != nil || numErr != nil || n < 1 || n > 65535 || n == 443 || port != strconv.Itoa(n) {
			return false
		}
	}
	if len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if !dnsLabel.MatchString(label) {
			return false
		}
	}
	return true
}

func hostRoots(hosts map[string]*hostConfig) (map[string]string, error) {
	roots := make(map[string]string, len(hosts))
	for host, h := range hosts {
		if !validHostKey(host) || h == nil {
			return nil, fmt.Errorf("invalid origin key or options for %q", host)
		}
	}
	for host := range hosts {
		var chain []string
		seen := make(map[string]bool)
		target := host
		for roots[target] == "" {
			if seen[target] {
				return nil, fmt.Errorf("same_as cycle starting at %q", host)
			}
			h := hosts[target]
			if h == nil {
				return nil, fmt.Errorf("%q: unknown same_as target %q", host, target)
			}
			chain = append(chain, target)
			seen[target] = true
			if h.SameAs == "" {
				roots[target] = target
				break
			}
			target = h.SameAs
		}
		for _, member := range chain {
			roots[member] = roots[target]
		}
	}
	return roots, nil
}

func readHosts(r io.Reader) (map[string]*hostConfig, error) {
	var entries map[string]json.RawMessage
	if err := decodeOne(r, &entries); err != nil {
		return nil, err
	}
	if entries == nil {
		return nil, errors.New("origins must be an object keyed by hostname")
	}
	hosts := make(map[string]*hostConfig, len(entries))
	for name, raw := range entries {
		var h *hostConfig
		if err := decodeOne(bytes.NewReader(raw), &h); err != nil {
			return nil, fmt.Errorf("origin %q: %w", name, err)
		}
		if h == nil {
			return nil, fmt.Errorf("invalid origin options for %q", name)
		}
		if h.SameAs != "" {
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(raw, &fields); err != nil {
				return nil, err
			}
			if len(fields) != 1 {
				return nil, fmt.Errorf("%q: same_as cannot be combined with origin options", name)
			}
		}
		hosts[name] = h
	}
	return hosts, nil
}

type originRouting struct {
	instances []*originResolver
	names     originNames
	mounts    clientMounts
}

type originIdentity struct {
	cacheKey, sourceID, authorityID string
}

func identifyOrigin(anchor, instanceID string) originIdentity {
	if instanceID != "" {
		key := digest("origin-instance-v1\x00" + instanceID)
		return originIdentity{
			cacheKey: key, sourceID: "instance-" + key,
			authorityID: digest("origin-authority-v1\x00" + key),
		}
	}
	return originIdentity{
		cacheKey: digest("host-v1\x00" + anchor), sourceID: "host-" + digest(anchor),
		authorityID: digest(httpsHost(anchor).String()),
	}
}

func compileOrigins(c serverConfig, hosts map[string]*hostConfig) (originRouting, error) {
	roots, err := hostRoots(hosts)
	if err != nil {
		return originRouting{}, err
	}
	routes := originRouting{names: make(originNames, len(roots))}
	anchors := make(map[string]string)
	for name, root := range roots {
		if anchor := anchors[root]; anchor == "" || name < anchor {
			anchors[root] = name
		}
	}
	instanceIDs := make(map[string]string)
	for root, anchor := range anchors {
		options := *hosts[root]
		if id := options.InstanceID; id != "" {
			if !dnsLabel.MatchString(id) {
				return originRouting{}, fmt.Errorf("origin %q: instance_id %q must be a lowercase DNS label", root, id)
			}
			if other, exists := instanceIDs[id]; exists {
				return originRouting{}, fmt.Errorf("origins %q and %q have duplicate instance_id %q; use same_as to share an instance", other, root, id)
			}
			instanceIDs[id] = root
		}
		identity := identifyOrigin(anchor, options.InstanceID)
		r, err := buildOrigin(c, root, options, roots, identity)
		if err != nil {
			return originRouting{}, fmt.Errorf("origin %q: %w", root, err)
		}
		r.metricName = "host:" + anchor
		routes.instances = append(routes.instances, r)
		routes.names[origin(httpsHost(root))] = originHost{name: root, resolver: r}
	}
	seen := make(map[string]bool)
	for name, root := range roots {
		prefix := "/" + name + "/"
		if reservedMount(name) {
			return originRouting{}, fmt.Errorf("reserved client mount %q", prefix)
		}
		route := originHost{name: name, resolver: routes.names.forHost(root).resolver}
		address := origin(httpsHost(name))
		routes.names[address] = route
		route.resolver.allowed[address] = true
		routes.mounts = append(routes.mounts, clientMount{prefix: prefix, target: route})
		seen[prefix] = true
	}
	for name, h := range hosts {
		for from, to := range h.Mounts {
			prefix, ok := directoryPrefix(from)
			target, targetOK := directoryPrefix(to)
			if !ok || !targetOK || prefix == "/" {
				return originRouting{}, fmt.Errorf("%q: invalid mount %q → %q", name, from, to)
			}
			if seen[prefix] {
				return originRouting{}, fmt.Errorf("duplicate client mount %q", prefix)
			}
			first, _, _ := strings.Cut(strings.TrimPrefix(prefix, "/"), "/")
			if roots[first] != "" {
				return originRouting{}, fmt.Errorf("mount %q overlaps a host entry", prefix)
			}
			if reservedMount(first) {
				return originRouting{}, fmt.Errorf("reserved client mount %q", prefix)
			}
			seen[prefix] = true
			routes.mounts = append(routes.mounts, clientMount{
				prefix: prefix, target: routes.names.forHost(name), objectPrefix: strings.TrimPrefix(target, "/"),
			})
		}
	}
	for _, source := range routes.instances {
		for address := range source.redirects {
			if _, found := routes.names[address]; found {
				continue
			}
			name := strings.TrimSuffix(strings.TrimPrefix(address, "https://"), ":443")
			r, err := buildOrigin(c, name, hostConfig{}, roots, identifyOrigin(name, ""))
			if err != nil {
				return originRouting{}, fmt.Errorf("redirect origin %q: %w", name, err)
			}
			r.metricName = "host:" + name
			r.allowed[address] = true
			routes.instances = append(routes.instances, r)
			routes.names[address] = originHost{name: name, resolver: r, redirectOnly: true}
		}
	}
	sort.Slice(routes.mounts, func(i, j int) bool { return len(routes.mounts[i].prefix) > len(routes.mounts[j].prefix) })
	return routes, nil
}

func reservedMount(first string) bool {
	return first == eagerChecksName || first == "healthz" || first == "metrics"
}

func (h hostConfig) mavenPrefixes() ([]string, error) {
	if h.MavenPaths == nil {
		return []string{""}, nil
	}
	if len(h.MavenPaths) == 0 {
		return nil, errors.New("maven_paths must contain at least one repository root")
	}
	paths := make([]string, 0, len(h.MavenPaths))
	for _, raw := range h.MavenPaths {
		prefix, ok := directoryPrefix(raw)
		if !ok {
			return nil, fmt.Errorf("invalid maven_paths entry %q", raw)
		}
		paths = append(paths, strings.TrimPrefix(prefix, "/"))
	}
	sort.Slice(paths, func(i, j int) bool { return len(paths[i]) > len(paths[j]) })
	return paths, nil
}

func directoryPrefix(raw string) (string, bool) {
	if raw == "/" {
		return raw, true
	}
	if !strings.HasPrefix(raw, "/") {
		return "", false
	}
	path := strings.TrimSuffix(strings.TrimPrefix(raw, "/"), "/")
	return "/" + path + "/", validPath(path)
}

type clientMount struct {
	prefix, objectPrefix string
	target               originHost
}

type clientMounts []clientMount

func (mounts clientMounts) lookup(path string) (originHost, string, bool) {
	for _, m := range mounts {
		if rest, match := strings.CutPrefix(path, m.prefix); match {
			return m.target, m.objectPrefix + rest, true
		}
	}
	return originHost{}, "", false
}
