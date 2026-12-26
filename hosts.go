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
	SameAs                       string            `json:"same_as,omitempty"`
	Mirrors                      []string          `json:"mirrors,omitempty"`
	Mounts                       map[string]string `json:"mounts,omitempty"`
	MavenPaths                   []string          `json:"maven_paths,omitempty"`
	RedirectOrigins              []string          `json:"redirect_origins,omitempty"`
	CAFile                       string            `json:"ca_file,omitempty"`
	Proxies                      []string          `json:"proxies,omitempty"`
	ImmutableReleases            bool              `json:"immutable_releases,omitempty"`
	Concurrency                  int               `json:"concurrency,omitempty"`
	Username                     string            `json:"username,omitempty"`
	PasswordEnv                  string            `json:"password_env,omitempty"`
	BearerTokenEnv               string            `json:"bearer_token_env,omitempty"`
	Include                      []string          `json:"include,omitempty"`
	Exclude                      []string          `json:"exclude,omitempty"`
	KnownAbsent                  []string          `json:"known_absent,omitempty"`
	ReleaseTTL                   *duration         `json:"release_ttl,omitempty"`
	MetadataTTL                  *duration         `json:"metadata_ttl,omitempty"`
	SnapshotTTL                  *duration         `json:"snapshot_ttl,omitempty"`
	StaleIfError                 *duration         `json:"stale_if_error,omitempty"`
	NegativeTTL                  *duration         `json:"negative_ttl,omitempty"`
	ReleaseNegativeTTL           *duration         `json:"release_negative_ttl,omitempty"`
	UnverifiedReleaseNegativeTTL *duration         `json:"unverified_release_negative_ttl,omitempty"`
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

func compileOrigins(c serverConfig, hosts map[string]*hostConfig) (originRouting, error) {
	roots, err := hostRoots(hosts)
	if err != nil {
		return originRouting{}, err
	}
	routes := originRouting{names: make(originNames, len(roots))}
	for name, root := range roots {
		if name != root {
			continue
		}
		r, err := buildOrigin(c, name, *hosts[name], roots)
		if err != nil {
			return originRouting{}, fmt.Errorf("origin %q: %w", name, err)
		}
		routes.instances = append(routes.instances, r)
		routes.names[origin(httpsHost(name))] = originHost{name: name, resolver: r}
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
	sort.Slice(routes.mounts, func(i, j int) bool { return len(routes.mounts[i].prefix) > len(routes.mounts[j].prefix) })
	return routes, nil
}

func reservedMount(first string) bool {
	return first == "admin" || first == "healthz" || first == "metrics"
}

func (h hostConfig) mavenPrefixes() ([]string, error) {
	var paths []string
	for _, raw := range h.MavenPaths {
		prefix, ok := directoryPrefix(raw)
		if !ok {
			return nil, fmt.Errorf("invalid Maven path %q", raw)
		}
		if prefix != "/" {
			paths = append(paths, strings.TrimPrefix(prefix, "/"))
		}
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
