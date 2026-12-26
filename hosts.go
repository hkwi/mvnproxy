package main

import (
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
	SameAs            string            `json:"same_as,omitempty"`
	Mirrors           []string          `json:"mirrors,omitempty"`
	Mounts            map[string]string `json:"mounts,omitempty"`
	MavenPaths        []string          `json:"maven_paths,omitempty"`
	RedirectOrigins   []string          `json:"redirect_origins,omitempty"`
	CAFile            string            `json:"ca_file,omitempty"`
	Proxies           []string          `json:"proxies,omitempty"`
	ImmutableReleases bool              `json:"immutable_releases,omitempty"`
}

const (
	centralHost  = "repo.maven.apache.org"
	centralAlias = "repo1.maven.org"
	centralMount = "/repository/maven-public/"
	centralPath  = "/maven2/"
)

func (c config) withBuiltinHosts(hosts map[string]*hostConfig) map[string]*hostConfig {
	if hosts == nil {
		hosts = make(map[string]*hostConfig)
	}
	if _, configured := hosts[centralHost]; !configured {
		if c.hasLegacyCentral() {
			return hosts
		}
		central := &hostConfig{
			Mirrors:    []string{"maven-central.storage.googleapis.com"},
			MavenPaths: []string{centralPath}, ImmutableReleases: true,
		}
		if !c.hasConfiguredCentralMount(hosts) {
			central.Mounts = map[string]string{centralMount: centralPath}
		}
		hosts[centralHost] = central
	}
	if _, configured := hosts[centralAlias]; !configured {
		hosts[centralAlias] = &hostConfig{SameAs: centralHost}
	}
	return hosts
}

func (c config) hasConfiguredCentralMount(hosts map[string]*hostConfig) bool {
	if _, ok := c.Repositories["maven-public"]; ok {
		return true
	}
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

func (c config) hasLegacyCentral() bool {
	isCentral := func(raw string) bool {
		key, err := makeMountKey(raw)
		if err != nil || (key.prefix != "/" && key.prefix != centralPath) {
			return false
		}
		switch key.origin {
		case "https://" + centralHost + ":443", "https://" + centralAlias + ":443",
			"http://" + centralHost + ":80", "http://" + centralAlias + ":80":
			return true
		}
		return false
	}
	for _, repo := range c.Repositories {
		for _, raw := range repo.LegacySourceURLs {
			if isCentral(raw) {
				return true
			}
		}
		for _, name := range repo.Upstreams {
			urls, _ := c.Upstreams[name].orderedSourceURLs()
			for _, source := range urls {
				if isCentral(source.URL) {
					return true
				}
				for _, alias := range source.Aliases {
					if isCentral(alias) {
						return true
					}
				}
			}
		}
	}
	return false
}

func (h hostConfig) hasOptions() bool {
	return len(h.Mirrors)+len(h.Mounts)+len(h.MavenPaths)+len(h.RedirectOrigins)+len(h.Proxies) != 0 ||
		h.CAFile != "" || h.ImmutableReleases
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
		if h.SameAs != "" && h.hasOptions() {
			return nil, fmt.Errorf("%q: same_as cannot be combined with origin options", host)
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
	var hosts map[string]*hostConfig
	if err := decodeOne(r, &hosts); err != nil {
		return nil, err
	}
	if hosts == nil {
		return nil, errors.New("origins must be an object keyed by hostname")
	}
	return hosts, nil
}

func (c *config) addHosts(hosts map[string]*hostConfig) error {
	roots, err := hostRoots(hosts)
	if err != nil {
		return err
	}
	if c.Upstreams == nil {
		c.Upstreams = make(map[string]upstreamConfig)
	}
	if c.Repositories == nil {
		c.Repositories = make(map[string]repoConfig)
	}
	groups := make(map[string][]string)
	for host, root := range roots {
		groups[root] = append(groups[root], host)
	}
	for host, members := range groups {
		h := hosts[host]
		name := "host-" + digest(host)
		if _, exists := c.Upstreams[name]; exists {
			return fmt.Errorf("%q: origin conflicts with an upstream name", host)
		}
		if _, exists := c.Repositories[name]; exists {
			return fmt.Errorf("%q: origin conflicts with a repository name", host)
		}
		seen := make(map[string]bool)
		var aliases []string
		for _, member := range members {
			seen[member] = true
			c.hostMounts = append(c.hostMounts, clientMount{prefix: "/" + member + "/", repository: name, hostEntry: true})
			if member != host {
				aliases = append(aliases, "https://"+member)
			}
		}
		var sources []sourceURL
		for _, mirror := range h.Mirrors {
			if !validHostKey(mirror) || seen[mirror] {
				return fmt.Errorf("%q: invalid, duplicate or equivalent mirror %q", host, mirror)
			}
			seen[mirror] = true
			sources = append(sources, sourceURL{URL: "https://" + mirror})
		}
		sort.Strings(aliases)
		sources = append(sources, sourceURL{URL: "https://" + host, Aliases: aliases, Origin: true})
		var mavenPaths []string
		for _, raw := range h.MavenPaths {
			prefix, ok := directoryPrefix(raw)
			if !ok {
				return fmt.Errorf("%q: invalid Maven path %q", host, raw)
			}
			if prefix != "/" {
				mavenPaths = append(mavenPaths, strings.TrimPrefix(prefix, "/"))
			}
		}
		sort.Slice(mavenPaths, func(i, j int) bool { return len(mavenPaths[i]) > len(mavenPaths[j]) })
		for from, to := range h.Mounts {
			prefix, ok := directoryPrefix(from)
			target, targetOK := directoryPrefix(to)
			if !ok || !targetOK || prefix == "/" {
				return fmt.Errorf("%q: invalid mount %q → %q", host, from, to)
			}
			c.hostMounts = append(c.hostMounts, clientMount{prefix: prefix, repository: name, objectPrefix: strings.TrimPrefix(target, "/")})
		}
		c.Upstreams[name] = upstreamConfig{
			SourceURLs: sources, host: host, CAFile: h.CAFile, Proxies: h.Proxies,
			RedirectOrigins: h.RedirectOrigins, ImmutableReleases: h.ImmutableReleases,
		}
		c.Repositories[name] = repoConfig{Upstreams: []string{name}, host: host, mavenPaths: mavenPaths}
	}
	return nil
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
	prefix, repository, objectPrefix string
	hostEntry                        bool
}

type clientMounts []clientMount

func compileClientMounts(c config) (clientMounts, error) {
	out := append(clientMounts(nil), c.hostMounts...)
	for name, repo := range c.Repositories {
		if repo.host == "" {
			out = append(out, clientMount{prefix: "/repository/" + name + "/", repository: name})
		}
	}
	seen, automatic := make(map[string]bool), make(map[string]bool)
	for _, m := range out {
		if m.hostEntry {
			automatic[m.prefix] = true
		}
	}
	for _, m := range out {
		if seen[m.prefix] {
			return nil, fmt.Errorf("duplicate client mount %q", m.prefix)
		}
		seen[m.prefix] = true
		first, _, _ := strings.Cut(strings.TrimPrefix(m.prefix, "/"), "/")
		if !m.hostEntry && automatic["/"+first+"/"] {
			return nil, fmt.Errorf("mount %q overlaps a host entry", m.prefix)
		}
		switch first {
		case "admin", "healthz", "metrics":
			return nil, fmt.Errorf("reserved client mount %q", m.prefix)
		}
	}
	sort.Slice(out, func(i, j int) bool { return len(out[i].prefix) > len(out[j].prefix) })
	return out, nil
}

func (mounts clientMounts) lookup(path string) (repo, object string, ok bool) {
	for _, m := range mounts {
		if rest, match := strings.CutPrefix(path, m.prefix); match {
			return m.repository, m.objectPrefix + rest, true
		}
	}
	return "", "", false
}
