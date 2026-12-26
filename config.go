package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

type duration time.Duration

func (d *duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New("duration must be a string")
	}
	v, err := time.ParseDuration(s)
	if err != nil || v < 0 {
		return fmt.Errorf("invalid non-negative duration %q", s)
	}
	*d = duration(v)
	return nil
}

type config struct {
	Listen           string                    `json:"listen"`
	CacheDir         string                    `json:"cache_dir"`
	ClientTokenEnv   string                    `json:"client_token_env"`
	AdminTokenEnv    string                    `json:"admin_token_env,omitempty"`
	MaxCacheBytes    int64                     `json:"max_cache_bytes"`
	MaxObjectBytes   int64                     `json:"max_object_bytes"`
	MaxEntries       int                       `json:"max_entries"`
	MaxNegative      int                       `json:"max_negative_entries"`
	MaxFills         int                       `json:"max_fills"`
	OriginConcurrent int                       `json:"origin_concurrency"`
	OriginTCPConns   int                       `json:"origin_tcp_connections"`
	ConnectTimeout   duration                  `json:"connect_timeout"`
	HeaderTimeout    duration                  `json:"header_timeout"`
	FetchTimeout     duration                  `json:"fetch_timeout"`
	QueueTimeout     duration                  `json:"queue_timeout"`
	DefaultCooldown  duration                  `json:"default_cooldown"`
	MaxRedirects     int                       `json:"max_redirects"`
	Upstreams        map[string]upstreamConfig `json:"upstreams"`
	Repositories     map[string]repoConfig     `json:"repositories"`
	hostMounts       []clientMount
}

type upstreamConfig struct {
	SourceURLs                   []sourceURL `json:"source_urls,omitempty"`
	URL                          string      `json:"url"`
	Mirrors                      []string    `json:"mirrors"`
	PreferMirrors                bool        `json:"prefer_mirrors,omitempty"`
	Proxies                      []string    `json:"proxies"`
	RedirectOrigins              []string    `json:"redirect_origins"`
	CAFile                       string      `json:"ca_file"`
	Concurrency                  int         `json:"concurrency"`
	Username                     string      `json:"username"`
	PasswordEnv                  string      `json:"password_env"`
	BearerTokenEnv               string      `json:"bearer_token_env"`
	Include                      []string    `json:"include"`
	Exclude                      []string    `json:"exclude"`
	KnownAbsent                  []string    `json:"known_absent"`
	ImmutableReleases            bool        `json:"immutable_releases,omitempty"`
	NegativeTTL                  *duration   `json:"negative_ttl"`
	ReleaseNegativeTTL           *duration   `json:"release_negative_ttl,omitempty"`
	UnverifiedReleaseNegativeTTL *duration   `json:"unverified_release_negative_ttl,omitempty"`
	host                         string
}

type sourceURL struct {
	URL     string   `json:"url"`
	Aliases []string `json:"aliases,omitempty"`
	Origin  bool     `json:"origin,omitempty"`
}

func (s *sourceURL) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		*s = sourceURL{}
		return json.Unmarshal(b, &s.URL)
	}
	if len(b) == 0 || b[0] != '{' {
		return errors.New("source_urls entries must be a URL string or an object with url")
	}
	type entry sourceURL
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	return d.Decode((*entry)(s))
}

type repoConfig struct {
	LegacySourceURLs []string  `json:"source_urls,omitempty"`
	Upstreams        []string  `json:"upstreams"`
	ReleaseTTL       *duration `json:"release_ttl"`
	MetadataTTL      *duration `json:"metadata_ttl"`
	SnapshotTTL      *duration `json:"snapshot_ttl"`
	StaleIfError     *duration `json:"stale_if_error"`
	host             string
	mavenPaths       []string
}

func (c upstreamConfig) orderedSourceURLs() ([]sourceURL, error) {
	if c.SourceURLs != nil {
		if len(c.SourceURLs) == 0 {
			return nil, errors.New("source_urls must not be empty")
		}
		if c.URL != "" || c.Mirrors != nil || c.PreferMirrors {
			return nil, errors.New("source_urls cannot be combined with url, mirrors or prefer_mirrors")
		}
		return c.SourceURLs, nil
	}
	urls := make([]sourceURL, 0, 1+len(c.Mirrors))
	if !c.PreferMirrors {
		urls = append(urls, sourceURL{URL: c.URL})
	}
	for _, raw := range c.Mirrors {
		urls = append(urls, sourceURL{URL: raw})
	}
	if c.PreferMirrors {
		urls = append(urls, sourceURL{URL: c.URL})
	}
	return urls, nil
}

func (c upstreamConfig) cacheScopeConfig() upstreamConfig {
	c.ImmutableReleases = false
	// Preserve cache identities when an ordered list replaces an equivalent
	// primary URL and fallback list.
	if len(c.SourceURLs) != 0 {
		c.URL = c.SourceURLs[0].URL
		c.Mirrors = nil
		for _, source := range c.SourceURLs[1:] {
			c.Mirrors = append(c.Mirrors, source.URL)
		}
		c.SourceURLs = nil
	}
	return c
}

const mib = 1 << 20

func defaultConfig() config {
	listen := os.Getenv("MVNPROXY_LISTEN")
	if listen == "" {
		listen = "127.0.0.1:8080"
	}
	return config{
		Listen: listen, CacheDir: "cache", MaxCacheBytes: 20 << 30,
		MaxObjectBytes: 512 * mib, MaxEntries: 100000, MaxNegative: 10000,
		MaxFills: 32, OriginConcurrent: 16, OriginTCPConns: 2,
		ConnectTimeout: duration(5 * time.Second),
		HeaderTimeout:  duration(15 * time.Second), FetchTimeout: duration(2 * time.Minute),
		QueueTimeout: duration(3 * time.Second), DefaultCooldown: duration(30 * time.Second),
		MaxRedirects: 5,
	}
}

func readConfig(r io.Reader) (config, error) {
	c, err := decodeConfig(r)
	if err != nil {
		return c, err
	}
	return c, c.validate()
}

func decodeConfig(r io.Reader) (config, error) {
	c := defaultConfig()
	err := decodeOne(r, &c)
	return c, err
}

var validName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func (c config) validate() error {
	if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	if c.CacheDir == "" || c.MaxEntries < 1 || c.MaxNegative < 1 || c.MaxFills < 1 ||
		c.OriginConcurrent < 1 || c.OriginTCPConns < 1 ||
		c.MaxObjectBytes < 1 || c.MaxCacheBytes < headerSize ||
		c.MaxObjectBytes > c.MaxCacheBytes-headerSize {
		return errors.New("invalid cache or concurrency limits")
	}
	if c.MaxRedirects < 0 || c.MaxRedirects > 20 || c.ConnectTimeout <= 0 ||
		c.HeaderTimeout <= 0 || c.FetchTimeout <= 0 || c.FetchTimeout > duration(24*time.Hour) ||
		c.QueueTimeout <= 0 || c.DefaultCooldown <= 0 {
		return errors.New("invalid redirect or timeout limits")
	}
	if len(c.Upstreams) == 0 || len(c.Repositories) == 0 {
		return errors.New("at least one upstream and repository are required")
	}
	if _, err := secret(c.ClientTokenEnv); err != nil {
		return err
	}
	if _, err := secret(c.AdminTokenEnv); err != nil {
		return err
	}
	for name, up := range c.Upstreams {
		if !validName.MatchString(name) || up.Concurrency < 0 {
			return fmt.Errorf("invalid upstream name or concurrency: %q", name)
		}
		if _, err := parseUpstream(c, name, up); err != nil {
			return fmt.Errorf("upstream %q: %w", name, err)
		}
	}
	for name, repo := range c.Repositories {
		if !validName.MatchString(name) || len(repo.Upstreams) == 0 {
			return fmt.Errorf("invalid repository %q", name)
		}
		seen := make(map[string]bool)
		for _, up := range repo.Upstreams {
			if _, ok := c.Upstreams[up]; !ok || seen[up] {
				return fmt.Errorf("repository %q: unknown or duplicate upstream %q", name, up)
			}
			seen[up] = true
		}
	}
	if _, err := compileClientMounts(c); err != nil {
		return err
	}
	_, err := compileRepositoryURLs(c)
	return err
}

func secret(name string) (string, error) {
	if name == "" {
		return "", nil
	}
	v, ok := os.LookupEnv(name)
	if !ok || v == "" || strings.ContainsAny(v, "\r\n") {
		return "", fmt.Errorf("invalid or unset secret environment variable %q", name)
	}
	return v, nil
}

func endpoint(s string, originOnly bool) (*url.URL, error) {
	u, err := url.Parse(s)
	if err != nil || !httpURL(u) || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("expected HTTP(S) URL without credentials, query or fragment")
	}
	if originOnly && u.Path != "" && u.Path != "/" {
		return nil, errors.New("redirect origin must not have a path")
	}
	if !originOnly && u.Path != "" && u.Path != "/" && !validPath(strings.Trim(u.Path, "/")) {
		return nil, errors.New("invalid upstream base path")
	}
	return u, nil
}

func httpURL(u *url.URL) bool {
	return u != nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" &&
		u.Opaque == "" && !strings.Contains(u.Host, "%")
}

func origin(u *url.URL) string {
	h := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	port := u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	return u.Scheme + "://" + net.JoinHostPort(h, port)
}

func validPath(p string) bool {
	if len(p) == 0 || len(p) > 2048 {
		return false
	}
	for _, part := range strings.Split(p, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	for i := range len(p) {
		b := p[i]
		if !(b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9' ||
			strings.ContainsRune("/._-+~@$", rune(b))) {
			return false
		}
	}
	return true
}

func ttl(d *duration, fallback time.Duration) time.Duration {
	if d == nil {
		return fallback
	}
	return time.Duration(*d)
}
