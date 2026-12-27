package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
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

type serverConfig struct {
	Listen              string                             `json:"listen"`
	CacheDir            string                             `json:"cache_dir"`
	MaxCacheBytes       int64                              `json:"max_cache_bytes"`
	MaxObjectBytes      int64                              `json:"max_object_bytes"`
	MaxEntries          int                                `json:"max_entries"`
	MaxNegative         int                                `json:"max_negative_entries"`
	OriginConcurrent    int                                `json:"origin_concurrency"`
	OriginTCPConns      int                                `json:"origin_tcp_connections"`
	ConnectTimeout      duration                           `json:"connect_timeout"`
	HeaderTimeout       duration                           `json:"header_timeout"`
	FetchTimeout        duration                           `json:"fetch_timeout"`
	QueueTimeout        duration                           `json:"queue_timeout"`
	DefaultCooldown     duration                           `json:"default_cooldown"`
	MaxRedirects        int                                `json:"max_redirects"`
	S3Cache             *s3CacheConfig                     `json:"s3_cache,omitempty"`
	VirtualRepositories map[string]virtualRepositoryConfig `json:"virtual_repositories,omitempty"`
}

type config struct {
	serverConfig
	hosts map[string]*hostConfig
}

const mib = 1 << 20

func defaultConfig() config {
	return config{serverConfig: defaultServerConfig()}
}

func defaultServerConfig() serverConfig {
	listen := os.Getenv("MVNPROXY_LISTEN")
	if listen == "" {
		listen = "127.0.0.1:8080"
	}
	return serverConfig{
		Listen: listen, CacheDir: "cache", MaxCacheBytes: 20 << 30,
		MaxObjectBytes: 512 * mib, MaxEntries: 100000, MaxNegative: 10000,
		OriginConcurrent: 16, OriginTCPConns: 2,
		ConnectTimeout: duration(5 * time.Second),
		HeaderTimeout:  duration(15 * time.Second), FetchTimeout: duration(2 * time.Minute),
		QueueTimeout: duration(3 * time.Second), DefaultCooldown: duration(30 * time.Second),
		MaxRedirects: 5,
	}
}

func decodeOne(r io.Reader, dest any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(dest); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("unexpected data after JSON value")
	}
	return nil
}

func decodeConfig(r io.Reader) (serverConfig, error) {
	c := defaultServerConfig()
	err := decodeOne(r, &c)
	return c, err
}

func (c serverConfig) validate() error {
	if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	if c.CacheDir == "" || c.MaxEntries < 1 || c.MaxNegative < 1 ||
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
	if c.S3Cache != nil {
		return c.S3Cache.validate(c.MaxObjectBytes)
	}
	return nil
}

func secretEnv(option, name string) (string, error) {
	if name == "" {
		return "", nil
	}
	v, ok := os.LookupEnv(name)
	if !ok || v == "" || strings.ContainsAny(v, "\r\n") {
		return "", fmt.Errorf("%s: secret environment variable %q is unset, empty or contains a line break", option, name)
	}
	return v, nil
}

func parseRedirectOrigin(s string) (*url.URL, error) {
	u, err := url.Parse(s)
	if err != nil || !httpURL(u) || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("expected HTTPS URL without credentials, query or fragment")
	}
	if u.Path != "" && u.Path != "/" {
		return nil, errors.New("redirect origin must not have a path")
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
