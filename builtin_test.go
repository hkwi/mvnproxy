package main

import (
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func writeTestConfig(t *testing.T, contents string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(file, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestBuiltinCentralWithoutConfig(t *testing.T) {
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(dir); err != nil {
			t.Error(err)
		}
	})

	c, err := loadConfig("", "")
	if err != nil {
		t.Fatal(err)
	}
	mounts, err := compileClientMounts(c)
	if err != nil {
		t.Fatal(err)
	}
	name, path, ok := mounts.lookup("/repository/maven-public/" + object)
	if !ok || path != "maven2/"+object {
		t.Fatalf("Central mount: %q %q %t", name, path, ok)
	}
	for _, host := range []string{"repo.maven.apache.org", "repo1.maven.org"} {
		if repo, obj, ok := mounts.lookup("/" + host + "/maven2/" + object); !ok || repo != name || obj != path {
			t.Fatalf("%s: %q %q %t", host, repo, obj, ok)
		}
	}
	routes, err := compileRepositoryURLs(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		host  string
		alias bool
	}{{"repo.maven.apache.org", false}, {"repo1.maven.org", true}} {
		redirect, matched := routes.lookup(&url.URL{Scheme: "https", Host: tc.host, Path: "/" + path})
		if !matched || redirect == nil || redirect.repository != name || redirect.path != path || redirect.aliasOnly != tc.alias {
			t.Fatalf("redirect from %s: %+v matched=%t", tc.host, redirect, matched)
		}
	}
	up := c.Upstreams[name]
	want := []sourceURL{
		{URL: "https://maven-central.storage.googleapis.com"},
		{URL: "https://repo.maven.apache.org", Origin: true, Aliases: []string{"https://repo1.maven.org"}},
	}
	if !reflect.DeepEqual(up.SourceURLs, want) || !up.ImmutableReleases ||
		!reflect.DeepEqual(c.Repositories[name].mavenPaths, []string{"maven2/"}) || len(c.Repositories) != 1 {
		t.Fatalf("built-in upstream: %+v; repositories: %+v", up, c.Repositories)
	}

	if _, err := loadConfig("config.json", ""); !os.IsNotExist(err) {
		t.Fatalf("explicit missing config: %v", err)
	}
	if _, err := loadConfig("", "origins.json"); !os.IsNotExist(err) {
		t.Fatalf("explicit missing origins: %v", err)
	}
	if err := os.WriteFile("config.json", []byte(`{"listen":"127.0.0.1:8081"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if c, err := loadConfig("", ""); err != nil || c.Listen != "127.0.0.1:8081" || len(c.Repositories) != 1 {
		t.Fatalf("implicit server config: listen=%q repos=%v err=%v", c.Listen, c.Repositories, err)
	}
	if err := os.WriteFile("config.json", []byte(`{"unknown":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig("", ""); err == nil {
		t.Fatal("invalid implicit config was ignored")
	}
}

func TestBuiltinCentralWithOrigins(t *testing.T) {
	c, err := loadConfig("", writeTestConfig(t, `{
		"repo.maven.apache.org":{"mirrors":["mirror.invalid"],"mounts":{"/central/":"/maven2/"}},
		"central-alias.invalid":{"same_as":"repo1.maven.org"},
		"another.invalid":{"mounts":{"/repository/maven-public":"/custom/"}}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	mounts, err := compileClientMounts(c)
	if err != nil {
		t.Fatal(err)
	}
	name, _, _ := mounts.lookup("/central/" + object)
	want := []sourceURL{
		{URL: "https://mirror.invalid"},
		{URL: "https://repo.maven.apache.org", Origin: true, Aliases: []string{"https://central-alias.invalid", "https://repo1.maven.org"}},
	}
	if up := c.Upstreams[name]; !reflect.DeepEqual(up.SourceURLs, want) || up.ImmutableReleases {
		t.Fatalf("explicit Central options were not used: %+v", up)
	}
	if repo, path, ok := mounts.lookup("/central-alias.invalid/maven2/" + object); !ok || repo != name || path != "maven2/"+object {
		t.Fatalf("explicit alias: %q %q %t", repo, path, ok)
	}
	if repo, path, ok := mounts.lookup("/repository/maven-public/" + object); !ok || repo == name || path != "custom/"+object {
		t.Fatalf("explicit mount: %q %q %t", repo, path, ok)
	}
}

func TestBuiltinCentralYieldsToConfiguredMount(t *testing.T) {
	c, err := loadConfig("", writeTestConfig(t, `{"other.invalid":{"mounts":{"/repository/maven-public":"/custom/"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	mounts, err := compileClientMounts(c)
	if err != nil {
		t.Fatal(err)
	}
	central, _, centralOK := mounts.lookup("/repo.maven.apache.org/maven2/" + object)
	other, path, otherOK := mounts.lookup("/repository/maven-public/" + object)
	if !centralOK || !otherOK || central == other || path != "custom/"+object {
		t.Fatalf("Central=%q %t; custom mount=%q %q %t", central, centralOK, other, path, otherOK)
	}
}

func TestBuiltinCentralDoesNotDuplicateLegacyCentral(t *testing.T) {
	c, err := loadConfig(writeTestConfig(t, `{
		"upstreams":{"central":{"source_urls":[
			"https://mirror.invalid/maven2",
			{"url":"https://repo.maven.apache.org/maven2","aliases":["https://repo1.maven.org/maven2"],"origin":true}
		]}},
		"repositories":{"maven-public":{"upstreams":["central"]}}
	}`), writeTestConfig(t, `{}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Upstreams) != 1 || len(c.Repositories) != 1 {
		t.Fatalf("legacy Central configuration was duplicated: %v %v", c.Upstreams, c.Repositories)
	}
	routes, err := compileRepositoryURLs(c)
	if err != nil {
		t.Fatal(err)
	}
	redirect, matched := routes.lookup(&url.URL{Scheme: "https", Host: "repo1.maven.org", Path: "/maven2/" + object})
	if !matched || redirect == nil || redirect.repository != "maven-public" || redirect.path != object {
		t.Fatalf("legacy redirect: %+v matched=%t", redirect, matched)
	}
}

func TestListenDefaultCanBeSetForContainer(t *testing.T) {
	t.Setenv("MVNPROXY_LISTEN", "0.0.0.0:8081")
	origins := writeTestConfig(t, `{}`)
	c, err := loadConfig("", origins)
	if err != nil || c.Listen != "0.0.0.0:8081" {
		t.Fatalf("environment default: listen=%q err=%v", c.Listen, err)
	}
	c, err = loadConfig(writeTestConfig(t, `{"listen":"127.0.0.1:9000"}`), origins)
	if err != nil || c.Listen != "127.0.0.1:9000" {
		t.Fatalf("server override: listen=%q err=%v", c.Listen, err)
	}
}

func TestServerConfigSetsIndependentConnectionLimits(t *testing.T) {
	c, err := loadConfig(writeTestConfig(t, `{"origin_concurrency":5,"origin_tcp_connections":3}`), "")
	if err != nil {
		t.Fatal(err)
	}
	for name, uc := range c.Upstreams {
		u, err := parseUpstream(c, name, uc)
		if err != nil {
			t.Fatal(err)
		}
		tr := u.transports[0]
		if cap(u.gate.slots) != 5 || tr.MaxConnsPerHost != 3 || tr.MaxIdleConnsPerHost != 3 {
			t.Fatalf("got request limit=%d, connection limit=%d, idle limit=%d", cap(u.gate.slots), tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost)
		}
	}
	if _, err := loadConfig(writeTestConfig(t, `{"origin_tcp_connections":0}`), ""); err == nil {
		t.Fatal("zero connection limit was accepted")
	}
}
