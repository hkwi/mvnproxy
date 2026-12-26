package main

import (
	"context"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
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
	p, err := newProxy(context.Background(), c, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	entry, path, ok := p.clientMounts.lookup("/repository/maven-public/" + object)
	if !ok || path != "maven2/"+object || entry.name != centralHost {
		t.Fatalf("Central mount: %+v %q %t", entry, path, ok)
	}
	for _, name := range []string{centralHost, centralAlias} {
		target, obj, ok := p.clientMounts.lookup("/" + name + "/maven2/" + object)
		if !ok || target.name != name || target.resolver != entry.resolver || obj != path {
			t.Fatalf("%s: %+v %q %t", name, target, obj, ok)
		}
		redirect, matched := p.hostNames.redirect(&url.URL{Scheme: "https", Host: name, Path: "/" + path})
		if !matched || redirect == nil || redirect.host != target || redirect.path != path {
			t.Fatalf("redirect from %s: %+v matched=%t", name, redirect, matched)
		}
	}
	r := entry.resolver
	want := []string{"https://maven-central.storage.googleapis.com"}
	if !reflect.DeepEqual(mirrorURLs(r), want) || !r.immutable ||
		!reflect.DeepEqual(r.mavenPaths, []string{"maven2/"}) || len(p.instances) != 1 {
		t.Fatalf("built-in Central: mirrors=%v paths=%v", mirrorURLs(r), r.mavenPaths)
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
	if c, err := loadConfig("", ""); err != nil || c.Listen != "127.0.0.1:8081" || len(c.hosts) != 2 {
		t.Fatalf("implicit server config: listen=%q repos=%v err=%v", c.Listen, c.hosts, err)
	}
	origins := writeTestConfig(t, `{"extra.invalid":{}}`)
	if c, err := loadConfig("", origins); err != nil || c.Listen != "127.0.0.1:8081" || c.hosts["extra.invalid"] == nil {
		t.Fatalf("implicit server config with origins: listen=%q hosts=%v err=%v", c.Listen, c.hosts, err)
	}
	if err := os.WriteFile("config.json", []byte(`{"unknown":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig("", ""); err == nil {
		t.Fatal("invalid implicit config was ignored")
	}
	if _, err := loadConfig("", origins); err == nil {
		t.Fatal("adding an origins file hid an invalid server config")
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
	mounts, _ := testHostRoutes(t, c)
	central, _, _ := mounts.lookup("/central/" + object)
	want := []string{"https://mirror.invalid"}
	if r := central.resolver; r == nil || !reflect.DeepEqual(mirrorURLs(r), want) || r.immutable {
		t.Fatalf("explicit Central options were not used: %+v", central)
	}
	if target, path, ok := mounts.lookup("/central-alias.invalid/maven2/" + object); !ok ||
		target.name != "central-alias.invalid" || target.resolver != central.resolver || path != "maven2/"+object {
		t.Fatalf("explicit alias: %+v %q %t", target, path, ok)
	}
	if target, path, ok := mounts.lookup("/repository/maven-public/" + object); !ok || target.resolver == central.resolver || path != "custom/"+object {
		t.Fatalf("explicit mount: %+v %q %t", target, path, ok)
	}
}

func TestBuiltinCentralYieldsToConfiguredMount(t *testing.T) {
	c, err := loadConfig("", writeTestConfig(t, `{"other.invalid":{"mounts":{"/repository/maven-public":"/custom/"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	mounts, _ := testHostRoutes(t, c)
	central, _, centralOK := mounts.lookup("/repo.maven.apache.org/maven2/" + object)
	other, path, otherOK := mounts.lookup("/repository/maven-public/" + object)
	if !centralOK || !otherOK || central.resolver == other.resolver || path != "custom/"+object {
		t.Fatalf("Central=%+v %t; custom mount=%+v %q %t", central, centralOK, other, path, otherOK)
	}
}

func TestOldRepositorySettingsAreRejected(t *testing.T) {
	for _, key := range []string{"upstreams", "repositories"} {
		t.Run(key, func(t *testing.T) {
			old := writeTestConfig(t, `{"`+key+`":{}}`)
			_, err := loadConfig(old, writeTestConfig(t, `{"origin.invalid":{}}`))
			if err == nil || !strings.Contains(err.Error(), `unknown field "`+key+`"`) {
				t.Fatalf("obsolete field %q: %v", key, err)
			}
		})
	}
}

func TestPoliciesBelongToTheSharedInstance(t *testing.T) {
	c, err := loadConfig("", writeTestConfig(t, `{
		"origin.invalid":{
            "concurrency":3,
            "normal_cache":{"metadata_ttl":"36h","negative_ttl":"72h"},
            "eager_cache":{"metadata_ttl":"2m"}
        },
		"alias.invalid":{"same_as":"origin.invalid"}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	p, err := newProxy(context.Background(), c, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	target, _, ok := p.clientMounts.lookup("/alias.invalid/" + object)
	r := target.resolver
	if !ok || target.name != "alias.invalid" || r != p.hostNames.forHost("origin.invalid").resolver || len(p.instances) != 2 {
		t.Fatalf("host names did not share an instance: %+v", target)
	}
	if r.normalCache.metadata != 36*time.Hour || r.normalCache.negative.ordinary != 72*time.Hour ||
		r.eagerCache.metadata != 2*time.Minute || cap(r.gate.slots) != 3 {
		t.Fatalf("origin policies were not applied: %+v", r)
	}
	if cap(p.hostNames.forHost(centralHost).resolver.gate.slots) != c.OriginConcurrent {
		t.Fatal("origin concurrency setting escaped its own origin")
	}
}

func mirrorURLs(r *originResolver) []string {
	var urls []string
	for _, source := range r.mirrors {
		urls = append(urls, httpsHost(source.name).String())
	}
	return urls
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
	p, err := newProxy(context.Background(), c, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	u := p.hostNames.forHost(centralHost).resolver
	tr := u.transports[0]
	if cap(u.gate.slots) != 5 || tr.MaxConnsPerHost != 3 || tr.MaxIdleConnsPerHost != 3 {
		t.Fatalf("got request limit=%d, connection limit=%d, idle limit=%d", cap(u.gate.slots), tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost)
	}
	invalid, err := loadConfig(writeTestConfig(t, `{"origin_tcp_connections":0}`), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := newProxy(context.Background(), invalid, slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil {
		t.Fatal("zero connection limit was accepted")
	}
}
