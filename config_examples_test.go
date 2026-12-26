package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
)

func TestFullConfigExamples(t *testing.T) {
	const serverFile, originsFile = "config.full.example.json", "origins.full.example.json"
	read := func(path string, dst any) {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := decodeOne(f, dst); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
	checkKeys := func(path string, fields map[string]json.RawMessage, typ reflect.Type) {
		t.Helper()
		for i := 0; i < typ.NumField(); i++ {
			key, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
			if key == "" || key == "-" {
				continue
			}
			if raw := fields[key]; len(raw) == 0 || string(raw) == "null" {
				t.Errorf("%s: no example value for %q", path, key)
			}
		}
	}

	var server map[string]json.RawMessage
	read(serverFile, &server)
	checkKeys(serverFile, server, reflect.TypeOf(serverConfig{}))

	var origins map[string]map[string]json.RawMessage
	read(originsFile, &origins)
	keys := make(map[string]json.RawMessage)
	for _, host := range origins {
		for key, value := range host {
			keys[key] = value
		}
	}
	checkKeys(originsFile, keys, reflect.TypeOf(hostConfig{}))
	for key, typ := range map[string]reflect.Type{
		"normal_cache": reflect.TypeOf(normalCacheConfig{}),
		"eager_cache":  reflect.TypeOf(eagerCacheConfig{}),
	} {
		var values map[string]json.RawMessage
		if err := json.Unmarshal(keys[key], &values); err != nil {
			t.Fatalf("%s: %s: %v", originsFile, key, err)
		}
		checkKeys(originsFile+":"+key, values, typ)
	}

	t.Setenv("MVNPROXY_EXAMPLE_ORIGIN_BEARER_TOKEN", "example-bearer")
	c, err := loadConfig(serverFile, originsFile)
	if err != nil {
		t.Fatal(err)
	}
	p, err := newProxy(context.Background(), c, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.closeIdleConnections)
}
