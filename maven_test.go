package main

import (
	"testing"
	"time"
)

func TestMavenPathClasses(t *testing.T) {
	r := originResolver{
		mavenPaths:  []string{""},
		normalCache: normalCachePolicy{release: time.Hour, metadata: time.Minute, snapshot: time.Second},
	}
	for _, tc := range []struct {
		path string
		kind mavenPathKind
		ttl  time.Duration
	}{
		{"org/example/widget/1.2/widget-1.2.pom", mavenRelease, time.Hour},
		{"org/example/widget/1.2/widget-1.2-linux.zip.sha256", mavenRelease, time.Hour},
		{"org/example/maven-metadata.xml", mavenMetadata, time.Minute},
		{"org/example/widget/maven-metadata.xml.sha1", mavenMetadata, time.Minute},
		{"org/example/widget/1.3-SNAPSHOT/maven-metadata.xml", mavenMetadata, time.Minute},
		{"org/example/widget/1.3-SNAPSHOT/widget-1.3-20261226.000000-1.jar", mavenSnapshot, time.Second},
		{"org/example/widget-SNAPSHOT/1.2/widget-SNAPSHOT-1.2.jar", mavenRelease, time.Hour},
		{"org/example/widget/1.2/readme.txt", mavenOther, time.Hour},
		{"archetype-catalog.xml", mavenOther, time.Hour},
	} {
		if got := classifyMavenPath(tc.path).kind; got != tc.kind {
			t.Errorf("%s: kind %d, want %d", tc.path, got, tc.kind)
		}
		if got := r.lifetime(r.mavenPath(tc.path), false); got != tc.ttl {
			t.Errorf("%s: TTL %s, want %s", tc.path, got, tc.ttl)
		}
	}
}

func TestMavenPathUsesLongestAllowedRoot(t *testing.T) {
	config := hostConfig{MavenPaths: []string{"/", "/repository/", "/repository/nested/"}}
	roots, err := config.mavenPrefixes()
	if err != nil {
		t.Fatal(err)
	}
	r := originResolver{mavenPaths: roots}
	for _, root := range []string{"", "repository/", "repository/nested/"} {
		m := r.mavenPath(root + object)
		if m.base != root || m.kind != mavenRelease || m.release.groupID() != "org.example" {
			t.Errorf("%q: unexpected Maven path %+v", root+object, m)
		}
	}
}
