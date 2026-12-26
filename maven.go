package main

import (
	"path"
	"strings"
)

type mavenPathKind uint8

const (
	mavenOther mavenPathKind = iota
	mavenRelease
	mavenMetadata
	mavenSnapshot
)

type mavenPath struct {
	kind    mavenPathKind
	release releaseCoordinate
	base    string
}

func (m mavenPath) mutable() bool {
	return m.kind == mavenMetadata || m.kind == mavenSnapshot
}

func classifyMavenPath(object string) mavenPath {
	dir, file := path.Split(object)
	dir = strings.TrimSuffix(dir, "/")
	ga, version := path.Split(dir)
	group, artifact := path.Split(strings.TrimSuffix(ga, "/"))
	coordinate := releaseCoordinate{strings.TrimSuffix(group, "/"), artifact, version}
	if file == "maven-metadata.xml" || strings.HasPrefix(file, "maven-metadata.xml.") {
		if !strings.HasSuffix(version, "-SNAPSHOT") || group == "" {
			coordinate = releaseCoordinate{strings.TrimSuffix(ga, "/"), version, ""}
		}
		return mavenPath{kind: mavenMetadata, release: coordinate}
	}
	if group == "" || artifact == "" || version == "" {
		return mavenPath{kind: mavenOther}
	}
	if strings.HasSuffix(version, "-SNAPSHOT") {
		return mavenPath{kind: mavenSnapshot, release: coordinate}
	}
	suffix, ok := strings.CutPrefix(file, artifact+"-"+version)
	if !ok || len(suffix) <= 1 || (suffix[0] != '.' && suffix[0] != '-') {
		return mavenPath{kind: mavenOther}
	}
	return mavenPath{kind: mavenRelease, release: coordinate}
}

type releaseCoordinate struct {
	groupPath, artifact, version string
}

func (c releaseCoordinate) groupID() string {
	return strings.ReplaceAll(c.groupPath, "/", ".")
}

func (c releaseCoordinate) pomPath() string {
	return c.groupPath + "/" + c.artifact + "/" + c.version + "/" + c.artifact + "-" + c.version + ".pom"
}

func (c releaseCoordinate) metadataPath() string {
	return c.groupPath + "/" + c.artifact + "/maven-metadata.xml"
}
