# Maven Cache Proxy

A read-only Maven/Gradle cache, not a hosted repository or a Nexus Group metadata merger.

```sh
go run .
```

An entry `"origin.example": {}` creates `/origin.example/` and proxies its
remaining path to that registered HTTPS origin. Add `mirrors` to the host
to try them before the origin. `same_as` exposes another hostname without
making it a fetch candidate. `mounts` maps extra local path prefixes to
origin path prefixes, so all routes to the same origin path share one cache.
For scoped Maven policies, `maven_paths` identifies Maven repository roots
below the host root (such as `/maven2/`).

Maven Central works without a config file at
`/repo.maven.apache.org/maven2/`, `/repo1.maven.org/maven2/` and
`/repository/maven-public/` on `http://127.0.0.1:8080`.
Add `-origins origins.example.json` to enable the Gradle Plugin Portal.
An explicit `repo.maven.apache.org` entry replaces the built-in host options.
The built-in Nexus-compatible path is not added if another repository or host already defines it.
Add `-config` to set server options. An existing legacy Central repository is
kept in place rather than duplicated.
For remote clients, run behind a TLS
reverse proxy and set `client_token_env` to the name of a secret environment variable
if clients are to authenticate with a bearer token. GET `/healthz` is unauthenticated;
`/metrics` uses the same authentication as downloads. Validate with `-check-config`.

## Policy

- A repository tries its `upstreams` in order. Each upstream's `source_urls`
  list gives its base URLs in fetch order, with the preferred mirror first.
  A URL object with `url` and `aliases` adds redirect matches without adding
  fetch candidates. Use one fetch URL for equivalent endpoints. Built-in Central
  prefers Google's Maven Central mirror, then uses one official Central URL.
  Maven metadata and checksum files are proxied without merging or rewriting. Use upstream
  `include` and `exclude` path regexes to keep private coordinates off public sources.
- `proxies` is a list per upstream. Its default is `["direct"]`. Entries can be
  `direct`, `env` (standard HTTP proxy environment), an HTTP(S) proxy URL, or
  `env:VARIABLE_NAME` containing such a URL. The next egress is tried only on a
  transport failure, not on an HTTP response. Use `ca_file` for additional trust
  roots and either `username` + `password_env` or `bearer_token_env` for upstream auth.
- Upstream and origin concurrency count in-flight HTTP requests, including
  bodies. HTTPS uses HTTP/2 when negotiated. Each redirect hop is scheduled
  against its destination origin; list permitted additional origins in
  `redirect_origins`. Credentials are not forwarded to a different origin.
  With `source_urls`, a 429 cools down that source and the responding origin,
  but a later source on an independent origin can still serve the request.
  A 429 is never retried through an alias or another egress proxy.
  Legacy `url`/`mirrors` share a logical-upstream cooldown. Requests do not
  sleep for `Retry-After`; cooldowns are held in memory.
- Redirect targets inside any configured `source_urls` use that repository's
  normal resolver. Both official Central hostnames use the same cache and
  fetch order. Ambiguous matches,
  query strings on matched URLs, and loops are rejected. Other destinations
  still need an allowed origin. Neither the redirect response nor a duplicate
  under the original path is stored.
- A 404 or 410 ends a normal mirror lookup. GET caches this result per upstream
  and path. If a source is marked `"origin": true`, an expired negative or
  mutable positive entry is checked against that origin on the next request
  for the file itself. No polling or metadata probes are added. Upstreams
  marked `immutable_releases` serve cached fixed releases without time-based
  freshness checks, subject to upstream cache directives. Published release files use
  `release_negative_ttl` (48h), regardless of extension or POM packaging. The
  proxy must already have evidence of that version from the same upstream:
  its POM or a fresh Maven version index listing the version. Classifying a
  miss makes no additional upstream requests.
- SNAPSHOTs, metadata, and unverified releases use `negative_ttl` (5m).
  Override unverified release files separately with
  `unverified_release_negative_ttl` if delaying discovery of new releases
  is acceptable. The release policy overrides survive restarts and take
  eviction priority over ordinary misses. Hits do not extend expiry.
  Set `release_negative_ttl: "0s"` to disable its override or
  `negative_ttl: "0s"` to disable caching misses entirely.
- Use `known_absent` path regexes for authoritative operator rules. For
  example, `^org/example/widget/1/widget-1[.]module$` skips a permanently
  absent sidecar without any GET to that upstream.
- Use a dedicated cache directory for each process. Committed entries are
  evicted oldest-write-first by bytes/count. Allow additional space for up to
  `max_fills × max_object_bytes` in-progress data. Incomplete transfers do
  not become cache entries. Changing upstream access credentials or readership
  may require clearing that cache directory before restart.

## Eager checks API

Set `admin_token_env` to the name of a dedicated bearer-token environment
variable to enable `/admin/eager-checks`. GET lists registrations; PUT adds
and DELETE removes one using the same JSON body:

```json
{"group_id":"org.example","artifact_id":"widget"}
```

Registrations apply across repositories; omit `group_id` to match the artifact
ID in any group. Existing registrations are loaded with their old repository
scopes removed. Registered artifacts still use the same repository URL, cache
and mirror order. Only a mirror-derived mutable response or missing file is
checked with the configured origin before its usual TTL. Without a configured
origin, the registration does not change upstream behavior.
Origin-confirmed results are reused within their TTL and fixed-release hits
are unaffected. Registration does not trigger any fetch by itself.
