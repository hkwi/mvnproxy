# mvnproxy

mvnproxy is a read-only Maven repository cache for Maven and Gradle builds.
It is designed to keep repeated builds fast without sending every cache miss,
redirect, or rate-limited request to Maven Central.

## How it differs

[Nexus Repository](https://github.com/sonatype/nexus-public) is an artifact
manager with hosted, proxy, and group repositories. [Reposilite](https://github.com/dzikoysk/reposilite)
also supports hosting and proxying Maven repositories. mvnproxy focuses on
caching published content: it does not accept uploads, merge group metadata,
or rewrite upstream files. Its Nexus compatibility is for download clients,
not for the Nexus UI, API, or on-disk data format.

- **Mirror-first Central.** Google’s Central mirror is tried first. A normal
  mirror 404 or 410 is cached, not retried against Central. The two official
  Central hostnames share one cache and cooldown. The requested hostname is
  the origin fetch candidate; mvnproxy does not retry via the other name.
  A redirect from another configured repository to Central enters that same
  resolver, rather than bypassing the mirror or its cache.
- **`Retry-After` circuit breaker.** When Central returns HTTP 429, mvnproxy
  stops sending traffic to it until the delay or HTTP date in `Retry-After`.
  Without a valid header, it waits the same amount of time again, measured
  from sending the request to receiving the 429 headers. Local queueing and
  connection setup do not count. If the delay cannot be measured,
  `default_cooldown` applies (30 seconds by default). The same rule applies
  to other upstreams. A request does not sleep through cooldown
  or retry via an equivalent hostname or another egress proxy; an eligible
  independent source or cached response can still serve it. Cooldown state
  is local to each running process.
- **Upstream concurrency control.** Per-upstream and per-destination limits
  cap in-flight requests, including response bodies and redirect hops. This
  bounds HTTP/2 requests across connections, independently of the TCP limit.
- **Streaming cache fills.** Ordinary GETs start receiving data as it is
  downloaded, and concurrent requests for the same file share that transfer.
  Interrupted downloads do not become cache entries.
- **Cache policy based on what changes.** Cached Central releases do not
  expire on a timer, subject to upstream cache directives. Expired Central
  metadata, snapshots, and misses are rechecked at the origin only on demand.
  Operators can opt selected artifacts into earlier origin checks.

## Run the OCI image

The image listens on port **8081** and exposes Central at
**`/repository/maven-public/`**, matching the Nexus download URL convention.

```sh
docker run -d --name mvnproxy \
  -p 127.0.0.1:8081:8081 \
  -v mvnproxy-data:/nexus-data \
  ghcr.io/hkwi/mvnproxy:v0.1.2
```

The image runs as UID/GID `200:200` and stores data under `/nexus-data`. If
you use a bind mount instead of a named volume, make it writable by that
user. Use a fresh directory; do not reuse Nexus Repository storage.
GHCR images support Linux amd64 and arm64. The `main` tag follows the
default branch; pushed `v*` Git tags publish images with the matching tag.
Authenticate to GHCR if the package is private.

Point Gradle's Maven repository URL at
`http://127.0.0.1:8081/repository/maven-public/`. For Maven, add this mirror
under `<mirrors>` in `settings.xml`:

```xml
<mirror>
  <id>mvnproxy</id>
  <mirrorOf>central</mirrorOf>
  <url>http://127.0.0.1:8081/repository/maven-public/</url>
</mirror>
```

Both `/repo.maven.apache.org/maven2/` and `/repo1.maven.org/maven2/` are
alternate entrances to the same cache.

To run from source instead, use `go run .`. The native default is
`127.0.0.1:8080`; use `MVNPROXY_LISTEN` or the server config to change it.

## Configure other repositories

Central is built in. Register extra origins in a JSON file; for example,
[origins.example.json](origins.example.json) adds the Gradle Plugin Portal:

```sh
docker run -d --name mvnproxy \
  -p 127.0.0.1:8081:8081 \
  -v mvnproxy-data:/nexus-data \
  --mount "type=bind,src=$PWD/origins.example.json,dst=/etc/mvnproxy/origins.json,readonly" \
  ghcr.io/hkwi/mvnproxy:v0.1.2 -origins /etc/mvnproxy/origins.json
```

A key such as `"origin.example": {}` exposes `/origin.example/` and
forwards the remaining path to that HTTPS origin. Use `mirrors` for fetch
priority, `same_as` for equivalent hostnames, and `mounts` for extra
client-facing paths. Use `maven_paths` for repository roots below a host
root, such as `/maven2/`. An explicit `repo.maven.apache.org` entry replaces
the built-in host options. An explicit mount can claim the built-in Nexus
path. With `same_as`, both hostnames share settings, counters, and cache.
An origin fetch still uses the hostname in the route, including the hostname
associated with a custom mount or a redirect destination.

Use `-config` with [config.example.json](config.example.json) as a starting
point for server-wide options. `origin_concurrency` defaults to 16 in-flight
HTTP requests per destination and is also the default per-upstream limit.
`origin_tcp_connections` independently defaults to 2 connections per
destination per transport (one transport per upstream and egress setting).
HTTP/2 can multiplex requests over those connections; HTTP/1.1 is limited
to one active request per connection. `queue_timeout` bounds waiting for
an HTTP request slot, not waiting for a TCP connection.

An explicit `listen` overrides the container default. Add `-check-config`
to validate options without starting a listener. Define origins only in
`-origins`; `-config` is for server-wide settings. Config files containing
`upstreams` or `repositories` are rejected. Register origins by hostname and
use `mounts` for any client paths you want to keep.

## Operate the cache

- Keep the service bound to localhost unless you intend to expose it.
  For remote clients, run behind a TLS reverse proxy. Set `client_token_env`
  to the name of a secret environment variable for bearer authentication.
  `GET /healthz` is unauthenticated; `/metrics` uses download authentication.
- When an origin enters cooldown, the warning `upstream circuit breaker opened`
  records the origin and `resume_at` deadline, even when a fallback succeeds.
  `maven_proxy_upstream_responses_total{code,upstream,origin}` counts actual
  upstream responses, including redirect hops, but not requests skipped
  during cooldown. Hostnames sharing an instance use the same `upstream`
  label. `origin` identifies the mirror or hostname actually contacted.
- For comparison with Nexus Community Edition's Usage Center,
  `maven_proxy_repository_requests_24h` counts client requests to repository
  mounts, including cache hits and failed requests but excluding health,
  metrics, and admin endpoints. The rolling window uses minute buckets and
  resets on restart. With Prometheus history, use
  `increase(maven_proxy_repository_requests_total[24h])` across restarts.
  `maven_proxy_cached_components` counts distinct Maven versions by repository
  and GAV in the disk cache, not individual files. Route aliases share a
  count; metadata does not create a component. Entries written before this
  metric was added have no component identity until rewritten and are
  reported in `maven_proxy_cached_unclassified_objects`. Neither metric
  imposes a usage limit.
- A missing file in a known published release is cached for 48 hours by
  default. The proxy requires evidence from the same upstream: a cached POM
  or a fresh version index listing the release. Other misses are cached
  for 5 minutes. This can delay discovery of a just-published release.
- Set `release_negative_ttl`, `unverified_release_negative_ttl`, and
  `negative_ttl` on an origin to tune these policies. `known_absent` skips
  operator-defined path patterns. Use `include` and `exclude` to keep private
  coordinates off public sources.
- Redirects to registered hostnames use their own cache and mirrors. Other
  destinations need to be allowed. Upstream credentials are only sent on
  requests to the selected origin hostname, not to mirrors or cross-origin
  redirect destinations. Outbound connections are direct unless `proxies` is set.
- Use one cache directory per process. The disk cache evicts old entries by
  write time as it reaches its size or entry limit. Budget extra disk space
  for incomplete downloads (up to `max_fills × max_object_bytes`).

### Earlier origin checks

Set `admin_token_env` to the name of a dedicated bearer-token environment
variable to enable `/admin/eager-checks`. GET lists registrations; PUT
adds one and DELETE removes one, both using the same JSON body:

```json
{"group_id":"org.example","artifact_id":"widget"}
```

Omit `group_id` to match the artifact ID in any group. Registrations apply
across repositories. A mirror-derived mutable response or miss can be
checked against the configured origin before expiry; fixed-release hits
and still-fresh origin-confirmed results are unaffected. Registration does
not trigger a fetch on its own.

Keep `cache_dir` on writable persistent storage to retain registrations in
`eager-checks.json`.
