# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
COPY go.mod go.sum *.go ./
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
      go build -trimpath -buildvcs=false -o /out/mvnproxy . \
    && mkdir -p /rootfs/nexus-data

FROM scratch
LABEL org.opencontainers.image.source="https://github.com/hkwi/mvnproxy"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/mvnproxy /mvnproxy
COPY --from=build --chown=200:200 /rootfs/ /
WORKDIR /nexus-data
USER 200:200
ENV MVNPROXY_LISTEN=0.0.0.0:8081
EXPOSE 8081/tcp
VOLUME ["/nexus-data"]
ENTRYPOINT ["/mvnproxy"]
