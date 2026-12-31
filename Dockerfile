ARG DOCKER_MIRROR=dockerproxy.net/library

FROM ${DOCKER_MIRROR}/node:22-alpine AS web-builder
WORKDIR /src/webui

COPY webui/package.json webui/package-lock.json ./
ARG NPM_REGISTRY=https://registry.npmmirror.com
RUN npm config set registry "${NPM_REGISTRY}" \
  && npm ci

COPY webui/ ./
RUN npm run build

FROM ${DOCKER_MIRROR}/golang:1.25-alpine AS go-builder
WORKDIR /src

COPY go.mod go.sum ./
COPY third_party/wireguard-go/go.mod ./third_party/wireguard-go/go.mod
COPY third_party/sing-quic/go.mod ./third_party/sing-quic/go.mod
ARG GOPROXY=https://goproxy.cn,direct
RUN GOPROXY="${GOPROXY}" go mod download

COPY . ./
COPY --from=web-builder /src/webui/dist ./webui/dist

ARG VERSION=dev
ARG GIT_COMMIT=unknown
ARG BUILD_TIME=unknown

# Local build contexts exclude .git. Fingerprint the build inputs when no revision was supplied.
RUN set -eu -o pipefail; \
  if [ "$GIT_COMMIT" = unknown ] || [ -z "$GIT_COMMIT" ]; then \
    digest="$(find go.mod go.sum cmd internal third_party webui/embed.go webui/dist -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum)"; \
    GIT_COMMIT="source-${digest%% *}"; \
  fi; \
  if [ "$BUILD_TIME" = unknown ] || [ -z "$BUILD_TIME" ]; then BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)"; fi; \
  CGO_ENABLED=0 go build -trimpath -tags "with_quic with_wireguard with_grpc with_utls with_gvisor" \
  -ldflags="-s -w \
  -X github.com/Resinat/Resin/internal/buildinfo.Version=${VERSION} \
  -X github.com/Resinat/Resin/internal/buildinfo.GitCommit=${GIT_COMMIT} \
  -X github.com/Resinat/Resin/internal/buildinfo.BuildTime=${BUILD_TIME}" \
  -o /out/resin ./cmd/resin

FROM ${DOCKER_MIRROR}/alpine:3.21
# NOTE: Keep this runtime stage in sync with .github/Dockerfile.release.
# GHCR release images are built from .github/Dockerfile.release, not this file.
# Optional Alpine mirror root, e.g. https://mirrors.aliyun.com/alpine.
# Leave empty to keep the base image's repositories.
ARG APK_MIRROR=
RUN if [ -n "${APK_MIRROR}" ]; then \
      sed -i -E "s|https?://dl-cdn.alpinelinux.org/alpine|${APK_MIRROR%/}|g" /etc/apk/repositories; \
    fi \
  && apk add --no-cache ca-certificates tzdata su-exec \
  && addgroup -S resin \
  && adduser -S -G resin -h /var/lib/resin resin \
  && mkdir -p /var/cache/resin /var/lib/resin /var/log/resin \
  && chown -R resin:resin /var/cache/resin /var/lib/resin /var/log/resin

COPY --from=go-builder /out/resin /usr/local/bin/resin
COPY docker/entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

EXPOSE 2260
VOLUME ["/var/cache/resin", "/var/lib/resin", "/var/log/resin"]

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["/usr/local/bin/resin"]
