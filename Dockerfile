# Built on the runner's own platform and cross-compiled by Go: much faster than emulating
# arm64 with QEMU.
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH
# The release workflow passes the tag; a local build reports "dev".
ARG VERSION=dev
WORKDIR /source
COPY . .
# Dependencies come from vendor/: the build downloads no module, baseveo-go included.
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -mod=vendor -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/realtime ./cmd/realtime
# The binary contains the vendored modules and Go's standard library, whose licenses require
# their text to come with it.
RUN mkdir -p /out/licenses/go && cp LICENSE /out/licenses/ && cp /usr/local/go/LICENSE /out/licenses/go/ && \
    find vendor -type f \( -iname 'LICENSE*' -o -iname 'COPYING*' -o -iname 'NOTICE*' -o -iname 'PATENTS*' \) \
        ! -name '*.go' -exec cp --parents {} /out/licenses/ \;

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/realtime /realtime
COPY --from=build /out/licenses /licenses
EXPOSE 8003
ENTRYPOINT ["/realtime"]
