# Built on the runner's own platform and cross-compiled by Go: much faster than emulating
# arm64 with QEMU.
FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG TARGETOS TARGETARCH
WORKDIR /source
COPY . .
# Dependencies come from vendor/: the build needs no access to the private baseveo-go repo.
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -mod=vendor -trimpath -ldflags="-s -w" -o /out/realtime ./cmd/realtime

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/realtime /realtime
EXPOSE 8003
ENTRYPOINT ["/realtime"]
