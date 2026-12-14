FROM golang:1.26.8 AS source
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/

FROM source AS build
RUN go build -mod=readonly -trimpath -buildvcs=false -o /out/zerohome ./cmd/zerohome

FROM alpine:3.23.3 AS runtime
RUN addgroup -g 10001 zerohome \
    && adduser -D -H -u 10001 -G zerohome zerohome
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/zerohome /usr/local/bin/zerohome
ENV HOST=0.0.0.0 PORT=8000
USER 10001:10001
EXPOSE 8000
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/zerohome"]

# Opt-in tooling for internal media experiments; this does not enable routes.
FROM mwader/static-ffmpeg:8.0.1@sha256:9a4bf2b7915ef1c4d725a176159438146b68485cc613bf6662e2786c661cd16d AS ffmpeg
FROM runtime AS media-test
COPY --from=ffmpeg /ffmpeg /ffprobe /usr/local/bin/

FROM source AS worker-build
RUN go build -mod=readonly -trimpath -buildvcs=false -o /out/zerohome-media-worker ./cmd/zerohome-media-worker

# Requires inherited pipes and a private writable /tmp; see docs/media-worker.md.
FROM scratch AS media-worker
COPY --from=ffmpeg /ffmpeg /usr/bin/ffmpeg
COPY --from=worker-build /out/zerohome-media-worker /usr/local/bin/zerohome-media-worker
USER 10001:10001
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/zerohome-media-worker"]

# Keep the normal build independent of the optional FFmpeg image.
FROM runtime AS local-test
# Check the Compose probe applet as the runtime user without making a request.
RUN busybox --list | grep -qx wget
