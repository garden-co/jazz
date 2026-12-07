# node:24-bookworm-slim, pinned so the image is built from a known base.
FROM node:24-bookworm-slim@sha256:f3690d9da7fcdea20facb2f14f08cbd0f6e442164d8b4bae44f11e850597b48f
LABEL org.opencontainers.image.source="https://github.com/garden-co/jazz"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --chmod=755 jazz-rivet-linux-x64 /usr/local/bin/jazz-rivet
COPY --chmod=755 start.sh /usr/local/bin/start-jazz
ENTRYPOINT ["/usr/local/bin/start-jazz"]
