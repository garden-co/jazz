FROM node:24-bookworm-slim
LABEL org.opencontainers.image.source="https://github.com/garden-co/jazz"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --chmod=755 jazz-rivet-linux-x64 /usr/local/bin/jazz-rivet
COPY --chmod=755 start.sh /usr/local/bin/start-jazz
ENTRYPOINT ["/usr/local/bin/start-jazz"]
