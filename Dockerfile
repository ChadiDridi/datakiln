# Datakiln: server, workers, query workers and the CLI in one image, with the Studio embedded.
#
#   docker build -t datakiln .
#   docker run --rm -p 7070:7070 -v datakiln:/data -e DATAKILN_ADMIN_PASSWORD=... datakiln
#
# The server listens on 0.0.0.0 inside the container: publish it behind a TLS proxy.

FROM node:20-bookworm-slim AS studio
WORKDIR /src/studio
COPY studio/package.json studio/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY studio/ ./
RUN npm run build

FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rustfmt.toml ./
COPY crates/ crates/
COPY --from=studio /src/studio/dist studio/dist
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    # The target cache outlives builds: make sure the workspace's own crates are rebuilt.
    find crates -name '*.rs' -exec touch {} + \
    && cargo build --release --locked --features studio -p datakiln \
    && cp target/release/datakiln /usr/local/bin/datakiln

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tini \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin datakiln \
    && mkdir -p /data && chown datakiln /data
COPY --from=build /usr/local/bin/datakiln /usr/local/bin/datakiln
USER datakiln
WORKDIR /data
ENV DATAKILN_DATA_DIR=/data DATAKILN_BIND=0.0.0.0:7070
VOLUME /data
EXPOSE 7070 5433 7100
ENTRYPOINT ["/usr/bin/tini", "--", "datakiln"]
CMD ["serve"]
