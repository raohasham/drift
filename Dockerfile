FROM rust:bookworm AS builder
WORKDIR /build
RUN --mount=type=bind,target=/build \
    --mount=type=secret,id=ca_bundle \
    --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/target \
    if [ -f /run/secrets/ca_bundle ]; then export CARGO_HTTP_CAINFO=/run/secrets/ca_bundle; fi && \
    cargo build --target-dir /target --locked --release && \
    install -m 755 /target/release/drift-server /usr/local/bin/drift-server

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/local/bin/drift-server /usr/local/bin/drift-server
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["drift-server"]
