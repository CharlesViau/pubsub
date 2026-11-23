FROM rust:1.99.1-slim-bookworm AS build

WORKDIR /workspace
COPY . .
RUN cargo build --release --locked --bin pubsub

FROM build AS validation

ENV CARGO_PROFILE_DEV_DEBUG=0 \
    CARGO_PROFILE_TEST_DEBUG=0 \
    CARGO_INCREMENTAL=0

RUN cargo test --workspace --locked
RUN cargo bench --bench quic_load --no-run --locked
CMD ["cargo", "test", "--workspace", "--locked"]

FROM debian:bookworm-20261104-slim AS runtime

RUN mkdir -p /run/pubsub
COPY --from=build /workspace/target/release/pubsub /usr/local/bin/pubsub

USER 10001:10001
EXPOSE 5000/udp
STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/pubsub"]
CMD ["--help"]
