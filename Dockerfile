# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY examples ./examples
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN useradd --system --home /var/lib/lumenmq --shell /usr/sbin/nologin lumenmq \
    && mkdir -p /var/lib/lumenmq /etc/lumenmq \
    && chown lumenmq:lumenmq /var/lib/lumenmq
COPY --from=build /src/target/release/lumenmq /usr/local/bin/lumenmq
COPY config.staging.toml /etc/lumenmq/config.toml
USER lumenmq
WORKDIR /var/lib/lumenmq
EXPOSE 9090 9092 9093 8443
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/lumenmq", "--config", "/etc/lumenmq/config.toml"]
