# syntax=docker/dockerfile:1
# Local learning image, not a production service image.
FROM rust:1.98.0-bookworm AS rust-build
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates/ crates/
RUN cargo build --release --locked --offline -p stratum-demo -p stratum-admin

FROM node:26.13.0-bookworm-slim AS ui-build
WORKDIR /src/ui
RUN npm install --global pnpm@11.19.0
COPY ui/package.json ui/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile --network-concurrency 4
COPY ui/ ./
RUN pnpm build

FROM rust:1.98.0-bookworm AS dev
WORKDIR /workspace
RUN rustup component add rustfmt clippy
CMD ["cargo", "test", "--workspace", "--all-targets", "--locked", "--offline"]

FROM debian:bookworm-slim AS demo
RUN apt-get update && apt-get install -y --no-install-recommends python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 stratum && useradd --uid 10001 --gid stratum --no-create-home stratum \
    && mkdir /data && chown stratum:stratum /data
COPY --from=rust-build /src/target/release/stratum-demo /src/target/release/stratum-admin /usr/local/bin/
COPY --from=ui-build /src/ui/dist/ /opt/stratum/ui/
COPY tools/container.py /opt/stratum/container.py
COPY LICENSE /opt/stratum/LICENSE
USER 10001:10001
WORKDIR /opt/stratum
EXPOSE 8080
ENTRYPOINT ["python3", "/opt/stratum/container.py"]
