# tide — multi-stage build (x86_64 Linux)
#   docker build -t tide:0.1.0 .
#   docker run -d --name tide --network host -v /volume1/docker/tide-data:/data \
#     tide:0.1.0 serve --data-dir /data --listen <tailnet-ip>:7654 --advertise-addr <tailnet-ip>:7654 \
#     --api-listen <tailnet-ip>:8787 --api-token <long-random-token>
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
# BuildKit keeps the optional trusted CA bundle out of image layers.
RUN --mount=type=secret,id=cargo_ca \
    --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    set -eu; \
    if [ -f /run/secrets/cargo_ca ]; then export CARGO_HTTP_CAINFO=/run/secrets/cargo_ca; fi; \
    cargo build --release --locked -p tide-cli; \
    mkdir -p /out; cp target/release/tide target/release/tidectl /out/

FROM debian:bookworm-slim
RUN useradd --system --home-dir /data --create-home tide \
    && mkdir -p /data /folders \
    && chown -R tide:tide /data /folders
COPY --from=build /out/ /usr/local/bin/
USER tide
VOLUME ["/data"]
EXPOSE 7654 8787
ENTRYPOINT ["tide"]
CMD ["serve", "--data-dir", "/data"]
