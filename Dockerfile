# tide — multi-stage build (x86_64 Linux)
#   docker build -t tide:0.1.0 .
#   docker run -d --name tide --network host -v /volume1/docker/tide-data:/data \
#     tide:0.1.0 serve --data-dir /data --listen <tailnet-ip>:7654 --advertise-addr <tailnet-ip>:7654 \
#     --api-listen <tailnet-ip>:8787 --api-token <long-random-token>
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p tide-cli

FROM debian:bookworm-slim
RUN useradd --system --home-dir /data --create-home tide \
    && mkdir -p /data /folders \
    && chown -R tide:tide /data /folders
COPY --from=build /src/target/release/tide /usr/local/bin/tide
COPY --from=build /src/target/release/tidectl /usr/local/bin/tidectl
USER tide
VOLUME ["/data"]
EXPOSE 7654 8787
ENTRYPOINT ["tide"]
CMD ["serve", "--data-dir", "/data"]
