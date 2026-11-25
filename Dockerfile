ARG RUST_IMAGE=rust:1.90.0-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim
FROM ${RUST_IMAGE} AS build
WORKDIR /work/source
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY tests ./tests
RUN cargo build --offline --locked --release && cargo test --offline --locked

FROM ${RUNTIME_IMAGE}
COPY --from=build /work/source/target/release/walweave /usr/local/bin/walweave
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/walweave"]
CMD ["serve", "--db", "/data/store", "--socket", "/data/walweave.sock"]
