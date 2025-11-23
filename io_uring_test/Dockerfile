FROM rust:latest AS builder
WORKDIR /app
COPY . .
RUN cargo build --release

FROM scratch
COPY --from=builder /app/target/release/networking_test /networking_test
CMD ["/networking_test"]
