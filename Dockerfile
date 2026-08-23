# 编译器版本刻意用滚动 tag: Cargo.lock 里的传递依赖 (toml_edit / icu_* 等)
# 会不断上抬 MSRV，锁死具体版本只会在下次 cargo update 后再炸一遍
# (1.83 就挂在 toml_edit-0.25 的 manifest 上)。
FROM rust:1-slim AS builder

RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/oms-rs /usr/local/bin/oms

# Nacos 凭据通过环境变量注入，不写入镜像：
#   NCS_SERVER_ADDRESSES / NCS_NAMESPACE / NCS_USERNAME / NCS_PASSWORD
# dataId 可用 -ncs 参数或 NCS 环境变量指定
ENTRYPOINT ["oms"]
