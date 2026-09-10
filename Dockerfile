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

# 新部署通过 DATABASE_URL / OMS_CREDENTIAL_MASTER_KEY 加载 TradingUnit。
# Nacos 环境变量与 -ncs 参数仅用于存量 Deployment 兼容迁移。
ENTRYPOINT ["oms"]
