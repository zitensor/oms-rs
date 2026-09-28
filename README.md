# oms-rs

Rust 版 OMS（订单管理服务），替换 `infrastructure/TradingUtils/wssServer.py`
+ `orderService.py`，作为**严格 drop-in 替换**：策略端（`liqLib/client/broker.py`）
零修改，改端口即可灰度。

支持交易所：

| 交易所 | product_type | 说明 |
|---|---|---|
| Bybit | `spot` / `linear` / `margin` | margin 按交易对及账户类型选择 `isLeverage=1/0`，均走 `category=spot` |
| Binance | `spot` / `swap` / `fut` | spot / USDⓈ-M / COIN-M；可选统一账户 spot/UM |
| KuCoin | `fut` / `spot` | spot 实为 margin HF（`autoBorrow`/`autoRepay`） |
| OKEX | `spot` / `swap` / `fut` / `option` | 全部走 V5 API，合约按 `posSide` 开平仓 |

从 v0.3.8 起，Bybit `linear` 的 `offset=CLOSE`（忽略大小写）在下单时强制映射为
`reduceOnly=true`，买入平空和卖出平多都适用，即使请求另带 `reduce_only=false`。
这让平仓请求明确只能减少已有仓位，不能反向开仓。`OPEN`、未指定 `offset`、
Bybit 现货/杠杆现货，以及其他交易所的下单参数保持原有行为。

设计文档：[docs/superpowers/specs/2026-08-16-rust-oms-design.md](docs/superpowers/specs/2026-08-16-rust-oms-design.md)

## Bybit 现货下单模式（v0.3.10）

`SPOT + MARGIN` 的 OMS 在下单前读取 Bybit `/v5/market/instruments-info`：
`both` 支持杠杆，`utaOnly` 仅统一账户支持，`normalSpotOnly` 仅普通账户支持，
`none` 使用普通现货。账户类型来自 TradingUnit 关联账户的 `unified_margin`
（旧 JSON 配置对应 `uni_account`）。支持时发送 `isLeverage=1`，不支持时发送 `0`。
`CASH` 交易单元仍始终使用普通现货，合约下单不受此逻辑影响。

支持信息按币种缓存 30 秒，同币种并发查询合并。查询超时、错误或字段未知时阻止
该次下单，不把未知状态解释为普通现货。收到 170344 会清除缓存，供下一次新订单
重新查询；不会自动重发当前订单。日志 `Bybit spot order mode selected` 包含
symbol、client_order_id 和 is_leverage，便于确认实际路径。

普通现货仍需足额余额；此功能不自动借款后再走现金订单，也不修改已有资产、
挂单或交易所账户模式。Bybit 的借款权限、抵押品及额度限制仍由交易所校验。

## 架构

单 owner Actor：`OmsCore` task 独占持有全部订单状态，零锁。所有输入汇聚到
一个 mpsc channel，REST 调用在独立 task 并发执行后经 channel 回灌，
使状态转换只发生在一处。

`GET /status` 返回私有 WebSocket、策略连接数以及每 10 秒生成的 OMS 内存挂单快照；
快照最多携带 100 条挂单明细，不会从监控请求直接调用交易所 REST API。

```
策略端 Broker ──ws──> ws_server ──┐
交易所私有 WS ────────────────────┤──> CoreEvent mpsc ──> OmsCore actor
5 分钟 GC 定时器 ─────────────────┘                          │
                                                            ├─spawn─> REST task
                     order_update / error <─────────────────┘         │
                                    ▲                                 │
                                    └──── RestResult 回灌 ────────────┘
```

对应关系：

| Python | Rust |
|---|---|
| `thr_client_handler` | `core/client_handler.rs` |
| `thr_exchange_wss_handler` | `core/exchange_handler.rs` |
| `thr_cache_handler` | `core/cache.rs` |
| `_send_order` | `core/send_order.rs` |
| `OrderPool` | `core/order_pool.rs` |
| `OrderIdCardPack` | `core/id_card.rs` |
| `BaseWssServer` | `server/ws_server.rs` |
| `exchange_adapter/<exch>/client.py` | `exchange/<exch>/` |

## 构建

```bash
cargo build --release
cargo test
```

## 配置

Nacos dataId 与字段完全沿用 Python 版：

```json
{
  "ip": "0.0.0.0",
  "port": 6017,
  "account": "",
  "exchange": "bybit",
  "product_type": "linear",
  "simulated": false,
  "api_key": "...",
  "secret_key": "...",
  "pass_phrase": "...",
  "log_level": 20,
  "log_file": "/home/ec2-user/log/oms/wssServer_bybit_mx_linear_6017.log",
  "log_stream": true
}
```

`log_level` 沿用 Python logging 数值（10=DEBUG / 20=INFO / 30=WARNING / 40=ERROR）。
`RUST_LOG` 环境变量可覆盖。

各交易所的必填字段：

| 交易所 | 必填 | 可选 |
|---|---|---|
| Bybit | `api_key` `secret_key` | — |
| Binance | `api_key` `secret_key` | `uni_account`（默认 false，仅支持 spot/swap） |
| KuCoin | `api_key` `secret_key` `pass_phrase` | `margin_mode`（默认 cross，仅 fut） |
| OKEX | `api_key` `secret_key` `pass_phrase` | `broker_code`（返佣码，写入下单 `tag`） |

`exchange` 写 `okex` 或 `okx` 都可以。

### Nacos 凭据

**凭据不写进源码**（Python 版 `infrastructure/config.py` 硬编码了明文密码，
这里改为环境变量）。建一个不进仓库的 env 文件：

```bash
mkdir -p ~/.oms-rs
cat > ~/.oms-rs/nacos.env <<'EOF'
export NCS_SERVER_ADDRESSES="https://your-nacos-host:443"
export NCS_NAMESPACE="public"
export NCS_USERNAME="your-user"
export NCS_PASSWORD="your-password"
EOF
chmod 600 ~/.oms-rs/nacos.env
```

远端不可达时会自动回落本地快照（`nacos-data/snapshot/<dataId>+DEFAULT_GROUP+<namespace>`），
并兼容读取 `infrastructure/nacos-data/snapshot/` 下的既有快照。

## 运行

### TradingUnit（K3s 新部署）

OMS 以 PostgreSQL 中的 TradingUnit 作为唯一业务身份。默认监听
`0.0.0.0:8000`，端口可由 Trading Control 覆盖：

```bash
export DATABASE_URL='postgresql://oms_runtime:***@postgres/trading_control'
export OMS_CREDENTIAL_MASTER_KEY='base64-encoded-32-byte-key'
oms-rs --trading-unit-id tu_okx_alpha_swap --port 8000
```

只有 TradingUnit、基金、账户均为 `ENABLED`，且账户存在唯一的 ACTIVE
交易 Key 时才能启动。`/healthz` 只表示进程存活，`/readyz` 仅在交易所私有
WebSocket 已连接后返回 200。

旧的 `--config_nacos` 和 `--config_file` 参数暂时保留，供存量 Deployment
迁移使用。

启动参数与 Python 版完全一致：

```bash
# Nacos 配置
./scripts/start_oms_rs.sh OMS_BYBIT_MX_LINEAR_6017
./scripts/start_oms_rs.sh OMS_BYBIT_MX_LINEAR_6017 stop

# 直接运行
source ~/.oms-rs/nacos.env
./target/release/oms-rs -ncs OMS_BYBIT_MX_LINEAR_6017

# 本地 JSON 文件配置
./target/release/oms-rs -f /path/to/config.json

# 环境变量指定 dataId（等价 Python 版的 NCS）
NCS=OMS_BYBIT_MX_LINEAR_6017 ./target/release/oms-rs
```

健康检查：`GET /healthz` 返回 `OK`。

## systemd

```ini
[Unit]
Description=OMS Rust Service (%i)
After=network.target

[Service]
Type=simple
User=ec2-user
WorkingDirectory=/home/ec2-user/oms-rs
EnvironmentFile=/home/ec2-user/.oms-rs/nacos.env
ExecStart=/home/ec2-user/oms-rs/target/release/oms-rs -ncs %i
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

存为 `/etc/systemd/system/oms-rs@.service` 后：

```bash
sudo systemctl enable --now oms-rs@OMS_BYBIT_MX_LINEAR_6017
```

## Docker

```bash
# 多阶段构建
docker build -t oms-rs .

# 用本机已编译的二进制（迭代快）
cargo build --release && docker build -f Dockerfile.local -t oms-rs:local .

docker run --rm \
  -e NCS_SERVER_ADDRESSES=... -e NCS_USERNAME=... -e NCS_PASSWORD=... \
  -p 6017:6017 oms-rs -ncs OMS_BYBIT_MX_LINEAR_6017
```

## 灰度切换步骤

Rust 版与 Python 版协议完全兼容，可按进程逐个替换：

1. **testnet 验证**（Bybit / Binance）：把 Nacos 配置的 `simulated` 设为 `true`，
   用新端口起 Rust 版，跑 `python3 liqLib/client/broker.py -e bybit -p <port> ...`
   下小单/撤单，与 Python 版日志逐条对比
2. **新端口小仓位实盘**：复制一份 Nacos 配置改端口，起 Rust 版，
   策略指向新端口，观察成交与撤单是否正常
3. **切换**：策略端配置改回原端口前，先停 Python 版再起 Rust 版占用该端口
4. **回滚**：停 Rust 版、起 Python 版即可，两者状态互不依赖
   （OMS 的订单状态是进程内的，重启后靠策略端重发恢复）

KuCoin 无 testnet，只能用小仓位实盘验证。Bybit margin 与 KuCoin margin HF
涉及真实借贷，灰度时优先放最小仓位。

## 与 Python 版的行为差异

刻意保留的既有语义（详见设计文档第 7 节）：

- 时间戳带 `-8h` 偏移
- 任何订单更新都推给策略端（Python 的 `if True: # update_order`）
- `avg_price < 0` 时直接采用交易所的 `executed_val`，不做乘法
- 撤单成功发 `order_update` 而非 `cancel_order` 消息
- Bybit 每天 23:30 后主动断开重连一次

有意改进的部分（不影响协议）：

- REST 用进程级共享 `reqwest::Client`（带超时与连接池），
  Python 每次请求新建 `aiohttp.ClientSession` 且无超时
- Nacos 凭据走环境变量而非硬编码
- Nacos 响应用 `text()` 解析（Nacos v1 返回纯文本，`json()` 会失败）
- 状态转换集中在 core actor，消除了 Python 版 `_send_order` 并发改 pool 的竞态
- KuCoin fut 启动时必须成功加载完整的合约 multiplier 表和持仓快照；网络、业务响应或
  数据结构异常都会阻止 OMS 启动，避免按错误 multiplier 计算均价或漏设 `reduceOnly`
- **Binance spot 私有流**：Python 版仍使用已退役的 REST listenKey；这里改用当前
  `userDataStream.subscribe.signature` WebSocket API。交易所接入方式不同，但归一化后仍走
  公共 `CoreEvent -> order_update/error` 路径，策略端消息字段与状态机不变
- **Binance spot IOC/MARKET**：Python 对所有非 POST_ONLY 现货单都强制 `GTC`，会把 IOC
  改成挂单，并给 MARKET 带非法参数；这里按策略传入语义发送 IOC，MARKET 不带
  `timeInForce`/`price`
- **OKEX option 的 `ordType`**：Python 版写成 `'0'`（旧 v3 格式，`okex/utils.py:104-105`），
  V5 已统一为 `limit` / `post_only` / `ioc` / `market`。这里按 V5 正确取值实现，
  与其他三种 instrument 一致，并补上了 Python 未映射的 `FOK`
- **OKEX 断线重连**：Python 版是 `continue` 立即重连（`okex/utils.py:416-420`），
  持续失败时会打满 CPU；这里加了 3 秒退避
- **OKEX `unfilled_amount`**：Python 用 `str(float(sz) - float(accFillSz))`
  会产生 `0.0023199999999999997` 这类浮点残渣，这里改用 Decimal 精确计算
- **OKEX 查单失败**：Python 版对 v3 错误码（35029 / 36216）伪造一条
  `state: closed` 的更新；V5 错误码已变更且语义不同，这里返回 None
  不做状态推进（更安全，避免误判订单已关闭）

## 未实现

- 其他交易所（BIT / HASHKEY / WOOX / DERIBIT）
- OKEX 的批量下单/撤单（`place_batch_order` / `batch_cancel_order`）——
  `orderService.py` 从未调用
- `rate_limit.py` / `order_request.py` / `latency.py` —— 已确认 `orderService.py`
  从未调用，是死代码
- `do_pull_after_cancel` / `check_order_state` / `support_cancel_all` ——
  同样未被 `orderService.py` 调用
- `publish_executions` / `MsgServer` —— 生产配置默认关闭
