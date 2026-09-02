# Rust 版 OMS 服务（oms-rs）设计文档

- 日期：2026-08-16
- 状态：已批准，进入实施
- 替换目标：`/home/ec2-user/infrastructure/TradingUtils/wssServer.py` + `orderService.py`

## 1. 目标与边界

把 `python3 TradingUtils/wssServer.py -ncs OMS_<EXCH>_<ACCT>_<MKT>_<PORT>` 这套服务重写为 Rust，
作为**严格 drop-in 替换**：策略端（`liqLib/client/broker.py`）零修改，改端口即可灰度。

覆盖范围：

- Bybit：`spot` / `linear` / `margin`
- KuCoin：`spot`（实为 margin HF）/ `fut`
- OKEX：`spot` / `swap` / `fut` / `option`（全部走 V5 API）
- Binance（2026-08-30 扩展）：`spot` / `swap`（USDⓈ-M）/ `fut`（COIN-M），
  以及 `uni_account=true` 下的 spot / swap

初始范围对应当时生产运行的 8 个进程：

```
OMS_BYBIT_BITENSOR_LINEAR_6017   OMS_BYBIT_MX_LINEAR_6027
OMS_BYBIT_ONEBIT_LINEAR_6202     OMS_BYBIT_BITENSOR_MARGIN_6016
OMS_KUCOIN_ONEBIT_FUT_8620       OMS_KUCOIN_MX_FUT_8614
OMS_KUCOIN_BITENSOR_FUT_8613     OMS_KUCOIN_BITENSOR_SPOT_8623
```

明确不做：

- BIT / HASHKEY / WOOX / DERIBIT 适配器
- 批量下单/撤单（`place_batch_order` / `batch_cancel_order`）—— `orderService.py` 从未调用
- `rate_limit.py` / `order_request.py` / `latency.py` —— 已确认 `orderService.py` 从未调用，是死代码
- `do_pull_after_cancel` / `check_order_state` / `support_cancel_all` —— 同样未被调用
- `publish_executions` / `MsgServer`（生产配置默认 false，未启用）

## 2. 架构：单 owner Actor

`OmsCore` task 独占持有全部状态（`OrderPool` / `OrderIdCardPack`），**零锁**。
所有输入汇聚到一个 mpsc channel：

```rust
enum CoreEvent {
    ClientMsg { conn_id: String, data: String },  // <- thr_client_handler
    ExchangeUpdate(OrderUpdate),                  // <- thr_exchange_wss_handler
    RestResult(RestOutcome),                      // <- _send_order 回执
    CacheTick,                                    // <- thr_cache_handler
    ClientClosed(String),
}
```

REST 下单/撤单在独立 `tokio::spawn` 中并发执行（对应 Python 的
`asyncio.ensure_future(self._send_order(...))`），结果绕 channel 回灌 core。
并发度不变，但状态转换只发生在一处 —— 这是 drop-in 等价性可论证的关键。

Python 原版是「单线程 event loop + 3 个协程 + 2 个 asyncio.Queue」，
语义上本就是 actor，因此单 owner 直译是最忠实的映射。

被否决的替代方案：

- **DashMap/RwLock 共享状态直译**：Python 隐含的「同一 event loop 内不被抢占」保证会消失，
  `pop_order → 判断 → 重新插入` 这类多步序列会真的交错，行为反而偏离原版。资金系统不值得冒险。
- **workspace 多 crate**：当前只有 2 家交易所，`mds-rs` 亦为单 crate，过早拆分增加心智成本。
  折中：保留单 crate，但模块边界按 crate 的严格度划分，将来要拆很容易。

## 3. 目录结构

独立 repo `/home/ec2-user/oms-rs`（与 `mds-rs` 平行），单 crate：

```
src/main.rs                     clap (-ncs/-f) -> config -> logging -> 组装 -> serve
src/config.rs                   OmsConfig + 交易所 URL 常量
src/nacos.rs                    login + get_config + 本地快照容灾
src/logging.rs                  tracing JSON layer
src/protocol/client_request.rs  上行报文
src/protocol/server_push.rs     下行报文
src/server/ws_server.rs         axum WS + ?session= + /healthz
src/core/{mod,order,order_pool,id_card,client_handler,exchange_handler,cache}.rs
src/exchange/{mod,types,http,ws}.rs
src/exchange/bybit/{rest,wss,sign}.rs
src/exchange/kucoin/{rest,wss,sign,symbols}.rs
src/exchange/okex/{rest,wss,sign}.rs
```

## 4. 从 mds-rs 复用

- `mds-rs/src/server/ws_server.rs` —— axum WS 服务端 + `?session=` 复用 connection_id，与 `baseWssServer.py` 语义一致
- `mds-rs/src/exchange/ws_client.rs` —— 交易所 WS 客户端基类
- `mds-rs/src/main.rs` 的 `setup_logging` —— tracing 双 layer + 按天滚动 + `Box::leak` guard
- `mds-rs/src/config.rs` —— 交易所 URL 常量
- `Dockerfile` / `Dockerfile.local`

依赖版本对齐 mds-rs（axum 0.7 / tokio-tungstenite 0.24），使移植代码可直接复用。

## 5. 协议契约

来源：`liqLib/client/broker.py`（策略端，已逐字段核对）。

上行 `create_order.data`：

```
symbol, side, price, size, offset, leverage_rate, margin_trade,
order_type, strategy_order_id, session_id, strategy, ts
```

上行 `cancel_order.data` / `completed_order.data`：

```
symbol, strategy_order_id, exchange_oid, correlation_id, session_id
```

下行 `order_update.data`：

```
strategy_order_id, exchange_oid, session_id, executed_size,
executed_val, avg_price, state, last_update_time
```

下行 `error.data`：

```
operation, strategy_order_id, session_id, error
```

`thr_client_handler` 的校验顺序与错误串必须照抄：
`UnknownMessageType` -> `WrongStrategyOrderId` -> `WrongSessionId` -> `DuplicateOrder` / `OrderNotExist`。

订单状态取值：`open` / `closed` / `internal_closed`。

## 6. 数值处理

价格/数量**全程 String 透传**（Python 亦为 `str`），只在算术处转 `rust_decimal::Decimal`，
规避浮点格式漂移导致下单参数变化。

`executed_val = executed_size × avg_price` 的字符串输出需与 Python `str(Decimal*Decimal)`
的 scale 行为一致（乘法 scale 相加），由 golden test 钉住。

## 7. 必须照抄的既有语义（含 bug）

这是 drop-in 的核心。以下行为逐条保留：

| 行为 | 出处 |
|---|---|
| `last_update_timestamp` / `submit_timestamp` = `(now - 8h) * 1000`，**减 8 小时偏移** | `orderService.py:595,733`、`orderPool.py:100` |
| `if True: # update_order` —— `update_order` 算了但没用，任何更新都推策略端 | `orderService.py:732` |
| `avg_price < 0`（KuCoin 返回 -1）时 `filled_cash_amount = executed_val`，不做乘法 | `orderService.py:757-763` |
| `unfilled_amount = size - executed_size`，`size` 缺失填 `"0"` | `orderService.py:764` |
| `client_order_id = {strategy}_{微秒时间戳后12位}`（`ExchWorker.generate_client_order_id` 的 `cid{}` 从未被调用） | `orderService.py:440-441` |
| CREATE 成功后若 `has_exchange_id(client_order_id)` 已真 -> 丢弃返回 | `orderService.py:601-608` |
| 下单失败 -> `state=internal_closed` + 推 `error(OrderPlaceFailed ...)` + 推 `order_update(internal_closed)` | `orderService.py:583-600` |
| CANCEL 成功走 `gen_msg_update` 而非 `gen_msg_cancel`（注释说明会导致 client 误 close） | `orderService.py:520-522` |
| `orders[None]` 哨兵 pool 保留 | `orderService.py:147` |
| `to_be_cancelled` 恒 false 的死分支保留但不触发 | `orderService.py:640,780` |
| Bybit 23:30 强制断线重连 | `bybit/client.py:139-149` |
| KuCoin 签名 timestamp 用 `int(secs) * 1000`（秒级精度，非真毫秒） | SDK `base_request.py:72` |
| GC：`completed_orders` 立即清；`exchange_closed_orders` / `internal_closed_orders` 超 30 分钟清；周期 5 分钟 | `orderService.py:15-17,268-314` |

## 8. 交易所实现要点

### Bybit（来源 `exchange_adapter/bybit/{client,utils}.py`）

- 签名：`hex(hmac_sha256(secret, ts + api_key + "5000" + payload))`
  - `payload` = POST 时 `json.dumps(params)`；GET 时 `urlencode(params)`
  - 头：`X-BAPI-API-KEY` / `X-BAPI-SIGN` / `X-BAPI-SIGN-TYPE: 2` / `X-BAPI-TIMESTAMP` / `X-BAPI-RECV-WINDOW: 5000`
- REST：`POST /v5/order/create`、`GET /v5/order/realtime`、`POST /v5/order/cancel`
- `product_type=margin` -> `category=spot` + `isLeverage=1`
- `order_type`：`POST_ONLY` -> `timeInForce=PostOnly`；`IOC` -> `IOC`；其余 -> `GTC`
- 私有 WS `wss://stream.bybit.com/v5/private`
  - auth 帧：`{"op":"auth","args":[key, expires, hex_hmac("GET/realtime{expires}")]}`，`expires = now_ms + 1000`
  - 订阅：`order.{spot|linear}`（margin -> spot）
- 状态归一：`New` / `PartiallyFilled` / `Untriggered` -> `open`，其余 -> `closed`
- 归一化事件字段：`topic="cumulative"`, `exchange_order_id`(orderId), `client_order_id`(orderLinkId),
  `last_update_timestamp`(updatedTime), `state`, `avg_price`(空串转 "0"), `size`(qty),
  `unfilled_amount`(leavesQty), `executed_size`(cumExecQty)
- 撤单返回归一：`retMsg=="OK" && retCode==0` -> `code="0"`，否则 `code="1"` + `msg="retry"`；异常 -> `code="-1"`
- testnet：`https://api-testnet.bybit.com` / `wss://stream-testnet.bybit.com/v5/private`

### KuCoin（来源 `exchange_adapter/kucoin/client.py` + 官方 SDK）

- 签名：`base64(hmac_sha256(secret, ts + METHOD + uri_path))`
  - `uri_path` = GET/DELETE 时 `uri + "?" + 按 key 排序的 querystring`；POST 时 `uri + json_body`
  - passphrase 亦签名：`base64(hmac_sha256(secret, passphrase))`
  - 头：`KC-API-SIGN` / `KC-API-TIMESTAMP` / `KC-API-KEY` / `KC-API-PASSPHRASE` / `KC-API-KEY-VERSION: 2`
  - 响应包裹：`code=="200000"` 时取 `data`，否则 raise
- fut REST（`https://api-futures.kucoin.com`）：
  - `POST /api/v1/orders`：`leverage=10`、`type=limit`、`marginMode`、`postOnly`，
    卖出且 `position_val > 2000` 或买入且 `position_val < -2000` 时加 `reduceOnly=true`
  - `GET /api/v1/orders/{id}`、`DELETE /api/v1/orders/{id}`、`DELETE /api/v1/orders/client-order/{cid}`
  - `avg_price = filledValue / (filledSize × unit)`，`unit` 来自 contracts/active 的 `multiplier`
- spot 实为 **margin HF**（`https://api.kucoin.com`）：
  - `POST /api/v3/hf/margin/order`：`autoBorrow=true`、`autoRepay=true`
  - `GET /api/v3/hf/margin/orders/{id}?symbol=`、`DELETE /api/v3/hf/margin/orders/{id}?symbol=`（symbol 必填）、
    `DELETE /api/v3/hf/margin/orders/client-order/{cid}`
  - `avg_price = dealFunds / dealSize`（不乘 unit）；`state`：`active==false` -> `closed`
- 私有 WS：
  - `POST /api/v1/bullet-private` -> `token` + `instanceServers[0]{endpoint, encrypt, pingTimeout}`
  - 连 `{endpoint}?token={token}&connectId={uuid去横线}`
  - ping：`{"id": ms, "type":"ping"}`，周期 `pingTimeout/1000 - 2` 秒；recv 超时同值
  - 订阅：`{"id": ms, "type":"subscribe", "topic": t, "response": true, "privateChannel": true}`
  - topic：fut = `/contractMarket/tradeOrders` + `/contract/positionAll`；spot = `/spotMarket/tradeOrdersV2`
  - 重连退避：`round(random() * min(60, 2^n - 1) + 1)`，重连后恢复重订阅所有 topic
- 状态归一：`open` / `received` / `match` / `update` -> `open`，其余 -> `closed`
- `avg_price` 取值：`type=="match"` 时用 `matchPrice`；否则 `filledSize != "0"` 时用 `price`；否则 `"0"`
- spot 的 `type=="received"` 事件直接丢弃（无实质信息）
- `last_update_timestamp = ts / 1000`（KuCoin 的 ts 是纳秒）
- 启动预热：`GET /api/v1/contracts/active` 建 `symbol -> multiplier(unit)` 表；
  `GET /api/v1/positions` 建 `position_val` 表（只取 `marginMode=="CROSS"`）
- `/contract/positionAll` 推送时更新 `position_val[symbol] = markValue`

### OKEX（来源 `exchange_adapter/okex/{client,utils}.py`，全部走 V5）

- 签名：`base64(hmac_sha256(secret, timestamp + METHOD + request_path + body))`
  - `timestamp` 是 **ISO8601 毫秒字符串**（`2026-08-16T09:28:52.302Z`，24 字符），
    与 Bybit 的 hex 毫秒整数、KuCoin 的 base64 秒级整数都不同
  - `request_path` 必须含 querystring，且与实际 URL 完全一致
  - 头：`OK-ACCESS-KEY` / `OK-ACCESS-SIGN` / `OK-ACCESS-TIMESTAMP` / `OK-ACCESS-PASSPHRASE`
  - 模拟盘额外带 `x-simulated-trading: 1`
- REST：`POST /api/v5/trade/order`、`GET /api/v5/trade/order?instId=&ordId=`、
  `POST /api/v5/trade/cancel-order`
  - 响应包裹：`code == "0"` 时取 `data`，否则按 `data[0].sCode/sMsg` 报错
    （错误文本保持 Python 的 `"sCode: x, sMsg: y"` 格式）
- 下单参数：`instId` / `clOrdId` / `px` / `sz` / `side` / `ordType` / `tdMode=cross`
  - `ordType` 全部用 V5 取值：`GTC->limit`、`POST_ONLY->post_only`、`IOC->ioc`、
    `MARKET->market`、`FOK->fok`
  - 合约（swap / futures）带 `posSide`：卖开/买平 -> `short`，卖平/买开 -> `long`；
    净持仓模式（启动时查 `GET /api/v5/account/config` 得 `posMode == "net_mode"`）
    固定传 `net`
  - 现货 `margin_trade == "cross-margin"` 时带 `ccy`（单币种保证金模式的全仓杠杆单）
  - 配置了 `broker_code` 则写入 `tag`
- 私有 WS `wss://ws.okx.com:8443/ws/v5/private`
  - 先发 `op: login` 帧，签名 message 是 `{秒级timestamp}GET/users/self/verify`
  - 再订阅 `{"channel":"orders","instType":"SPOT|SWAP|FUTURES|OPTION"}`
  - 保活是**应用层纯文本** `"ping"` / `"pong"`（不是 JSON），recv 超时 25s 后发
- 状态归一：`live` / `partially_filled` -> `open`，其余 -> `closed`
- 归一化事件字段：`exchange_order_id`(ordId), `client_order_id`(clOrdId),
  `last_update_timestamp`(uTime), `state`, `avg_price`(avgPx，空串转 "0"),
  `size`(sz), `executed_size`(accFillSz), `unfilled_amount`(sz - accFillSz)
- `executed_val` 不填：OKX 现货只给 `fillNotionalUsd`（美元计价），
  与 `executed_val` 的 quote 币口径不同，混用会导致成交额错误
- Python 版按 instrument_type 分支算的 `side` / `offset` / `type` / `price` / `symbol`
  字段，`thr_exchange_wss_handler` 一个都不读，故 Rust 侧统一处理不再分叉

## 9. 配置

Nacos dataId 与字段完全沿用（已用生产快照核对）：

```json
{
  "ip": "0.0.0.0", "port": 6017, "account": "",
  "exchange": "bybit", "product_type": "linear", "simulated": false,
  "api_key": "...", "secret_key": "...", "pass_phrase": "...",
  "log_level": 20, "log_file": "/home/ec2-user/log/oms/...", "log_stream": true
}
```

Nacos 凭据改为**环境变量**（不再像 `infrastructure/config.py` 那样硬编码明文密码）：
`NCS_SERVER_ADDRESSES` / `NCS_NAMESPACE` / `NCS_USERNAME` / `NCS_PASSWORD`，由启动脚本注入。

Nacos 客户端流程：

1. `POST /nacos/v1/auth/login`（form: username/password）-> `accessToken`
2. `GET /nacos/v1/cs/configs?dataId=&group=DEFAULT_GROUP&tenant=<namespace>&accessToken=`
3. 用 `resp.text()` 解析（**不是** `resp.json()` —— 这是 mds-rs 现有缺陷，Nacos v1 返回纯文本配置体）
4. 成功后落盘本地快照；失败回落读快照

`log_level` 是 Python logging 数值（10=DEBUG / 20=INFO / 30=WARNING / 40=ERROR），需映射到 tracing level。

## 10. 错误处理

`thiserror` 定义 `AdapterError`，区分：

- `Http`（网络/超时，可重试）
- `Exchange { code, msg }`（交易所业务拒单）
- `Parse`（响应解析失败）

发给策略端的错误文本保持 `OrderPlaceFailed {error}` 格式 —— `broker.py` 收到 error 会
`close_me()`，文本要可辨识。Binance 撤单失败（包括 `-2011 Unknown order sent`）
归入公共 retry 路径：先推当前快照，再 REST 查单回补。

## 11. 测试策略

- **协议 golden test**：用生产 JSON 日志里的真实报文断言序列化/反序列化
- **签名向量 test**：Bybit/KuCoin 固定输入 -> 固定签名（可与 Python 现场比对生成）
- **状态机 test**：喂 `CoreEvent` 序列，断言 `order_update` 输出序列
- **Decimal 格式 test**：对齐 Python `str(Decimal)` 输出

## 12. 部署与验证

`Dockerfile` 抄 `mds-rs`；`scripts/start_oms_rs.sh` 与现有 `start_oms.sh` 参数一致；
启动命令 `oms-rs -ncs OMS_BYBIT_MX_LINEAR_6017` 与 Python 版完全对齐。

验证路径：

1. `cargo test` 全绿
2. Bybit testnet 影子跑（`simulated: true`），用 `broker.py` 的 `__main__` 测试客户端下小单/撤单，
   与 Python 版日志逐条对比
3. KuCoin 无 testnet -> 小仓位实盘验证
4. 逐进程灰度：新端口起 Rust 版 -> 策略切端口 -> 观察 -> 停 Python 版

## 13. 风险

- KuCoin 官方 SDK 的隐含行为（重连退避 `2^n` 上限 60s、topic 恢复重订阅）需在 Rust 侧显式实现，
  否则断线后会静默丢单
- `executed_val` / `avg_price` 的 Decimal 字符串格式若与 Python 不一致，`broker.py` 的
  `Decimal(data['executed_val'])` 仍能解析，但成交统计会有尾差 -> 必须有 golden test
- Bybit margin（`isLeverage=1`）与 KuCoin margin HF（`autoBorrow`/`autoRepay`）涉及真实借贷，
  testnet 覆盖不到，灰度时优先放最小仓位
