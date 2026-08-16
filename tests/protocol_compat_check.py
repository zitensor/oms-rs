#!/usr/bin/env python3
"""
用真实的 liqLib Broker 客户端连 Rust OMS，验证协议兼容性。

不需要有效的交易所 API key：这里验证的是 OMS 的协议层与状态机
（校验分支、错误消息、internal_closed 流转），下单会因 key 无效而失败，
正好覆盖 create_order 失败路径。

用法：
    python3 tests/protocol_compat_check.py --port 16017
"""
import argparse
import asyncio
import json
import sys

import websockets


class Checks:
    def __init__(self):
        self.results = []

    def ok(self, name, detail=""):
        self.results.append((True, name, detail))
        print(f"  PASS  {name} {detail}")

    def fail(self, name, detail=""):
        self.results.append((False, name, detail))
        print(f"  FAIL  {name} {detail}")

    def expect(self, cond, name, detail=""):
        self.ok(name, detail) if cond else self.fail(name, detail)

    def summary(self):
        passed = sum(1 for r in self.results if r[0])
        total = len(self.results)
        print(f"\n{passed}/{total} checks passed")
        return passed == total


async def recv_json(ws, timeout=5.0):
    raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
    return json.loads(raw)


async def main(port):
    c = Checks()
    uri = f"ws://127.0.0.1:{port}/"

    async with websockets.connect(uri) as ws:
        print("\n[1] 未知 message_type -> UnknownMessageType")
        await ws.send(json.dumps({
            "message_type": "bogus",
            "data": {"strategy_order_id": "s-bogus", "session_id": 131317},
        }))
        m = await recv_json(ws)
        c.expect(m.get("message_type") == "error", "message_type == error", m.get("message_type"))
        c.expect(m["data"]["error"] == "UnknownMessageType",
                 "error == UnknownMessageType", m["data"]["error"])
        c.expect(m["data"]["operation"] == "bogus", "operation 回显原值")

        print("\n[2] 缺 strategy_order_id -> WrongStrategyOrderId")
        await ws.send(json.dumps({
            "message_type": "create_order",
            "data": {"session_id": 131317},
        }))
        m = await recv_json(ws)
        c.expect(m["data"]["error"] == "WrongStrategyOrderId",
                 "error == WrongStrategyOrderId", m["data"]["error"])

        print("\n[3] session_id 为 0 -> WrongSessionId")
        await ws.send(json.dumps({
            "message_type": "create_order",
            "data": {"strategy_order_id": "s-nosess", "session_id": 0},
        }))
        m = await recv_json(ws)
        c.expect(m["data"]["error"] == "WrongSessionId",
                 "error == WrongSessionId", m["data"]["error"])

        print("\n[4] 撤不存在的单 -> OrderNotExist")
        await ws.send(json.dumps({
            "message_type": "cancel_order",
            "data": {"symbol": "BTCUSDT", "strategy_order_id": "s-never",
                     "exchange_oid": "", "session_id": 131317},
        }))
        m = await recv_json(ws)
        c.expect(m["data"]["error"] == "OrderNotExist",
                 "error == OrderNotExist", m["data"]["error"])
        c.expect(m["data"]["operation"] == "cancel_order", "operation == cancel_order")

        print("\n[5] 下单（key 无效）-> error + internal_closed 两条消息")
        await ws.send(json.dumps({
            "message_type": "create_order",
            "data": {"symbol": "BTCUSDT", "side": "BUY", "price": "10000.5",
                     "size": "0.001", "offset": None, "leverage_rate": None,
                     "margin_trade": None, "order_type": "GTC",
                     "strategy_order_id": "s-live-1", "session_id": 131317,
                     "strategy": "SmokeTest", "ts": "17458137312884740"},
        }))
        first = await recv_json(ws, timeout=15)
        second = await recv_json(ws, timeout=15)

        c.expect(first["message_type"] == "error",
                 "第一条是 error", first["message_type"])
        err = first["data"]["error"]
        c.expect(err.startswith("OrderPlaceFailed"),
                 "error 以 OrderPlaceFailed 开头", err[:60])

        c.expect(second["message_type"] == "order_update",
                 "第二条是 order_update", second["message_type"])
        d = second["data"]
        c.expect(d["state"] == "internal_closed",
                 "state == internal_closed", d["state"])
        c.expect(d["strategy_order_id"] == "s-live-1", "strategy_order_id 回显")
        c.expect(d["session_id"] == "131317", "session_id 回显", repr(d["session_id"]))

        print("\n[6] order_update 字段完整性（broker.py 依赖）")
        for key in ("strategy_order_id", "exchange_oid", "session_id",
                    "executed_size", "executed_val", "avg_price",
                    "state", "last_update_time"):
            c.expect(key in d, f"含字段 {key}")
        c.expect(isinstance(d["executed_size"], str), "executed_size 是字符串")
        c.expect(isinstance(d["executed_val"], str), "executed_val 是字符串")
        c.expect(isinstance(d["avg_price"], str), "avg_price 是字符串")
        c.expect(isinstance(d["last_update_time"], int), "last_update_time 是整数")

        print("\n[7] 重复下单 -> DuplicateOrder")
        await ws.send(json.dumps({
            "message_type": "create_order",
            "data": {"symbol": "BTCUSDT", "side": "BUY", "price": "10000.5",
                     "size": "0.001", "order_type": "GTC",
                     "strategy_order_id": "s-live-1", "session_id": 131317,
                     "strategy": "SmokeTest"},
        }))
        m = await recv_json(ws)
        c.expect(m["data"]["error"] == "DuplicateOrder",
                 "error == DuplicateOrder", m["data"]["error"])

        print("\n[8] completed_order 不回消息（Python 亦如此）")
        await ws.send(json.dumps({
            "message_type": "completed_order",
            "data": {"symbol": "BTCUSDT", "strategy_order_id": "s-live-1",
                     "exchange_oid": "", "correlation_id": None,
                     "session_id": 131317},
        }))
        try:
            m = await recv_json(ws, timeout=2)
            c.fail("completed_order 不应有响应", json.dumps(m))
        except asyncio.TimeoutError:
            c.ok("completed_order 无响应")

    print("\n[9] ?session= 重连复用 connection_id")
    async with websockets.connect(f"ws://127.0.0.1:{port}/?session=my-session-1") as ws:
        await ws.send(json.dumps({
            "message_type": "cancel_order",
            "data": {"strategy_order_id": "s-x", "exchange_oid": "",
                     "session_id": 131317, "symbol": "BTCUSDT"},
        }))
        m = await recv_json(ws)
        c.expect(m["message_type"] == "error", "带 session 的连接可正常收发")

    return c.summary()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=16017)
    args = p.parse_args()
    try:
        ok = asyncio.run(main(args.port))
    except Exception as e:
        print(f"\nERROR: {type(e).__name__}: {e}")
        sys.exit(1)
    sys.exit(0 if ok else 1)
