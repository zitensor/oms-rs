#!/bin/bash
#
# 启动 Rust 版 OMS，用法与 infrastructure/scripts/start_oms.sh 对齐：
#
#   ./start_oms_rs.sh OMS_BYBIT_MX_LINEAR_6017          启动
#   ./start_oms_rs.sh OMS_BYBIT_MX_LINEAR_6017 stop     停止
#
# Nacos 凭据从 ~/.oms-rs/nacos.env 读取（不进仓库），格式：
#   export NCS_SERVER_ADDRESSES="https://..."
#   export NCS_NAMESPACE="public"
#   export NCS_USERNAME="..."
#   export NCS_PASSWORD="..."

set -uo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
ROOT="${DIR%/*}"
BIN="$ROOT/target/release/oms-rs"

if [[ $# -lt 1 ]]; then
  echo "$0 <nacos dataId> [stop]"
  exit 1
fi

CONFIG=$1
STOP_CMD=${2:-}
PATTERN="oms-rs -ncs $CONFIG"

if [[ "$STOP_CMD" == "stop" ]]; then
  process=$(pgrep -fla "$PATTERN")
  if [[ -z "$process" ]]; then
    echo "[$CONFIG] is already stopped"
    exit 0
  fi
  echo "============ running ============="
  echo "$process"
  echo "=================================="
  read -r -t 5 -p "are you sure to stop? (y/n)" cmd
  cmd=${cmd:-y}
  if [[ "$cmd" != "y" ]]; then
    echo "Aborted"
    exit 0
  fi
  echo -n "stopping [$CONFIG].."
  # 先给 SIGTERM 让进程有机会收尾，再兜底 SIGKILL
  pkill -f "$PATTERN"
  sleep 2
  if pgrep -f "$PATTERN" >/dev/null; then
    pkill -9 -f "$PATTERN"
    sleep 1
  fi
  if pgrep -f "$PATTERN" >/dev/null; then
    echo "failed"
    exit 1
  fi
  echo "ok"
  exit 0
fi

if [[ ! -x "$BIN" ]]; then
  echo "ERROR: $BIN not found. Run: cargo build --release"
  exit 1
fi

NACOS_ENV="${NACOS_ENV_FILE:-$HOME/.oms-rs/nacos.env}"
if [[ -f "$NACOS_ENV" ]]; then
  # shellcheck disable=SC1090
  source "$NACOS_ENV"
else
  echo "WARNING: $NACOS_ENV not found; relying on existing NCS_* env vars"
fi

if [[ -z "${NCS_SERVER_ADDRESSES:-}" ]]; then
  echo "ERROR: NCS_SERVER_ADDRESSES is not set (see $NACOS_ENV)"
  exit 1
fi

if pgrep -f "$PATTERN" >/dev/null; then
  echo "[$CONFIG] is already running"
  exit 0
fi

echo -n "[$CONFIG] is starting.."
cd "$ROOT" || exit 1
nohup "$BIN" -ncs "$CONFIG" >/dev/null 2>&1 &

sleep 2
if pgrep -f "$PATTERN" >/dev/null; then
  echo "ok"
else
  echo "failed"
  exit 1
fi
