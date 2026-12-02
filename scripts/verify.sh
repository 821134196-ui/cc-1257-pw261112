#!/usr/bin/env bash
# migratekit 一键验证：单元/集成测试 -> 剧本演练 -> 独立进程对账。
# 用法：bash scripts/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PY="${PYTHON:-python3}"
LAB="${LAB_WORKDIR:-.migrate-lab}"

echo "=========================================================="
echo "[1/3] 单元 + 集成测试（unittest，纯标准库）"
echo "=========================================================="
"$PY" -m unittest discover -s tests -v

echo
echo "=========================================================="
echo "[2/3] 迁移演练：同窗口写入冲突 + 切流回退（故障注入/硬断言）"
echo "=========================================================="
"$PY" -m migratekit.cli drill --workdir "$LAB"

echo
echo "=========================================================="
echo "[3/3] 独立进程对账（只读检查 + 报告）"
echo "=========================================================="
"$PY" -m migratekit.cli reconcile --workdir "$LAB"

echo
echo "=========================================================="
echo "VERIFY OK：测试全部通过，演练断言全过，对账无 FAIL。"
echo "演练报告: $LAB/drill-report.json"
echo "=========================================================="
