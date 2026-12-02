# migratekit — 行表库 → 分片键值库迁移原型

一个纯 Python 标准库（3.11）的可运行迁移原型：把旧的 **SQLite 行表库**
迁移到新的 **4 分片 SQLite KV 库**。迁移窗口内两库同时服务不同代客户端，
写入会在一个事务内更新**账本行**并产生**延迟通知**；原型用剧本化故障验证：

> **两边写入冲突与切流回退发生在同一窗口时，账本总额不错算、通知不重复计数。**

核心手段：**稳定确定性 ID + 三个独立提交点 + 超时痕迹二分 + 双向 CDC +
对账裁决与补偿 + 接收端通知去重**。

- 一键验证：`bash scripts/verify.sh`（11 个 unittest → 剧本演练 → 独立进程对账）
- 演练实录：[`docs/drill-transcript.txt`](docs/drill-transcript.txt)
- 演练产物：`.migrate-lab/drill-report.json`（运行后生成，已被 `.gitignore` 忽略）

---

## 1. 快速开始

```bash
# 环境：Python 3.11+，仅标准库，无需安装依赖、无需网络
python3 -m unittest discover -s tests -v     # 11 个单元/集成测试

# 一键全流程验证（测试 + 演练 + 对账）
bash scripts/verify.sh

# 单独跑剧本演练（默认工作目录 ./.migrate-lab，每次自动重置）
python3 -m migratekit.cli drill

# 对演练产物跑对账（只读）；--fix 会裁决冲突、补偿、追平 CDC、补齐提交点
python3 -m migratekit.cli reconcile
python3 -m migratekit.cli reconcile --fix
python3 -m migratekit.cli reconcile --json
```

也可以用 `python3 -m migratekit ...`（等价于 `python3 -m migratekit.cli ...`）。

手工体验完整命令链（任意空目录）：

```bash
D=/tmp/migrate-demo
python3 -m migratekit.cli init-demo   --workdir "$D"      # 旧库播种账户 + 期初 10000
python3 -m migratekit.cli migrate backfill --workdir "$D"   # 全量回填新分片 KV
python3 -m migratekit.cli write --workdir "$D" --to old \
    --op TX-9001 --account acct-demo --delta 5000           # g1 代 -> 旧库（含通知）
python3 -m migratekit.cli write --workdir "$D" --to new \
    --op TX-9002 --account acct-demo --delta 7000 --gen g2 # g2 代 -> 新库
python3 -m migratekit.cli migrate sync  --workdir "$D"      # 双向 CDC drain 到收敛
python3 -m migratekit.cli notify pump  --workdir "$D"      # 双库 outbox 补送
python3 -m migratekit.cli status       --workdir "$D"       # 阶段/水位/两库计数
python3 -m migratekit.cli reconcile    --workdir "$D"       # 11 项检查，应全 PASS
```

---

## 2. 架构总览

```
                         迁移窗口：两库同时接不同代客户端
        g1 代客户端 ──► RouteTable(phase) ──► 旧行表库 old-row
        g2 代客户端 ──► RouteTable(phase) ──► 新分片 KV   new-kv
                          ▲
          ROLLBACK 切流回退：phase=rollback 时 g2 也改路由到旧库
          CUTOVER  正式切新：所有代 -> 新库

  旧行表库（1 个 SQLite，关系表）                 新分片 KV 库（4 个 SQLite 分片）
  ledger_account  账户/余额/version              shard-0..3.db
  ledger_entry    账本行分录（append-only）        kv(k PRIMARY KEY, v JSON, ver)
  biz_record      业务行（request_json/status）   cp_journal（每分片提交日志）
  dedup_credential 去重凭据
  notify_outbox   待补送通知
  cp_journal      提交点日志 + CDC 自增 seq
  meta            水位/阶段

  每笔写入 WriteService.submit() = 三个各自独立事务的提交点（均可幂等续跑）
  ┌──────────────────────────────────────────────────────────────────────┐
  │ CP-DB      业务行 + 账本行 LE-<op> + 账户余额/version（同一存储事务） │
  │ CP-DEDUP   去重凭据 idem_key -> (op_id, fingerprint)（独立事务）      │
  │ CP-OUTBOX  延迟通知 NTF-<op>，state=pending, due_at（独立事务）      │
  └──────────────────────────────────────────────────────────────────────┘

  双向 CDC（只复制 origin='native' 的 op，复制件 origin='sync:<dir>' 防乒乓）
    old -> new：旧库 cp_journal 自增 seq 水位  ckpt:old->new
    new -> old：每分片独立 seq 水位字典        ckpt:new->old

  通知投递：NotifierPump 扫到期 outbox -> NotificationBus
            -> NotifyLedger.delivery(ntf_id PRIMARY KEY) 接收端去重提交点
            -> attempt_log 记录每次尝试（delivered_new/delivered_dup/ack_lost）

  对账 Reconciler：12 项检查（账实/唯一性/凭据/跨库余额/同键/同 op/
                    canonical 求和/通知去重/迁移水位）
  修复 ConflictResolver：同键异体 -> 最早 created_at 者胜 ->
                    补偿反向分录 + 取消负方通知 + 凭据改判 + 负方 biz rolled_back
```

### 目录结构

```
migratekit/
  model.py        领域模型、稳定 ID、blake2b 分片路由、确定性/墙钟、WriteRequest
  errors.py       RpcTimeout(带 committed_on_server)、VersionConflict、DedupConflict
  faults.py       故障剧本 FaultPlan/FaultRule：提交边界 3 类注入
  stores/rowstore.py  旧行表库（SQLite 关系表 + 显式事务 + CDC 查询 + probe）
  stores/kvstore.py   新分片 KV 库（4 分片 JSON KV + CAS ver + 分片水位 + probe）
  service.py      WriteService 三提交点流水线；ClientCaller 超时判定+幂等续跑
  notify.py       接收端去重台账 NotifyLedger、通知总线、补送泵
  migration.py    回填 backfill、双向 CDC 同步、drain、路由阶段
  reconcile.py    12 项对账、冲突裁决/补偿、--fix 修复编排
  drill.py        剧本演练（E0–E7 时间线 + 30+ 硬断言 + JSON 报告）
  lab.py          实验室装配（<workdir>/{old,new,notify}）
  cli.py          命令行：drill/reconcile/migrate/notify/write/status/init-demo
tests/test_migratekit.py  11 个 unittest（端到端 + 全部关键不变量）
scripts/verify.sh         测试 + 演练 + 对账 一键验证
docs/drill-transcript.txt 最近一次演练完整实录
```

---

## 3. 关键设计

### 3.1 稳定确定性 ID —— “复制”不是“两笔业务”

| 产物 | ID 规则 | 作用 |
|---|---|---|
| 账本行 | `LE-<op_id>`（如 `LE-TX-2001`） | 同一业务在两库、在重试中生成**同一条**分录，幂等 apply |
| 去重凭据 | 默认 `IDEM-<op_id>`，客户端可显式传 `idem_key`（如 `IDEM-DUP-X`） | 跨超时/跨库的请求去重锚点 |
| 通知 | `NTF-<op_id>` | 接收端按此主键全局去重 |
| 补偿分录 | `LE-REV-<loser_op_id>` | append-only 账本上的反向冲销 |

分片路由按**账户聚合分区**：`shard = blake2b("partition:"+account_id) % 4`。
同一账户的账户行、分录、biz、凭据、outbox 键全部落在同一分片，因此
CP-DB 的“业务行+账本行+余额”可以在**单个分片事务**内原子提交；跨分片
没有分布式事务，靠稳定 ID 幂等 + 对账收敛。

### 3.2 三个各自独立的提交点

每个 CP 都是独立事务，且 apply 全部幂等（存在即跳过 / 同值即返回）：

| 提交点 | 内容 | 失败/崩溃后的续跑语义 |
|---|---|---|
| `CP_DB` | `biz_record` + `ledger_entry(LE-<op>)` + 账户 `balance/version` + cp_journal | 重放命中 `LE-<op>` 已存在 → 返回 duplicate，**不再加余额**；CAS 版本不符则整体回滚无痕迹 |
| `CP_DEDUP` | `dedup_credential(idem_key -> op_id, fingerprint)` | 同键同体返回已有凭据；同键异体抛 `DedupConflict` |
| `CP_OUTBOX` | `notify_outbox(NTF-<op>, pending, due_at)` | 同 `NTF-<op>` 已存在则跳过；泵只在成功回包后标 sent |

因此任意两个 CP 之间发生超时/进程崩溃，都可以用**同一个 WriteRequest**
安全续跑：已提交的 CP 命中幂等，未提交的 CP 补齐。演练 E1/E4/E5 都停在
“CP-DB 已提交、CP-DEDUP/CP-OUTBOX 未提交”的位置，续跑后三点齐备且账本行唯一。

### 3.3 跨库超时二分：没写 vs 写了未回

原型不依赖真实网络，而在存储事务的**提交边界**注入超时（`faults.py`）：

| 故障注入点 | 服务端实际状态 | 超时异常标志 | 事后 probe 痕迹 | 判定 | 处理 |
|---|---|---|---|---|---|
| `before_commit`（ABORT） | 钩子在 `COMMIT` 前抛错 → `ROLLBACK`，**没写** | `committed_on_server=False` | `db_present=False`（无 LE/biz/cp_journal） | `not_written` | 同一请求直接安全重试 |
| `after_commit`（DROP） | `COMMIT` 已成功、日志 durable，回包丢失，**写了未回** | `committed_on_server=True` | `db_present=True`（有 `LE-<op>`/biz/CP 日志标记） | `written_lost_reply` | 不重复执行业务，只幂等补齐 dedup/outbox |
| 通知总线 `after_dispatch` | 接收端 `delivery` 已插入，ack 丢失 | — | `attempt_log=ack_lost`，outbox 仍 pending | 通道不明 | 泵下一轮补送，接收端按 `NTF-id` 去重 |

`OpProbe.classification` 以“CP-DB 提交痕迹是否存在”为唯一二分依据；
`ClientCaller.call()` 捕获 `RpcTimeout` 后自动 `probe → resolve_and_resume`，
`CallResult` 带 `classification / attempts / probe / note`，演练逐条断言分支。

### 3.4 双代客户端与路由阶段

`RoutingTable.route(client_gen)` 按 `RoutePhase` 路由：

- `BASELINE`：只做全量回填，不接流量；
- `DUAL`：`g1 → old-row`，`g2 → new-kv`（演练 E1–E4）；
- `ROLLBACK`：切流回退，**所有代 → old-row**（演练 E5b：g2 的在途请求
  TX-2003 在新库“写了未回”后，代理用**同一 `IDEM-TX-2003` 凭据**重发旧库）；
- `CUTOVER`：正式切新，所有代 → new-kv。

回退窗口里最危险的情形是：同一业务/凭据在两库各自有一份提交（稳定 op
相同则是复制收敛；客户端用同一显式 idem 但请求体不同则是真冲突，见 3.5）。

### 3.5 同窗口冲突 + 回退：检出、裁决、补偿

演练 E6 在 T+5.0s/5.1s 制造精确的危险窗口：

- E6a：g1 在旧库用 `idem_key=IDEM-DUP-X` 提交 **TX-4001 +4000**，指纹 A，`created_at=...5000`；
- E6b：g2 在新库用**同一个** `IDEM-DUP-X` 提交 **TX-4002 +9999**（不同 op、不同金额、指纹 B），`created_at=...5100`；
- 此前 E5 刚发生切流回退。两库本地都自洽（旧库 74000、新库 79999），但跨库凭据绑定矛盾。

对账 `cross-idem` 检出恰好 1 个冲突；修复裁决规则：

> **同一 `idem_key` 的异体绑定，`created_at` 最早的提交者胜**（时间戳相同则按 op_id/store 字典序 tie-break）。

负方 TX-4002 被做四件事，保证账本与通知都不多算：

1. 负方所在库追加**补偿反向分录** `LE-REV-TX-4002 = -9999`（append-only，
   余额代数和自然抵消，不删历史）；
2. 负方 outbox 通知 `NTF-TX-4002` 置 `cancelled`，永不补送；
3. 去重凭据映射 UPSERT 改判赢家 `TX-4001`（并写 reconcile journal）；
4. 负方 biz 标 `rolled_back`，双向 CDC 跳过该 op（但补偿分录与裁决痕迹保留）。

随后 `mig.drain()` 双向追平：赢家 TX-4001 复制到新库、补偿/裁决状态复制到旧库，
两库余额收敛到 **74000**。全局 canonical 求和只统计 `status=committed` 的
去重业务 op，TX-4002 被排除、其 +9999 与补偿 -9999 抵消。

### 3.6 延迟通知：至少一次 + 接收端去重

- outbox 是“需要补送的通知”的持久提交点，`due_at` 支持延迟（演练中
  NTF-TX-2003 延迟 7s，时钟推到 T+20s 才泵送）；
- 泵只有在总线成功返回后才 `mark_sent`；ack 丢失计入 `ambiguous` 且保留 pending；
- 接收端 `NotifyLedger.delivery` 以 `ntf_id` 为主键，`accept()` 事务内
  先查后插，重复投递返回 `is_new=False`；
- 每次尝试写 `attempt_log`（`delivered_new / delivered_dup / ack_lost`），
  对账 `notify-no-double` 核对“应发集合 == 接收端去重集合”且取消项未送达。

演练 E7 中两库 outbox 副本各泵一轮 + 一次 ack 丢失补送：全局 9 次发送尝试
（3 次首次、1 次 ack_lost、5 次重复去重），接收端只有 **4 个**不同通知。

---

## 4. 演练时间线与验收数字

`drill` 用确定性虚拟时钟（起点 `1_760_000_000_000`）和 5 条故障规则，
30+ 条硬断言任一失败即非零退出。完整输出见
[`docs/drill-transcript.txt`](docs/drill-transcript.txt)。

| 时间 | 场景 | 注入/动作 | 关键验证 |
|---|---|---|---|
| T+0.0 | E0 种子 + 回填 | TX-SEED +10000 旧库；backfill → 新库；进入 DUAL | 新库余额 10000/v1；水位初始化 |
| T+0.0 | E1 g1→旧库 TX-2001 +10000 | CP-DB `after_commit` 丢回包 | 判定 `written_lost_reply`；probe `db=True dedup=False`；续跑后旧库 20000/v2，`LE-TX-2001` 唯一 |
| T+0.5 | E2-pre g2 陈旧读 | 新库视图停在 v1 | 读到 balance=10000/version=1 |
| T+1.0 | E2 旧→新同步 TX-2001 | CP-DB `before_commit` 中止 | probe 无痕迹 → `not_written`；同 bundle 重试 applied=3，新库 20000/v2 |
| T+2.0 | E3 g2→新库 TX-2002 +20000 | 带 `expected_version=1` 撞 actual=2 | `VersionConflict` 回滚无痕迹；刷新 v2 重试 → 40000/v3 |
| T+3.0 | E4 新→旧同步 TX-2002 | CP-DB `after_commit` 丢回包 | 判定写了未回；重跑幂等补齐 dedup/outbox；旧库 40000/v3 |
| T+3.9 | E5a g2 在途 TX-2003 +30000→新库 | CP-DB 提交后丢回包 | 新库 70000/v4 已生效，dedup/outbox 缺 |
| T+4.0 | E5b **切流回退 ROLLBACK** | 同一 `IDEM-TX-2003` 重发旧库完整三 CP | 旧库 70000/v4；同一 op/指纹；`NTF-TX-2003` due=T+7s |
| T+5.0 | E6a 冲突窗口 | 旧库 TX-4001 +4000，`IDEM-DUP-X` fpA | 旧库 74000/v5 |
| T+5.1 | E6b 同窗口 | 新库 TX-4002 +9999，同 `IDEM-DUP-X` fpB | 新库 79999/v5；对账检出 1 冲突；修复前 **FAIL=5** |
| T+5.2 | E6c 裁决 | 先提交者 TX-4001 胜；补偿 `LE-REV-TX-4002=-9999`；取消 NTF-TX-4002；凭据改判；TX-4002 rolled_back | 4 个修复动作全部落库 |
| T+5.3 | 收敛 drain | o2n `ops=2 applied=4 dup=2`；n2o `ops=1 dup=3 skip_rolled_back=1` | 双库均 74000；冲突清零 |
| T+20.0 | E7 通知补送 | 时钟推进；旧库 2 轮 + 新库 1 轮；NTF-TX-2003 首次 ack_lost | 9 次尝试 / 4 个不同通知 / 5 份重复副本 |
| T+20.1 | 最终校验 | canonical 求和 + 独立 `Reconciler.run()` | 对账 **PASS=11 FAIL=0 WARN=0 INFO=1** |

**最终不变量数字（演练硬断言）：**

```
两库账户 acct-merchant 余额：      旧=74000 (version=5)  新=74000 (version=6)
canonical 去重业务和：
  TX-SEED +10000 + TX-2001 +10000 + TX-2002 +20000
  + TX-2003 +30000 + TX-4001 +4000 = 74000
  （TX-4002 +9999 已 rolled_back，由 LE-REV-TX-4002 -9999 抵消，不计入）
通知：不同送达 4 个 = NTF-TX-2001/2002/2003/4001
      发送尝试 9 次 = delivered_new 3 + ack_lost 1 + delivered_dup 5
      NTF-TX-4002 cancelled 且从未送达
故障事件：5 条规则全部按预期触发
对账：12 项检查中 11 PASS + 1 INFO，0 FAIL（修复前曾报 5 FAIL）
```

测试还会在临时目录重跑 `run_drill` 后**重新打开同一工作目录**执行只读
`Reconciler.run()`，模拟独立进程对账；并以 `cli.main([...])` 进程内冒烟
`drill / reconcile / status`，保证命令与库 API 行为一致。

---

## 5. 命令参考

| 命令 | 作用 | 常用参数 |
|---|---|---|
| `drill` | 运行同窗口冲突+回退剧本演练（内置故障与硬断言，退出码=是否全过） | `--workdir D`（默认 `.migrate-lab`）、`--no-reset`、`--json` |
| `reconcile` | 12 项对账，文本/JSON 报告，有 FAIL 时退出码 1 | `--workdir D`、`--fix`、`--json` |
| `migrate backfill` | 旧库全量快照（账户/分录/biz/凭据/outbox）回填新分片并初始化水位 | `--workdir D` |
| `migrate sync` | 双向 CDC 增量同步，默认 drain 到无积压 | `--once`（每方向一轮）、`--rounds N` |
| `notify pump` | 扫描两库 outbox 到期通知并投递补送 | `--store old\|new\|both`、`--rounds N` |
| `write` | 向指定库提交一笔写入（完整三 CP，CLI 用墙钟） | `--to old\|new --op ID --account A --delta N`、`--idem K`、`--reason`、`--delay-ms`、`--expected-version V`、`--gen g1\|g2`、`--no-notify` |
| `status` | 阶段、双水位、两库账户/计数、通知台账 | `--workdir D` |
| `init-demo` | 在旧库播种 `acct-demo` 与期初 `TX-OPEN +10000` | `--workdir D` |

所有命令共享同一套文件布局，因此一个进程跑 `drill` 产生的实验室，
可以被另一个进程的 `reconcile` 直接读取核对。

---

## 6. 测试覆盖

`tests/test_migratekit.py`（`python3 -m unittest discover -s tests -v`，11 项）：

1. `test_mutation_apply_is_idempotent_on_both_stores` — 两库同一请求重放只加一次余额、只有一条 `LE-<op>`；
2. `test_three_commit_points_each_committed_separately` — 三个 CP 各一条 cp_journal 标记、顺序齐备；
3. `test_cas_conflict_rolls_back_everything` — 陈旧 `expected_version` 抛 `VersionConflict`，无任何 TX 痕迹、余额不变，刷新后成功；
4. `test_same_idem_different_body_rejected_on_row_store` — 同键异体 `DedupConflict`，负方不留分录；
5. `test_abort_before_commit_classified_not_written_and_retry_succeeds` — 提交前中止 → `not_written` → 重试成功；
6. `test_drop_reply_after_commit_classified_written_lost_and_resume` — 提交后丢包 → `written_lost_reply` → `ClientCaller` 幂等续跑补齐三点；
7. `test_ack_lost_then_resend_is_deduped` — ack 丢失后补送：`delivery_count=1`、attempt 两行 `ack_lost/delivered_dup`、收件箱 1 个不同 ID + 1 重复副本；
8. `test_backfill_then_bidirectional_sync_converges` — 回填 + 双向原生写入经 drain 后双库均 15000、三 op 双向齐备；
9. `test_cross_store_same_idem_conflict_fix_compensates_loser` — 聚焦迷你冲突：裁决赢家 TX-WIN、`LE-REV-TX-LOSE=-9999`、biz rolled_back、凭据改判、修复后对账全 PASS、双库 14000；
10. `test_scripted_drill_passes_and_standalone_reconcile_passes` — 完整演练断言 counts（74000/4 通知/9 尝试/5 故障）并在重开目录后对账通过；
11. `test_cli_drill_and_reconcile_commands` — CLI 进程内冒烟 drill/reconcile/status 退出码 0 且写出 `drill-report.json`。

---

## 7. 交付不变量（验收口径）

1. **账实一致**：每个库每个账户 `balance == 全部分录 delta 代数和`（含补偿分录）。
2. **单操作单分录**：每个 op 在每个库恰好一条正常分录；补偿分录以 `LE-REV-<loser>` 独立存在。
3. **三 CP 齐备**：任意已提交 op 的 db/dedup/outbox 标记可被 probe 发现；中断可幂等续跑。
4. **超时可二分**：提交前中止=没写（无痕迹可重试）；提交后丢包=写了未回（有痕迹只补齐）。
5. **跨库余额收敛**：同步/裁决后两库同一账户余额相等，且等于 canonical 去重业务和。
6. **凭据唯一绑定**：同一 `idem_key` 在两库最终绑定同一 `(op_id, fingerprint)`；冲突有裁决记录。
7. **冲突必补偿**：负方有反向分录、通知 cancelled、biz rolled_back、CDC 跳过；账本不重算。
8. **通知不重算**：接收端去重后不同 `NTF-id` 集合 == 应发集合；多次尝试/双库副本只产生 attempt 日志。
9. **命令可复现**：`drill` 退出码 0 且报告 `passed=true`；独立 `reconcile` 退出码 0、`FAIL=0`。

## 8. 原型边界（生产化方向）

- 存储用 SQLite 单文件/多分片模拟，无真实网络 RPC；超时以提交边界钩子精确注入，
  语义与真实“请求超时但服务端可能已提交”一致。
- 时钟在演练中是确定性虚拟时钟；手工 CLI 命令使用墙钟。
- 生产化时把 SQLite 换成行表 OLTP 与分片 KV（如 TiKV/DynamoDB 类），
  保留本原型的模式即可：**稳定 ID 幂等、三提交点（或等价的事务+outbox）、
  提交痕迹探测、CDC 水位、冲突裁决+补偿、接收端去重台账**。
- 跨分片原子性在原型中按账户分区收敛到单分片；真实系统的跨分片操作需
  saga/最大努力 + 对账兜底，本原型的对账修复正是这一兜底的可执行版本。
