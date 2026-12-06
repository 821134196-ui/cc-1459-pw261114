# 两代后端切换代理 `genbridge`

一个**纯 Python 3.11 标准库**实现的请求代理，连接两代后端：

- **旧一代（v1）**：协议分两次确认 —— `SUBMIT → ACCEPT（已接受）→ RESULT（最终结果）`；
- **新一代（v2）**：协议只回一次最终结果 —— `CALL → FINAL`。

升级切换的那一刻，系统里必然存在一批「旧后端已经 `ACCEPT`、但 `RESULT` 还没回来」的在途请求。
本代理把这些对应关系**持久化到 SQLite**，把**代理侧超时、传输断线、后端真终态**分成三条独立处理路径，
用确定性的**转换安全集合**决定每个在途请求能否跨版本续接；对无法安全转换的请求给出**明确的终局结果**
（真实旧终态，或带对账句柄的 `in_doubt`），绝不挂起、绝不猜测成功。
并用可编排回执顺序的替身后端做真实 loopback TCP 测量，回答：
**「一直等旧请求结束」与「主动转接新后端」各自多占用多少连接。**

- 功能/故障/恢复/测量测试：**47 个 `unittest` 用例，全部通过（约 5.5 秒，零第三方依赖）**
- 端到端口述演示：`python3 run_demo.py`
- 测量报告（中文 Markdown + 原始 JSON）：[`reports/connection-measurement.md`](reports/connection-measurement.md)

---

## 1. 任务要求与交付对照

| 原始要求 | 交付物 | 验证 |
|---|---|---|
| 连接两代后端的请求代理 | `bridge/proxy.py`（front 服务 + 三条上游腿）、`bridge/upstream.py` | `tests/test_e2e_basic.py` |
| 旧协议两次确认、新协议一次最终 | `bridge/old_backend.py`（SUBMIT/ACCEPT/RESULT/QUERY/STATE）、`bridge/new_backend.py`（CALL/FINAL） | 端到端 happy path 测试 |
| 升级时已有接受但未完成的请求 | `Proxy.cutover()` 只对 `OLD_ACCEPTED` 集合做计划并唤醒每个关联的竞态循环 | `tests/test_cutover_ordering.py` |
| 持久化对应关系 | SQLite `correlations` 表（`client_id ↔ old_id ↔ new_id`）+ 追加式 `events` 日志，WAL | `tests/test_store.py`、`tests/test_restart_recovery.py` |
| 超时、断线、后端终态分开处理 | `_race_old_terminal` 四选一优先级；三条路径各自落事件、各自结算 | `tests/test_faults.py`（4 个故障用例） |
| 设计跨版本续接集合 | `bridge/classification.py`：`handoff_reissue` / `handoff_resume` / `drain_only`，纯函数确定性分类 | `tests/test_classification.py`（12 用例） |
| 无法安全转换给出明确结果 | drain 等真实旧终态；异常时 CAS 落 `in_doubt` + `reconcile_id` + 退避 QUERY 对账 + `STATUS_REQ` | `test_faults.py` 丢失/超时用例 |
| 替身后端控制回执顺序 | 脚本化 `OldStep`/`NewStep`：accept/terminal 延迟、fifo/reverse/burst、FIN/RST、作业存活/丢失、带外 QUERY 状态、新端幂等去重 | `bridge/scenarios.py`、`run_demo.py` |
| 测出两种策略各多占多少连接 | `bridge/ledger.py` 连接台账（峰值扫描 + connection·seconds + 腿/标签拆分），`run_benchmark.py` 生成报告 | `tests/test_ledger.py`、`tests/test_benchmark_smoke.py`、`reports/` |

---

## 2. 架构总览

```
                            客户端（任意 TCP 对端）
                                  │  长度前缀 JSON 帧
                                  │  REQ / STATUS_REQ
                                  ▼
        ┌──────────────────────────────────────────────────────┐
        │                    Proxy（asyncio 单线程）            │
        │  front 腿：_on_front 每连接一个任务                     │
        │  每个 client_id 一个 driver 任务 + 一个 CAS 答案       │
        │  竞态：旧 RESULT / 断线 / 超时看门狗 / cutover 信号     │
        │  分类器 classification（确定性）                       │
        │  对账器 _reconcile_old（指数退避 + 截止时间）          │
        └───────┬───────────────────────────────┬──────────────┘
                │ 旧腿（request-scoped）          │ 新腿（one-shot）
                │ SUBMIT → ACCEPT → RESULT       │ CALL → FINAL
                │ QUERY  → STATE（带外对账/恢复）  │
                ▼                                 ▼
   ┌──────────────────────────┐     ┌──────────────────────────┐
   │ OldStub（v1 替身后端）     │     │ NewStub（v2 替身后端）    │
   │ 作业表 + 脚本回执/丢包/丢失 │     │ 脚本 FINAL + 幂等去重缓存  │
   └──────────────────────────┘     └──────────────────────────┘
                │
                └── SQLite（WAL）：correlations 映射 + events 追加日志 + meta
                     默认在临时目录（测试/基准），生产可指定 db_path
```

三条 TCP 腿在台账中按 `leg`（`front` / `old` / `new`）与 `tag`
（`client`、`old-submit`、`old-reconcile`、`new-direct`、`new-handoff`、`new-resume`）
分别记账，测量时永不混算。

### 模块清单

| 文件 | 职责 |
|---|---|
| `bridge/protocol.py` | 统一帧编解码（`[>I uint32 BE][UTF-8 JSON]`，上限 32 MiB）、消息类型/结果码/响应信封 |
| `bridge/proxy.py` | 代理主体：front 服务、驱动状态机、四向竞态、cutover、转接、对账、重启恢复、CAS 结算 |
| `bridge/classification.py` | 转换安全集合分类器（操作能力矩阵 + 幂等/续接规则 + resume 令牌指纹） |
| `bridge/store.py` | SQLite 持久化：schema、映射读写、CAS `set_answer`、事件日志、对账字段、恢复查询 |
| `bridge/ledger.py` | 连接台账：open/close 时间戳、任意窗口峰值并发扫描、connection·seconds、按腿/标签汇总 |
| `bridge/upstream.py` | `OldSession`（旧两确认会话，reader 任务持有共享 terminal Future）、`old_query_status`、`new_call` |
| `bridge/old_backend.py` | v1 替身后端：脚本化 ACCEPT/RESULT/延迟/丢连接(RST/FIN)/作业丢失/QUERY |
| `bridge/new_backend.py` | v2 替身后端：脚本化单次 FINAL、延迟、drop/abort、幂等键去重缓存 |
| `bridge/scenarios.py` | 场景与种子：PATTERN 操作循环、fifo/reverse/burst 回执排序、`fault_demo_seeds()` |
| `bridge/benchmark.py` | 真实 TCP 跑一个场景的 drain/handoff 实验，采集边界 gauge 与两个窗口的台账指标 |
| `bridge/report.py` | 渲染中文 Markdown 报告 + 写 JSON |
| `bridge/client.py` | 测试/演示用客户端：`send_request` / `send_status` |
| `run_demo.py` | 故障三路径 + reverse K=12 双策略口述演示 |
| `run_benchmark.py` | 跑三个标准场景 × 两策略，生成 `reports/connection-measurement.{md,json}` |
| `tests/` | 9 个测试模块、47 个用例（自定义 `AsyncTestCase` 走普通 `asyncio.run`，见 §10） |

---

## 3. 通信协议

所有三条腿使用同一种帧：

```
+------------------+------------------------------------------+
| uint32 BE length | UTF-8 JSON payload（length <= 32 MiB）    |
+------------------+------------------------------------------+
```

长度为 0 或超过 32 MiB 直接判为帧错误；JSON 解析失败返回 `BAD_REQUEST` 后关闭。

### 客户端 ↔ 代理（front 腿）

请求：

```json
{"type": "REQ", "id": "c-000-fifo-slow-unsafe",
 "op": "order.create", "args": {"seq": 1}, "idempotency_key": "idem-001"}
```

状态查询（异步拿结果/对账状态）：

```json
{"type": "STATUS_REQ", "id": "c-000-..."}
```

响应信封 `RESP` 的关键字段：`type`、`id`、`outcome`（`ok` / `error` / `in_doubt`）、
`code`、`message`、`data`、`via`（`old` / `new` / `new-handoff` / `new-resume` /
`old-recovery` / `in-doubt`）、`old_req_id`、`new_req_id`，`in_doubt` 时带 `reconcile_id`。

`STATUS_RESP` 的契约（**已交付答案不可变**）：

- 已有 CAS 答案：`status="answered"`（状态非 `IN_DOUBT`）或 `"in_doubt"`（冻结的显式未知结果），
  始终回带 `answer` 与 `reconcile_state`（`none/pending/done/lost`）；
  若后台对账后来拿到旧终态，额外给 `late_terminal`，但**不覆盖**已交付答案；
- 仍在处理：`status="pending"` + 当前 `state` 与后端 id；
- 未知 id：`status="unknown"`。

主要结果码：

| code | 含义 |
|---|---|
| `OK_OLD_SECOND_CONFIRM` | 旧端第二次确认（含旧端业务失败则为 `OLD_TERMINAL_ERROR`，`outcome=error`） |
| `OK_NEW_FINAL` | 切流前直接走新端的单次 FINAL |
| `OK_NEW_HANDOFF` / `OK_NEW_RESUME` | 切流/故障后 reissue / resume 转接成功 |
| `OK_OLD_RECOVERED` | 代理重启后经 QUERY 恢复的旧终态 |
| `OLD_SECOND_CONFIRM_TIMEOUT` | 代理等待旧第二确认超时，且该请求不可安全转换 → 明确 `in_doubt` |
| `OLD_CONNECTION_DISCONNECTED` | 旧连接在终态前断线且不可转换 → 明确 `in_doubt` |
| `NEW_FINAL_TIMEOUT` / `NEW_CONNECTION_DISCONNECTED` | 新腿调用失败且重试后仍无终态 → `in_doubt` |
| `HANDOFF_FAILED_OUTCOME_UNKNOWN` | 转接本身失败，结果未知 → `in_doubt` + 对账 |
| `BAD_REQUEST` / `OLD_BACKEND_UNAVAILABLE` / `PROXY_WAIT_TIMEOUT` / `PROXY_INTERNAL_ERROR` | 协议/连接/等待层错误 |

### 代理 ↔ 后端

- 旧腿：`SUBMIT{cid,op,idempotency_key,args}` → `ACCEPT{old_id,cid,accepted_at}`
  → `RESULT{old_id,cid,terminal:true,outcome,code,message,data}`；
  带外 `QUERY{old_id}` → `STATE{old_id,state: accepted|done|lost|unknown,result?}`。
- 新腿：`CALL{cid,op,idempotency_key,args,resume?}` → `FINAL{new_id,cid,terminal:true,...}`。
  `resume` 是分类器生成的跨代续接令牌（含 `old_id`、op、幂等键与 args 的 SHA-256 指纹前 16 位）。

---

## 4. 持久化对应关系与重启恢复

SQLite（`PRAGMA journal_mode=WAL; synchronous=NORMAL`，`check_same_thread=False`）三张表：

- **`correlations`**：每个客户端请求一行，`client_id` 主键；存 `op/args/幂等键`、
  `state` 状态机位置、`strategy/decision_kind/decision_reasons`、
  **`old_id`（第一次确认）**、**`new_id`（新端单次终态）**、`old_terminal_json`、
  `new_terminal_json`、**`answer_json`（CAS 结算的不可变客户端答案）**、
  `reconcile_state/reconcile_json`、时间戳与 `attempts`；
  建有 `state` / `old_id` / `idempotency_key` 索引。
- **`events`**：追加式事件流（`seq AUTOINCREMENT`），记录 `RECEIVED / REQUEST_RETRY /
  OLD_SUBMIT / OLD_ACCEPT / OLD_TERMINAL / OLD_TIMEOUT / OLD_DISCONNECT / CUTOVER /
  HANDOFF_DECISION / HANDOFF_DETACH_OLD / HANDOFF_NEW_CALL / NEW_FINAL / ANSWERED /
  IN_DOUBT / RECONCILE_QUERY / OLD_LATE_TERMINAL / OLD_LOST / RECOVERY /
  RECONCILE_EXHAUSTED / OLD_SUBMIT_FAILED` 等，带 JSON detail。
- **`meta`**：`cutover_at`、`cutover_strategy` 等。

**恰好一次结算**：`Store.set_answer` 用
`UPDATE correlations SET answer_json=?, state=? WHERE client_id=? AND answer_json IS NULL`
做 CAS；只有赢得 CAS 的驱动会发布答案并写 `ANSWERED/IN_DOUBT` 事件。
客户端用同一 `id` 重试时，只要 `answer_json` 已存在就原样重放持久化信封，**不再触碰任何后端**
（测试断言旧端作业数始终为 1）。

**重启恢复**（`recover_on_start=True`，见 `tests/test_restart_recovery.py`）：

1. 启动时列出未结算/存疑行；已交付 `in_doubt` 但对账仍 `pending/none` 的，重新拉起对账；
2. 没有答案的行重新驱动：若已有 `old_id`，旧 socket 已随旧进程消失，**只用 `QUERY` 按 `old_id`
   带外对账（绝不重新 SUBMIT）**；拿到 `done` 终态则以 `via=old-recovery` CAS 结算；
   `lost` 则落 `in_doubt(OLD_CONNECTION_DISCONNECTED)`；超时/耗尽同样给明确 `in_doubt`；
3. 测试用真实 SQLite 文件 + 仍在监听的替身旧端：杀掉第一个 Proxy（客户端看到 front EOF），
   用同一 DB 文件启动第二个 Proxy，断言恢复出的答案、`old_id` 与事件链、旧端 `accepted_count()==1`、
   同 id 重试重放、`STATUS_REQ` 返回 `answered`。

> 环境注意：本工作区 `/workspace` 是 9p/DrvFs 挂载，实测同步 SQLite 提交均值约 1.3 ms
> （最差 13.5 ms，3000 次提交 3.91 s，而本地 overlay `/tmp` 为 0.11 s），会卡住单事件循环并污染
> 亚百毫秒时序。因此 `run_demo.py` / `run_benchmark.py` / 测试的数据库默认放在
> `tempfile.mkdtemp()`（本地文件系统）；基准可用环境变量 `GENBRIDGE_BENCH_DIR` 指定目录。
> 持久化与恢复语义由真实文件库的测试覆盖，不受影响。

---

## 5. 超时、断线、后端终态：三条路径严格分开

每个在途关联有**恰好一个 driver 任务**和一个 `OldSession`；reader 任务持有一个共享
`terminal: Future`，它只可能被 reader 完成一次：

- 收到 `RESULT` → `OldTerminal(kind="terminal", msg)`；
- 读到 EOF / `IncompleteReadError` / `ConnectionResetError` / `FrameError` →
  `OldTerminal(kind="disconnect", reason=...)`。

driver 在 `_race_old_terminal` 的每一轮用 `asyncio.wait({terminal, handoff_event_wait, watchdog},
FIRST_COMPLETED)` 竞速，**优先级固定**：

1. **真实后端终态永远优先**（包括业务失败 `outcome=error`）：直接以旧端 `RESULT` 为权威答案
   CAS 结算（`via=old`，code `OK_OLD_SECOND_CONFIRM` 或 `OLD_TERMINAL_ERROR`），
   写 `OLD_TERMINAL` 事件；它不会被误记成超时或断线（测试断言事件链中没有
   `OLD_TIMEOUT/OLD_DISCONNECT`，且 `reconcile_state=none`）。
2. **切流信号**：对该关联做确定性分类；安全则 `_handoff_to_new`
   （先记 `HANDOFF_DECISION` → 发 `HANDOFF_DETACH_OLD` 并 `await session.detach()`
   **先关旧连接** → 再开新腿 CALL → 用 FINAL 结算 `OK_NEW_HANDOFF/OK_NEW_RESUME` →
   后台 QUERY 对账旧作业）；不安全则把状态回退 `OLD_ACCEPTED`、清信号、继续等旧终态。
3. **代理侧结果超时**（`old_result_timeout` 内没等到第二确认）：关闭旧会话、记一次
   `OLD_TIMEOUT`，进入统一故障处理 `_handle_old_fault(reason="timeout")`。

断线由 terminal Future 走同一个 `_handle_old_fault(reason="disconnect")`，记 `OLD_DISCONNECT`。

`_handle_old_fault` 的决策：

- 分类为安全 **且** 当前策略是 `auto` → 与切流同样的自动转接（故障救援），客户端拿到
  `OK_NEW_HANDOFF`，后台对账把迟到的旧终态记为 `OLD_LATE_TERMINAL`（`reconcile_state=done`）；
- 否则（`drain` 策略，或 `drain_only` 类别）→ 立即 CAS 交付明确的
  `in_doubt`（`OLD_SECOND_CONFIRM_TIMEOUT` 或 `OLD_CONNECTION_DISCONNECTED`，
  消息说明「旧后端已接受但第二终态未知、不属于可安全续接集合」），
  置 `reconcile_state=pending` 并拉起有界对账。

对账循环 `_reconcile_old`：首次先等 `reconcile_interval`，之后间隔 ×1.5、封顶
`reconcile_max_delay`，受 `reconcile_deadline_s` 墙钟与 `reconcile_max_attempts` 限制；
`done` → 存 `reconcile_json` + `OLD_LATE_TERMINAL`；`lost` → `OLD_LOST`；
耗尽 → `RECONCILE_EXHAUSTED` 且保持 `pending`（重启后可再恢复）。
**对账结果只写独立列与事件，绝不回写已 CAS 交付的答案**；客户端通过 `STATUS_REQ`
看到冻结答案 + `reconcile_state` + 可选 `late_terminal`。

`run_demo.py` Part 1 用 `fault_demo_seeds()` 演示了完整三件套（实测输出见 `.runtime/demo_run2.log`
或自行运行）：

- `c-fault-timeout`（只读，旧终态迟到 0.35 s > 0.12 s 看门狗）→ `OK_NEW_HANDOFF` +
  `STATUS answered reconcile=done`，事件链
  `RECEIVED → OLD_ACCEPT → OLD_TIMEOUT → HANDOFF_DECISION → HANDOFF_DETACH_OLD → NEW_FINAL → ANSWERED → OLD_LATE_TERMINAL`；
- `c-fault-disconnect-safe`（只读 `report.render`，ACCEPT 后 FIN 断线但作业存活）→
  同样救援成功，事件含 `OLD_DISCONNECT`；
- `c-fault-lost-unsafe`（`payment.charge` 非幂等 + RST + 作业丢失）→
  `outcome=in_doubt code=OLD_CONNECTION_DISCONNECTED reconcile_id=c-fault-lost-unsafe`，
  `STATUS in_doubt reconcile=lost`，事件链止于 `OLD_DISCONNECT → IN_DOUBT → OLD_LOST`。

---

## 6. 切换期间能跨版本续接的请求集合

分类器 `bridge/classification.py` 是**纯函数**（无 IO、无时钟），输入
`op / idempotency_key / old_id / args / CutoverConfig(strategy, shared_idempotency_namespace,
allow_resume)`，输出唯一的 `Decision(kind, safe, reasons, resume_token)`：

| 类别 | 判定规则 | 切流/故障时的动作 |
|---|---|---|
| `handoff_reissue` | 只读操作（`query.get`、`report.render`、`search.query`，副作用 `none`）——重放无副作用；**或** 幂等变更（`order.create`、`subscription.renew`）且带稳定幂等键、两代共享去重命名空间 | 直接向新端发新的 `CALL`（带同一幂等键），新端去重缓存保证不二次执行 |
| `handoff_resume` | 登记为新端支持跨代续接的幂等操作（`fulfillment.start`、`payout.schedule`）且有 `old_id` | 发带 `resume` 令牌的 `CALL`：令牌 = `{generation, old_id, op, idempotency_key, payload_fingerprint=SHA-256(规范化 args)[:16]}`，新端记录 `resumed_from_old`，同一逻辑请求续接而非盲重放 |
| `drain_only` | 非幂等变更（`payment.charge`、`stock.reserve`、`account.transfer`）；**未登记操作**；幂等操作缺键；幂等键存在但两代命名空间不共享；`strategy="drain"` | 保留旧连接等真实 `RESULT`；旧腿超时/断线则交付明确 `in_doubt` + 对账 |

操作矩阵是显式注册表 `OP_REGISTRY`（真实部署可替换为迁移能力矩阵配置），
分类理由逐条写入 `decision_reasons` 与 `HANDOFF_DECISION` 事件，可审计。

标准场景 K=12 的固定循环 `PATTERN = [query.get(reissue), order.create(reissue),
fulfillment.start(resume), payment.charge(drain)]` 重复 3 轮，
因此每个场景的转换集合恒为 **6 reissue + 3 resume + 3 drain_only = 9 可转接 / 3 仅 drain**
（K=4 的冒烟场景则是 2+1+1）。`run_scenario` 报告里的 `composition` 取自场景种子的固有构成，
与当次策略无关——drain 运行的 `plan` 会按策略强制全部分到 drain，报告不会把它误当成场景构成。

`Proxy.cutover(strategy="auto"|"drain")` 幂等：首次调用置 `cutover_done`、`mode="new"`
（**切流后新来的 REQ 直接走新端**）、写 meta、对 `list_by_state(OLD_ACCEPTED)` 做
`cutover_plan`（含每个 cid 的分类明细）、写 `CUTOVER` 事件并 `set()` 每个在途运行时的
`handoff` Event；重复调用直接返回已有 plan。对于「ACCEPT 恰好发生在 cutover 之后」的驱动，
`_drive_old` 在拿到 ACCEPT 后检查 `cutover_done` 并立即 set 自己的信号，消除窗口期漏唤醒。

---

## 7. 回执顺序编排与连接占用测量

### 替身后端的编排能力

`OldStep` / `NewStep` 是脚本化行为规格：

- `accept_delay`：第一次确认延迟；`complete_after`：ACCEPT 后到第二次终态的延迟（`None` = 永不回终态）；
- `outcome/code/message/data`：可脚本化业务错误终态（如 `OLD_BIZ_FAILED 余额不足`）；
- `drop_after` + `abort`：ACCEPT 后按点关闭（FIN `writer.close()`）或 RST（`transport.abort()`）；
- `drop_kills_job`：断线同时让旧作业丢失（QUERY 报 `lost`），否则作业存活（QUERY 最终 `done`）；
- `query_delay`：带外查询延迟。

场景排序 `_delay_ranks`：`fifo`（按序号顺序）、`reverse`（逆序，最慢尾落在 #0 只读请求上）、
`burst`（所有延迟 ~40–60 ms 集中到达，drain 成本下限）。基准给每个请求唯一幂等键
`idem-{i:03d}`，替身按 key 选脚本，因此**回执顺序是确定性可控的**；
`result_sent` 日志带 loop 时钟偏移，报告据此输出「旧回执实际发出顺序」与「客户端完成顺序」。

`NewStub` 还实现了幂等去重：同一 `idempotency_key` 的**顺序**重放返回缓存的 FINAL 与同一
`new_id`（测试覆盖 `dedup_hit` 标记与调用计数；并发在途重复不在该契约内）。

### 台账测量方法

`ConnectionLedger` 对每条代理拥有的 TCP 连接记 `open/close` 的单调时钟时间与 `leg/tag`。
统计时把每条连接裁到窗口 `[ws, we]` 得到区间，再把端点展开成 `(时间, +1/-1)` 事件排序
（**同一时刻 close(-1) 排在 open(+1) 之前**，零长度换手不算重叠），扫描得到：

- `peak_concurrent`：窗口内最大并发连接数（回答「峰值要开多少条连接」）；
- `conn_seconds`：并发数对时间的积分（回答「连接容量被占用多久」，单位 connection·seconds）；
- 任意时刻 gauge `active_at(t)`（用于 T0 边界计数）与分箱采样 `sample_gauge`。

两个窗口：`metrics_switch` = **T0（`cutover()` 前一刻）→ 最后一个客户端收到应答**；
`metrics_window` = T0 → 后台对账全部结束。另有 `metrics_full` 全量。

### 本次基准结果（`reports/connection-measurement.md`，2026-12-06 20:44 生成）

环境 Python 3.11.2 / Linux x86_64，真实 loopback，状态库在 `/tmp/genbridge-bench-wyo34f18`。
所有 6 次运行的 12 个客户端全部拿到确定终态，应答分布与设计完全一致
（handoff：`new-handoff×6 + new-resume×3 + old×3`；drain：`old×12`；
handoff 对账 `done=9 / none=3`）。

| 场景（K=12，6 reissue+3 resume / 3 drain） | 策略 | T0 时 old-submit / front | 切换窗 old-submit conn·s | new conn·s | front conn·s | new 峰值 | 客户端最大等待 |
|---|---|---|---|---|---|---|---|
| fifo（慢尾 #11 是不可转换 payment） | drain | 12 / 12 | **4.371** | 0 | 4.378 | 0 | 0.721 s |
| fifo | handoff | 12 / 12 | **1.405** | 0.296 | 1.712 | 9 | 0.718 s |
| reverse（慢尾 #0 是可转换只读） | drain | 12 / 12 | **5.071** | 0 | 5.078 | 0 | 0.823 s |
| reverse | handoff | 12 / 12 | **0.973** | 0.298 | 1.283 | 9 | 0.620 s |
| burst（回执快速集中） | drain | 12 / 12 | **0.570** | 0 | 0.574 | 0 | 0.077 s |
| burst | handoff | 12 / 12 | **0.163** | 0.290 | 0.463 | 9 | 0.078 s |

（handoff 切换窗内另有少量 `old-reconcile` 短 QUERY 连接：fifo 0.267 / reverse 0.310 /
burst 0.040 conn·s；含对账的 old 腿合计分别为 1.671 / 1.282 / 0.202。）

**对题目的直接回答：**

1. **峰值连接数（瞬态容量）两种策略在切流点相同**：T0 都有 K=12 条继承的旧请求连接 +
   12 条客户端连接（台账总峰值 24）。handoff 不抬高 T0 峰值；9 个可转换请求在各自决策后
   **先关旧连接、再开新连接**（单请求内两条后端腿不叠加），新链路区间峰值 = 可转接集合大小 9；
   3 个 drain_only 继续占旧连接。
2. **连接持有时长（connection·seconds）才是策略差异所在**，且旧回执越慢、慢尾越落在可转换
   请求上，handoff 优势越大：
   - **reverse（最典型的升级切换）**：old-submit 占用 5.071 → 0.973 conn·s，**下降 81%**；
     把 0.298 的新连接计入后，请求路径后端总时长 5.071 → 1.271，**净降 75%**；
     客户端平均等待 0.440 → 0.129 s、最大 0.823 → 0.620 s。
   - **fifo**：old-submit 4.371 → 1.405（**−68%**）；计入新连接 4.371 → 1.701（**−61%**）。
     最大等待几乎不变（0.721→0.718），因为最慢的 #11 正是必须等旧终态的 `payment.charge`。
   - **burst（drain 成本下限）**：drain 本来只需 0.570；handoff 的新连接有 ~0.29 的固定成本，
     请求路径合计 0.453，仍净降 20%；此时两种策略客户端等待都在 ~80 ms。
3. **主动转接「多占」的连接是短暂的新腿**：每条新调用寿命仅数十毫秒（脚本 `new_delay`
   25–35 ms + 环回握手），9 条合计约 0.29–0.30 conn·s、峰值 9；它替换掉的是可转换集合
   原本要持有数百毫秒到近 1 秒的旧连接。后台 QUERY 对账只产生短连接（全程累计 ≤0.35 conn·s，
   峰值 6–7，退避轮询不会形成连接风暴）。

> 数字来自当次运行的台账实时计算；固定脚本排程下跨次运行有调度抖动（drain 与 reverse/burst
> handoff 的关键格非常稳定，fifo handoff 残余格因窗口内对账轮询相位会有十几个百分点波动）。
> 报告头部已写明口径；`tests/test_cutover_ordering.py` 用 K=8、宽间距延迟把核心不等式
> （handoff old conn·s < drain×0.7、new conn·s < drain×0.35、T0 gauge=K、路由分布精确）
> 固化为可重复断言，`tests/test_benchmark_smoke.py` 还会跑通两种策略并渲染/落盘报告。
> 重新生成：`make benchmark`（约 15 秒）。

---

## 8. 快速开始

要求 **Python 3.11+**（开发环境为 3.11.2），**仅标准库**，无需 `pip install`
（`requirements.txt` 只含说明注释；`pyproject.toml` 声明 `dependencies = []`；
若已装 pytest 也可直接 `pytest`，但 unittest runner 是一等入口）。

```bash
# 1) 全部 47 个测试（约 5.5 秒；可用 -W always::ResourceWarning 观察套接字清理）
make test
# 等价：python3 -m unittest discover -s tests -t . -v

# 2) 端到端口述演示：故障三路径 + reverse K=12 双策略
make demo
# 等价：python3 run_demo.py

# 3) 生成 reports/connection-measurement.md 与 .json（约 15 秒）
make benchmark
# 等价：python3 run_benchmark.py
GENBRIDGE_BENCH_DIR=/tmp/your-db-dir python3 run_benchmark.py   # 指定状态库目录

make clean   # 删除 .runtime/、reports/connection-measurement.* 与 __pycache__
```

> 本交付的验证环境是最小化容器，**未安装 `make`**；上面每个 `make` 目标下面给出的
> `python3` 等价命令就是实际执行并通过的入口（47 个用例 OK）。在装有 make 的环境中
> `make test/demo/benchmark/clean` 行为与这些命令逐条一致。

测试套件说明：`unittest.IsolatedAsyncioTestCase` 在 Python 3.11 硬编码
`asyncio.Runner(debug=True)`，调试模式的慢回调检测会把任务调度放慢约一个数量级，使
10–70 ms 的脚本回执竞速失真（快速旧终态本就应按「终态优先」合法获胜）。
`tests/_stack.py` 因此提供自定义 `AsyncTestCase`，用普通 `asyncio.run()` 运行异步用例，
与 `run_demo.py` / `run_benchmark.py` 的生产计时 regime 一致；场景延迟也留有充分裕量。

---

## 9. 作为库接入真实后端

代理本身不依赖替身；替身只是本任务用于受控测量的后端。接入真实 v1/v2 后端时，
让真实后端说 §3 的帧协议（或替换 `bridge/upstream.py` 中的会话实现为你的协议适配）：

```python
import asyncio
from bridge.proxy import Proxy, ProxyConfig

async def main():
    cfg = ProxyConfig(
        host="0.0.0.0", port=8080,
        old_host="old-backend.internal", old_port=9100,
        new_host="new-backend.internal", new_port=9200,
        db_path="/var/lib/genbridge/correlations.db",  # 本地文件系统，勿放 9p/网络挂载
        strategy="auto",                 # 切流/故障时自动转接安全集合
        old_result_timeout=2.0,
        reconcile_interval=0.03, reconcile_max_delay=0.25,
        reconcile_deadline_s=3.0,
        recover_on_start=True,          # 重启后 QUERY 恢复未结算关联
    )
    proxy = Proxy(cfg)                    # 也可注入自定义 Store / ConnectionLedger
    port = await proxy.start()
    print("proxy listening on", port)

    # 升级窗口到达时（运维动作/发布脚本）：
    plan = await proxy.cutover(strategy="auto")
    print(plan["total_accepted"], plan["reissue"], plan["resume"], plan["drain_only"])

    # 进程退出时：
    await proxy.aclose()

asyncio.run(main())
```

客户端只需按帧协议发 `REQ`，并可用同一 `id` 发 `STATUS_REQ` 轮询 `in_doubt` 关联；
`bridge/client.py` 的 `send_request/send_status` 可直接作为参考客户端。

---

## 10. 测试布局

| 测试模块 | 用例数 | 覆盖 |
|---|---|---|
| `tests/test_store.py` | 7 | schema、CAS 恰好一次、事件、恢复查询、JSON 映射（同步） |
| `tests/test_classification.py` | 12 | 操作矩阵、只读/幂等/续接/非幂等/缺键/命名空间/策略分支、指纹（同步） |
| `tests/test_ledger.py` | 6 | 峰值扫描、同刻 close-before-open、窗口裁剪、conn·s、gauge |
| `tests/test_protocol.py` | 5 | 长度前缀编解码、Unicode、EOF、坏帧、响应信封 |
| `tests/test_e2e_basic.py` | 8 | 旧 happy path 事件顺序、同 cid 重放、新直连、新端共享键去重、front 协议校验 |
| `tests/test_faults.py` | 4 | 故障三件套（超时救援/断线救援/丢失 in_doubt）、业务错误终态、不安全超时+迟到终态不覆盖、新端超时 in_doubt |
| `tests/test_cutover_ordering.py` | 2 | K=8 fifo drain 顺序/T0 gauge；混合 K=8 双策略路由分布、持久化事件链、占用不等式 |
| `tests/test_restart_recovery.py` | 1 | 杀代理→同库重启→QUERY 恢复→重放/STATUS |
| `tests/test_benchmark_smoke.py` | 2 | 小场景双策略跑通、composition/计数/对账、Markdown+JSON 渲染落盘、`run_all` |

运行中所有服务器均为真实 loopback TCP、所有持久化均为真实 SQLite 文件（临时目录），
没有 mock 网络或存储。

更深的设计取舍（Future 所有权、CAS、先 detach 后 call、退避对账、台账扫描正确性、
调试运行时计时坑等）见 [`docs/DESIGN.md`](docs/DESIGN.md)。
