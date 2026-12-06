# `genbridge` 设计说明（DESIGN）

> 本文记录实现背后的设计取舍、并发所有权、一致性边界与测量口径。
> 需求对照、快速开始与实测数字见 [`../README.md`](../README.md)；
> 生成的测量报告见 [`../reports/connection-measurement.md`](../reports/connection-measurement.md)。
>
> 代码基线：Python 3.11.2，**仅标准库**；分支 `pointwise-delivery`，任务号 `26.11/1459`。

---

## 1. 问题模型

升级窗口里同时存在两代协议，而切换动作发生时，旧后端已经对一批请求给出了**第一次确认**
（`ACCEPT`：请求已持久化、作业已受理），但**第二次终态**（`RESULT`）尚未返回。这批请求
既不能简单丢弃（旧后端可能正在执行），也不能无条件重发到新后端（非幂等操作可能重复扣款/
重复占库存）。代理要在不阻塞新流量的前提下，把这批「已接受未完成」的关联安全地送到终局。

问题可以拆成四个必须分别回答的子问题：

1. **对应关系持久化**：`client_id ↔ old_id（第一次确认）↔ new_id（单次终态）`，进程重启后可续接。
2. **三类终态来源分开**：后端真实终态、代理侧等待超时、传输断线（EOF/RST/帧错误）是三种
   不同性质的事件，必须有不同的事件、结果码与后续动作，不能合并成一个「失败」。
3. **确定性的跨版本集合**：每个在途请求被分到且仅被分到一个续接类别
   （`handoff_reissue` / `handoff_resume` / `drain_only`），分类是纯函数、可审计、可复现。
4. **容量代价可测**：用真实 TCP + 可编排回执顺序的替身后端，量化「一直 drain 等旧结果」
   与「auto 主动转接安全子集」各自占用的连接峰值与连接·秒。

### 明确的非目标

- 不做跨两代后端的分布式事务或两阶段提交——两代后端是独立系统，代理只能通过
  **幂等键共享命名空间**、**跨代 resume 令牌**与**带外对账**把重复执行风险降到可证明的范围。
- 不追求高 QPS/多实例水平扩展；本交付是一个结构完整、可在 loopback 上被测试与测量的
  参考实现，容量测量的目的是比较两种策略的**相对代价**，不是压测代理本身。
- 替身后端是测量与验证工具，不是生产后端；真实接入只需让后端说 `bridge/protocol.py` 的帧协议，
  或替换 `bridge/upstream.py` 的会话适配。

---

## 2. 组件与依赖方向

```
run_demo.py / run_benchmark.py / tests/
        │  驱动（真实 TCP 客户端 + 真实 SQLite 文件）
        ▼
bridge.client ──帧──▶ bridge.proxy.Proxy
                          │
        ┌─────────────────┼──────────────────────────────┐
        ▼                 ▼                              ▼
 bridge.protocol    bridge.store (SQLite/WAL)      bridge.ledger
 （帧编解码/码表）    （correlations + events + meta）  （连接台账，纯内存）
        │                 ▲                              ▲
        ▼                 │ 读写                         │ open/close
 bridge.upstream ─────────┘                              │
   OldSession / old_query_status / new_call             │
        │  帧                                            │
        ▼                                                │
 bridge.old_backend.OldStub   bridge.new_backend.NewStub ┘
   （v1 脚本替身）              （v2 脚本替身）
        ▲
 bridge.scenarios（Seed/OldStep/NewStep/PATTERN/排序秩）
 bridge.benchmark（run_scenario/run_all：实验编排 + 指标汇总）
 bridge.report（渲染中文 Markdown + JSON）
```

依赖是单向的：`proxy` 依赖 `protocol / store / ledger / upstream / classification`；
`upstream` 依赖 `protocol / ledger`；替身与场景不依赖 proxy（它们只实现对端协议），
因此替身可以被任意客户端复用，测试也可以直接对替身发裸帧。

`Proxy` 允许注入 `store` 与 `ledger`（`Proxy(cfg, store=..., ledger=...)`），
基准正是用同一个 ledger 贯穿一次实验的全部三条腿。

---

## 3. 线协议的设计

三条 TCP 腿（client↔proxy、proxy↔old、proxy↔new）共用同一套极简帧：

```
+---------------------------+--------------------------------------------+
| uint32 BE 长度 L          | UTF-8 JSON 字节，0 < L <= 32 MiB            |
+---------------------------+--------------------------------------------+
```

实现见 `bridge/protocol.py` 的 `send_frame` / `recv_frame`：

- 用 `struct.Struct(">I")` 打包长度；`readexactly(4)` 读头，`readexactly(L)` 读体。
- **EOF 与帧错误严格区分**：读长度头时若一个字节都没读到（`IncompleteReadError.partial`
  为空）抛 `EOFError`（对端正常关闭）；若读到半个头、长度为 0、超过 32 MiB、体截断、
  JSON 非法或顶层不是对象，抛 `FrameError`。这个区分直接喂给第 5 节的「断线 vs 协议错误」
  路径：`EOFError`/`ConnectionResetError`/`OSError` 归为传输断线，坏帧由 front 腿回
  `BAD_REQUEST` 后关闭。
- 统一编解码让代理、两个替身、测试裸客户端共享同一个 codec，测量中的每条连接都是
  真实 socket，不存在进程内函数调用冒充网络腿。

消息类型按代际分开命名，避免「一个 `RESULT` 到底是哪一代的终态」的歧义：

| 腿 | 帧 | 方向 | 语义 |
|---|---|---|---|
| front | `REQ` / `RESP` | C→P / P→C | 客户端只看到现代的「一请求一终答」；`STATUS_REQ` / `STATUS_RESP` 用于异步查询 |
| old | `SUBMIT` / `ACCEPT` / `RESULT` | P→O / O→P / O→P | 旧协议两次确认；`RESULT` 是第二次、也是终态 |
| old | `QUERY` / `STATE` | P→O / O→P | 带外按 `old_id` 查作业状态（对账/恢复） |
| new | `CALL` / `FINAL` | P→N / N→P | 新协议一次终态；`CALL` 可带 `resume` 令牌 |

客户端 `RESP` 用 `outcome ∈ {ok, error, in_doubt}` + 细分 `code` 表达结果。码表
（`protocol.C_*`）刻意把题目要求区分的三类来源拆成不同 code：

- 真实后端终态：`OK_OLD_SECOND_CONFIRM` / `OLD_TERMINAL_ERROR` /
  `OK_NEW_FINAL` / `NEW_FINAL_ERROR` / `OK_NEW_HANDOFF` / `OK_NEW_RESUME`；
- 代理侧超时：`OLD_SECOND_CONFIRM_TIMEOUT`、`NEW_FINAL_TIMEOUT`、`PROXY_WAIT_TIMEOUT`；
- 传输断线：`OLD_CONNECTION_DISCONNECTED`、`NEW_CONNECTION_DISCONNECTED`；
- 转接/未知：`HANDOFF_FAILED_OUTCOME_UNKNOWN`、`OLD_BACKEND_UNAVAILABLE`、
  `BAD_REQUEST`、`PROXY_INTERNAL_ERROR`。

`via` 字段记录答案实际来自哪条路径（`old` / `new` / `new-handoff` / `new-resume` /
`old-recovery` / `in-doubt`），使报告与事件链可以逐请求核对。

---

## 4. 并发模型与任务 / Future 所有权

整个代理跑在**单个 asyncio 事件循环线程**上；台账是无锁的（所有调用都在同一线程），
SQLite 用 `check_same_thread=False` 的单连接 + 每次状态变更 `commit()`。这是刻意的
简单化：交付目标是语义正确与可测量，不是高吞吐；WAL + `synchronous=NORMAL` 下
`/tmp` 本地文件系统的同步提交约 0.04 ms 量级，不会扭曲百毫秒级脚本竞速。
生产化若要更高吞吐，把 `Store` 调用丢进 `asyncio.to_thread` / 专用写线程即可，
状态机与 CAS 语义不变。

### 4.1 任务与 Future 的所有权表

| 对象 | 创建者 | 数量/生命周期 | 谁可以完成/取消它 |
|---|---|---|---|
| front 连接处理器 `_on_front` 任务 | `asyncio.start_server` 内部创建，代理在回调里 `current_task()` 登记进 `Proxy._front_tasks` | 每条客户端连接一个；连接 EOF/坏帧/代理关闭时结束 | 代理 `aclose()` 取消并 gather；`finally` 里 `ledger.close` + `writer.close` |
| 关联 driver `_drive` 任务 | `_ensure_driver(cid)`，每个 `client_id` 至多一个（任务结束回调从 `_drivers` 摘除） | 每个有 REQ 的 cid 一个；结算后返回 | 代理 `aclose()` 取消并 gather；driver 自身捕获 `CancelledError` 后重抛 |
| 客户端等待 Future | `_handle_req` 里 `loop.create_future()`，加入 `_waiters[cid]` 集合 | 每个在等答案的 front REQ 一个；`_settle → _publish` 置结果 | 只有 `_publish` 置 `result`；`asyncio.wait_for` 超时只取消这个等待 Future，**不影响 driver** |
| `OldSession.terminal` Future | `OldSession.submit` 在连上旧端后创建 | 每个旧请求会话一个；由旧腿 reader 任务持有 | **只由 `OldSession._read_loop` 完成一次**（收到 `RESULT` → `terminal`；EOF/RST/帧错误 → `disconnect`）。driver 把它直接传给 `asyncio.wait`，**永远不取消它** |
| 竞态本地等待任务 `handoff_wait` / `timeout_wait` | `_race_old_terminal` 每一轮新建 | 每轮两个；`asyncio.wait` 返回后在 `finally` 中取消未完成者 | 只有竞态循环自己取消 |
| 旧腿 reader 任务 `_read_loop` | `submit` 收到合法 `ACCEPT` 后 `create_task` | 每个旧会话一个 | `OldSession.aclose()` 取消并 await；reader 的 `except CancelledError: raise` 保证被取消时不会伪造一个 disconnect 终态 |
| 对账任务 `_reconcile_old` | `_spawn_reconcile` | 每次需要后台对账一个，登记进 `_reconcile_tasks`，done 回调自摘 | 代理 `aclose()` 取消并 gather；`drain_background()` 可等待其自然结束 |
| 替身每连接处理器 | `OldStub/NewStub.start_server` 的包装回调 `_serve_connection` | 每条打到替身的 TCP 连接一个，登记进 `Stub._tasks` | 包装 `finally` 关闭并 `wait_closed` writer；`Stub.aclose()` 关 server 后取消并 gather 快照 |

### 4.2 为什么 `session.terminal` 不能被取消

这是本实现最关键的并发细节。`terminal` 是 reader 任务与 driver 之间的**单值信箱**：
reader 在长连接上读帧，一旦旧端在代理超时关闭**前后**发出 `RESULT`，这个结果必须有地方
落账。若 driver 在超时分支里 `cancel()` 掉 `terminal` Future，那么：

- 迟到的 `RESULT` 到达时 `terminal.done()` 已为 True（cancelled），`set_result` 会抛
  `InvalidStateError` 或被忽略；
- 即使后续 QUERY 对账能补回状态，「真实终态优先」的竞速语义与事件链都会被污染。

因此超时路径的做法是：driver 判定看门狗到期后调用 `await session.aclose()` **取消 reader
任务并关闭传输**，然后以 `reason="timeout"` 进入故障处理——此时 `terminal` 从未被完成，
也不需要被完成；迟到的旧作业由独立的 `old-reconcile` QUERY 连接去查，记为
`OLD_LATE_TERMINAL`，而不是试图从已关闭的 submit 连接上抢救帧。

反过来，断线路径中 reader 自己把 `terminal` 完成成 `OldTerminal(kind="disconnect")`，
driver 从竞态中醒来走 `reason="disconnect"`；两条路径在代码入口
`_handle_old_fault(reason=...)` 汇合，但事件码（`OLD_TIMEOUT` vs `OLD_DISCONNECT`）、
结果码与叙述都不同。

### 4.3 竞态循环与固定优先级

`_race_old_terminal` 是一个 `while True` 循环，每一轮都重新创建信号等待与看门狗：

```python
handoff_wait = create_task(runtime.handoff.wait())
timeout_wait = create_task(asyncio.sleep(cfg.old_result_timeout))
await asyncio.wait({session.terminal, handoff_wait, timeout_wait},
                    return_when=FIRST_COMPLETED)
# finally: 取消两个本地 waiter（若仍 pending）
```

醒来后按**固定顺序**判定（`bridge/proxy.py` `_race_old_terminal`）：

1. `session.terminal.done()` 且 kind=`terminal` → 以旧 `RESULT` 为权威答案结算；
   kind=`disconnect` → 断线故障路径。**真实终态优先级最高**，即使它与 cutover 信号、
   看门狗在同一次事件循环唤醒中同时就绪，也先检查 terminal。
2. `runtime.handoff.is_set()` → 分类：安全则转接；不安全则把状态从 `HANDOFFING`
   回退为 `OLD_ACCEPTED`、`clear()` 信号、`continue` 进入下一轮。
3. 否则必然是看门狗到期（`FIRST_COMPLETED` 的三者之一）→ 关会话、记 `OLD_TIMEOUT`、
   走超时故障路径。

> 语义细节：当 cutover 信号到达但分类为 `drain_only` 时，循环 `continue` 会开启一个
> **全新的完整 `old_result_timeout` 看门狗**。也就是说看门狗衡量的是「每一轮等待第二确认
> 的预算」，而不是从首个 ACCEPT 起的总时长。在本任务的脚本排程里，drain-only 请求的
> 终态延迟（fifo 最慢尾约 0.7 s、reverse 最慢 #0 是可转换请求）都远小于默认 2.0 s 看门狗
> （测试里用 1.0 s 与加宽延迟），因此不会把「cutover 后仍在正常等旧结果」误判成超时。
> 生产化时若希望看门狗是「ACCEPT 后的绝对上限」，把 deadline 提到循环外即可。

### 4.4 两层「等待超时」不要混淆

- **`old_result_timeout`（协议看门狗，driver 内）**：等旧协议第二确认的预算。到期是
  第 5 节的三条主路径之一，会驱动状态机、落事件并最终 CAS 结算一个权威答案
  （转接成功或 `in_doubt`）。
- **`front_wait_timeout`（客户端处理器等待预算，`_handle_req` 内 `wait_for(waiter, ...)`）**：
  一条 front 连接上的 REQ 愿意等 driver 多久。默认 20 s（基准里调到 30 s），远大于任何
  脚本延迟。它超时只让**这一个客户端请求**先收到一个 `PROXY_WAIT_TIMEOUT` 的 `in_doubt`
  提示（带 `reconcile_id=cid`），**不写 `answer_json`、不终止 driver**；driver 随后的
  结算照常 CAS 落库，客户端用同一 `id` 发 `STATUS_REQ` 或重试 REQ 就能拿到持久化答案。
  这保证「处理器等待 deadline」不会被误当成「关联的终态」。

---

## 5. 状态机与三条终态路径

### 5.1 持久化状态

`bridge/store.py` 定义的状态（`correlations.state`）：

```
RECEIVED
   │ insert_request（ON CONFLICT DO NOTHING）
   ▼
OLD_SUBMITTING（常量保留；当前 _drive_old 直接 submit，不落此态）
   │ SUBMIT 成功 + 收到 ACCEPT，set_old_accept(old_id)
   ▼
OLD_ACCEPTED ──────────────── cutover 信号 / 故障时分类
   │                          │
   │ 收到 RESULT（权威）      │ 安全(auto)
   ▼                          ▼
OLD_TERMINAL              HANDOFFING ──▶ NEW_SUBMITTING ──▶ NEW_DONE
   │                          │                                   │
   │ CAS 结算                  │ 不安全：回退 OLD_ACCEPTED 继续等    │ CAS 结算
   ▼                          ▼                                   ▼
ANSWERED（answer.outcome=ok/error）                        ANSWERED
   │
   ├─ 看门狗到期 → OLD_TIMEOUT      ┐
   └─ 传输断线   → OLD_DISCONNECTED ┘
              │
              ├─ 分类安全且 strategy=auto → HANDOFFING → 转接新端 → NEW_DONE → ANSWERED
              └─ 否则 → CAS 落 IN_DOUBT（冻结 answer）
                              + reconcile_state=pending
                              + 后台 QUERY 对账
                                   done → reconcile_json + OLD_LATE_TERMINAL（answer 不变）
                                   lost → reconcile_state=lost + OLD_LOST
                                   耗尽 → 保持 pending + RECONCILE_EXHAUSTED（重启可再恢复）
```

`IN_DOUBT` 本身既是 `state` 也是 `answer.outcome="in_doubt"` 的结算态：
`Store.set_answer` 根据 `answer.outcome` 决定写 `ANSWERED` 还是 `IN_DOUBT`。

### 5.2 三条路径的事件签名

测试与演示正是按事件链区分路径（`tests/test_faults.py`、`run_demo.py` Part 1）：

- **真实旧终态**：`RECEIVED → OLD_ACCEPT → OLD_TERMINAL → ANSWERED`
  （业务失败时 `OLD_TERMINAL.detail.outcome="error"`，答案 `outcome=error` +
  `OLD_TERMINAL_ERROR`，仍然是权威答案，`reconcile_state=none`，事件链中绝无
  `OLD_TIMEOUT/OLD_DISCONNECT`）。
- **代理超时 + 安全救援**：`… → OLD_ACCEPT → OLD_TIMEOUT → HANDOFF_DECISION
  (trigger=timeout) → HANDOFF_DETACH_OLD → HANDOFF_NEW_CALL → NEW_FINAL → ANSWERED
  →（后台）OLD_LATE_TERMINAL`。注意 `OLD_TIMEOUT` 事件只由 `_handle_old_fault`
  记录一次（竞态分支只更新状态，不重复发事件）。
- **断线 + 安全救援**：同上但首故障事件是 `OLD_DISCONNECT`（detail 含 EOF/reset/
  FrameError 原因）。
- **不安全请求的异常**：`… → OLD_DISCONNECT → IN_DOUBT`，随后对账
  `OLD_LOST`（作业丢失）或 `OLD_LATE_TERMINAL`（作业存活、迟到终态被记录但不覆盖答案）。

---

## 6. 结算一致性：CAS 恰好一次 + 答案不可变

### 6.1 唯一答案与 CAS

每个 `client_id` 在 `correlations` 行里只有一个 `answer_json`。结算统一走
`Proxy._settle` → `Store.set_answer`：

```sql
UPDATE correlations
   SET answer_json = ?, state = ?, settled_at = ?, updated_at = ?
 WHERE client_id = ? AND answer_json IS NULL;
```

`cursor.rowcount == 1` 表示赢得结算。只有赢家：

1. 写 `ANSWERED` 或 `IN_DOUBT` 事件（带 `code/via/outcome`）；
2. 调用 `_publish` 把答案置给当前所有等待 Future。

输家（理论上只有重启恢复与在途 driver 并发这两种极端）不重复写事件、不重复发布语义。
同一 cid 的 driver 由 `_ensure_driver` 保证单任务；客户端同 id 重试在
`_handle_req` 开头检查 `rec["answer"]`，已存在就**原样重放持久化信封，不再连任何后端**
（`tests/test_e2e_basic.py` 断言旧替身 `accepted_count()==1`）。

### 6.2 已交付答案不可变，迟到终态另册存放

切换/超时/断线后，代理可能已经基于新端 FINAL（或 `in_doubt` 结论）把答案发给客户端；
旧后端的迟到 RESULT 随后才被 QUERY 对账发现。此时**绝不能回写 `answer_json`**：

- 客户端可能已经把 `OK_NEW_HANDOFF` 当作结果展示/入账，覆盖会造成同一请求两个互相矛盾的答案；
- CAS 契约本身就是「一个 cid 一个终答」。

迟到旧终态写入独立的 `reconcile_json` + `reconcile_state="done"` 与
`OLD_LATE_TERMINAL` 事件。`STATUS_REQ` 在已有答案时返回冻结的 `answer`、
`reconcile_state`，并仅在对账 `done` 时附加 `late_terminal` 字段，供客户端/运维做
差异核对与后续补偿（例如旧端其实也执行了一次——这正是共享幂等命名空间要防止的情形；
若命名空间不共享，该请求根本不会被分类为可转接）。

`tests/test_faults.py::test_unsafe_timeout_returns_in_doubt_and_late_terminal_does_not_overwrite`
专门固化这条不变量：先交付 `in_doubt`，旧终态随后到达，断言 RESP 不变、
STATUS 同时给出 `in_doubt` 答案与 `late_terminal`。

---

## 7. 跨版本续接集合（分类器形式化）

`bridge/classification.py` 是**纯函数**：无 IO、无时钟、无随机；输入
`(op, idempotency_key, old_id, args, CutoverConfig)`，输出不可变 `Decision`
（`kind/safe/reasons/resume_token`）。`partition_resumable` 对一批 Store 行分桶并把
`Decision` 挂到 `rec["_decision"]` 上，供 `cutover_plan` 输出逐条理由。

### 7.1 判定真值表（`strategy="auto"`）

| 条件（按短路顺序） | 类别 | safe | 动作 |
|---|---|---|---|
| `strategy="drain"` | `drain_only` | 否 | 全部保留旧链路 |
| op 不在 `OP_REGISTRY` | `drain_only` | 否 | 未知操作最保守 |
| 副作用 `none`（`query.get`/`report.render`/`search.query`） | `handoff_reissue` | 是 | 直接重发 CALL，重放无副作用 |
| 登记 `new_resume_supported` 且 `allow_resume` 且有 `old_id`（`fulfillment.start`/`payout.schedule`） | `handoff_resume` | 是 | 带 resume 令牌 CALL，同一逻辑请求续接 |
| 副作用 `idempotent` 且有 key 且 `shared_idempotency_namespace=True`（`order.create`/`subscription.renew`） | `handoff_reissue` | 是 | 带同一幂等键 CALL，新端去重 |
| 幂等但有 key、命名空间不共享 | `drain_only` | 否 | 跨代去重不成立，防重复 |
| 幂等但无 key | `drain_only` | 否 | 无法证明重放安全 |
| 副作用 `non_idempotent`（`payment.charge`/`stock.reserve`/`account.transfer`） | `drain_only` | 否 | 永不盲转 |

判定顺序把「能证明安全」的路径放在前面，所有无法证明的情况一律落到 drain——
**安全失败（fail-safe）方向始终是等待旧结果而不是猜测可转**。每条 `reasons` 都是中文
审计说明，写入 `decision_reasons` 列与 `HANDOFF_DECISION` 事件。

### 7.2 resume 令牌与载荷指纹

```python
token = {
  "generation": "old->new",
  "old_id": old_id,
  "op": op,
  "idempotency_key": idempotency_key,
  "payload_fingerprint": sha256(
      json.dumps(args, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
  ).hexdigest()[:16],
}
```

规范化（`sort_keys=True` + 紧凑分隔符 + `ensure_ascii=False`）保证同一逻辑 args
无论键顺序如何都得到同一指纹；截断 16 位只是展示/比对用途，令牌本身随 `CALL.resume`
发给新替身，新端记录 `resumed_from_old=<old_id>`。真实部署中新后端应校验指纹与它从
旧端 ACCEPT 记录中取得的载荷一致，不一致则拒绝续接并走对账。

### 7.3 场景构成与策略解耦

标准 K=12 场景的操作循环 `PATTERN` 每 4 个请求覆盖一类：

```
query.get(readonly→reissue) ×3
order.create(keyed idempotent, shared ns→reissue) ×3
fulfillment.start(resume-capable→resume) ×3
payment.charge(non-idempotent→drain_only) ×3
```

故场景**固有构成**恒为 `6 reissue + 3 resume + 3 drain_only`（K=4 冒烟为 `2+1+1`）。
`benchmark.run_scenario` 直接从 `seed.expect_kind` 统计 `composition`，与本次调用的
`strategy` 无关；drain 运行时 `cutover_plan(strategy="drain")` 会把 plan 计数强制成
`total=12, drain_only=12`，报告同时保留 `composition`（场景真相）与 `plan`（策略动作），
二者不会被混为一谈。

---

## 8. Cutover 时序与「先 detach 后 call」

### 8.1 切换点的精确位置

基准实验（`bridge/benchmark.py::run_scenario`）的时序：

1. 启动 OldStub/NewStub/Proxy（临时目录里的**全新** SQLite，先删 `.db/-wal/-shm`）；
2. 并发发起 K 个客户端 REQ；
3. `await proxy.wait_accepted(K)`——轮询 `correlations` 中 `OLD_ACCEPTED` 计数达到 K，
   此时正是题目所说「所有请求都已被旧端接受、但没有一个拿到 RESULT」的状态；
4. `t_cut = time.monotonic()`，紧接着 `await proxy.cutover(strategy)`；
5. `await gather(所有客户端任务)` → `t_clients`；
6. `await proxy.drain_background()` 等全部对账结束 → `t_end`；
7. `finally` 依次 `proxy.aclose()`、`old.aclose()`、`new.aclose()`。

`cutover()` 幂等：首次调用置 `cutover_done=True`、`mode="new"`（**切换后新来的 REQ
直接走 `_drive_new` 的单次 CALL→FINAL**）、写 `meta(cutover_at/cutover_strategy)`、
生成并缓存 `cutover_plan`，然后遍历 `self._runtime`（此刻所有在途旧会话都注册在案）
逐个写 `CUTOVER` 事件并 `runtime.handoff.set()`；重复调用返回 `{"already": True, ...}`。

### 8.2 窗口期闭合：ACCEPT 恰好落在 cutover 之后

存在一个竞态窗口：某个 driver 已经发出 SUBMIT，但旧端 ACCEPT 帧在 `cutover()` 遍历
`_runtime` 之后才被处理。此时 cutover 的 `set()` 信号错过了它。闭合方式在
`_drive_old` 拿到 ACCEPT 之后：

```python
self.store.set_old_accept(cid, session.old_id)
self.store.add_event(cid, EV_OLD_ACCEPT, ...)
if self.cutover_done:
    runtime.handoff.set()      # 自检补信号
await self._race_old_terminal(...)
```

`CorrelationRuntime` 在 `_drive_old` 开头创建并登记进 `_runtime`，在 `finally` 弹出，
所以 cutover 遍历到的 runtime 与 driver 后续自检覆盖了「登记前/后」两种时序。

### 8.3 连接换手不叠加

转接实现 `_handoff_to_new` 的顺序是：

```
HANDOFF_DECISION（已在竞态分支写入）
  → add_event(HANDOFF_DETACH_OLD)
  → await session.detach()        # 取消 reader、writer.close()、ledger.close(old-submit)
  → await new_call(..., tag="new-handoff|new-resume")   # ledger.open(new, tag)
  → _answer_from_new（CAS + NEW_FINAL 事件）
  → _spawn_reconcile(old_id)     # 独立短 QUERY 连接，tag=old-reconcile
```

**先关旧请求连接、再开新调用连接**，因此对单个可转换请求而言，后端腿在交接点是
「一条换一条」，不会出现 old-submit 与 new-handoff 两条连接同时存活的双峰（台账扫描
在同刻时间戳上也把 close(-1) 排在 open(+1) 之前，零长度换手不计重叠）。这是 T0 峰值
K=12（旧）+ front 12 之外，handoff 新腿峰值恰好等于可转接集合大小 9、而不是 12+9 的
实现层面原因。对账 QUERY 发生在答案交付之后，是短命连接，只贡献很小的连接·秒。

### 8.4 两种策略的时间线对比

```
drain（策略=drain，分类全部 drain_only）
 T0  cutover(只翻 mode + 发信号；信号在 unsafe 分支被回退/清除)
      │ 12 条 old-submit 连接继续持有，直到各自脚本 RESULT
      ▼
 旧 RESULT 陆续到达 → 12 个 OK_OLD_SECOND_CONFIRM（顺序由 fifo/reverse/burst 决定）
 后台无对账（所有请求都拿到了真实终态，reconcile=none）

handoff（策略=auto）
 T0  cutover：9 个安全请求收到信号 → 分类 → detach 旧连接 → 开 new 腿 CALL
      │  6 reissue（new-handoff）+ 3 resume（new-resume）在 ~25–40ms 内拿到 FINAL
      │  3 个 drain_only 回退 OLD_ACCEPTED，继续在旧连接上等 RESULT（fifo 中最慢尾正是其中之一）
      ▼
 9 个客户端先收到 OK_NEW_HANDOFF/OK_NEW_RESUME；3 个收到 OK_OLD_SECOND_CONFIRM
 随后 9 条 old-reconcile QUERY 轮询旧作业 → 全部 done（OLD_LATE_TERMINAL，不覆盖答案）
```

---

## 9. 后台对账：有界指数退避

`_reconcile_old(cid, old_id)` 处理「代理不再在 submit 套接字上等待，但旧作业结局未知」
的所有情形（handoff detach 后、超时后、断线后、重启恢复后）。算法：

```
delay = reconcile_interval (=0.03 基准 / 0.01 测试)
deadline = loop.time() + reconcile_deadline_s (=3.0 / 2.0)
for attempt in range(reconcile_max_attempts=100):
    if loop.time() >= deadline: break
    await sleep(delay)
    state = await old_query_status(old_id)      # 独立短连接，失败返回 None
    if state is None:        delay = min(delay*1.5, reconcile_max_delay); continue
    if state == "done":      set_reconcile(done, result); event OLD_LATE_TERMINAL; return
    if state == "lost":      set_reconcile(lost); event OLD_LOST; return
    # accepted / unknown：继续退避轮询
    delay = min(delay*1.5, reconcile_max_delay)
set_reconcile(pending); event RECONCILE_EXHAUSTED
```

三个边界（**墙钟 deadline、最大尝试次数、间隔封顶**）共同保证：慢旧尾不会制造连接风暴，
也不会让对账任务永久挂住 `drain_background`（基准给 15 s 等待上限，超时会抛
`TimeoutError` 而不是静默）。替身的 QUERY 行为可脚本化：作业存活时在 `complete_after`
时刻后报 `done`（带原 RESULT），`drop_kills_job=True` 时永久报 `lost`。

恢复路径 `_drive_recovered` 复用同一套轮询，但结算动作不同：它是**答案缺失**的行，
拿到 `done` 就以 `via="old-recovery"` CAS 结算旧终态（测试里 code 对应
`OK_OLD_RECOVERED` 路径），`lost`/耗尽则结算 `in_doubt`。

---

## 10. 持久化与重启恢复

### 10.1 Schema 要点（`bridge/store.py`）

- `correlations`：`client_id TEXT PRIMARY KEY`；映射三 id（`old_id` 来自 ACCEPT、
  `new_id` 来自 FINAL）；状态机列；`strategy/decision_kind/decision_reasons`；
  三个 JSON 载荷列（`args_json`、`old_terminal_json`、`new_terminal_json`）；
  **`answer_json` 为 CAS 结算列**；`reconcile_state`（默认 `none`）+ `reconcile_json`；
  时间戳 `created_at/updated_at/accepted_at/cutover_at/settled_at` 与 `attempts`。
  索引：`idx_corr_state(state)`（cutover 计划与 `wait_accepted` 轮询）、
  `idx_corr_old(old_id)`（对账/恢复按旧 id 查）、`idx_corr_idem(idempotency_key)`。
- `events`：`seq INTEGER PRIMARY KEY AUTOINCREMENT` + `client_id` + `ts`（`time.time()`
  墙上时钟，仅用于审计排序；测量计时一律用 `time.monotonic()`）+ `kind` + `detail_json`，
  索引 `(client_id, seq)`。事件只追加，不更新不删除。
- `meta`：K/V，存 `cutover_at`、`cutover_strategy`。

所有写方法都是「执行 + `commit()`」；`update()` 对列名做白名单校验、对 JSON 列自动
序列化；`_row_to_dict` 把 JSON 文本还原为 dict/list。

### 10.2 启动恢复流程（`Proxy.start → recover`）

`list_for_recovery()` 选出：

```sql
answer_json IS NULL
   OR (state = 'IN_DOUBT' AND reconcile_state IN ('pending','none'))
```

然后分两类：

1. **已有冻结答案**（显式 `in_doubt` 已交付）但对账未完成：只重新 `_spawn_reconcile`，
   不重复结算、不重发请求。
2. **答案缺失**：写 `RECOVERY` 事件并 `_ensure_driver(cid)`。`_drive` 看到
   `old_id` 非空且状态属于 `OLD_ACCEPTED/OLD_TIMEOUT/OLD_DISCONNECTED/HANDOFFING`
   时进入 `_drive_recovered`——此时原代理进程的旧 TCP 套接字已随进程消失，**绝不能重新
   SUBMIT**（ACCEPT 意味着旧端已受理，重发可能造成第二次执行），只能用 `old_id` 走
   QUERY 带外确认。

`tests/test_restart_recovery.py` 用真实文件库 + 仍在监听的替身旧端验证完整链条：
Proxy A 在 1 个 ACCEPT 后被 `aclose()` 杀死（客户端观察到 front EOF）→ 用**同一 DB
文件**启动 Proxy B（`recover_on_start=True`）→ 客户端轮询拿到答案，断言
`via=old-recovery`、答案中的 `old_req_id` 与 A 持久化的 `old_id` 相同、原始 args/备注
保留、旧端 `accepted_count()==1`（没有重新 SUBMIT）、同 cid 重试走持久化重放、
`STATUS_REQ` 为 `answered`、事件链含 `RECOVERY → OLD_LATE_TERMINAL → ANSWERED`。

### 10.3 环境坑：9p/DrvFs 上的 SQLite 提交延迟

本工作区 `/workspace` 是 WSL2 下挂载的 Windows `C:`（9p/DrvFs）。实测在该挂载上
同步 SQLite 提交均值约 1.3 ms、最差 13.5 ms（3000 次提交约 3.91 s），而 `/tmp`
（overlay/ext4 本地）约 0.04 ms（3000 次约 0.11 s）。由于 Store 提交在事件循环线程上
同步执行，9p 上的延迟会：(a) 显著拖慢套件；(b) 给亚百毫秒的脚本竞速引入额外调度抖动。
因此 `run_demo.py`、`run_benchmark.py` 与 `tests/_stack.start_stack` 的数据库一律用
`tempfile.mkdtemp(prefix=...)`（落在 `/tmp`）；基准可用 `GENBRIDGE_BENCH_DIR` 指定
目录；报告始终写到 `/workspace/reports`。持久化与恢复语义由真实文件库测试覆盖，
换文件系统只影响计时，不影响正确性。生产部署应把 DB 放在**本地块设备/本地文件系统**，
不要放网络挂载或 9p。

### 10.4 恢复边界（诚实说明）

当前恢复对题目核心集合——**cutover 时已持有 `old_id` 的 OLD_ACCEPTED 关联**——是完整的
（QUERY 恢复或重启后续对账）。一个已知的窄边界：若代理在 **cutover 之后**为**全新
客户端请求**直接走新腿（`mode="new"`，状态 `NEW_SUBMITTING`、尚无 `old_id`）时崩溃，
重启后 `Proxy.mode` 取 `ProxyConfig.start_mode`（默认 `"old"`），`_drive_recovered`
因无 `old_id` 会按配置模式重新驱动。生产化的一行增强是在 `recover()` 开头从 `meta`
读回 `cutover_at/cutover_strategy` 以还原 `cutover_done/mode/strategy` 并重建
`plan`；这不影响本任务交付的迁移窗口恢复路径（重启测试不触发 cutover），故当前代码
未加入该改动，避免在已验证的终态前扩大变更面。

---

## 11. 连接台账与测量正确性

`bridge/ledger.py::ConnectionLedger` 是测量的计量仪器，设计目标是**可证明地回答容量问题**，
而不是靠采样估计。

### 11.1 记账模型

每条代理拥有的 TCP 连接在建立时 `ledger.open(leg, tag, peer, **meta)` 得到单调递增
`cid` 并记录 `opened_at=clock()`（默认 `time.monotonic`，可注入时钟）；关闭时
`ledger.close(cid)` 记录 `closed_at`（幂等：重复 close 不重复计时）。`leg ∈
{front, old, new}`，`tag ∈ {client, old-submit, old-reconcile, new-direct,
new-handoff, new-resume}`。所有上游会话与 front 处理器都在 `finally` 中配对 close，
基准结束时 `opened_total/closed_total` 可用于发现泄漏。

### 11.2 从区间到峰值与连接·秒

对统计窗口 `[ws, we]`，每条连接的存活区间先裁剪为 `[max(opened,ws), min(closed,we)]`，
`hi > lo` 才计入；`conn_seconds = Σ(hi-lo)`（并发数对时间的积分）。

峰值用端点扫描：把每个裁剪区间展开成 `(lo, +1)` 与 `(hi, -1)` 事件，排序键为
`(timestamp, delta)`——**同一时刻 `-1`（关闭）排在 `+1`（打开）之前**。这正确处理了
「先关旧连接、再开新连接」在同一 monotonic  tick 上完成的换手：若按 `(ts, +1)` 优先
排序，零长度交接会被误算成两条连接瞬时重叠，峰值虚高 1。`test_ledger.py` 有专门用例
`test_equal_timestamp_swap_does_not_double_count_peak` 与重叠区间、窗口裁剪用例锁定
该行为。

任意时刻的精确 gauge 是 `active_at(t)`（谓词 `opened_at <= t < closed_at`，未关闭视为
`+∞`）；`sample_gauge` 在窗口中分 24 桶取中点采样，供折线/柱状可视化。

### 11.3 三个窗口与口径选择

基准返回三套汇总：

- `metrics_switch = summarize(t_cut, t_clients)`：**切换窗**，T0（cutover 前一刻取的
  `t_cut`）→ 最后一个客户端收到应答。这是回答「切换期间策略占用多少请求路径连接」的
  主口径。
- `metrics_window = summarize(t_cut, t_end)`：T0 → 后台对账全部结束，包含对账 QUERY。
- `metrics_full = summarize()`：第一条连接 open → 最后一条 close 的全量（含 K 个客户端
  连接在发 REQ 前的建立时间与收尾）。

**标签口径 vs 腿口径**（本次交付中做过的一次重要修正）：`legs.old.conn_seconds`
聚合了 `old-submit` 与 `old-reconcile` 两个 tag。handoff 运行的对账轮询相位会让
`legs.old` 合计在跨次运行间有十几个百分点的噪声（同一 fifo handoff 单元格曾从
2.281 变到 1.667，主因是把 0.2–0.3 的对账连接秒混进了策略可比的请求路径指标）。
因此报告的策略对比头条统一使用 **`tags.old-submit.conn_seconds`**（drain 与 handoff
在该 tag 上是同一类「等待旧第二确认的请求连接」），而 `legs.old` 合计与
`tags.old-reconcile` 单独披露，回答「对账额外占多少」。`bridge/report.py` 的表头、
柱状图、结论计算都基于这一口径，并在报告头部写明计时 T0、窗口、方差与 K=8 测试断言。

### 11.4 为什么测量结论可信且可重复

- **真实 TCP**：三腿都是 `asyncio.start_server/open_connection` 的 loopback 套接字，
  帧经过真实序列化与 `drain`；台账时间戳取自真实 monotonic 时钟。
- **回执顺序确定性**：每个请求有唯一 `idempotency_key=idem-{i:03d}`，替身按 key 查
  `OldStep` 脚本；`_delay_ranks` 给出 fifo（顺序秩 0..K-1）、reverse（K-1..0，最慢尾
  落在 #0 只读可转换请求）、burst（秩全 0，延迟 ~40–60 ms 集中）、mixed（固定置换）。
  旧端 `result_sent` 日志带 loop 时钟偏移，报告输出实际回执顺序与客户端完成顺序。
- **实验隔离**：每次 `run_scenario` 使用独立 ledger、独立替身、独立代理与全新 DB 文件；
  `run_all` 每个实验之间 `sleep(0.05)` 让传输关闭回调与 GC  settle，避免上一轮 teardown
  调度扰动下一轮的亚百毫秒窗口。
- **断言固化**：`tests/test_cutover_ordering.py` 用 K=8、加宽延迟（accept 抖动、
  complete 0.05/0.08、new 0.03）断言路由分布精确为 `new-handoff×4 + new-resume×2 +
  old×2`、T0 gauge `old-submit=8 / front=8`、new 峰值 ≥5、对账
  `{done:6, none:2}`、事件链完整，以及占用不等式
  `handoff.old-submit.cs < drain.old-submit.cs * 0.7` 与
  `handoff.new.cs < drain.old-submit.cs * 0.35`；`test_benchmark_smoke.py` 用 K=4
  跑通双策略并渲染/落盘报告，断言 composition 文案 `可转接 3（reissue 2+resume 1）`。
- **诚实的方差声明**：报告数字来自单次脚本运行的台账实时计算；固定排程下跨次运行
  关键格稳定（reverse old-submit handoff 约 0.96–0.97 vs drain 约 5.06–5.07），
  但 fifo handoff 残余格受对账轮询相位影响会有波动；报告头部与 README §7 都注明了
  这一点，且用比例不等式测试而非绝对毫秒数来防回归。

### 11.5 实测结论的机制解读（2026-12-06 20:44 报告）

K=12、构成 9 可转（6 reissue+3 resume）/3 drain-only，6 次运行应答计数全部精确：

| 场景 | 策略 | T0 old-submit/front | old-submit 切换窗 conn·s | new conn·s | 客户端最大等待 |
|---|---|---|---|---|---|
| fifo | drain | 12/12 | 4.371 | 0 | 0.721 s |
| fifo | handoff | 12/12 | 1.405 | 0.296（峰值 9） | 0.718 s |
| reverse | drain | 12/12 | 5.071 | 0 | 0.823 s |
| reverse | handoff | 12/12 | 0.973 | 0.298（峰值 9） | 0.620 s |
| burst | drain | 12/12 | 0.570 | 0 | 0.077 s |
| burst | handoff | 12/12 | 0.163 | 0.290（峰值 9） | 0.078 s |

机制结论：

1. **切流点峰值连接数两策略相同**：T0 都继承 K=12 条旧请求连接 + K=12 条 front
   连接（台账总峰值 24）；handoff 不抬高 T0 峰值，新腿峰值 9 = 可转接集合大小，
   因为换手先关后开。
2. **差异在连接持有时长**：旧回执越慢、慢尾越落在可转换请求上，转接省得越多。
   reverse 旗舰格 old-submit 降约 81%，计入新腿后请求路径后端总连接秒
   5.071 → 1.271（净降约 75%），客户端平均等待 0.440 → 0.129 s。
3. **主动转接的代价是短暂新腿**：9 条新调用寿命数十毫秒，合计约 0.29–0.30 conn·s、
   峰值 9；它替换的是可转换集合原本数百毫秒到近 1 秒的旧连接。对账 QUERY 全程
   ≤0.35 conn·s（切换窗 fifo/reverse/burst 分别 0.267/0.310/0.040），退避轮询
   不形成风暴。burst 场景 drain 成本本就只有 0.570，handoff 的新腿固定成本使合计
   降幅收窄到约 20%——这正是「等待旧请求结束」在快回执下的成本下限，测量没有选择性
   地只报有利场景。

---

## 12. 替身后端的编排与清理

`bridge/old_backend.py` 的 `OldStub` 按 `dict[idempotency_key, OldStep]`（或默认
`OldStep`）脚本化每个旧作业：

- `accept_delay`：ACCEPT 前延迟（模拟受理耗时）；
- `complete_after`：ACCEPT 到 RESULT 的延迟；`None` 表示永不回终态；
- `outcome/code/message/data`：可脚本化业务失败终态（验证「后端终态即使是 error
  也是权威答案」）；
- `drop_after` + `abort`：ACCEPT 后按点关闭，`abort=False` 走 `writer.close()`（发 FIN），
  `abort=True` 走 `transport.abort()`（发 RST）；
- `drop_kills_job`：断线同时把作业从存活表移除，QUERY 报 `lost`；否则作业在
  `complete_after` 后转为 `done` 并保留结果供 QUERY；
- `query_delay`：QUERY 应答延迟。

`bridge/new_backend.py` 的 `NewStub` 脚本化单次 FINAL（`delay/outcome/code/data`、
`drop_after/abort`、`NewStep(delay=5.0)` 这种长睡眠用于超时测试），并实现顺序幂等
去重缓存：同一 `idempotency_key` 的**顺序** CALL 返回缓存 FINAL 与同一 `new_id`
（响应带 `dedup_hit=True`，测试断言调用计数）；并发在途重复按契约各自执行
（真实幂等中间件应加在后端，这是替身明确声明的边界）。

### 12.1 ResourceWarning 与 handler 任务跟踪（交付过程中修复的真实坑）

`asyncio.start_server(callback, ...)` 内部为每条连接通过
`StreamReaderProtocol.connection_made` 创建处理任务，但**没有**在该任务结束时关闭
`StreamWriter` 的 done-callback；若回调协程在长睡眠中被测试 teardown 取消、或直接
越过 `aclose()` 的等待，服务端 socket/transport 会存活到循环 GC，随后
`_SelectorSocketTransport.__del__` 对未关闭 transport 发出 `ResourceWarning:
unclosed transport`（CPython 3.11 `selector_events.py` 中仅当 `_sock is not None`
才告警）。

本仓库的修复是在两个替身里把直接回调换成**跟踪包装器**：

```python
self._server = await asyncio.start_server(self._serve_connection, host, port)

async def _serve_connection(self, reader, writer):
    task = asyncio.current_task()
    if task is not None:
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
    try:
        await self._handle(reader, writer)
    finally:
        if not writer.is_closing():
            try: writer.close()
            except OSError: pass
        try: await writer.wait_closed()
        except (ConnectionError, OSError, RuntimeError): pass

async def aclose(self):
    if self._server is not None:
        self._server.close(); await self._server.wait_closed()
    for task in list(self._tasks): task.cancel()
    if self._tasks:
        await asyncio.gather(*list(self._tasks), return_exceptions=True)
    self._tasks.clear()
```

诊断手段是 `python3 -X tracemalloc=12 -W always::ResourceWarning -m unittest
tests.test_faults`：traceback 分配栈把未关闭 socket 归因到 `sock.accept` 的
start_server 回调，再对照 CPython 源码定位。修复后全套件在强制 ResourceWarning 下
多次运行均为 0 告警、47 OK。`tests/_stack.py::Stack.aclose` 在关闭 proxy→old→new
后再 `sleep(0.05)`，给连接处理任务一个退出调度窗口。

---

## 13. 测试基础设施与计时坑

### 13.1 自定义 `AsyncTestCase`

`unittest.IsolatedAsyncioTestCase` 在 Python 3.11 硬编码
`asyncio.Runner(debug=True)`；debug 模式的慢回调检测与额外 instrumentation 会把
任务调度放慢约一个数量级，使 10–70 ms 的脚本回执竞速失真——例如快速旧 RESULT 本应
按「真实终态优先」合法赢得竞态，却可能在 debug 慢调度下被看门狗/切流信号抢先，产生
假失败。`tests/_stack.py::AsyncTestCase` 重写 `run()`，对 `async def test_*` 直接
`asyncio.run(method())`，与 `run_demo.py` / `run_benchmark.py` 的生产计时 regime 一致；
同步测试方法照常直接调用。测试延迟设计也留有充分裕量（关键断言用比例不等式而非临界
毫秒），因此套件在共享主机上稳定（约 5.5 s，47 用例）。

### 13.2 测试分层

- **纯单元（无网络）**：`test_classification`（12）、`test_store`（7，真实临时
  SQLite 文件但不联网）、`test_ledger`（6，注入/真实 monotonic）、`test_protocol`（5，
  帧编解码与坏帧）。
- **真实 TCP 集成**：`test_e2e_basic`（8）、`test_faults`（4）、
  `test_cutover_ordering`（2）、`test_restart_recovery`（1）、
  `test_benchmark_smoke`（2）。所有服务器都是 loopback 真实端口、所有持久化都是真实
  SQLite 文件，没有 mock 网络或存储。

运行入口（本验证环境未安装 `make`，直接命令即实际验证入口；Makefile 供有 make 的
环境使用，目标体与下列命令完全一致）：

```bash
python3 -m unittest discover -s tests -t . -v     # 47 tests OK
python3 run_demo.py                               # 故障三路径 + reverse K=12
python3 run_benchmark.py                          # 重新生成 reports/
```

---

## 14. 关键不变量清单（改代码时必须保持）

1. 每个 `client_id` 至多一个 driver 任务、至多一个 `answer_json`（CAS 赢家唯一）。
2. `OldSession.terminal` 只由 reader 任务完成且只完成一次；竞态方永不取消它。
3. 竞态判定优先级固定：**真实旧终态 > cutover 信号 > 结果看门狗**；断线与超时是两个
   独立 `reason`，各自独立事件/码。
4. 转接顺序固定：`HANDOFF_DECISION → HANDOFF_DETACH_OLD + session.detach()（先关旧）
   → new_call（后开新）→ CAS 结算 → 后台对账`。
5. 对账（含重启 QUERY）只写 `reconcile_*` 与 `events`，**绝不更新已存在的
   `answer_json`**；客户端重试已结算 cid 只重放持久答案。
6. 分类是纯函数且 fail-safe：任何无法证明安全的输入都落 `drain_only`。
7. `cutover()` 幂等；cutover 之后才拿到 ACCEPT 的驱动必须自检 `cutover_done` 补信号。
8. 每条 ledger 连接有且仅有一次 `open` 与一次 `close` 配对（close 幂等）；窗口峰值
   扫描同刻 close 先于 open。
9. 测量的策略可比口径是 `tags.old-submit.conn_seconds`；`legs.old`（含 reconcile）
   只能作为含对账的合计另行披露。
10. 所有异步服务器的每连接处理器任务必须被跟踪并在 `finally` 关闭 transport，
    teardown 取消并 gather，避免 ResourceWarning 与跨实验时序污染。

---

## 15. 已知限制与生产化路线

| 现状（本交付） | 生产化建议 |
|---|---|
| 单进程 asyncio + 同步 sqlite3 调用在事件循环线程 | Store 写操作移到 `asyncio.to_thread`/单写线程，或换 async sqlite 驱动；DB 放本地磁盘（勿放 9p/网络挂载） |
| 单代理实例；状态在本地 SQLite | 多实例时把 Store 换成共享数据库并按 `client_id` 做分片/leader 选举，或前置粘性路由；ledger 改为各实例上报后聚合 |
| 操作能力矩阵是代码内 `OP_REGISTRY` | 改为加载迁移能力配置（操作、副作用类别、新端 resume 支持、命名空间归属），并在 cutover 前校验两代幂等命名空间确实共享 |
| resume 令牌由代理生成、新替身仅记录 | 与真实新后端约定令牌签发/验签（建议 HMAC）、载荷指纹校验、`old_id` 去重表，防止令牌伪造/重放 |
| 测量在 loopback + 脚本延迟下进行 | 接入真实/影子后端与真实 RTT、延迟分布；ledger 的 gauge/conn·s 可直接导出 Prometheus（`sample_gauge`/`summarize` 已有数据） |
| 重启后切流后 `NEW_SUBMITTING`（无 old_id）行按 `start_mode` 重驱（见 §10.4） | `recover()` 从 `meta` 还原 epoch/mode/strategy 并重建 plan；对新腿在途调用同样引入幂等键 + 结果对账 |
| 无 TLS/鉴权/限流/指标端点 | 在前腿与上游腿加 TLS 与 mTLS、客户端认证、每 cid 限速、结构化日志与 `/metrics` |
| `front_wait_timeout` 超时会先给客户端一个非持久化的 `PROXY_WAIT_TIMEOUT` 提示 | 生产中可把该提示统一为「请轮询 STATUS_REQ」，或直接让 front 等待与 driver 结算解耦为长轮询/SSE |
| 对账退避参数为演示/测量调优（30 ms 起、×1.5、封顶 250 ms、3 s 截止） | 按旧后端实际 SLA 配置；耗尽后保留 `pending` 并由周期扫描/人工巡检兜底 |

---

## 16. 复现实验与产物索引

```bash
cd /workspace
python3 -m unittest discover -s tests -t . -v   # 47/47 OK（约 5.5 s，0 ResourceWarning）
python3 run_demo.py                              # 中文口述演示，退出码 0
python3 run_benchmark.py                         # 6 次真实 TCP 实验，约 15 s
# 产物：
#   reports/connection-measurement.md    中文报告（口径、表格、柱状条、结论、复现命令）
#   reports/connection-measurement.json  全部原始指标（每结果含 ledger 汇总/答案/顺序/事件链）
# 可选：GENBRIDGE_BENCH_DIR=/path python3 run_benchmark.py
# 可选：python3 -W always::ResourceWarning -m unittest discover -s tests -t .
```

排障日志与上一版报告基线保存在 `.runtime/`（`make clean` 会删除 `.runtime/` 与
`reports/connection-measurement.*`，故如需保留基准对照请先复制）。

**一句话设计总结**：代理用「持久化映射 + 单 driver 竞态 + CAS 唯一答案 + 纯函数安全分类
+ 有界对账」把两代协议的不对称关在一个可恢复、可审计的状态机里；连接台账用严格的区间
扫描把「等待」与「转接」的容量代价变成可复现的数字——在最慢回执落在可转换请求上的
reverse 场景，主动转接把旧请求连接占用降低约 81%（计入新腿净降约 75%），而切流点峰值
连接数不变，转接额外引入的只是峰值 9、合计约 0.3 conn·s 的数十毫秒新腿连接。
