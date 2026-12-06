# 两代后端切换代理：连接占用测量报告

- 生成时间：2026-12-06 20:44:23
- 运行环境：Python 3.11.2 on Linux x86_64
- 被测对象：`bridge/proxy.py` + `bridge/old_backend.py`（两确认替身后端）+ `bridge/new_backend.py`（单次终态替身后端）
- 测量方式：全部为真实 loopback TCP 连接；`bridge/ledger.py` 记录每条连接的 open/close 时间戳，按窗口做区间扫描（同刻 close 先于 open）得到峰值并发与 connection·seconds。
- 计时口径：T0 取 `proxy.cutover()` 调用前一刻；`切换窗`=[T0, 最后一个客户端收到应答]，`全程`=[T0, 后台对账结束]。脚本回执延迟为固定排程，宿主调度抖动会带来数个百分点的逐次波动；结论性不等式（如 handoff 旧连接秒显著低于 drain）在 unittest 的 K=8 宽间距场景中同样断言。
- 持久化位置：每次实验的 SQLite 状态库默认写入系统临时目录（可用环境变量 `GENBRIDGE_BENCH_DIR` 覆盖）。本工作区位于 9p/DrvFs 挂载，其同步提交尾延迟（实测单次 commit 均值约 1.3ms、最差十余 ms）会污染亚百毫秒级时序，因此测量与测试的数据库都放在本地文件系统；持久化与重启恢复由测试套件用真实文件库覆盖。

## 1. 实验设置：切换期间的跨版本续接集合

每个场景 K=12 个在切流前已收到旧协议第一次确认（ACCEPT）但未收到第二次确认（RESULT）的请求，按固定循环构成转换集合：

| 操作 | 数量 | 分类 | 依据 |
|---|---|---|---|
| `query.get` | 3 | `handoff_reissue` | 只读，重放无副作用 |
| `order.create` | 3 | `handoff_reissue` | 稳定幂等键 + 两代共享去重命名空间 |
| `fulfillment.start` | 3 | `handoff_resume` | 新后端支持 old_id 续接令牌 |
| `payment.charge` | 3 | `drain_only` | 非幂等变更，无跨代去重/续接保证 |

因此每个场景的切流计划都是 **9 个可跨版本续接 + 3 个仅等待旧链路**。回执顺序由替身脚本按 `idempotency_key` 精确排程（fifo / reverse / burst）。

## 2. 总览

| 场景 | 策略 | 转换集构成(reissue+resume/drain) | 峰值后端连接(切换窗) | 峰值 old-submit | 峰值 new 链路 | old-submit 连接秒(切换窗) | new 连接秒(切换窗) | front 连接秒 | old 腿连接秒(含对账全程) | 客户端最大等待 | 应答分布 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| fifo-slow-unsafe | 等待旧请求(drain) | 6+3 / 3 | 24 | 12 | 0 | 4.371 | 0.000 | 4.378 | 4.371 | 0.721s | old:OK_OLD_SECOND_CONFIRM×12 |
| fifo-slow-unsafe | 主动转接(handoff) | 6+3 / 3 | 24 | 12 | 9 | 1.405 | 0.296 | 1.712 | 1.688 | 0.718s | new-handoff:OK_NEW_HANDOFF×6, new-resume:OK_NEW_RESUME×3, old:OK_OLD_SECOND_CONFIRM×3 |
| reverse-slow-safe | 等待旧请求(drain) | 6+3 / 3 | 24 | 12 | 0 | 5.071 | 0.000 | 5.078 | 5.071 | 0.823s | old:OK_OLD_SECOND_CONFIRM×12 |
| reverse-slow-safe | 主动转接(handoff) | 6+3 / 3 | 24 | 12 | 9 | 0.973 | 0.298 | 1.283 | 1.321 | 0.620s | new-handoff:OK_NEW_HANDOFF×6, new-resume:OK_NEW_RESUME×3, old:OK_OLD_SECOND_CONFIRM×3 |
| burst-early | 等待旧请求(drain) | 6+3 / 3 | 24 | 12 | 0 | 0.570 | 0.000 | 0.574 | 0.570 | 0.077s | old:OK_OLD_SECOND_CONFIRM×12 |
| burst-early | 主动转接(handoff) | 6+3 / 3 | 24 | 12 | 9 | 0.163 | 0.290 | 0.463 | 0.225 | 0.078s | new-handoff:OK_NEW_HANDOFF×6, new-resume:OK_NEW_RESUME×3, old:OK_OLD_SECOND_CONFIRM×3 |

窗口定义：`切换窗` = 切流时刻 T0 → 最后一个客户端收到应答；`全程` = T0 → 后台对账全部结束。

## 3. 分场景明细

### 场景 `fifo-slow-unsafe`

_回执按提交顺序到达；最慢的第 12 个是不可转换的 payment.charge_

旧后端第二次确认的实际发出顺序（按切流后偏移）：`#000 → #001 → #002 → #003 → #004 → #005 → #006 → #007 → #008 → #009 → #010 → #011`
客户端收到应答的完成顺序（请求序号）：`#0 → #1 → #2 → #3 → #4 → #5 → #6 → #7 → #8 → #9 → #10 → #11`

| 指标 | 等待旧请求 drain | 主动转接 handoff | 差值(handoff−drain) |
|---|---|---|---|
| 切流时在途请求 K | 12 | 12 | 0 |
| T0 瞬间 old-submit 连接（继承的在途旧连接） | 12 | 12 | 0 |
| 峰值后端连接总数(切换窗, 含 T0 边界) | 24 | 24 | 0 |
| old-submit 区间峰值(切换窗) | 12 | 12 | 0 |
| new 链路区间峰值(切换窗) | 0 | 9 | +9 |
| old-reconcile 区间峰值(全程) | 0 | 6 | +6 |
| old 连接秒(切流→客户端全部应答, old 腿合计含对账 QUERY) | 4.371 | 1.671 | -2.699 |
| 其中 old-submit 请求连接连接秒(切换窗, 策略可比口径) | 4.371 | 1.405 | -2.966 |
| new 连接秒(切换窗) | 0.000 | 0.296 | +0.296 |
| front 客户端连接秒(切换窗) | 4.378 | 1.712 | -2.666 |
| old 连接秒(含后台对账全程) | 4.371 | 1.688 | -2.683 |
| 客户端平均等待(s) | 0.388 | 0.165 | -0.222 |
| 客户端最大等待(s) | 0.721 | 0.718 | -0.003 |

**切换窗请求路径连接时长占用（connection·seconds，越长越占连接容量）**

- drain  old-submit 等待 : `████████████████████████████████` 4.371
- handoff old-submit 残余 : `██████████······················` 1.405
- handoff new 转接       : `██······························` 0.296

注：handoff 切换窗内还有后台 QUERY 对账连接 0.267 connection·seconds（tag=old-reconcile，短连接、可并发上限见上表）；含对账的 old 腿合计见总览表与明细行。全程对账连接累计 0.283s·conn；对账结果 {'done': 9, 'lost': 0, 'pending': 0, 'none': 3}。

### 场景 `reverse-slow-safe`

_回执逆序到达；最慢的是第 1 个只读 query（可转接）_

旧后端第二次确认的实际发出顺序（按切流后偏移）：`#011 → #010 → #009 → #008 → #007 → #006 → #005 → #004 → #003 → #002 → #001 → #000`
客户端收到应答的完成顺序（请求序号）：`#11 → #10 → #9 → #8 → #7 → #6 → #5 → #4 → #3 → #2 → #1 → #0`

| 指标 | 等待旧请求 drain | 主动转接 handoff | 差值(handoff−drain) |
|---|---|---|---|
| 切流时在途请求 K | 12 | 12 | 0 |
| T0 瞬间 old-submit 连接（继承的在途旧连接） | 12 | 12 | 0 |
| 峰值后端连接总数(切换窗, 含 T0 边界) | 24 | 24 | 0 |
| old-submit 区间峰值(切换窗) | 12 | 12 | 0 |
| new 链路区间峰值(切换窗) | 0 | 9 | +9 |
| old-reconcile 区间峰值(全程) | 0 | 7 | +7 |
| old 连接秒(切流→客户端全部应答, old 腿合计含对账 QUERY) | 5.071 | 1.282 | -3.789 |
| 其中 old-submit 请求连接连接秒(切换窗, 策略可比口径) | 5.071 | 0.973 | -4.098 |
| new 连接秒(切换窗) | 0.000 | 0.298 | +0.298 |
| front 客户端连接秒(切换窗) | 5.078 | 1.283 | -3.795 |
| old 连接秒(含后台对账全程) | 5.071 | 1.321 | -3.750 |
| 客户端平均等待(s) | 0.440 | 0.129 | -0.311 |
| 客户端最大等待(s) | 0.823 | 0.620 | -0.204 |

**切换窗请求路径连接时长占用（connection·seconds，越长越占连接容量）**

- drain  old-submit 等待 : `████████████████████████████████` 5.071
- handoff old-submit 残余 : `██████··························` 0.973
- handoff new 转接       : `██······························` 0.298

注：handoff 切换窗内还有后台 QUERY 对账连接 0.310 connection·seconds（tag=old-reconcile，短连接、可并发上限见上表）；含对账的 old 腿合计见总览表与明细行。全程对账连接累计 0.348s·conn；对账结果 {'done': 9, 'lost': 0, 'pending': 0, 'none': 3}。

### 场景 `burst-early`

_旧回执在切流后很快集中到达（等待策略成本下限）_

旧后端第二次确认的实际发出顺序（按切流后偏移）：`#000 → #009 → #006 → #003 → #004 → #001 → #010 → #007 → #008 → #005 → #002 → #011`
客户端收到应答的完成顺序（请求序号）：`#0 → #9 → #6 → #3 → #4 → #1 → #10 → #7 → #8 → #5 → #2 → #11`

| 指标 | 等待旧请求 drain | 主动转接 handoff | 差值(handoff−drain) |
|---|---|---|---|
| 切流时在途请求 K | 12 | 12 | 0 |
| T0 瞬间 old-submit 连接（继承的在途旧连接） | 12 | 12 | 0 |
| 峰值后端连接总数(切换窗, 含 T0 边界) | 24 | 24 | 0 |
| old-submit 区间峰值(切换窗) | 12 | 12 | 0 |
| new 链路区间峰值(切换窗) | 0 | 9 | +9 |
| old-reconcile 区间峰值(全程) | 0 | 6 | +6 |
| old 连接秒(切流→客户端全部应答, old 腿合计含对账 QUERY) | 0.570 | 0.202 | -0.367 |
| 其中 old-submit 请求连接连接秒(切换窗, 策略可比口径) | 0.570 | 0.163 | -0.407 |
| new 连接秒(切换窗) | 0.000 | 0.290 | +0.290 |
| front 客户端连接秒(切换窗) | 0.574 | 0.463 | -0.112 |
| old 连接秒(含后台对账全程) | 0.570 | 0.225 | -0.344 |
| 客户端平均等待(s) | 0.064 | 0.056 | -0.008 |
| 客户端最大等待(s) | 0.077 | 0.078 | +0.000 |

**切换窗请求路径连接时长占用（connection·seconds，越长越占连接容量）**

- drain  old-submit 等待 : `████████████████████████████████` 0.570
- handoff old-submit 残余 : `█████████·······················` 0.163
- handoff new 转接       : `████████████████················` 0.290

注：handoff 切换窗内还有后台 QUERY 对账连接 0.040 connection·seconds（tag=old-reconcile，短连接、可并发上限见上表）；含对账的 old 腿合计见总览表与明细行。全程对账连接累计 0.063s·conn；对账结果 {'done': 9, 'lost': 0, 'pending': 0, 'none': 3}。

## 4. 结论：两种策略各多占多少连接

**fifo-slow-unsafe**（K=12，转换集合构成：可转接 9（reissue 6+resume 3），仅 drain 等待 3）：

- 等待旧请求结束（drain）：T0 瞬间旧后端连接 = **12**（=K，每个已接受未完成请求独占一条 request-scoped 旧连接），之后按脚本回执顺序逐条释放；切换窗 old-submit 连接累计 **4.371 connection·seconds**（drain 无对账连接，old 腿合计同值），客户端连接累计 **4.378**。回执顺序只改变释放节奏，不改变 T0 的峰值 K。
- 主动转接（handoff）：T0 瞬间同样继承 **12** 条旧连接；其中 9 个可转换请求在决策后**先关旧连接、再开新连接**（单请求内不叠加），新链路区间峰值 **9**、累计 **0.296 connection·seconds**（新协议单次 FINAL，延迟仅数十毫秒）；不可转换的 3 个继续占用旧连接，使 old-submit 请求连接时长降至 **1.405**；客户端连接累计 **1.712**。转接后旧作业由后台 QUERY 对账：切换窗内对账连接 0.267 connection·seconds，含对账的 old 腿合计为 1.671；全程对账累计 0.283s·conn。
- 直接对比（请求路径口径）：old-submit 连接时长 handoff 比 drain 少 **2.966 connection·seconds**（**68%**）；把新转接连接计入后，handoff 请求路径后端总连接时长为 1.701（old-submit 1.405 + new 0.296），drain 为 4.371，即后端连接时长净降 **61%**；客户端侧连接时长 handoff 1.712 vs drain 4.378。

**reverse-slow-safe**（K=12，转换集合构成：可转接 9（reissue 6+resume 3），仅 drain 等待 3）：

- 等待旧请求结束（drain）：T0 瞬间旧后端连接 = **12**（=K，每个已接受未完成请求独占一条 request-scoped 旧连接），之后按脚本回执顺序逐条释放；切换窗 old-submit 连接累计 **5.071 connection·seconds**（drain 无对账连接，old 腿合计同值），客户端连接累计 **5.078**。回执顺序只改变释放节奏，不改变 T0 的峰值 K。
- 主动转接（handoff）：T0 瞬间同样继承 **12** 条旧连接；其中 9 个可转换请求在决策后**先关旧连接、再开新连接**（单请求内不叠加），新链路区间峰值 **9**、累计 **0.298 connection·seconds**（新协议单次 FINAL，延迟仅数十毫秒）；不可转换的 3 个继续占用旧连接，使 old-submit 请求连接时长降至 **0.973**；客户端连接累计 **1.283**。转接后旧作业由后台 QUERY 对账：切换窗内对账连接 0.310 connection·seconds，含对账的 old 腿合计为 1.282；全程对账累计 0.348s·conn。
- 直接对比（请求路径口径）：old-submit 连接时长 handoff 比 drain 少 **4.098 connection·seconds**（**81%**）；把新转接连接计入后，handoff 请求路径后端总连接时长为 1.271（old-submit 0.973 + new 0.298），drain 为 5.071，即后端连接时长净降 **75%**；客户端侧连接时长 handoff 1.283 vs drain 5.078。

**burst-early**（K=12，转换集合构成：可转接 9（reissue 6+resume 3），仅 drain 等待 3）：

- 等待旧请求结束（drain）：T0 瞬间旧后端连接 = **12**（=K，每个已接受未完成请求独占一条 request-scoped 旧连接），之后按脚本回执顺序逐条释放；切换窗 old-submit 连接累计 **0.570 connection·seconds**（drain 无对账连接，old 腿合计同值），客户端连接累计 **0.574**。回执顺序只改变释放节奏，不改变 T0 的峰值 K。
- 主动转接（handoff）：T0 瞬间同样继承 **12** 条旧连接；其中 9 个可转换请求在决策后**先关旧连接、再开新连接**（单请求内不叠加），新链路区间峰值 **9**、累计 **0.290 connection·seconds**（新协议单次 FINAL，延迟仅数十毫秒）；不可转换的 3 个继续占用旧连接，使 old-submit 请求连接时长降至 **0.163**；客户端连接累计 **0.463**。转接后旧作业由后台 QUERY 对账：切换窗内对账连接 0.040 connection·seconds，含对账的 old 腿合计为 0.202；全程对账累计 0.063s·conn。
- 直接对比（请求路径口径）：old-submit 连接时长 handoff 比 drain 少 **0.407 connection·seconds**（**71%**）；把新转接连接计入后，handoff 请求路径后端总连接时长为 0.453（old-submit 0.163 + new 0.290），drain 为 0.570，即后端连接时长净降 **20%**；客户端侧连接时长 handoff 0.463 vs drain 0.574。

**读法**：峰值连接数由在途集合大小决定（两种策略在切流点都约为 K）；策略差异体现在**连接持有时长**与**哪一代后端承担占用**。旧回执越慢、越乱（尤其慢尾落在可转换请求上），drain 的旧连接时长与客户端等待越大；handoff 用短暂的新后端连接替换可转换集合的长旧连接，但对 `drain_only`（非幂等、无跨代续接保证）的请求无法消除旧连接占用——这些请求必须等到旧终态，或在超时/断线时收到明确的 `in_doubt` 结果。

## 5. 可复现实验

```bash
make test        # 47 个 stdlib unittest 用例（功能/故障分离/切流顺序/重启恢复/测量冒烟）
make demo        # 故障三路径 + reverse K=12 双策略口述演示（run_demo.py）
make benchmark   # 重新生成本报告与 reports/connection-measurement.json（run_benchmark.py）
# 或直接：python3 run_benchmark.py
GENBRIDGE_BENCH_DIR=/path/to/db-dir python3 run_benchmark.py   # 指定状态库目录
```

仅依赖 Python 3.11 标准库，无需 pip 安装任何第三方包。所有数字均由当次运行的连接账本实时计算；JSON 原始结果见 `reports/connection-measurement.json`。
