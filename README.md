# pointwise-delivery —— 有序主题拆分迁移的本地消息代理

一个纯 Python 标准库实现的**本地消息代理**：把一个单分区有序主题拆成多个
按业务键哈希的分区，并保证**同一业务键在拆分前后的顺序无缝衔接**。
系统内置两套可对比的迁移协议（**等旧分区排空** vs **按键逐段迁移**）、
可重启的路由迁移状态机、消费游标接管、积压对账，以及用**生产重试**和
**消费者迟到确认/崩溃接管**做的故障验证与 A/B 基准。

- 运行环境：Python 3.11（仅标准库；持久化用内置 `sqlite3`，WAL 模式）
- 测试：`make test`（13 个用例，< 1 秒；含批次起点崩溃的确定性接管测试）
- 基准报告：`reports/benchmark_report.md`（`make bench` 重新生成）
- 韧性演练：`reports/drill_report.md`（`make drill`）

---

## 1. 要解决的问题

主题 `orders` 最初只有一个有序日志 `legacy`（gen0，所有业务键都写这里）。
要把它拆成 `p0..pK-1` 共 K 个分区，路由为 `key → fnv1a32(key) % K`（gen1）。
拆分瞬间有三类在途状态必须正确处理：

1. **顺序衔接**：键 `k` 的前一段消息在 `legacy`，后一段在 `p_r(k)`；
   消费侧必须先处理完旧段，才能处理新段，不能乱序、不能丢。
2. **预取未确认**：消费者按 `prefetch=8` 批量租约消息，迁移发生时旧消费者
   手里可能有一批已投递未 ack 的消息；它们可能被迟到 ack，也可能随消费者
   崩溃而需要被新世代接管重投（at-least-once + 业务幂等去重）。
3. **可重启**：迁移状态（计划、每个键的切点/状态、路由版本、消费游标、
   租约）全部落盘；Broker 进程关闭再打开后，迁移从持久化状态续跑，
   游标被新消费者接管，最后用对账核对日志/游标/边界。

## 2. 架构

```
broker/
  store.py       SQLite 持久层：messages / consumption / delivery_events /
                 cursors / route_versions / migrations / key_bounds /
                 reconcile_runs
  broker.py      Broker：produce（含冻结阻塞与等待计时）、fetch（键序闸门）、
                 ack（幂等、容忍旧世代迟到 ack）、takeover（epoch+租约回收）、
                 迁移入口与恢复
  migration.py   MigrationManager：drain / keyseg 两个持久化状态机，
                 后台线程驱动，open() 时自动恢复 running 迁移
  producer.py    Producer：稳定 idem_key + 指数退避重试 + 故障注入
  consumer.py    Consumer：预取批次、处理后延迟 ack、崩溃注入、优雅停止
  workload.py    确定性负载（键×业务序号）、Seed 故障脚本、OrderTracker、
                 端到端顺序审计
  reconcile.py   日志连续性 / 游标积压 / 迁移边界不变量对账
  runner.py      run_scenario（单策略全链路）、run_benchmark（A/B）、
                 run_drill（重启+接管+迟到 ack 演练）
  report.py      Markdown/JSON 报告
  cli.py         python -m broker.cli [bench|drill|demo]
tests/           unittest 套件（核心语义 / 两策略场景 / 中途重启 / 报告管线）
```

### 2.1 存储模型要点

- `messages`：每条消息在所属日志内有连续 `offset`，并有 `UNIQUE(topic, idem_key)`
  保证生产重试不会产生重复日志记录。
- `consumption`：每个 `(group, log, offset)` 一行，状态机
  `pending → leased → acked`；`attempt` 记录投递次数；`epoch` 标记消费世代；
  `delivery_id`（取 `delivery_events` 自增 id）是租约令牌。
- `cursors`：连续 ack 前缀（首个未 ack 偏移），ack 后重算；这是“游标接管”
  读取的持久游标，同时 `consumption` 行保留非连续在途状态。
- `migrations` + `key_bounds`：迁移计划与**每个键的段边界**
  `(old_log=legacy, old_cut, new_log, state=sealed|open, wait_ms)`。
- `route_versions`：gen0 `legacy_single`（active）与 gen1 `key_hash`
  （candidate → 切换时 active）。

所有复合状态转移（封切点+切路由、租约、ack+游标）都在 `Broker.cond`
（可重入 Condition）临界区内完成；迁移等待谓词也在同一把锁内轮询，
`cond.wait` 时释放，ack 会 `notify_all`。

## 3. 两种迁移协议

### 3.1 `drain` —— 等旧分区排空（全局屏障）

```
start_migration(drain)
  phase=freezing：路由对所有 produce 返回 block=True（生产者在 broker 内等待并计时）
  记录 old_tail = legacy 当前尾（临界区内）→ phase=draining
  等待：消费组对 legacy 中 offset < old_tail 的消息全部 ack
        （含预取租约、延迟 ack、崩溃接管后的重投）
  phase=cutover：激活 gen1 key-hash 路由；为所有旧键写 open 边界（对账用）
  phase=done：唤醒所有被阻塞的生产者；后续写入按 key 进 p0..pK-1
```

- 顺序保证：切流前旧日志前缀已**全部确认**，新分区里此时还没有任何消息，
  新旧段在时间上不重叠 → 同一键必然旧序在前。
- 阻塞代价：**整个主题的生产在排空窗口内停住**，窗口 ≈ 旧分区残量的
  处理时间 + 其中最慢的迟到确认；4 个生产者分片都会在各自下一次 send 上阻塞，
  指标同时记录协议级冻结窗口和每个 send 的等待。
- 重放：协议本身不制造重投；故障注入的消费者崩溃会造成一个预取批次的重投。

### 3.2 `keyseg` —— 按键逐段迁移（先全部封存、再重叠排空）

每个键一个持久化边界，`MigrationManager._keyseg_step` 是一个**每步只做一个
持久化转移**的步骤机，所有判定与写入都在 `Broker.cond` 临界区内完成
（与 `Broker.produce` 的路由决策+追加互斥），因此封切点与路由切换是原子的：

```
每一步（manager 线程循环调用，每步落盘）：
  优先级 1（开闸）：遍历 bounds，找第一个 state=sealed 且
        该键 legacy 中 offset < old_cut 的消息已全部 ack 的键 k
        → bound=open，记录 seal→open 的 wait_ms（键闸门指标），notify
  优先级 2（封存）：否则找下一个尚无边界的键 k，候选顺序 =
        params.key_order（负载计划中的全部键，迁移开始时已知）
        + legacy 日志中动态发现的键
        → 临界区内 cut = legacy 当前尾；插入 key_bounds(k, legacy, cut,
          p_r(k), sealed)；此边界对 produce 路由立即可见，
          此后 k 的新写入原子地改路由到 p_r(k)，生产者不阻塞
  优先级 3（收尾）：所有候选键都有边界且没有 sealed 边界
        → 激活 gen1，migration=done，notify
  都不满足：cond.wait(0.2)，被 ack 的 notify_all 提前唤醒
```

关键性质：

- **封存趟与排空趟重叠**：封存以每步一个边界的节奏推进，且每步在临界区内
  先扫描全部 `sealed` 边界的排空谓词（O(边界数) 次计数查询）再封存下一个键；
  在 `/workspace` 的 9p 挂载上 SQLite 单语句约 1–4 ms，48 个计划键的封存趟
  实测约 **2.3 s**（ext4 的 `/tmp` 演练目录中 20 键仅约 10 ms），相对
  keyseg 迁移关键路径 ~12.3 s 是次要项。键的路由在各自封存点立即切换；
  开闸按各键旧段实际排空进度交错发生——无旧段的计划键封存后下一步即开
  （闸门等待仅 20–80 ms），拥有旧尾消息的跨段键则等单消费者串行排空到
  其切点。这与早期“封一个键、等一个键排空、再封下一个”的串行设计不同：
  串行设计下封存速度被最慢键的旧段排空拖死，大规模负载里绝大多数消息会在
  迁移期间继续写 legacy，keyseg 臂实际上没有真正拆分。
- **计划键预先入列**：`run_benchmark` 把 `wl.keys()` 作为 `key_order`
  传入，所以即使某键的消息在迁移封存之后才由生产者发出，它也在封存趟
  中获得边界并直接路由到新分区（切点处该键旧段为空，闸门立即 open）。
  `run_drill`/单测不传 `key_order`，则靠 `distinct_keys(legacy)` 发现。
- **消费侧顺序闸门**（`fetch` SQL 内置 `NOT EXISTS ... sealed bound`）：
  当键 `k` 的边界为 `sealed` 时，**该键新分区日志里的消息对消费组不可见**
  （legacy 消息的 `log_id` 不等于 `new_log`，永不受闸门影响）；
  旧段 ack 完、边界变 `open` 后才放行。于是每个键的首次处理顺序严格为
  `legacy 旧段（按 offset）→ 新分区段（按 offset）`。
- 阻塞代价：生产者**从不阻塞**（`produce_wait_total=0`）；等待被分散为
  每个键的 seal→open 闸门等待，爆炸半径是单键残量 + 该键的迟到确认，
  且与其他键的处理重叠。
- 重启恢复：重开 Broker 后 `_recover()` 发现 `status=running` 的迁移，
  为其启动新的 manager 并发 `migration_resumed` 事件；步骤机从
  `key_bounds` 磁盘状态继续——缺边界的键继续封存，sealed 且已排空的
  键下一步 open，已 open 的不重复处理。

### 3.3 游标接管与迟到确认

- 消费者崩溃（故障注入在第 N 次处理后、ack 前抛出 `ConsumerCrash`）：
  该批最多 `prefetch` 条租约留在 `consumption.state=leased`。
- 看门狗线程立即启动 C2 并调用 `Broker.takeover(group)`：
  `groups.epoch+1`，把该组所有 `leased` 行回收为 `pending` 并写
  `reclaimed` 事件；C2 重新拉取时 `attempt+1`（重投）。
- 旧世代的迟到 ack 到达时按 `(group,log,offset)` 幂等处理：消息已 ack
  则返回 `already_acked`；若携带的 epoch 落后于当前租约世代，接受 ack 但记
  `late_ack/stale_epoch`。配合业务侧 `OrderTracker` 的 `(key,seq)` 去重
  （模拟应用幂等表），重复处理被计数但不产生重复副作用。

## 4. 故障验证脚本（两策略完全相同）

`build_workload(seed, n_keys, per_key)` 生成 `n_keys × per_key` 个事件
（每键业务序号 1..per_key），并用固定种子 `random.Random(seed)` 分配：

- **生产重试**：若干事件在第 1 次尝试“提交前失败”（broker 未收到，重试追加）
  和“提交后响应丢失”（broker 已落盘，重试带同一 `idem_key` → 去重返回原消息，
  指标 `produce_dedup_hits`）；Producer 指数退避重试。
- **消费者迟到确认**：抽样事件的处理后 ack 额外延迟 60–220ms（基准默认），
  拉长旧段排空/键段闸门时间。
- **消费者崩溃 + 接管**：两种注入点共用同一个确定性故障计划
  （`crash_after = max(9, min(((N*0.28)//8)*8+1, N-8))`，约 28% 进度、
  8 对齐）：
  - **基准 A/B（`crash_batch>0`）**：把 `crash_after` 换算成批次序号
    `crash_batch = crash_after // 8 + 1`（48×48 全量为第 81 批，
    `--quick` 16×24 为第 14 批）。C1 在**拉到该批、处理第一条之前**
    直接退出，整批 `prefetch=8` 条全部保持 `leased`，于是 takeover
    确定性回收 8 条并整批重投，两种策略的重放量可比。
  - **单元/场景测试（`crash_batch=0`）**：在处理器内处理到第
    `crash_after` 条后、ack 前抛 `ConsumerCrash`；崩溃那条已被
    `OrderTracker.record` 计数（模拟副作用已发生），接管重投后由
    业务幂等账本吸收恰好 1 次重复处理。
  - `tests/test_batch_crash.py` 对批次起点崩溃做了独立的确定性断言
    （第 2 批崩溃 → 回收 8 条 → C2 以 attempt=2 重租这 8 条并排空）。
- **Broker 中途重启**：`tests/test_restart.py` 与 `make drill` 在第一个键
  seal 后 `close()` 再 `open()` 同一数据目录（新机器的快速封存趟此时可能
  已落盘 1~20 条边界，报告记录重启前后的边界数），验证迁移续跑、边界恢复、
  重启后新事件落在正确一侧、对账与顺序审计全绿。

### 端到端顺序审计（`audit_order`）

每次场景结束后核对：

1. 每个产出的 `(key, seq)` 都被首次处理（无丢失/多余）；
2. 按**首次处理顺序**，每键 seq 严格非递减（`order_violations=0`）；
3. 利用每个事件实际路由日志，断言每键所有 `legacy` 事件的首次处理顺序
   都早于所有 `p*` 事件（`boundary_violations=0`）——这就是“拆分前后接得上”；
4. 每键 seq 集合恰为 `1..per_key` 无缺口。

`reconcile` 还在持久层核对：日志偏移连续无空洞、idem 唯一、
游标不越界、drain 的旧前缀全 ack 且旧尾封存、keyseg 无“切点后旧日志残留”、
键消息只出现在边界指定的两个日志中、open 边界的旧段确已全 ack。

## 5. 指标与对比方法

`run_benchmark` 用同一 `Workload`/`FaultPlan`、各自全新数据目录，
对 `drain` 与 `keyseg` 各跑 `--repeats` 轮（默认 2，报告取中位数并附每次明细）：

| 指标 | 含义 |
|---|---|
| `migration_wall_ms` | 从 `migration_start` 到 `migration_done` 的迁移墙钟 |
| `produce_wait_total/max_ms` | 所有 produce 调用因路由阻塞等待的时间合计/单次最大 |
| `key_gate_wait_max/p95/total_ms` | keyseg 每个键 seal→open 的闸门等待 |
| `lease_total` / `redeliveries` | 租约投递次数 / `attempt>1` 的重投次数 |
| `producer_retries` / `produce_dedup_hits` | 生产重试 / 幂等去重命中 |
| `duplicate_processed` | 业务幂等账本吸收的重复处理 |
| `order/boundary_violations`、`missing_events` | 正确性硬指标（必须全 0） |
| `reconcile.ok` | 持久层对账是否全部通过 |

## 6. 运行

```bash
make test      # 13 个 unittest（核心语义、批次崩溃接管、两策略场景、重启、报告管线）
make quick     # 快速 A/B 冒烟（16 键 × 24 条，1 轮）→ reports/quick/（不覆盖正式报告）
make bench     # 完整 A/B（48 键 × 48 条，2 轮）→ reports/benchmark_report.md
make drill     # 重启迁移 + 接管 + 旧世代迟到 ack 演练 → reports/drill_report.md
make demo      # quick A/B + drill 串讲 → reports/quick/
```

> 本环境沙箱未安装 `make`，可直接运行 Makefile 中等价的
> `python3 -m unittest discover -s tests -t .` 与
> `python3 -m broker.cli bench --repeats 2 --out reports` 等命令。

也可直接用 API：

```python
from broker import Broker, build_workload, ScenarioConfig, run_scenario
wl = build_workload(seed=20261203, n_keys=48, per_key=48)
r = run_scenario(ScenarioConfig(strategy="keyseg", workdir="var/run1", workload=wl))
print(r.ok, r.metrics, r.audit, r.reconcile["ok"])
```

## 7. 实测结论（48 键 × 48 条 × 2 轮全量）

> 以下数字来自 `python3 -m broker.cli bench --repeats 2`（seed=20261203，
> 2304 事件/轮，8 分区，prefetch=8，4 个生产者分片），原始数据在
> `reports/metrics.json`，逐轮表格在 `reports/benchmark_report.md`；
> 四个场景全部 `[OK]`，审计与对账全通过。环境为 WSL2 `/workspace`（9p 挂载，
> SQLite 单语句 1–4 ms），绝对墙钟随机器变化，两策略同机同脚本的相对对比稳定。

### 7.1 A/B 核心数字（两轮中位数）

| 指标 | drain（等旧分区排空） | keyseg（按键逐段） |
|---|---:|---:|
| 迁移墙钟 ms（两轮值） | **5476**（5484 / 5467） | **12336**（12474 / 12198） |
| 生产阻塞合计 ms（4 分片线程累加） | **21398**（21437 / 21359） | **0** |
| 单次生产最长阻塞 ms ≈ 全局冻结墙钟 | **5357**（5369 / 5346） | **0** |
| 发生阻塞的生产调用数 | 4（每个分片恰有 1 个在途 send 被冻结窗口整体挂住） | 0 |
| 单键闸门最大 / P95 / 合计 ms | — | **11954 / 11840 / 127685** |
| 重投次数（attempt>1，每轮） | **8 / 8** | **8 / 8** |
| 租约投递总次数（=2304+8） | 2312 | 2312 |
| 生产者重试 / idem 去重命中 | 16 / 8（每轮相同） | 16 / 8 |
| 顺序违规 / 边界违规 / 丢失 | 0 / 0 / 0 | 0 / 0 / 0 |
| 对账 `reconcile.ok` | ✅ 两轮 | ✅ 两轮 |
| 真实跨边界键数（旧/新两侧都有消息） | 3（2 / 4） | **4（4 / 4）** |

### 7.2 阻塞时间对比（任务的核心问题之一）

- **drain**：迁移行以 `freezing` 插入后，4 个生产者分片各自下一个在途
  `produce` 调用在 broker 条件变量上等待整个冻结窗口；每轮只有 4 次生产
  调用被计时阻塞，但每次挂住约 **5.35–5.37 s**（≈ 迁移墙钟 5.47 s），
  按 4 个并发线程累加为约 **21.4 s** 的生产阻塞时间。冻结期间没有任何
  新消息写入 legacy；`old_tail=580`（触发点 576 + 冻结生效前的少量在途
  追加），等这 580 条旧消息（含崩溃批次）全部 ack 后才切 gen1。
- **keyseg**：48 个计划键在步骤机中逐个获得持久化边界，路由在与追加同一把
  锁内原子切换，**全部 2304×2 轮生产调用零阻塞**（`produce_wait=0`，
  相对 drain 下降 100%）。代价转移到消费侧 per-key 闸门：48 个键的
  seal→open 等待中位数仅约 **27 ms**（32 个迁移时还没开始生产的键
  旧段为空，封存后下一步即开闸），但拥有旧日志尾消息的 4 个跨段键
  （key-0012~0015，切点 634–640）闸门等待 **11.7–12.1 s**——关键路径是
  单消费者按 `(log, offset)` 串行排空约 640 条 legacy（9p 上约 10–19 ms/
  条，含 24 条 60–220 ms 迟到确认的串行睡眠），崩溃接管恰好发生在旧尾/
  新分区交界批次，再叠加一次整批回收重投。闸门合计 127.7 s 是 48 个
  **重叠区间**之和，不能相加为墙钟；迁移墙钟 12.3 s 就是最慢闸门的
  关键路径。
- 结论：**keyseg 用更长的迁移墙钟（12.3 s vs 5.5 s）换取生产侧 100%
  阻塞消除**；drain 的停顿是全主题、全生产者的硬停（墙钟 ~5.4 s），
  keyseg 的等待是消费侧、按键分散且互相重叠的闸门延迟，生产与大多数键
  不受影响。若消费侧并行度提高或旧尾更短，keyseg 的墙钟代价同步下降，
  而零生产阻塞的收益不变。

### 7.3 重放量与故障验证（任务的另一个核心问题）

- 两策略使用**逐字节相同**的 `Random(seed)` 故障计划与工作负载顺序：
  8 次提交前失败（broker 未收到，重试追加）+ 8 次提交后响应丢失
  （已落盘，重试带同一 `idem_key` → 去重返回原记录，每轮
  `produce_dedup_hits=8`），24 条迟到 ack，以及第 81 个预取批次起点的
  消费者崩溃（由共享的 `crash_after=641` 换算 `641//8+1=81`）。
- 四个场景的 `delivery_events` 实测：每轮 `leased=2312`、`acked=2304`、
  `reclaimed=8`——即恰好一个 `prefetch=8` 整批在崩溃时保持 leased，
  takeover（epoch 1→2）回收 8 条，C2 以 `attempt=2` 重租这 8 条，
  **两策略重放量完全相同（各 8 条），迁移协议本身不制造额外重投**。
  崩溃批次的实际组成由 SQLite 事件流重建：drain 的崩溃发生在切流后的
  分区阶段（批次在生产者并发追加下跨日志头/序界，如
  `p0:0-4 + p1:45-46 + p2:0`）；keyseg 的崩溃批次恰好是
  `legacy:637-639 + p0:0-4` 这类旧尾→新分区交界批。计数恒为 8。
- 基准采用“批次起点、handler 之前”崩溃以保证重投计数确定性，因此基准臂
  `duplicate_processed=0`（崩溃批无业务副作用）；**handler 内崩溃 + 业务
  幂等账本吸收重复**的路径由 `tests/`（`test_scenario`、
  `test_broker_core` 的迟到 ack/接管用例、新增 `test_batch_crash`）和
  `make drill` 覆盖：drill 中旧消费者已记录副作用的 `key-0000#1` 在
  接管后被 C2 再次处理，`OrderTracker` 计 `duplicate_processed=1`，
  480/480 事件审计 ok。
- 顺序审计在四轮中均为 `order_violations=0、boundary_violations=0、
  missing_events=[]`；持久层对账（日志偏移连续、idem 唯一、游标不越界、
  边界不变量、open 边界旧段确已 ack）全部通过。

### 7.4 真实拆分流量与重启演练

- keyseg 两轮的库内分布：`legacy=640/639`，其余 1664/1665 条落在
  `p0..p7`（每分区 178–240 条），48 条 `key_bounds` 全部 `open`；
  每轮恰好 4 个键（key-0012/13/14/15，迁移封存时正在生产的 4 个分片
  当前键）的消息真实横跨旧日志与新分区（各 14–18 条 legacy + 30–34 条
  分区），边界衔接经实际流量验证而非仅构造。drain 臂 legacy 固定 580、
  分区 1724，跨边界键为冻结生效瞬间在途的 key-0014/0015（rep0）等。
- `make drill`（seed=777，20 键×24=480，含 6 条迟到 ack、4 对生产失败、
  无崩溃脚本）：迁移启动后 108 ms 首键封存（key-0000 cut=480→p3），
  11 ms 后 close 时已有 **18 条边界落盘**；重开同一目录后恢复 **19 条**
  边界、迁移 `status=running/phase=sweeping`、worker 自动续跑
  （`migration_resumed=True`）；旧消费者预取 16 条后崩溃接管
  `epoch=2、reclaimed=16`，新消费者重取同批且 `attempts=[2]`；
  旧世代对 `key-0000#1` 的迟到 ack 被接受且标记 `stale_epoch=True`；
  最终审计 480/480、重复处理 1、边界违规 0，对账 ok，迁移 `done`。
  完整时间线见 `reports/drill_report.md` 与 `reports/drill_metrics.json`。
- 测试：`make test` → 13 个用例全部 OK（约 0.8 s），覆盖 FNV 路由、
  偏移连续/幂等、租约/ack/游标、takeover 回收、旧世代迟到 ack、
  键闸门隐藏/放行、批次起点崩溃确定性重投、两策略端到端场景、
  中途 close/reopen 续跑、报告管线。

**总体取舍**：drain 语义最简单、屏障最强、迁移墙钟更短（~5.5 s），
但停写窗口等于整个旧分区残量加最慢迟到确认，全主题生产者一起停顿
（~5.4 s 硬冻结）；keyseg 用持久化 per-key 边界、原子路由切换和消费
闸门把生产阻塞压缩为 **0**，重放量与 drain 相同（仅崩溃接管的一个
预取批次，各 8 条），顺序/对账保证不变，代价是路由状态机与对账更复杂、
迁移墙钟受单消费者旧尾排空约束（本环境 ~12.3 s，闸门区间高度重叠）。
两者在相同故障脚本下都满足 at-least-once + 幂等消费下的键序连续性。

## 8. 边界与局限

- 单进程、线程模型、嵌入式 SQLite；面向“本地代理 + 协议验证/基准”，
  不是多节点网络 broker（未实现 TCP/HTTP 监听与跨进程组协调）。
- 消费组模型为“单活跃消费者实例 + 预取 + 崩溃接管”（符合顺序流处理语义）；
  未实现同组多消费者的分区再平衡（偏移租约/epoch 机制已为其预留）。
- 时间为真实 `perf_counter` 墙钟 + 小量级注入睡眠；跨机器的绝对数值会变，
  但两策略同机同脚本的相对对比与正确性结论稳定。
