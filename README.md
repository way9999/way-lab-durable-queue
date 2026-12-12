# durable-queue

状态：**实现与多进程故障检查已就绪；本轮新增写锁竞争和 UTC 跳变验证**，定位为小型、可验证的 SQLite 队列参考实现，不是生产队列替代品。仅使用 Python 标准库，无网络、服务或安装依赖。建议 Python 3.11+；本地验证环境为 Windows。

## 快速运行

```sh
python selfcheck.py
python -m py_compile project.py selfcheck.py
printf '%s\n' '{"op":"enqueue","payload":{"job":"demo"},"idempotency_key":"demo-1"}' | python project.py queue.db
printf '%s\n' '{"op":"claim","worker":"worker-1","lease_seconds":30}' | python project.py queue.db
printf '%s\n' '{"op":"ack","task_id":1,"token":1}' | python project.py queue.db
```

Windows PowerShell 可用 `'JSON请求' | python project.py queue.db`。示例仅含合成任务。数据库父目录必须已存在。每次 CLI 从标准输入读取**一个** JSON 对象并退出，不是 JSONL 常驻服务。

成功：`{"ok":true,"result":...}`，退出码 0。请求、JSON 或 SQLite 错误：`{"ok":false,"error":{"type":"...","message":"..."}}`，退出码 2。参数用法错误由 argparse 输出到 stderr，退出码 2。未知、缺失或额外字段及重复 JSON 对象键均拒绝。

## Python API / CLI 请求

```python
from project import Queue

with Queue("queue.db") as queue:
    task_id = queue.enqueue({"job": "demo"}, "demo-1")
    claim = queue.claim("worker-1", 30)
    if claim is not None:
        # 执行业务操作；这里的注释不是 exactly-once 保证。
        accepted = queue.ack(claim["task_id"], claim["token"])
```

| 操作 | JSON 请求字段（含 `op`） | 返回值 |
|---|---|---|
| `enqueue(payload, idempotency_key)` | `op="enqueue"`, `payload`, `idempotency_key` | 正整数 task_id |
| `claim(worker, lease_seconds)` | `op="claim"`, `worker`, `lease_seconds` | claim 对象或 `null` |
| `ack(task_id, token)` | `op="ack"`, `task_id`, `token` | 布尔值 |
| `nack(task_id, token)` | `op="nack"`, `task_id`, `token` | 布尔值 |
| `reclaim_expired()` | `op="reclaim_expired"` | 回收数量 |

claim 对象：`{"task_id":1,"payload":{"job":"demo"},"token":1,"lease_until_us":...}`。`lease_until_us` 是 UTC Unix epoch 起算的整数微秒，不是本地时间或单调时钟数值。租约必须是有限正数，最长 365 天，向上取整到微秒；布尔值不算数值参数。

## 不变量与投递语义

- **至少一次投递，不保证外部副作用恰好一次。** claim 提交之后、ack 之前退出会在租约过期后重新投递。副作用已成功但 ack 未成功时也会重复。消费者必须自己做业务幂等，或在目标存储中使用事务/去重记录。
- 同一个 task 在数据库中最多有一个当前有效租约；这不保证旧进程停止运行。租约过期的旧进程仍可能继续执行外部操作。
- 每次 claim 将该 task 的持久化 fencing token 加一，nack/回收不重置 token。token 是 **task 内** 的递增代次，不是跨 task 的全局序号，也不是身份认证凭据。ack/nack 仅在 token 匹配、状态为 leased 且当前 UTC 时间**严格早于** deadline 时返回 true；否则 false，不改变任务。
- fencing 保护本队列内的 ack/nack；外部系统只有自行按 task/资源原子检查 token，才有外部 fencing 效果。不要仅凭本队列的 token 宣称外部 exactly-once。
- `nack` 立即回到 pending；`reclaim_expired` 释放 deadline 小于等于当前时间的租约。`claim` 在同一事务中自动回收过期租约，不需要后台扫描器；没有调用就不会主动回收。
- enqueue 的 key 在数据库生命周期内永久保留，包括 done 记录。同 key、同规范 JSON 返回原 task_id，不会重新入队；同 key、不同规范 JSON 抛 ValueError。对象键排序，列表顺序保留；`1` 与 `1.0`、`0.0` 与 `-0.0` 不折叠。不会对 Unicode 做归一化。
- payload 可为任意 JSON 值，包括 null、标量、列表；Python API 只接受内建 JSON 类型及字符串对象键，拒绝 tuple/set/bytes、循环引用、NaN/Infinity。CLI 还拒绝语法错误、重复字段和溢出为 Infinity 的数值。无效请求不能留下任务。
- pending 按 task_id 升序选择；不保证跨 worker 的公平性或任务完成顺序。反复 nack 最早的任务可能让后续任务饥饿。

## 持久化、并发和边界

所有状态变化使用 `BEGIN IMMEDIATE` 原子事务；在取得写锁后采样 UTC 时间。SQLite 唯一约束保护幂等键，串行写事务保护领取。默认 rollback journal，`synchronous=FULL`，锁等待最多 5 秒，锁超时直接报错，不做隐式重试。每个线程/进程自行构造 Queue；不要跨线程共享连接或跨 fork 复用连接。Queue 支持 close 和 with。

仅支持可靠本地文件系统上的多进程共享数据库；没有验证网络文件系统、磁盘损坏、断电或硬件落盘承诺。进程 kill 测试不等于断电测试。deadline 使用系统 UTC 墙钟，时钟向前跳可能提前释放，向后跳可能延迟释放；部署方须维护时钟。

过期判断不是永久撤销：ack/nack 因 deadline 拒绝时不修改 leased 状态。如果尚未回收，墙钟又退回 deadline 之前，同一 token 可能重新被接受。显式回收后的 pending 状态、新 claim 的递增 token 则不会因回拨恢复旧所有权。不要把基于当前 UTC 的检查理解成单调时钟保证。没有续租接口；不为复现其他队列的续租问题引入新 API。

done 记录永久保留以保持幂等性，没有清理、延迟队列、重试上限、死信、lease 续约、监控或 schema 迁移接口。token 达到 SQLite 正整数上限会报错而不绕回。只读查看数据库应另开连接；不要在外部改表。payload 大小只受 Python/SQLite 资源限制，不适合不可信远程输入的资源隔离边界。

## 验证与测量范围

`python selfcheck.py` 使用独立临时目录并自动清理，无第三方包：

1. 基本出入队、FIFO、Unicode/null round trip、UTC deadline、nack 代次递增、错误 token、重复 ack、完成后重启及重复 enqueue，SQLite integrity_check。
2. 过期但尚未回收的 ack/nack 拒绝、显式回收计数、自动回收及新 owner 不受旧 token 干扰。
3. 真实 worker 子进程 claim 提交后被强制 kill，重开数据库确认租约仍在，过期后恢复并 ack。
4. 三组各 6 个真实进程：争领 1 个任务只产生 1 个 owner、并发领取 24 个任务无丢失/重复、同时首次打开数据库并重复 enqueue 只产生 1 个 ID。
5. 非 JSON payload、非法参数、失败后连接仍可用；CLI 的全部操作和 10 类错误请求。
6. 独立 SQLite 写锁进程：claim 实际等待写锁释放后才计算 deadline；测试连接用 30ms busy timeout 触发 SQLITE_BUSY，确认失败未消耗 token 且同一连接可继续 claim/ack。公开默认仍为 5 秒，未实测完整 5 秒等待。
7. 注入 UTC ±24 小时：前跳回收、后跳延迟、重启保留 deadline、deadline 前 1 微秒与恰等 deadline、回拨后未回收 token 再次接受，以及回收/新 owner 后旧 token 持续拒绝。不改系统时钟，不使用真实长时间等待。

自检输出 JSON，含各组实测耗时、kill 退出码及任务/进程计数；不是吞吐量基准。输入清单存在时验证每个文件的 SHA-256 与 data/ 覆盖率；独立发布包没有私有输入依赖时明确报告 standalone 范围。本次工作区 `input_hashes.json` 为 `{}`，data/ 不存在，真实语料样本数 **0**。全部任务为合成数据；这些检查验证功能，不证明真实业务需求、生产吞吐量或长时间可靠性。

### 已有结果与本轮复现命令

上一轮执行 `python selfcheck.py`：六组全部通过，总耗时 **17.287419 秒**。发布包四文件复制到独立目录、移除 PYTHONPATH 且不复制私有输入后，同一自检六组全部通过，总耗时 **15.130706 秒**。这些是旧版六组检查的历史测量，不是本轮八组检查的耗时。工作区及发布包的 project.py/selfcheck.py 当时均通过 `py_compile`。

本轮保留全部六组消费端检查，增加 `lock_contention` 与 `clock_jumps`。复现：`python selfcheck.py`；编译：`python -m py_compile project.py selfcheck.py`。完整自检 JSON 包含每组结果、耗时和跳变轨迹指标；以下表格仅为上一轮历史结果。未修改队列 API 或持久化格式。

本轮工作区实际运行：**八组全部通过，35.787334 秒**。新增写锁检查 3.258433 秒，其中 claim 等待 0.196557 秒、30ms 配置下实际 busy timeout 0.076178 秒；确认取得锁后计算租约、失败不增加 token、连接恢复。UTC 跳变检查 0.228219 秒，确认恰等 deadline 拒绝、未回收租约回拨后 ack 再次接受、已回收/替换 token 仍被拒绝。真实 kill 恢复、三组 6 进程并发和全部 CLI 检查也通过。均为本地合成任务的单次功能测量，时间受进程启动和调度影响；不是性能回归或吞吐量结论。

| 合成检查 | 工作区耗时（秒） | 实际结果 |
|---|---:|---|
| basic | 0.133788 | 2 个完成任务；重启保留幂等键；integrity_check=ok |
| expiration | 0.187058 | 3 次投递；过期及旧 token 的 ack/nack 均拒绝 |
| crash_restart | 0.775232 | 真正 kill 的 worker 退出码 1；已提交 claim 保留、过期后重新投递并 ack |
| concurrency | 6.114343 | 每组 6 个进程；单任务仅 1 个 owner；24 个任务无丢失/重复；并发同 key 仅 1 个 ID |
| malformed | 0.068318 | 8 类非法 payload 拒绝；验证失败后连接仍可用 |
| cli | 9.883268 | 10 类畸形请求拒绝；全部操作、重复 enqueue 和旧 token 拒绝通过 |

输入清单 SHA-256 已运行核验：`ca3d163bab055381827226140568f3bef7eaac187cebd76878e0b63e9e442356`；清单条目与 data/ 文件数均为 0。上述时间是单次小型功能检查的墙钟耗时，包含进程启动、租约等待及本地 SQLite 提交，不是队列吞吐量或真实语料测量。没有对其他实现进行性能比较，也不据此宣称需求或生产就绪。

未解决：系统时钟异常下的租约复活风险、外部副作用去重、断电持久性和长时间压力仍不在保证范围。下一步优先用独立内存状态机对短操作序列做差分验证，不增加续租或重试参数。

## 发布包

发布源目录 `public/` 包含自包含的 project.py、selfcheck.py、README.md、完整 MIT LICENSE。不包含私有 data/、原始输入、账号、日志或工作站路径。若已位于发布根目录，直接运行上述命令；否则将 public/ 的四文件复制到空目录。自检合成数据在临时目录现场生成，无需 fixture 文件。发布由外部监督器执行，本项目不执行推送。

许可：MIT，见 LICENSE。