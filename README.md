# durable-queue

状态：**第十一轮增加五操作 COMMIT 前真实强杀与 hot journal 恢复检查；过期自检改用受控 UTC，队列 API、实现和 schema 不变**。定位为小型、可验证的 SQLite 队列参考实现，不是生产队列替代品。仅使用 Python 标准库，无网络、服务或安装依赖。建议 Python 3.11+；本地验证环境为 Windows。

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
- payload 可为任意 JSON 值，包括 null、标量、列表；Python API 只接受内建 JSON 类型及字符串对象键，拒绝 tuple/set/bytes、循环引用、NaN/Infinity，以及字符串值或对象键中的 Unicode 代理码点（U+D800–U+DFFF，包括显式代理项对）。合法非 BMP 字符正常保留。CLI 将合法的 JSON 代理转义对解码为单个字符后接受，孤立代理转义和解码后重复键拒绝。无效请求不能留下任务。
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
8. 独立内存状态机：六条确定性前缀与固定种子 720261213 起的六条 40 步混合序列，逐次比较 API 的类型、返回值、payload、token 和 UTC deadline。覆盖幂等冲突（包括 1/1.0、0.0/-0.0、true/1）、FIFO、nack 重投、恰等 deadline、自动/显式回收、旧 token、未知 task、时钟回拨及重启；最后排空并核验完成任务幂等键。模型不用 SQL、队列私有函数或生产 JSON 编码生成预期值；时间注入不改系统时钟。

自检输出 JSON，含各组实测耗时、kill 退出码及任务/进程计数；不是吞吐量基准。输入清单存在时验证每个文件的 SHA-256 与 data/ 覆盖率；独立发布包没有私有输入依赖时明确报告 standalone 范围。本次工作区 `input_hashes.json` 为 `{}`，data/ 不存在，真实语料样本数 **0**。全部任务为合成数据；这些检查验证功能，不证明真实业务需求、生产吞吐量或长时间可靠性。

### 复现与结果范围

```sh
python -B selfcheck.py
python -m py_compile project.py selfcheck.py
```

第七轮增加第九组 `state_machine`，不修改队列 API、实现或持久化格式。完整自检 JSON 输出各组实测耗时、状态机操作/冲突/重启数与进程 kill 结果；不是吞吐量基准或性能回归结论。独立目录运行不需要 input_hashes.json 或 data/，会明确报告 standalone 范围。

第六轮历史测量：工作区八组 19.074725 秒、隔离包八组 17.633721 秒；不是当前九组检查的测量。真实业务语料样本数为 **0**，全部任务现场合成；不宣称这些检查证明需求、外部 exactly-once、生产吞吐量或长期可靠性。

第七轮实际测量：工作区九组 **20.279158 秒**、隔离发布九组 **23.644533 秒**，全部通过。工作区状态机组 **2.790546 秒**，比较 476 次 API 调用，执行 52 次重启、44 次预期幂等冲突、114 次领取。四种测试时注入的错误（无条件接受 ack、固定 token、错误 enqueue ID、错误回收数量）均被状态机断言检出；只说明这些特定故障的检测能力。工作区/隔离包四个 Python 文件编译、代码与许可同步、隔离运行、发布文件集合与常见路径/凭据模式扫描通过。全部为本地小型合成功能测量，不是吞吐量基准。

未解决：系统时钟异常下未回收租约可复活、外部副作用去重、断电持久性和长时间压力仍不在保证范围。状态机是有界合成单线程序列，不是穷举证明或多进程调度 oracle；并发仍由实际进程检查覆盖。COMMIT 锁超时覆盖见第九轮。

第八轮修复：旧编码会将 Python 的合法非 BMP 字符与显式代理项对编码为同一 JSON，可能丢失对象键或误认幂等重复。现在入库前校验字符串值和对象键；无效 Unicode 抛 ValueError，不占用幂等键。自检扩展标量、嵌套值/键、混合碰撞键、合法字符重启 round trip，以及 CLI 合法配对转义、孤立转义和解码后重复键。schema 不变；旧版本已经丢失的键不能自动恢复，调用方须依据原始来源重建错误任务。`python -B selfcheck.py` 实际输出本轮各组结果与耗时；全部为合成功能检查，不是需求验证。

第八轮最终实测：工作区九组 **28.301848 秒**、独立发布包九组 **28.573837 秒**，并行运行全部通过。API 拒绝 15 类畸形 payload；CLI 拒绝 13 类错误请求，另实际接受合法非 BMP 配对转义，并在独立 CLI 进程间保留幂等结果。四个 Python 文件编译、源码/许可同步、四文件公开集合和敏感模式扫描通过。上述耗时包含真实进程启动与临时磁盘事务，不是吞吐量或性能回归结论。真实队列业务样本仍为 0。

## 第九轮：COMMIT 锁超时与可重试性

`python -B selfcheck.py` 现在运行十组。新增 `commit_contention` 为 enqueue、claim、ack、nack、reclaim_expired 分别启动真实读进程，shared lock 允许写事务开始与更新，却阻塞 COMMIT。测试连接专用 30ms 超时触发 SQLITE_BUSY 后，要求完整回滚、没有遗留事务，并由独立连接比较失败前后全部任务和 sqlite_sequence。

释放读锁，在原 Queue 连接重试同一操作；检查 ID、幂等键、token、自动回收、ack/nack 所有权和显式回收数量，随后排空并重启。固定 UTC 注入避免真实租约等待，不改系统时钟。完整自检 JSON 输出五操作实测 busy 耗时与各组结果；这是小型合成功能检查，不是吞吐量或需求验证。队列实现、API 与 schema 不变；默认等待仍为 5 秒，没有隐式自动重试。Unicode 反馈的混合碰撞键案例另由提供者原函数重放，要求入库前拒绝；原有 malformed/CLI 回归保留。

工作区与四文件隔离发布包均运行全部十组，另编译四个 Python 文件、核验源码/许可同步和发布敏感模式。完整实测结果以本次运行的自检 JSON 为准，不把第八轮九组耗时当作当前测量。真实业务样本仍为 0；全部数据在临时目录合成，无私有数据依赖。

第九轮实测：工作区十组 **30.171794 秒**，隔离发布十组 **30.907253 秒**，并行运行均通过。工作区 COMMIT 检查 **6.139559 秒**；五操作回滚快照、原连接重试与重启通过。测试 busy timeout 设置 30ms，实际调用 **0.070167–0.082409 秒**，包含事务、调度和回滚，并非精确延迟保证。原 Unicode 反馈函数报告入库前拒绝，无缺陷复现；四个 Python 文件编译与发布检查通过。未观察到新的产品失败；这些合成结果不验证需求、吞吐量、断电或长期可靠性。

边界：只覆盖 rollback journal 的 COMMIT busy 错误，不验证磁盘满、I/O 故障、WAL、断电或网络文件系统。下一项实验是写事务已修改但尚未提交时 kill 进程，验证重启时的 journal 恢复；不增加新队列接口。

## 第十轮：发布复核

本轮不修改队列实现、API、schema 或十组消费者回归。工作区及复制到空临时目录的四文件发布包分别运行 `python -B selfcheck.py`，覆盖 claim 后真实 kill/restart、多进程争领、过期所有权、重复 enqueue、畸形 payload、时钟边界、独立状态机与五操作 COMMIT 锁超时。另检查四个 Python 文件编译、源码/许可同步、完整 MIT 文本、公开文件集合及常见敏感模式。实测耗时与各组细节由自检 JSON 输出，不将前轮数值当本轮测量。

公开包只需 Python 标准库；没有私有输入、复制挑战目标或其他项目运行时依赖。真实队列业务样本仍为 **0**，全部为临时合成任务。未新增真实吞吐量、需求、断电或长期可靠性证据；至少一次投递与外部副作用不保证恰好一次的限制不变。

## 第十一轮：未提交写入恢复

`python -B selfcheck.py` 运行十一组。新增 `transaction_crash` 分别在 enqueue、claim、ack、nack、reclaim_expired 的 SQL 更新完成、COMMIT 尚未执行时强制 kill 真实写进程。测试专用小缓存与 64KiB 合成 payload 使脏页实际写入数据库；终止后检查数据库字节变化及有效 hot journal 头，再首次连接 SQLite，要求全部任务、sqlite_sequence 与终止前已提交快照完全一致，且 integrity_check 通过。

恢复后继续核验 API 幂等冲突、ID/token 未消耗、原所有权、FIFO、重投、回收计数、旧 token 拒绝、排空和重启。参数调整仅存在于测试进程，不修改生产默认连接；这是 DELETE journal 的五个有界崩溃点，不是断电、硬盘落盘或任意崩溃位置的证明。自检 JSON 输出五个实际 kill 退出码及各组耗时，不是吞吐量基准。

expiration 组不再要求多次磁盘事务在 40ms 内完成，改用受控 UTC 到达精确 deadline；断言和严格过期语义保留。已提交 claim 后强杀、重启和真实时间过期检查仍运行。旧监督器曾报告一次无 traceback 的失败，本轮修改前重跑十组通过；确切原因未知，不将消除一个调度窗口冒充已证实的旧失败根因。Unicode 碰撞反馈在当前实现上通过提供者原函数重放；原有畸形 payload 和 CLI 回归保留。

四文件公开包无需私有输入或 sibling 路径；验证器在空目录运行全部十一组并编译四份 Python 源码，核验源码/许可同步和常见敏感模式。最终实测结果以自检 JSON 为准。真实业务样本为 **0**，全部数据临时合成，不验证真实需求、长期压力或外部 exactly-once。系统 UTC 回拨、外部去重及断电限制仍然有效。

## 发布包

发布源目录 `public/` 包含自包含的 project.py、selfcheck.py、README.md、完整 MIT LICENSE。不包含私有 data/、原始输入、账号、日志或工作站路径。若已位于发布根目录，直接运行上述命令；否则将 public/ 的四文件复制到空目录。自检合成数据在临时目录现场生成，无需 fixture 文件。发布由外部监督器执行，本项目不执行推送。

许可：MIT，见 LICENSE。