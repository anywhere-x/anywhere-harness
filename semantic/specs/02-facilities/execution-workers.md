# Execution processes

English | [中文](execution-workers.zh.md)

This chapter belongs to the [runtime facilities spec](./README.md). The Rust engine receives HTTP, runs patrol and advances agents concurrently in the same process; the execution right and commit rules in the database remain the sole authority.

## Division of process roles and configuration

- **EW-01** Each node starts one Rust engine process. Tokio schedules HTTP and execution tasks on the CPU cores allocated to the node, and blocking I/O uses bounded dedicated resources. The deployment configuration refuses the retired `server.execution_workers` and names the field. The cap on in-flight sessions is the deployment configuration item `server.max_active_runs`: it limits the number of Runs a single node advances at the same time; an advancing task occupies one slot from dispatch to exit, including time spent inside the task waiting for the model or a device. A Run that has been persistently suspended and has exited its advancing task releases its slot; the default is 256, and it accepts integers from 1 to 512 only. A session that dispatches subagents still occupies its slot while the parent Run waits for the model, and needs about twice as many slots as sessions for the child Runs not to have to wait for the parent Run to suspend before they can start. It is a concurrency cap and not a process count — the process count is always one; `server.execution_workers` is the retired process-count configuration, and the two have no conversion between them. Blocking I/O is likewise capped separately: request configurations with an encryption declaration (CF-17) are limited by `server.secret_preparation_slots` in how many requests decrypt and reseal at the same time; the default is 8, it accepts integers from 1 to 32 only, and waiters enter a bounded queue and do not wait indefinitely; SQL connections and subscription backlog are each constrained by their existing caps. Both caps are read only at process startup, and a change while running has no effect. A hint arriving when the slots are full stays in the hint queue and is taken over when a Run yields its slot on completion; when the queue is also full, ordinary patrol is the fallback per EW-02, and no excess task is built. Concurrency acceptance under the same load records node CPU, throughput, memory and latency.

Waiters for encryption configuration preparation keep the parsed commit request. To limit the occupancy of large requests and take in the small requests arriving at the same moment at once, requests of any size share 128 waiting positions. When the whole request body actually received does not exceed 64 KiB, `max(0, max_active_runs − 128)` further positions reserved for small requests may be used. The two kinds of positions share the same decryption waiting queue, waiting at most 2 seconds. Cancelling the wait or starting decryption returns a waiting position, and a decryption that has started returns its execution slot only when it actually ends.

## Hints and the execution right

The node issues a hint that "this agent needs a look". The scheduling task locates the agent by the hint, goes back to the database to confirm whether the work still needs advancing, by whom, and with which effective configuration.

- **EW-02** A dispatch carries only the ids that locate the work, such as product, session and agent. The advancing task goes back to the database to obtain the lease per L-01, then rereads the current persistent run state and configuration per S-07; the execution right is adjudicated by the lease. Duplicated, lost, reordered and late hints MUST be backed up by the database lease, source-key idempotency and ordinary patrol; commits inside a run MUST keep verifying the valid credential in the same transaction per L-04. Configuration and permissions MUST still take effect at the step boundary of CF-03, CF-04 and PM-06, and the recovery-opening step MUST use that step's configuration and the approved snapshot; a completed call MUST NOT be re-run, and a dispatched call whose result is missing MUST be recorded as result unknown per S-01/S-02, and a side effect MUST NOT be automatically re-sent because the process changed.

## Startup recovery barrier

The startup recovery barrier first revokes the old execution right, then opens ordinary claiming. The readiness check observes whether the barrier and patrol have completed; models and tools can keep advancing.

- **EW-03** After local SQLite `single` holds the deployment guard and the node lock and explicitly authorises `local_exclusive_reclaim`, a complete L-11 revocation is executed once in the background. A trusted embedding host may explicitly authorise it after undertaking an equivalent exclusivity guarantee. HTTP may listen first, persist input and deliver id hints. Before the complete revocation finishes, the scheduling task pauses ordinary patrol and claiming, and the readiness check reports not ready. After the complete revocation finishes, it goes back to the database to claim and take over per L-01 and S-07. On shutdown or recovery failure it stops further scanning and dispatch, and waits for in-flight recovery calls to exit. PostgreSQL and MySQL `cluster` declare only `expired_only`, starting advancing through ordinary patrol and keeping leases that have not expired.

## Cross-process live facilities

Locally, everything about every agent's progress MUST be visible from the same HTTP connection without Redis. `single` puts the event pipe and the live store in the engine process's memory, with Tokio tasks calling the same port directly; the cloud reuses the Redis implementation directly. The independent Worker process and its private IPC proxy to the main process have retired (EW-01); there is no second process that needs to borrow these in-memory facilities.

The engine process holds one local device subprocess exclusively through one stdio channel. The channel writes frame by frame, the Device handles each request independently, and receipts are paired by request id. A long command may finish after a short operation that arrived later.

- **EW-04** The local in-memory message bus, event pipe and live store MUST exist only once inside the engine process; all agents use the same one directly, MUST NOT each hold an invisible copy of memory state, and Redis MUST NOT be forced on local SQLite. The port MUST fully preserve cursor, snapshot, failure, cancellation and atomic semantics: the conditional replacement of a live binding, version increment, document modification and event append MUST be completed by the same atomic interface, and writes and cleanup by an old producer MUST be refused by the current binding. The cloud uses PostgreSQL or MySQL with Redis, obeying MB-08 and the same execution rules. The live channel and dispatch hints MUST NOT own execution facts, leases or idempotency authority. The resource lifecycle of the engine process accessing the local Device through the private channel MUST obey N-14, and satisfy the following boundaries:
  - As soon as one request frame is written, the next frame may be written. Ordinary operations, observation and control may all be in flight at the same time, and independent requests may return out of order. The channel does not refuse legitimate requests by in-flight count, queued count or operation category; the single-frame size and the data boundaries declared by each operation remain in effect.
  - Queueing, sending and receiving share this request's monotonic cumulative timeout budget; a legitimate long wait determines its total budget as the window declared by the operation plus a bounded transport margin. Cancelling a wait is not the end of the device operation. The correlation of a sent frame is kept until the paired receipt, timeout handling or channel closure. A channel with a corrupted frame MUST NOT be reused.
  - Closing stops admission, wakes in-flight I/O, and waits within the shutdown budget for the device subprocess to actually exit. When it has not exited, it explicitly reports the shutdown incomplete. A sent request lacking a trusted receipt is closed as result unknown, and is not automatically re-sent.

## The sole owner of the local Runtime

The local Device holds the running processes, terminals and streams in its own subprocess; these resources cannot be copied. Each engine process holds at most one device subprocess per local profile, used exclusively through the private channel. The product SDK builds its own instance; the two each hold their own subprocess, handles and memory state.
- **EW-05** The engine process MUST be the sole creator of the trusted local Runtime and manage its lifecycle by the existing ownership rules; it MUST fully forward Device v11's capability query, execution, control, observation and stream operations over the private channel, preserving device and Runtime identity, request identity, admission clock, authorisation scope, stream cursors and explicit results. The channel's binding exists only in the engine process's memory: the device id, the Runtime instance id and the immutable host authorisation scope (DV-28) together make it up, and serialising it or replacing authorisation by the device id alone is forbidden; every operation MUST still enter the same authorisation adjudication, and is adjudicated once more before the first byte is written. The local Runtime handles independent requests concurrently per EW-04. An HTTP request is correlated by its own response; the private channel correlates receipts by request id only. The Device keeps no request-deduplication ledger. Cancelling an observation MUST NOT kill the task, control MUST NOT widen permissions, and a channel disconnect or a lost result MUST NOT automatically replay a side effect. The engine process owns shutdown and recovery; the exit of a single call task MUST NOT close the local Runtime.
  - When the private channel has an unrecoverable fault, the engine records the first closure reason. The record contains only a safe fault classification and diagnostic metadata. After the old device's exit is confirmed, the engine re-pairs the same device with a bounded startup and backoff, keeping the stable device id and using a new Runtime instance id. A new call may use the new instance only after pairing and verification of the host authorisation scope pass. Old handles and sent requests stay bound to the old instance. When the engine shuts down, recovery is stopped and the started devices' wind-down is awaited.

## Supervision and exit

Readiness, stopping claiming, handing back the execution right and actually exiting each have an explicit order. First stop receiving and wait for admitted HTTP requests to exit, then close the local Runtime, HostRuntime/RPC, Store and live ports owned by the engine process, and finally release the local deployment guard and temporary resources still held. The local SQLite deployment lock MUST cover the actual exit of admitted HTTP and of the last in-flight operation.

- **EW-06** Each startup generates a new node id (N-10); the local SQLite `single` process obtains the deployment guard and the node lock, and `cluster` uses expiry competition (N-11, N-12, L-11). A termination signal or the closing of an enabled parent control channel enters the same drain flow (RT-06).
  - The drain first withdraws readiness, stops receiving new business and dispatching, and notifies the recovery, patrol and advancing tasks to exit. The HTTP owner wakes blocked connections and waits a bounded time for received requests to actually exit. The admission proof of a request covers operations still waiting for the request body or writing after authentication has passed.
  - The advancing task hands over per L-05, and after confirming that this task has stopped, releases the lease of an unfinished run by the original credential. The ending is still produced by the normal business rules; the drain writes no user-stop or failure ending. A credential that has changed hands is kept.
  - After each owner confirms that HTTP, advancing, recovery and blocking operations have actually exited, it closes its own dependencies by ownership, and finally releases the local deployment guard and the node lock and cleans up the temporary database. When this cannot be confirmed within the shutdown deadline, it reports incomplete, and the dependencies and lock handles are kept until the actual exit.

## 异常和边界场景

本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。

| 场景 | 结果 | 约束 |
|---|---|---|
| 同一节点并发推进多个代理 | 一个 Rust 进程承载 HTTP、巡检与推进，记录 CPU、吞吐、内存与延迟 | EW-01、EW-02 |
| 通用等待位置已满，节点在途上限为 256 | 小请求还能排队 128 个，超出容量或等待期限的请求在入箱前返回 503 | EW-01、N-14 |
| 部署配置声明已退役的执行进程数量 | 装载器指出 `server.execution_workers` 已退役，进程在创建存储和宣布监听前退出 | EW-01、CF-13 |
| 重复加载配置或运行中修改数量 | 同配置不复用节点编号；数量只在重启后生效，single 重复实例被部署锁拒绝 | EW-01、EW-06、N-12 |
| 派发提示重复丢失或排队期间状态改变 | 回库认领并重读；一个有效推进者，终局不复活，丢失提示由巡检兜底 | EW-02 |
| 换进程时有新配置和已批准或已派发工具 | 开放步沿用原配置与审批，下一步才换配置；已完成不重跑，未知副作用不重发 | EW-02 |
| 单机旧租约超过一页且屏障未完成 | 具备本地独占授权时，HTTP 可存输入。普通领取、巡检与执行就绪等待完整旧集合撤销 | EW-03、L-11 |
| 执行进程崩溃后补起 | 新编号、无全库收回；其他有效租约保留，过期工作普通接手 | EW-03、EW-06 |
| 旧执行进程恢复响应或迟到结果 | 旧提交与 live 操作被拒绝，结果不复写，新执行权不被删除 | EW-02、EW-04 |
| 主进程强杀后执行进程仍在运行 | 父控制 EOF 触发退出。SQLite 本地锁保护至实际退出，集群后继只按租约到期接手 | EW-06、N-12 |
| 关闭超时且执行进程未退出 | 已撤就绪并停止新派发。HTTP 已退出时强制回收执行进程，确认退出后才释放尚持有的本地部署 guard，无业务失败终局 | EW-06、L-05 |
| 本地多执行进程经同一连接观察实时状态 | 同一事件序列和 live 快照；断线补读、原子绑定和旧生产者拒绝保持一致 | EW-04、MB-08 |
| 本地 Runtime 控制与观察跨执行进程 | 只有主进程持真实 capability 和 Runtime，完整 v11 授权、控制及流语义保持一致 | EW-05 |
| 本机私有通道多路观察并发后反复归还与关闭 | 独立观察可同时等待，已发回执按编号消费；关闭回收通道且不重放操作 | EW-04、EW-05、N-14 |
| 本机私有通道长命令执行期间有独立操作 | 其他命令和文件操作在各自预算内送达，可以先于长命令收到回执 | EW-04、EW-05、N-14 |
| 本机私有通道帧超限或回帧丢失 | 超限帧明确失败；回帧丢失按结果未知结案且不重放，通道终止后不复用 | EW-04、EW-05、N-14 |
| 本机设备子进程意外退出 | 记录通道故障和退出状态，旧进程退出后重新配对，新调用可以继续 | EW-04、EW-05 |

## Key trade-offs

- **One engine process carries HTTP, patrol and agent advancing**: the entry and the global patrol are held uniformly, and Tokio schedules session tasks onto several threads. The independent Worker process and the `server.execution_workers` process-count configuration have retired. Rejected: several HTTP services each running a set of global facilities, and interpreting the process count as a CPU quota or a heap cap; these change the public entry or attach an undeclared resource promise to a count.
- **The recovery barrier comes before claiming**. Only a local-exclusive startup with explicit `local_exclusive_reclaim` authorisation has the engine process reclaim the complete old leases. A cluster startup goes through expiry competition and credential verification. A whole-database recovery on every startup would revoke execution rights still working.
- **Sole owner and in-process ports**: the local in-memory facilities and the Runtime binding stay in the engine process, and agents use them directly through ports in the same process. Rejected: copying the in-memory facilities, copying the channel binding, or forwarding only some file operations; the first two split state and permissions, the last omits the control and observation contracts.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| local private channel | The stdio pipe between the engine process and the one local device subprocess it creates; this is the only client, with no listening socket or connection pool | Forwarding the local Runtime's execution, control and observation, constraining queueing, command and observation resources separately |
| in-flight request | A request already sent and waiting for its paired receipt | Telling a paired receipt from result unknown |
| alive | The state in which the device subprocess and the channel are still running | Reporting liveness only; it proves no spare capacity |
| startup recovery barrier | The ordering boundary of a local-exclusive startup with explicit `local_exclusive_reclaim` authorisation, which completely revokes the old leases before opening ordinary claiming; `expired_only` does not execute this revocation barrier | Avoiding recovery mistakenly reclaiming a new execution right |

### Industry terms

| Term | Definition | Used in this chapter for |
|---|---|---|
| IPC | Communication between processes on the same host | The local private channel carries the engine's requests to and receipts from the local device subprocess |
| serial command slot | A resource-management approach allowing only one ordinary command in flight at a time and admitting the next only after the paired receipt | Several session tasks of the engine process sharing one pipe |
| EOF | The end of stream explicitly reported after the other end of the pipe closes | The device subprocess cancels observation on it and reclaims the processes it manages |
| fencing | Checking the current execution right or producer binding at the receiving end and refusing an old holder's operation | Keeping the existing commit and live mutual exclusion |
