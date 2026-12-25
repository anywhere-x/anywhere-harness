# Harness 自有派生进程：生产方注册与监督契约

本文件描述实际实现于 `tests/harness_processes.py`、`tests/harness_hooks/` 和 `tests/run.py` 的测试资源监督机制。它不进入Engine/Device产品运行协议，也不读取或终止用户进程。当前回归在macOS、系统Python3.9、Node24上执行；Linux有`/proc`出生身份后端但没有实机验收；无可靠身份后端的平台在启动前失败，不用taskkill名称匹配冒充通用监督。

## 为什么不能只在结束时查PPID

leader正常退出后，`start_new_session`子进程会被重新托管，原leader的PPID树和进程组都不再包含它。C亲跑反例以及本轮新增隔离回归均先证明旧实现会留下子进程。测试自己的SIGTERM handler不是回收证据，新的早退用例没有该handler。

Darwin虽然导出`KQ_NOTE_TRACK`常量，实际登记`NOTE_FORK|NOTE_EXIT|NOTE_TRACK`返回`EV_ERROR`、data=45（ENOTSUP）。本轮自建阻塞launcher在放行fork之前实测了该结果，且只清理自建子代；因此不能凭常量存在就声称内核自动跟踪跨fork可靠。

本机公开头文件 `sys/proc_info.h` 的 `proc_bsdinfo` 声明PID、PPID和`pbi_start_tvsec/pbi_start_tvusec`；实现使用`proc_pidinfo(PROC_PIDTBSDINFO)`逐个读取已知PID。Unix socket的`LOCAL_PEERPID`（Darwin）/`SO_PEERCRED`（Linux）提供实际连接者身份；Linux出生身份来自`/proc/<pid>/stat`。这些是内核事实，不是环境、时间窗口、进程名、端口或报错文本推测。

## 实际生产/监督链

1. 驱动为每个job创建私有UDS监督者和0700临时目录。根任务由一次性spawn票据和exec guardian启动，执行目标之前已登记实际peer PID及出生身份；根任务获得新session。
2. Python `Popen._execute_child` 与 `os.fork` 生产方在创建前申请票据。Popen使用同PID guardian，在真正exec前兑换；fork子分支在返回用户代码前兑换，父分支收到确认才交出PID。
3. Node24的Process/spawn_sync适配在child_process报告成功之前执行相同票据/guardian握手。异步spawn和同步spawn/execFile的原生ENOENT保留；Node版本不在已验证范围时启动前失败。此适配属于Harness固定Node版本，不扩散为产品API。
4. guardian与监督者之间的socket为CLOEXEC：成功exec产生EOF，失败明确发送errno；生产方收到该事实后才报告启动成功。监护者保留登记，即使leader随后立即正常退出、子代切换session也不丢失。
5. Python/Node bootstrap对经shell启动的生产进程执行adopt握手。监督者验证内核祖先关系，或仍由本驱动持有的原始session身份；地址只提供传输位置，不授权收养任意PID。Node同步RPC helper必须由真实内核父关系证明其生产方。

嵌套Harness运行时，生产方分别向每个真实监督者登记，不因为设置环境字段就自动获得所属关系。临时root和SDK launcher即使重新组装PYTHONPATH或env，注册适配仍保留必要的bootstrap；每个监督者都独立检查实际关系。

## 清理与失败事实

- 驱动用内核zombie状态观察leader结束，清理前不调用poll/wait回收其PID，避免原session身份被过早复用。
- 监督者先关闭新的spawn准入，冻结已登记的存活进程，再只沿这些实际已知PID的PPID关系补齐子代。任何补齐都记录出生身份，不扫全机进程、不按环境内容认领进程。
- 强制终止自己的原始进程组及登记子代；每次向单个PID发信号前核对出生身份。直接leader通过wait回收，后代消失/zombie回收有界确认；不依赖测试编写退出handler。
- 有未确认退出或未完成spawn回执时返回`cleanup unconfirmed`失败，不能打印假KILL或给leader的0退出码认证通过。票据关闭后guardian不能继续执行目标代码。已登记 PID 的出生身份已消失但 `kill(pid, 0)` 仍可见时，继续在原期限内观察内核退出事实；若出现不同出生身份，旧实例已退出，不能等待或向新实例发信号。
- 单个 owner 的监听关闭失败不能中断其他 active job 的回收：每项进程、owner 和日志都完成清理尝试后，再报告首个异常。已知清理故障保留明确失败证据及必要的私有锁目录，未知异常保持原类型传播；调用方正在处理的旧异常不属于本次调用失败。
- 空闲监听使用阻塞 accept；结束时通过自己的私有 Unix socket 主动唤醒，不为每个 job 等待周期性超时。唤醒连接不进入票据或身份协议；监听线程自行关闭 listener。close 串行且可重复，必须确认该线程真实退出后才删除私有目录；唤醒失败或监听异常不得冒充清理成功。
- 服务端线程、控制socket、npm缓存和临时输出按作用域清理；不清理PG、Redis、用户会话或其他部署。

## 生产方约束与平台界限

长期责任是**资源生产方先登记，使用方按事实回收**，不是不断加快结束时PPID轮询。当前适配实现Python Popen/fork和Node24 child_process的真实启动路径；自建native daemon、绕过这些入口的原生fork/setsid、禁用bootstrap的独立执行器必须接入同一票据/guardian协议，在把派生资源交给调用方之前完成登记，不能要求消费方事后猜所属。仅设置registry环境字段不构成注册，也不能据此声称任意第三方原生自守护已经得到通用内核跟踪。

票据协议已由实际代码实现：`reserve → redeem/exec EOF（或forked）→ await`，创建失败`cancel`；`adopt`只接受内核实际关系。额外原生生产方的集成需要针对其真实创建句柄接入此协议，不应放宽现有身份校验或用扫描名称替代。新的平台后端必须提供可核内核身份和资源回收证据后才允许启动，不能用模拟/本机通过代替平台实机验收。

## 行为证据

- 无清理handler：Python Popen detached、Node detached/unref、Python直接fork后setsid，leader立即退出，回收后子PID不存在。
- 独立私有兄弟进程不被目标job终止；出生身份不匹配不向当前PID占用者发信号。
- 只知道UDS地址的未登记进程申请spawn被拒绝，不能借环境值认领资源。
- 未完成票据回执不能被包装成清理通过；单文件/总预算仍按真实启动期限终止。
- Python FileNotFoundError及Node异步/同步/execFileSync ENOENT保持；临时npm构建和嵌套监督回归通过。真实全量仍由父代理冻结source后排期，本文不自报whole PASS。

## 术语表

- spawn票据：监督者签发的一次性资源创建授权，不是业务凭证，不写普通日志。
- 出生身份：内核提供的PID实例身份，区分同一数字的不同进程。
- exec guardian：同PID执行前登记与exec事实握手入口，不是测试清理handler。
- producer bootstrap：测试范围内的生产API适配，不把环境字段当作资源归属事实。
