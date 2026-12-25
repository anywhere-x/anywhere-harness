# 引擎验证：固定入口、环境和证据

从仓库根目录执行，先读根 `AGENTS.md`。本说明只描述当前运行器；开发过程、旧机器准备状态和历史授权记录以 Git 历史为准，不能把它们当作今天的测试前置条件。

## 默认整轮

```sh
npm run test:env
npm run check
npm test
```

- `test:env` 只检查现有平台解释器、manifest 声明的依赖及测试客户端，不连 PostgreSQL/Redis、不实例化 Store。通过后直接复用，不创建 venv、不重复安装依赖。
- `check` 检查规范、契约、结构、场景绑定和登记表一致性；它通过不等于业务测试或人工核对通过。
- `npm test` 等价于 `python3 packages/engine/tests/run.py`，先按依赖顺序清理并构建 device-protocol、device-runtime、engine-sdk、engine-runtime，再探测必需服务、收集和运行 Python/Node 测试，保存真实结果。
- 系统 `python3` 只引导运行器，实际引擎使用平台 Runtime 自带的解释器。默认验证不依赖 Playwright，不自动准备浏览器。管理后台页面改动在整轮结束后执行 `npm run browser:check` 和 `npm run test:admin-browser`。专项入口只将真实浏览器结果和对应场景记入同一输入指纹的整轮结果，不改写整轮结论。两个入口应顺序运行。
- 共享 SDK `dist` 会被删除重建。同一工作树的 `npm test` 与 `npm run build:test` 共用操作系统锁，后启动的运行器直接报错退出，保留当前一轮的产物和报告。引擎构建和测试结束后再运行产品构建及依赖 SDK 的产品测试。最终整轮运行期间保持验证输入不变。

环境与首次准备入口见 [本机测试环境](local-stage-test-environment.md)。依赖确实缺失时才显式执行 `npm run test:prepare` 或带锁定 hash 校验的离线 wheel 准备；日常测试不安装、不联网下载。服务地址及当前本机启动方法见根 `AGENTS.md`，缺服务明确失败，不跳过、不停止共享服务或用户进程。

## 定向检查与构建

```sh
python3 packages/engine/tests/python_runtime.py --run python3 -m unittest discover -s packages/engine/tests -p test_todo_tools.py
npm run test:harness
npm run build:test
```

单文件使用 unittest，不临时换 pytest。Node/SDK/产品集成测试也通过 `python_runtime.py --run <命令及参数>` 获取声明环境，不手工拼解释器及 PYTHONPATH。

`test:harness` 是运行器及技能自有隔离回归，其测试已进入默认全量，不作为整轮后必需的重复门禁。`build:test` 只构建，不连接服务、不运行测试，也不生成通过证据；构建失败不能继续使用旧 dist 验收。它们都不能代替最终完整 `npm test`。

## 并发、期限与清理

运行器参数的唯一实现为 `packages/engine/tests/run.py`，可直接 `--help` 查询。当前默认测试阶段预算 120 秒、时长上限 80 秒、单文件期限 60 秒、启动期限 5 秒、每包构建期限 120 秒；文件并发为逻辑 CPU 数的 80%（向下取整，最少一个），给本机留出余量，可用 `-j` 显式指定。预算是硬上限，到期即终止仍在运行的文件；时长上限只在全部文件结束后判定，超过时各文件结果照常记录，但本轮判失败。普通任务优先启动未测量过的文件，同为未测量时先安排已知耗时较长的集成测试。已有耗时的文件按 `.harness/test-durations.json` 中上次通过的耗时从长到短启动。独占探针等并行任务结束后执行。记录缺失或损坏只影响顺序。Python 测试文件超过单文件期限时，运行器先请它打印全部线程调用栈，再终止整个进程组，失败输出保留完整栈。测试子进程的字节码缓存写在 `.harness/python-bytecode`，源码树不产生 `__pycache__`。默认值有变化时同步本说明，不凭历史文档加大超时。

构建按依赖顺序逐个清理各包的 `dist` 并执行构建。`device-protocol` 本轮构建成功后，`device-runtime` 使用 `build:deps-ready`。`engine-runtime` 的构建还会构建管理台并同步引擎源码。任一构建失败，运行器回收该任务的进程，停止后续构建和测试。

测试按隔离能力并发。运行器声明为 exclusive 的任务按实际调度规则独占。用例内部修改模块全局时钟或共享进程状态时，必须隔离该修改窗口，不能与其他 case 相互覆盖；局部隔离不应关闭无关并发。

进程监督按真实 PID 和出生身份回收本轮资源，不按进程名、端口或全局 kill。超时必须保留失败并确认自有子进程清理，不停止共享基础设施。详细机制见 [进程监督设计](harness-process-supervision.md)。

## 输入指纹与交付门槛

运行器在构建和收集前记录完整输入摘要，构建后与整轮后核对输入未变。输入覆盖正式源码、测试、规范、机器契约与生成源、配置/构建入口、锁文件和真实场景等，范围由 `semantic/config.json` 声明。输入变化就不能把旧执行认证给新代码。

结果保存在 `.harness/results.json`，不提交。最终必须检查：

1. 环境检查、一致性检查、完整测试命令真实退出 0；动态收集文件全部通过，不能用单文件通过替代整轮，也不能用管道尾命令的成功掩盖失败。
2. 结果的 outcome 为 pass、digest 与当前输入一致；全局不变量和场景证据均真实执行。环境缺失和超时保持 fail，不跳过、不吞异常、不删仍有效断言。
3. 按 `.agents/skills/develop-harness/references/verify.md` 与 `map.md` 检查全部改动影响区域；未解决 issue、失效人工 review 等门禁失败必须如实报告。自动测试通过不自动签署 review，也不自动接受风险。
4. 完成实质代码审查、`git diff --check`、远端状态核对和本轮临时资源清理。若用户明确批准本次携带既有门禁限制交付，记录批准范围并保留问题状态，不把失败改述成通过。

报告时分别写清测试阶段耗时、环境准备及构建耗时、测试总数、警告和未覆盖边界。默认全量通过不等于浏览器验收或真实生产部署通过。

## 术语表

- 验证输入指纹：执行开始时正式验证输入的内容摘要，只认证这份输入。
- exclusive：运行器明确声明需独占调度的任务，不等于所有某一语言的测试。
- 人工 review：核对完整约束及实现后留下的真实审查记录，测试 pass 不能替代它。
- 门禁例外：用户明确批准本次携带列明限制交付，不改变原问题与失败证据。
