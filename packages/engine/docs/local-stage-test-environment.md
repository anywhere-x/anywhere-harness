# 本机测试环境

固定验证顺序与完成标准以根 `AGENTS.md` 和 [引擎验证说明](harness-verification.md) 为准；本页只说明已声明环境及首次准备，不能把历史准备记录当作日常前置步骤。

测试直接使用引擎 Runtime 自带的 Python 和依赖。系统 `python3` 只是启动入口，运行器会切换到当前平台的引擎解释器。测试不要求创建或激活 venv，不依赖个人临时目录。

## 日常运行

在引擎仓库根目录执行：

```sh
npm run test:env
npm run check
npm test
```

`test:env` 只检查解释器和依赖能否导入，不连接服务、不实例化 Store。环境可用时直接复用，不安装依赖。`npm test` 构建当前输入并运行默认全量，前后核对源码指纹。默认文件并发为逻辑 CPU 数的 80%（向下取整，最少一个），可用 `-j` 显式指定；测试阶段超过 80 秒即判本轮失败（见 [harness-verification.md](harness-verification.md)）。

单文件测试也复用同一环境：

```sh
python3 packages/engine/tests/python_runtime.py --run python3 -m unittest discover -s packages/engine/tests -p test_todo_tools.py
```

Node/SDK 或产品集成测试通过 `python_runtime.py --run <命令及参数>` 取得同一解释器与依赖路径，不从当前 shell 猜测 Python。

## 首次补齐测试依赖

引擎平台的 `runtime/manifest.json` 声明解释器与引擎依赖目录；这两部分保持只读。Linux x86_64 首次准备运行 `packages/sdk-runtime-linux-x64/build.sh --provision-python`：下载声明的 python-build-standalone 归档，按固定 SHA-256 校验后放进该平台的 `runtime/python`，再按锁文件装依赖；已有解释器不替换。Local factory 从 `packages/sdk-runtime/engine/device_runtime_profile.py` 加载，与产品内嵌引擎使用的源码副本相同；需要更新时运行既有 `sync-engine.mjs`。

测试额外需要 PostgreSQL 与 Redis 客户端，锁文件按平台各一份：`packages/engine/tests/requirements-test-drivers-<platform>-<arch>-py312.lock`（现有 `darwin-arm64`、`linux-x64`），入口按当前解释器平台选择，缺锁文件直接报错。显式准备只安装这些客户端到 `.harness/python-test-deps/`：

```sh
npm run test:prepare
```

准备会复用 pip 缓存，缺文件时可能从 PyPI 和 `files.pythonhosted.org` 下载 wheel。下载失败说明测试依赖尚未准备好，不代表业务用例失败。已有依赖保留，不反复建 venv、不更改生产依赖、不跳过失败。

有离线 wheel 目录时运行：

```sh
python3 packages/engine/tests/python_runtime.py --prepare --wheelhouse /absolute/path/to/wheels
```

离线安装禁止访问包索引，仍核验锁定版本与 wheel hash。日常测试不执行 pip，也不联网安装依赖。客户端锁当前面向 CPython 3.12、macOS arm64，不能把它当成其它平台已验证的客户端包。

## 服务与验证范围

完整套件还需要 PostgreSQL 与 Redis 测试服务，地址与启动方式见根目录 `AGENTS.md`。服务缺失时明确失败，不修改或停止共享服务。测试只使用临时目录、隔离 schema、测试命名空间和合成数据，不访问产品数据库或真实模型。

浏览器验收为显式手动范围，不进入默认全量，不自动准备 Chromium。默认全量通过不能记为浏览器已通过。

运行环境准备与测试执行分别计时；`test:env` 通过不代表业务测试已通过。结果只认证本次执行的源码指纹，源码在运行期间变化时结果失效。

## 术语表

- 引擎解释器：SDK 平台包已经提供的 Python 可执行文件。
- 测试客户端：只用于测试访问 PostgreSQL、Redis 的 Python 依赖，不属于产品运行环境。
- wheel：包含 Python 库及可能的原生扩展的安装文件；准备阶段校验版本和内容 hash。
- venv：单独的 Python 包环境；当前测试入口不要求它。
