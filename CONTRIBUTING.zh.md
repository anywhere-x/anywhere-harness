# 贡献指南

[English](CONTRIBUTING.md) | 中文

这份指南告诉你拿到 Anywhere Harness 源码之后怎么开始开发：环境怎么搭、代码怎么组织、一个改动走什么流程、怎么证明它没破坏别的东西。

提出新能力前，先读[什么属于引擎？](docs/engine-design.zh.md)。描述正常执行和中途崩溃两种情况，说明哪些决定应由产品方做，哪些事实必须由引擎保留。

**如果你是 agent：** 先读 [AGENTS.md](AGENTS.md)。它是这个仓库的施工规则，规定了测试顺序、交付门槛和不得做的事，并指向 `develop-harness` 技能。本指南是给人读的同一条流程。

<a id="first-understand-how-this-repository-works"></a>

## 先理解这个仓库怎么工作

这个仓库的开发方式有一条主线：**规范 → 场景 → 测试 → 实现 → 验证**。

- **规范**是引擎行为的唯一权威。每条约束是一句带唯一编号的原文（形如 `R-06`、`TL-02`）。实现以它为准。
- **场景**是一段人能读懂的故事——前提、经过、应该看到——它声明自己证明哪几条约束。
- **测试**挂在场景上，用 `@scenario` 标记绑定。
- **一致性检查**核对规范、登记表、场景和测试标记彼此不矛盾。

所以改引擎不是“直接改代码”。**先弄清你要改的行为对应哪些约束**，再判断是规范缺口（规范没写或写错了）还是实现偏差（规范对、代码错）。这两条路的走法不同。

从[规范总览](semantic/specs/README.md)进入规范；[全局原则](semantic/specs/01-foundation/principles.zh.md)解释了引擎为什么这样设计，先读它。

<a id="setting-up"></a>

## 搭环境

需要：

- **Node 24**（其他版本会被 `npm run setup` 拒绝）
- **Rust 1.95.0**，带 `rustfmt` 和 `clippy`——仓库里的 `packages/engine/rust-toolchain.toml` 已钉死版本，用 rustup 会自动安装。仓库自己的命令会找到这份工具链，不管它在不在 `PATH` 上；找不到时 `npm run doctor` 会说出来
- **Git**

从仓库根目录运行：

```sh
npm ci
npm run setup      # 安装工具和依赖；首次会安装一份用于测试的 PostgreSQL
npm run doctor     # 逐项检查本机是否就绪，失败项会给出修法
```

`npm run setup` 会检查 Node 版本、检查 Rust 工具链、安装 Node 依赖、构建管理台，并准备数据库契约测试要用的 PostgreSQL。它装到仓库内的固定位置，不碰系统数据库；如果那个位置已被占用，它会告诉你用哪个环境变量指到别处。

<a id="how-a-change-goes"></a>

## 每次改动怎么走

<a id="1-align-work-out-what-to-change"></a>

### 1. 对齐：先弄清改什么

需求模糊、或和现有约束冲突时，**不要猜意图**。先读相关的设计，用它自己的话复述一遍你要做什么，确认理解对了再动手。

然后做**影响判断**——看这次改动牵动哪些约束、哪些还开着的问题：

```sh
node .agents/skills/develop-harness/scripts/map.mjs --index              # 规范索引
node .agents/skills/develop-harness/scripts/map.mjs --changed <你改的文件…>   # 影响区域与阻塞项
```

<a id="2-change-the-specification"></a>

### 2. 改规范

如果这次改动改变了一条行为，先改规范里的约束原文，再改它旁边的异常场景表。约束编号**永不复用**：新增就给新编号，废除就保留编号并标“已废除”。

如果遇到裁决不了的问题，登记到 `semantic/issues/`，不要自行决定。

<a id="3-write-the-scenario"></a>

### 3. 写场景

在 `semantic/scenarios/` 里用“前提、经过、应该看到”写出这件事。故事要能让人读懂，并声明它证明哪几条约束。

<a id="4-write-the-failing-test-first"></a>

### 4. 先写会失败的测试

给测试打上 `@scenario`，确认它**在你改实现之前是失败的**——否则它证明不了什么。

<a id="5-implement"></a>

### 5. 实现

按场景实现。遵守 [AGENTS.md](AGENTS.md) 里的实现原则。

<a id="6-verify"></a>

### 6. 验证

从仓库根目录依次运行：

```sh
npm run test:env     # 核对本机的锁定 Rust 依赖
npm run check        # 规范与场景的一致性检查
npm test             # Rust 工作区测试 + Node 包测试
```

三项都必须真实退出 0。然后确认你改动的影响区域内没有阻塞项：

```sh
node .agents/skills/develop-harness/scripts/map.mjs --changed <你改的全部文件…>
```

输出里出现 `no blockers` 才算过。

修 bug 走同一条路：**先写复现它的场景**，再判断是规范缺口还是实现偏差。

<a id="changing-documentation"></a>

## 改文档

这个仓库的公开文档中英成对维护：`foo.md` 是英文，`foo.zh.md` 是中文，`foo.i18n.yaml` 是一致性记录。改一侧就要同步另一侧，然后重新记录：

```sh
node .agents/skills/bilingual-docs/scripts/verify-translation-pairing.mjs --write <文件>
npm run check:i18n
```

规则见 [bilingual-docs](.agents/skills/bilingual-docs/SKILL.zh.md)。`semantic/` 下的规范和场景与其他文档一样配对，占了检查的大部分；问题登记、项目检查和用词表只保留中文。

<a id="command-reference"></a>

## 命令速查

| 命令 | 作用 |
|---|---|
| `npm run setup` | 安装工具和依赖 |
| `npm run doctor` | 检查本机是否就绪 |
| `npm run test:env` | 核对锁定的 Rust 依赖 |
| `npm run check` | 规范与场景一致性 |
| `npm test` | 完整测试：Rust 工作区，然后各 Node 包 |
| `npm run test:dev` | 开发时的定向测试入口 |
| `npm run build` | 同步契约并构建 SDK 和管理台 |
| `npm run check:i18n` | 双语文档配对检查 |
| `npm run pack:engine` | 把已构建的引擎暂存并打成 `@anywhere-x/engine-<os>-<cpu>` |
| `npm run pack:device` | 把已构建的设备暂存并打成 `@anywhere-x/device-<os>-<cpu>` |
| `npm run publish:packages` | 把包发布到仓库；先加 `--plan` 看会改什么 |
| `node .agents/skills/develop-harness/scripts/serve.mjs` | 打开语义地图：每条约束的落实状态、所有未解决问题 |

`npm test` 会清理并重建共享的 SDK `dist`，**不要和依赖 SDK 的其他构建并行跑**。

<a id="building-the-platform-packages"></a>

### 打平台包

平台包由一个先编好的可执行文件打成，同一个可执行文件打出来的字节相同。`npm run pack:engine` 和 `npm run pack:device` 各要三个变量：`BINARY_DIR`，放着 `anywhere-engine` 或 `anywhere-device` 的目录；`TARGET`，Cargo 三元组，例如 `aarch64-apple-darwin`；`STAGING_DIR` 和 `OUT_DIR`，两个空目录。写进包里的版本号读自 Cargo 工作区，所以要装好 Rust 工具链；命令会在 `npm run doctor` 找它的同一个地方找到它。三个目录都不能经过符号链接，因为包里只能装来自这个目录的东西、别的都不行：macOS 上 `/tmp` 和 `/var` 是指向 `/private` 的链接，所以 `mktemp -d` 会被拒绝，该用主目录下的目录。

```sh
mkdir -p ~/pack/in ~/pack/stage ~/pack/out          # 后两个必须是空的
BINARY_DIR=~/pack/in TARGET=aarch64-apple-darwin STAGING_DIR=~/pack/stage OUT_DIR=~/pack/out npm run pack:engine
```

<a id="publishing"></a>

### 发布

`npm run publish:packages -- --registry <url> <tarball>…` 先核对所有不碰仓库就能核对的事，再问 npm 它是谁，然后才逐个包地删除、发布并读回摘要。发布身份取自 npm 自己的配置（`NPM_CONFIG_USERCONFIG` 或默认文件），脚本不读也不打印它。先加 `--plan` 看它会做什么；仓库上已有同名版本且内容不同时，只有带 `--replace` 才替换——禁止覆盖的仓库需要它，公网仓库不需要。

<a id="a-few-rules-to-know"></a>

## 几条要知道的规矩

- **工作树里已有的改动不是你的。** 不要 `stash`、`reset`、`clean` 别人的工作。
- **`.harness/` 只由测试工具写。** 不要往里放任何手工文件。
- **不得用跳过测试、放宽断言或吞掉异常来让检查变绿。** 失败就查根因。
- **偶发失败也算失败。** “再跑一次过了”不等于问题解决了。
- **API Key、Token、私钥和未脱敏的业务数据不进日志、不进普通响应、不进仓库。**

完整的规则见 [AGENTS.md](AGENTS.md)。

<a id="glossary"></a>

## 术语表

| 术语 | 含义 |
|---|---|
| 规范 | 引擎行为的唯一权威；每条约束带唯一编号。 |
| 约束编号 | 形如 `R-06` 的唯一标识，永不复用。 |
| 场景 | “前提、经过、应该看到”的故事，声明它证明哪些约束。 |
| 影响判断 | 弄清一次改动牵动哪些约束和未解决问题的过程。 |
| 影响区域 | 一次改动直接或间接涉及的约束、模块和场景。 |
| 阻塞项 | 影响区域内尚未满足的条件；全部清零才能合入。 |
| 语义地图 | 按语义材料、测试标记和代码路径现算出的每条约束的落实状态。 |
| 平台包 | 只装某一个操作系统和架构的那一个 Rust 可执行文件、别的什么都不装的 npm 包。 |
| 入口包 | 自己没有可执行文件、只指名与当前机器匹配的平台包里那个可执行文件的 npm 包。 |
