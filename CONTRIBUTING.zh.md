# 贡献指南

[English](CONTRIBUTING.md) | 中文

这份指南告诉你拿到 Anywhere Harness 源码之后怎么开始开发：环境怎么搭、代码怎么组织、一个改动走什么流程、怎么证明它没破坏别的东西。

提出新能力前，先读[什么属于引擎？](docs/engine-design.zh.md)。描述正常执行和中途崩溃两种情况，说明哪些决定应由产品方做，哪些事实必须由引擎保留。

**如果你是 agent：** 先读 [AGENTS.zh.md](AGENTS.zh.md)。它是这个仓库的施工规则，规定了测试顺序、交付门槛和不得做的事，并指向 `develop-harness` 技能。本指南是给人读的同一条流程。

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

- **Node 24.2 或更新的 24.x**（其他版本会被 `npm run setup` 拒绝，包括 24.0 和 24.1：仓库脚本依赖 `import.meta.main`，它是 24.2.0 才加入的）
- **Rust 1.95.0**，带 `rustfmt` 和 `clippy`——仓库里的 `packages/engine/rust-toolchain.toml` 已钉死版本，用 rustup 会自动安装。仓库自己的命令会找到这份工具链，不管它在不在 `PATH` 上；找不到时 `npm run doctor` 会说出来
- **Git**
- **PostgreSQL 14 及以上，且以 `--with-lz4` 和 `--with-ssl=openssl` 构建**——数据库契约测试会拒绝没有服务端 LZ4 的服务器（[服务端要求](deploy/configuration.zh.md#server-requirements)，约束 AR-17）；cluster 层的存储契约会以 `ssl=on` 启动服务器并用 verify-full 连接，所以没带 SSL 的构建能过 `npm run setup` 的 LZ4 检查，却在 cluster 层一跑起来就失败。`npm run setup` 两个都要求，并指名缺的是哪一个。发行版的包不一定带：用 `pg_config --configure` 核对。
- **MySQL**——`mysqld` 和 `mysql`，给 MySQL 契约测试用
- **Redis**——`redis-server`。`npm test` 在启动任何东西之前就需要它，缺了会报错退出。

这三个数据库要你自己装，仓库里没有任何命令会下载或编译它们。`npm run setup` 只记录它们在哪，唯一的例外是把在 `/tmp` 下找到的 PostgreSQL 挪出去。把各自放在 `~/tools` 下（`~/tools/pg/bin`、`~/tools/mysql`、`~/tools/redis/bin/redis-server`），或者把报错里点名的环境变量指到它实际所在的位置。有哪一样缺失或不合格时，`npm run setup` 会停下，逐样说明它需要什么、通常怎么装、该设哪个变量。

三个数据库都**不需要作为常驻服务运行**。`npm run doctor` 全绿就说明集群档可以跑了：`npm test -- --with-cluster[=pg|=mysql]` 用记录下来的二进制自己启动隔离实例、自己回收，也不需要设置 `ANYWHERE_TEST_POSTGRES_URL` / `ANYWHERE_TEST_MYSQL_URL`。在 Windows 上这句话要打折：那里只有 Store 各条 lane 会启动（`--with-cluster=pg`、`--with-cluster=mysql` 也在其中），因为驱动 Rust Device 的各条 lane 需要 macOS 的 `sandbox-exec`，在别的系统上一律拒绝启动，而 Store 契约的 PostgreSQL 证书需要 `PATH` 上有 OpenSSL，这一项 `npm run doctor` 并不检查；[AGENTS.zh.md](AGENTS.zh.md)“环境与定向验证”一节里讲 Windows 的那段写明了那里哪些 lane 会运行。只有绕开驱动直接运行某个真库契约测试时才用这两个变量，那时未设置的测试会静默跑 0 例。

不要把 PostgreSQL 放在 `/tmp` 下。编出来的二进制文件记着它构建时依赖的绝对路径，而 macOS 重启会清空 `/tmp`，之后 `initdb` 会直接中止，`npm test -- --with-cluster=pg` 失败且 `harnesses: []`。先查这一条：构建本身放在别处、却仍期待 `/tmp` 下的路径时，修法是把它点名的符号链接恢复回去，然后再去别处找原因。`npm run setup` 自己会把在 `/tmp` 下找到的 PostgreSQL 复制到 `~/tools/pg`（`bin`、`lib`、`share` 三份，复制后实际运行一次核对），并改记这个位置；`~/tools/pg` 已被占用时它会拒绝，请把 `ANYWHERE_TEST_POSTGRES_BIN` 指到 `/tmp` 之外的一份安装再跑。

从仓库根目录运行：`npm run setup` 检查工具链、安装 Node 依赖并记录三个数据库在哪；`npm run doctor` 逐项检查本机是否就绪，失败项会给出修法；最后一行安装 pre-commit 钩子，每个 clone 跑一次。

```sh
npm ci
npm run setup
npm run doctor
sh scripts/install-forbidden-text-hook.sh
```

`npm run setup` 会检查 Node 版本、检查 Rust 工具链、安装 Node 依赖、构建管理台，并把三个数据库的位置记到 `~/.config/anywhere-harness/machine.json`。它不下载任何东西，也不编译数据库。它在仓库内只写 `node_modules` 和管理台的 `dist`；数据库留在你放的地方（`/tmp` 下的 PostgreSQL 例外，见上文），系统数据库不会被碰。

pre-commit 钩子会拒绝两类提交：带着项目禁止出现的文字的提交，以及改了配对文档的一侧却没有重新记录配对的提交。git 不会克隆钩子，所以每个 clone 要自己装一次；重新 clone 之后要再跑一遍这个脚本。

<a id="branches-and-releases"></a>

## 分支与发布

三类分支，每一类只允许处于一种状态。

| 分支 | 它装的是什么 | 携带的版本 | 它上面的门禁 |
|---|---|---|---|
| `main` | 已发布的内容 | 永远是一个已在 registry 上的版本 | 全部门禁，永远是绿的 |
| `develop` | 正在开发、正在集成的内容 | 上一个已发布的版本，直到一次发布开始 | 全部门禁，永远是绿的 |
| `release/<版本>` | 一次发布 | 它要发布的那个版本，从第一个提交起 | 全部门禁；对尚未上 registry 的版本，`test:env` 报告它而不因它失败 |
| 其它任何分支 | 一个正在去 `develop` 途中的改动 | `develop` 携带的版本 | 合入前的全部门禁 |

**为什么 `main` 只能是已发布状态。** 入口包以精确版本指名平台包，而 `npm run test:env` 会拒绝装不上平台包条目的锁文件。版本一旦在平台包存在之前被提升，那个 checkout 就装不出引擎了。`test:env` 按运行它的分支区分这两种情况：在 `release/<版本>` 上，这样的条目被报告为*本次发布待发布*，不阻塞；在任何其它分支上，同样的条目会阻塞，因为在那里一个没人要发布的版本是被误升的。因此提升版本从不在 `main` 上发生：它发生在发布分支上，那是唯一被允许处于这个状态的地方，报告会把它指出来。

<a id="a-change"></a>

### 一个改动

1. 从 `develop` 切分支：`<种类>/<它做什么>`，种类是 `fix`、`feat`、`docs`、`spec`、`ci` 或 `release`。
2. 走[每次改动怎么走](#how-a-change-goes)那条路。在你的分支上跑门禁。
3. 开 pull request **合入 `develop`**，从不直接合入 `main`。门禁绿了就合并。
4. `develop` 只能通过发布分支进入 `main`，从不自己合并进去。

<a id="a-release"></a>

### 一次发布

1. 从 `develop` 切出 `release/<版本>`。它的**第一个提交**是版本提升：所有包一起动，钉住它们的 `@anywhere-x` 依赖声明、Rust 工作区版本，以及两份锁文件（`cargo update --workspace` 和 `npm install --package-lock-only`，因此没有依赖被移动）。从这里起，这条分支上的 `test:env` 把平台包报告为*尚未发布*，并通过。
2. 跑门禁。工作流在你推送发布分支时就构建它：bundle 作业对将要打 tag 的那个提交做预演，在任何 tag 存在之前。然后开 pull request **合入 `main`** 并合并：`main` 现在携带该版本，它的构建与检查工作流在那里运行。
3. 给那个提交打 `v<版本>` tag 并推送 tag。工作流构建十二个平台包，装配发布 bundle——七个库包在旁边打好包，恰好十九个同一版本的 tarball 连同清单、`checksums.sha512` 和校验报告，放进一个 `release-<版本>/` 产物——然后经 npm trusted publishing 发布这个 bundle。任何地方都不存凭据；每个包的 trusted publisher 指名本仓库和该工作流文件。bundle 只构建一次：每个 pull request 在任何 tag 存在之前就对着 registry 装配并校验它，发布只读取它，从不构建。
4. 或者让这个版本先以候选版出去，在合并和打 tag 之前：推送发布分支，工作流构建它并装配 bundle。**在发布分支上**手动触发工作流，把 `dist_tag` 设为 `candidate`：它把十九个包发布在 `candidate` 下，`latest` 仍指向上一个版本。宿主按精确版本安装（`npm install @anywhere-x/engine@<版本>`）并检查。然后在同一分支上手动触发 `publish-release.yml`，`mode: promote`、`dist_tag: latest`：它把 dist-tag 逐包移到 bundle 的版本上，什么也不发布。然后按上面的步骤合入 `main` 并推送 tag：tag 的运行不发布任何新东西，因为每个包都已是 latest，并且成功。在 trusted publishing 下移动 dist-tag 需要两样东西：npm 11.21.0 或更新（工作流为每次发布都装一个，而普通发布遇到 registry 上已有、字节相同但还不是 latest 的包时，会自己把 `latest` 移过去），以及默认关闭的 *Allow npm dist-tag* 要在 npm 上每个包的 trusted publisher 设置里打开。
5. 某个平台首次发布之后（win32 的四个是第一批），在 npm 上为它配置 trusted publisher。发布步骤按固定顺序逐个包发布，在 npm 拒绝的第一个名字处停下——v0.3.1 停在第一个 win32 名字上——它之前的包都已在 registry 上，它之后的都没有。为该包配置好 publisher 之后，按第 6 步说的从 bundle 恢复这次运行；发布器对已经在 registry 上的东西原样保留。
6. 删除发布分支。对已发布版本的修复是一次新的发布：从 tag 切分支，修复，提升补丁版本号，走同样的步骤。
   一个版本只有在 npm 开始提供它之后才算发布。如果 tag 的运行一个包都没有发出去，这个版本就没有发布过：在发布分支上修复、合并，然后把 tag 移到新的提交。如果它发了十九个中的一部分然后停下，什么都不用重建：重跑那次运行失败的发布作业，或者用构建出 bundle 的那次运行去手动触发 `publish-release.yml`，发布器对 registry 上已有且字节相同的包原样保留，从停下的地方继续往下发。先核对 registry 上实际有什么再判断属于哪种情况；只看发布作业失败，说明不了它进行到了哪一步。

推送到 `main` 或 pull request 只构建、装配 bundle 并对着 registry 检查，不发布。发布只在 `v*` tag 上或手动运行。

<a id="what-a-release-is"></a>

### 一次发布是什么

恰好十九个包的同一个版本：十二个平台包和七个库包（`engine`、`device`、`engine-runtime`、`engine-sdk`、`device-protocol`、`conversation-data`、`conversation-skeleton`）。它们一起发布，因为入口包以精确版本依赖平台包，携带两个版本的发布会装上不属于本次发布的二进制。这是[运行时章节](semantic/specs/05-sdk/runtime.zh.md)的约束 RT-12。

<a id="how-a-change-goes"></a>

## 每次改动怎么走

<a id="1-align-work-out-what-to-change"></a>

### 1. 对齐：先弄清改什么

需求模糊、或和现有约束冲突时，**不要猜意图**。先读相关的设计，用它自己的话复述一遍你要做什么，确认理解对了再动手。

然后做**影响判断**——看这次改动牵动哪些约束、哪些还开着的问题：

```sh
node .agents/skills/develop-harness/scripts/map.mjs --index
node .agents/skills/develop-harness/scripts/map.mjs --changed <the files you changed…>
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

按场景实现。遵守 [AGENTS.zh.md](AGENTS.zh.md) 里的实现原则。

<a id="6-verify"></a>

### 6. 验证

从仓库根目录依次运行：

依次是：核对本机的锁定依赖、规范与场景的一致性检查、Rust 工作区测试加 Node 包测试。

```sh
npm run test:env
npm run check -- --defer-windows   # on a Windows host: npm run check -- --defer-posix
npm test
```

三项都必须真实退出 0。`check` 带的标志就是 [docs/testing.zh.md](docs/testing.zh.md) 规定的那个：一旦 Windows 专用场景和 POSIX 专用场景都留下了证据，任何单台主机都产生不了两边，严格检查会把每个没有明确推迟的原生缺口判为失败。非 Windows 主机上的 `--defer-windows` 和 Windows 主机上的 `--defer-posix` 把这些场景列为推迟而不是阻塞。推迟不等于通过：在报告里按“目标平台未验收”写明它们，并带上约束编号。然后确认你改动的影响区域内没有阻塞项，`map.mjs` 带同样的标志：

```sh
node .agents/skills/develop-harness/scripts/map.mjs --changed --defer-windows <every file you changed…>   # --defer-posix on a Windows host
```

输出里出现 `no blockers` 才算过。

修 bug 走同一条路：**先写复现它的场景**，再判断是规范缺口还是实现偏差。

<a id="changing-documentation"></a>

## 改文档

这个仓库的公开文档中英成对维护：`foo.md` 是英文，`foo.zh.md` 是中文，`foo.i18n.yaml` 是一致性记录。改一侧就要同步另一侧，然后重新记录：

```sh
node .agents/skills/bilingual-docs/scripts/verify-translation-pairing.mjs --write <file>
npm run check:i18n
```

规则见 [bilingual-docs](.agents/skills/bilingual-docs/SKILL.zh.md)。`semantic/` 下的规范和场景与其他文档一样配对，占了检查的大部分；问题登记、项目检查和用词表只保留中文。

<a id="command-reference"></a>

## 命令速查

| 命令 | 作用 |
|---|---|
| `npm run setup` | 安装工具和依赖 |
| `npm run doctor` | 检查本机是否就绪 |
| `npm run test:env` | 核对锁定的 Rust 依赖，以及 `npm ci` 能否在每个平台上离线规划 |
| `npm run check -- --defer-windows` | 规范与场景一致性（Windows 主机用 `--defer-posix`）；本主机跑不了的场景列为推迟，在报告里按“目标平台未验收”报告 |
| `npm test` | 完整测试：Rust 工作区，然后各 Node 包 |
| `npm run test:dev` | 开发时的定向测试入口 |
| `npm run build` | 同步契约并构建 SDK 和管理台 |
| `npm run check:i18n` | 双语文档配对检查 |
| `npm run build:native` | 为当前宿主的每个目标编引擎和设备（Linux 经 zig 锁 glibc 2.28） |
| `npm run release:platforms` | 把编好的可执行文件送过 glibc 守卫，按角色和目标各打一个 tarball |
| `npm run pack:engine` | 把已构建的引擎暂存并打成 `@anywhere-x/engine-<os>-<cpu>` |
| `npm run pack:device` | 把已构建的设备暂存并打成 `@anywhere-x/device-<os>-<cpu>` |
| `npm run publish:packages` | 把包发布到仓库；先加 `--plan` 看会改什么 |
| `node .agents/skills/develop-harness/scripts/serve.mjs` | 打开语义地图：每条约束的落实状态、所有未解决问题 |

`npm test` 会清理并重建共享的 SDK `dist`，**不要和依赖 SDK 的其他构建并行跑**。

<a id="building-the-executables"></a>

### 编可执行文件

`npm run build:native -- --out-dir <空目录>` 把 `anywhere-engine` 和 `anywhere-device` 编到 `<空目录>/<目标>/` 下，每个目标一个目录。不带 `--target` 时编当前宿主的目标：Linux 两个目标在任何宿主上都编，darwin 一对只在 macOS 上编，win32 一对只在 Windows 上编，因为 darwin 或 win32 的二进制由那个系统自己的工具链链接。必须先跑 `npm run build:admin`：引擎编入了三个未入库的 admin console 资源。

Linux 一对经 zig 0.17.1 交叉编译，**glibc 锁 2.28**，即产品安装脚本承诺的下限。入口为当前宿主下载官方 zig 包，把它的 sha256 和 `scripts/build-native.mjs` 里记录的摘要核对，通过后才解包；`PATH` 上的 zig 从不使用，`--zig` 只在你有理由指定时才用。Rust 的最终链接和 C 编译器走同一个 zig 包装器——cc crate 读 `CC_<三元组>`，rustc 读 `CARGO_TARGET_<三元组>_LINKER`，只设前者的构建会由宿主自己的链接器链接到宿主自己的 glibc，这就是 0.2.0 事故。

每个可执行文件随后经 `scripts/stage-native-artifacts.mjs` 暂存，它的 glibc 守卫（RT-11）从二进制自身读取最高的 `GLIBC_` 符号版本，拒绝需要高于 2.28 的 Linux 可执行文件，并指名文件和版本。守卫让下限成为字节本身的性质，而不是跑构建的那台机器的性质；`npm run release:platforms` 把构建产物送过守卫，按角色和目标各打一个 tarball。

`/.github/workflows/platform-packages.yml` 在每次推送到 `main` 或发布分支时、以及每个改动了文档以外内容的 pull request 时跑这套：三个构建作业（每个系统一个，各自从一个以锁文件、工具链版本和构建入口为键的 Cargo 缓存起步），然后一个 bundle 作业等三个构建全部完成，打包七个库包，经 `scripts/release-bundle.mjs` 把十九个 tarball 装配进 `release-<版本>/`——恰好十九个且同一版本，每个都从它自己的 `package.json` 读取，报告里带着对着 registry 的发布计划——再一个只在打 tag 或手动触发时跑的发布作业，再校验一次 bundle，只发布它校验过的东西。每个作业只装 admin console 自己的依赖，从不装根 workspace，所以一次构建从不需要上一个版本已在 registry 上。发布用 npm trusted publishing，不存任何凭证。`.github/workflows/publish-release.yml` 不构建，发布给定一次运行的 bundle，用于中途停止的发布；npm 上的 trusted publisher 指名一个工作流文件，所以从它发布之前要把它加在构建工作流旁边。


平台包由一个先编好的可执行文件打成，同一个可执行文件打出来的字节相同。`npm run pack:engine` 和 `npm run pack:device` 各要三个变量：`BINARY_DIR`，放着 `anywhere-engine` 或 `anywhere-device` 的目录；`TARGET`，Cargo 三元组，例如 `aarch64-apple-darwin`；`STAGING_DIR` 和 `OUT_DIR`，两个空目录。写进包里的版本号读自 Cargo 工作区，所以要装好 Rust 工具链；命令会在 `npm run doctor` 找它的同一个地方找到它。三个目录都不能经过符号链接，因为包里只能装来自这个目录的东西、别的都不行：macOS 上 `/tmp` 和 `/var` 是指向 `/private` 的链接，所以 `mktemp -d` 会被拒绝，该用主目录下的目录。

后两个目录必须是空的：

```sh
mkdir -p ~/pack/in ~/pack/stage ~/pack/out
BINARY_DIR=~/pack/in TARGET=aarch64-apple-darwin STAGING_DIR=~/pack/stage OUT_DIR=~/pack/out npm run pack:engine
```

<a id="publishing"></a>

### 发布

`npm run publish:packages -- --registry <url> <tarball>…` 先核对所有不碰仓库就能核对的事，再逐个包地发布并读回摘要。普通发布不需要脚本提供身份：trusted publishing 下身份只存在于每次 `npm publish` 内部，脚本不读也不打印它。只有当 `--replace` 将要删除一个版本时——删除是脚本自己发出的调用，不带身份——它才先问 npm 它是谁（`npm whoami`，读 npm 保存在 `NPM_CONFIG_USERCONFIG` 或默认文件里的登录），npm 答不上来就停，并在那一行打印账号名。先加 `--plan` 看它会做什么；仓库上已有同名版本且内容不同时，只有带 `--replace` 才替换——禁止覆盖的仓库需要它，公网仓库不需要。

<a id="a-few-rules-to-know"></a>

## 几条要知道的规矩

- **工作树里已有的改动不是你的。** 不要 `stash`、`reset`、`clean` 别人的工作。
- **`.harness/` 只由测试工具写。** 不要往里放任何手工文件。
- **不得用跳过测试、放宽断言或吞掉异常来让检查变绿。** 失败就查根因。
- **偶发失败也算失败。** “再跑一次过了”不等于问题解决了。
- **API Key、Token、私钥和未脱敏的业务数据不进日志、不进普通响应、不进仓库。**

完整的规则见 [AGENTS.zh.md](AGENTS.zh.md)。

<a id="glossary"></a>

## 术语表

| 术语 | 含义 |
|---|---|
| **发布分支** | `release/<版本>`：唯一被允许携带尚未上 registry 的版本的分支；它从版本提升开始，到 tag 结束 |
| **已发布状态** | 锁文件能在每个已发布平台上装出引擎的 checkout：它携带的版本在 registry 上 |
| **库包** | 产品引入的七个工作区包之一，与携带二进制的平台包相对 |
| 规范 | 引擎行为的唯一权威；每条约束带唯一编号。 |
| 约束编号 | 形如 `R-06` 的唯一标识，永不复用。 |
| 场景 | “前提、经过、应该看到”的故事，声明它证明哪些约束。 |
| 影响判断 | 弄清一次改动牵动哪些约束和未解决问题的过程。 |
| 影响区域 | 一次改动直接或间接涉及的约束、模块和场景。 |
| 阻塞项 | 影响区域内尚未满足的条件；全部清零才能合入。 |
| 语义地图 | 按语义材料、测试标记和代码路径现算出的每条约束的落实状态。 |
| 平台包 | 只装某一个操作系统和架构的那一个 Rust 可执行文件、别的什么都不装的 npm 包。 |
| glibc 下限 | 产品安装脚本承诺 Linux 宿主具有的最旧 glibc：2.28。暂存脚本拒绝需要更高版本的 Linux 可执行文件。 |
| 入口包 | 自己没有可执行文件、只指名与当前机器匹配的平台包里那个可执行文件的 npm 包。 |
