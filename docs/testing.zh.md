---
title: 测试规范
artifact: design
carrier: markdown
---

# 测试规范

[English](testing.md) | 中文

本文档是两个仓库共同遵守的测试标准。每个仓库各带一份完整拷贝；这里没有任何内容链接到另一个仓库，任何一个仓库都能独立开发和测试。仓库专属的部分是文末的附录；附录之前的全部内容对两个仓库都适用。

附录之前的内容在两个仓库里逐字节相同。改公共部分时，同一次改动要落在两个仓库里；配对检查把每份拷贝和它的译文对照，一致性检查比对两份公共部分。附录可以不同。

<a id="why-this-exists"></a>

## 为什么要有这份规范

没有它，同样的错误会反复出现：一个跑了零个用例的测试被报告成通过；文档里写的命令照着敲却跑不起来；一次测试运行的草稿文件进了提交；有人"顺手清理"了同事没提交的工作；输入已经变了，却拿着旧的通过结果来报告。下面每一条都来自其中一种。

<a id="1-use-the-existing-entries"></a>

## 一、使用现成入口

1. 运行仓库准备好的命令。不要重新探索测试框架、不要临时拼环境、不要为了让测试适配本机路径去改测试。
2. 测试失败时，先判断原因在环境、夹具还是产品。修根因；不得靠 skip、吞异常、删除仍然有效的断言或加大超时来让测试通过。
3. 文档里写的命令，必须能在文档指明的目录里照原样运行。做不到就是文档缺陷，要修文档，不要绕过去：下一个人还会踩到。
4. 在归咎于代码之前，先用仓库自己的诊断命令查环境（见附录）。服务缺失通常表现为零个用例，而不是报错。

<a id="2-zero-cases-is-not-a-pass"></a>

## 二、零个用例不是通过

1. 某个测试二进制 `running 0 tests`，意味着什么都没验证。先查清原因再报告。
2. 只为另一个平台构建的二进制在本机会报零个用例。这是"本机未验证"，从来不是"通过"；报告里写明平台。
3. 用例数从测试驱动写出的证据文件里读，不要从日志里刮。刮日志会把错误的小节标题和错误的汇总配成一对，既会报出假的通过，也会报出假的零。

<a id="3-read-the-evidence-file-correctly"></a>

## 三、正确读证据文件

1. 整轮结果只有一个 `outcome`。只有每条 lane 都跑了、且每一个都在当前输入上通过，它才是 `pass`。
2. 部分档（单个数据库、单个平台）为它跑过的范围写 `scope_outcome`，同时也写一个整体的 `outcome`。只要同一次调用里套件的其余部分没有跑，这个整体值就是 `fail`。报告部分档时用它的 `scope_outcome`、`exit_code` 和逐文件结果，并说明它是部分档。
3. 结果带着它输入的指纹。指纹与当前输入不一致的结果按"没跑过"处理。源码、测试或规范正文有任何改动，都需要重新跑一轮。
4. 人工核对签名不属于这份输入。给一条已核对的约束签名，不会让通过的整轮失效，也不需要重跑。

<a id="4-one-input-during-a-run"></a>

## 四、运行期间输入不变

1. 整轮运行期间不得改源码、测试、规范正文或构建输入。输入变了的运行是无效的。
2. 两次会重建共享产物的运行不得重叠。先把一个仓库的最终验证跑完，再开始另一个的。
3. 同一工作树里有不止一个人或智能体在干活时，等工作树静止了再跑整轮：运行中途另一个写入者的改动会让它作废。

<a id="5-other-peoples-changes"></a>

## 五、别人的改动

1. 工作树里已有的改动属于做它的人。绝不 `stash`、`restore`、`reset`、`clean` 或覆盖。一分钟后就 pop 回来的 stash，同样改变了另一个正在运行的构建当时看到的东西。
2. 要看已提交的状态，用 `git show` 或 `git archive` 读到工作树之外的目录里。不要把它检出覆盖到工作树上。

<a id="6-what-may-be-committed"></a>

## 六、什么可以提交

1. 按文件名暂存，或按你改过的路径暂存。在跑过测试的工作树里不要用 `git add -A` / `git add .`。
2. 提交前列出暂存的文件，逐个确认它属于这次改动。测试输出、错误上下文、截图、日志、数据库和本机安装的工具，永远不是改动的一部分。
3. 工具把输出写到了它的忽略目录之外，就删掉那份输出，并记下产生它的调用方式。配置里的输出目录是相对配置文件解析的；没加载到配置的命令会写到当前目录。
4. 推送前对暂存的改动跑 `git diff --check`，并去掉像密钥的行。推送不可撤回。

<a id="7-what-a-report-must-say"></a>

## 七、报告必须写什么

1. 先说结果：跑了哪些命令、真实退出码、收集了多少用例、`outcome` 是不是 `pass`。
2. 写清每一条验证边界：没跑的档、没法执行的平台、拿不到的数据库。"本机未验证"是一个合格的结果；把它漏掉不是。
3. 区分这次改动造成的失败和基础提交上本来就有的失败。用证据区分，不要用解释。
4. 墙钟时间从运行外部测量，并说明是热缓存还是冷缓存。改了底层 crate 之后的第一轮冷运行包含重编译，不能和热运行相比。

<a id="8-fixing-a-bug"></a>

## 八、修一个缺陷

1. 先写复现该行为的场景，再写绑定它的测试，确认测试会失败，然后才写实现。
2. 判断缺陷在实现还是在规范。规范没说到的，先修规范；实现跟着规范走。
3. 一件事是什么，由生产方写成明确的字段。消费方读这个字段，不从名称、正文、消息、时机或字段的缺失去推断同一个事实。当一条规则只对某一个情形作为例外写出来时，问一问它是否应该就是通则。

<a id="appendix-a--engine-repository-anywhere-harness"></a>

## 附录 A —— 引擎仓库（anywhere-harness）

<a id="entries"></a>

### 入口

| 用途 | 命令（在仓库根目录） |
|---|---|
| 环境检查 | `npm run doctor` |
| 标准整轮 | `npm run test:env`、`npm run check -- --defer-windows`（Windows 主机用 `--defer-posix`）、`npm test`。`check` 必须带这个标志，因为任何单台主机都产生不了 Windows 专用和 POSIX 专有的两边证据：不带时严格检查会把每个没有明确推迟的原生缺口判为失败，带上后这些场景列为推迟而不是阻塞。推迟不等于通过：在报告里按“目标平台未验收”写明它们，并带上约束编号（见说明）。`npm run check` 自己就会跑双语配对门禁（`translation-pairing` 扩展），所以 `npm run check:i18n`——附录 B 的“文档配对”入口——不属于标准整轮。 |
| 单库档 | `npm test -- --with-cluster=pg` / `--with-cluster=mysql` |
| 完整集群档 | `npm test -- --with-cluster` |
| 定向 Rust 测试 | `npm run cargo -- test -p <crate> --test <target> <name>` |
| 一致性与影响区域 | `node .agents/skills/develop-harness/scripts/check.mjs --defer-windows`（Windows 主机用 `--defer-posix`）、`…/map.mjs --changed --defer-windows <paths>`（同样可换 `--defer-posix`） |
| 记录一次核对 | `…/map.mjs --review <ID> --by <name>` |

<a id="where-things-live"></a>

### 文件在哪

| 路径 | 是什么 | 是否提交 |
|---|---|---|
| `semantic/specs/`、`semantic/scenarios/` | 约束，以及证明约束的场景 | 是 |
| `packages/engine/crates/*/tests/`、`src/**/tests.rs` | Rust 测试 | 是 |
| `.harness/results*.json` | 测试驱动写出的证据 | 否 |
| `.harness/rust-target-timings.json` | 每个测试目标的耗时 | 否 |
| `~/.config/anywhere-harness/machine.json` | 本机数据库工具的位置 | 否（在仓库之外） |
| `~/tools/pg`、`~/tools/mysql`、`~/tools/redis` | PostgreSQL、MySQL、Redis 的二进制与数据 | 否（在仓库之外） |

<a id="notes"></a>

### 说明

- 数据库工具就位后 `doctor` 就会全绿；它不需要服务在运行。集群档自己启动隔离实例。不要为它们手动起数据库，也不要去找 `*_URL` 来设。
- 集群档要几分钟。完整 `--with-cluster` 一轮约 10 分钟（最近一次实测 10m18s），每次交接都写明它自己的墙钟时间；以那个数为准，不以这里为准。
- Windows 专属场景无法在别的主机上运行。按"目标平台未验收"报告，并带上约束编号。
- 镜像的一条在 Windows 主机上成立：`semantic/config.json` 里 `posix_native_evidence` 下声明的 POSIX 专属场景（bash、sandbox-exec、macOS 的测试以及完整集群档）在 Windows 上无法运行。`--defer-posix` 把它们列为推迟而不是阻塞，且只在 Windows 上有效；按同样的方式报告。
- 推迟只覆盖在本主机上没有留下记录的测试。声明的原生测试若在本主机上跑过且失败了，它就是一次普通的失败：不会被推迟，一致性检查会点名场景和文件，并带上它的 lane。

<a id="appendix-b--product-repository-anywhere-code"></a>

## 附录 B —— 产品仓库（anywhere-code）

<a id="entries-1"></a>

### 入口

| 用途 | 命令（在仓库根目录） |
|---|---|
| 前端单元测试，全部 | `npm --prefix frontend test` |
| 前端单元测试，子集 | `node frontend/tests/run.mjs <name.test.ts>`（按名称匹配一个文件） |
| 浏览器测试，全部 | `npm --prefix frontend run test:browser` |
| 浏览器测试，单个 | `npm --prefix frontend run test:browser -- tests/<name>.spec.mjs` |
| 后端测试 | `npm --prefix backend test -- <files>` |
| 前端 lint | `npm --prefix frontend run lint` |
| 前端类型 | `cd frontend && npx vue-tsc --noEmit`（在仓库根目录执行） |
| 文档配对 | `npm run check:i18n` |

<a id="where-things-live-1"></a>

### 文件在哪

| 路径 | 是什么 | 是否提交 |
|---|---|---|
| `backend/src/**/*.test.ts` | 后端测试 | 是 |
| `frontend/tests/*.test.ts` | 前端单元测试（由 `tests/run.mjs` 运行） | 是 |
| `frontend/tests/*.spec.mjs` | 浏览器测试（每个文件一个 Playwright 测试） | 是 |
| `frontend/playwright.config.ts` | 浏览器测试配置：源码服务器、端口、`baseURL` | 是 |
| `docs/reference/verification.md` | 验证入口说明 | 是 |
| `frontend/test-results/` | 浏览器测试输出 | 否 |

<a id="notes-1"></a>

### 说明

- 浏览器测试走 `npm --prefix frontend run test:browser`。`npx --prefix frontend playwright test …` 找得到包，但当前目录不变，于是永远加载不到 `frontend/playwright.config.ts`：没有 `baseURL`、没有源码服务器、每个测试都因 URL 无效而失败，输出落在仓库根目录的 `./test-results/`，而那里没有被忽略。
- Prettier 在这个仓库里不是门禁。不要重排不属于本次改动的文件。
- 一条命令把输出写到了 `frontend/` 之外一个未跟踪的目录，就是配置没被加载的证据。
- `vue-tsc` 要在 `frontend/` 里跑，它的 `tsconfig.json` 在那里。不要写成 `npm --prefix frontend exec -- vue-tsc --noEmit`：`npm exec` 不会把参数传下去，`vue-tsc` 打印帮助后退出 0，一个类型都没检查。
