# 项目扩展检查

`develop-harness` 的通用检查之外，本项目专属的一致性检查。每个模块在 `semantic/config.json` 的
`extensions` 里登记，由 `check.mjs` 调用；`options` 里的路径相对 `semantic/`。

## `journal-types.mjs`

流水类型注册表 ↔ 地基规范。新增或改动流水类型时，同时改：

- 注册表 `semantic/specs/01-foundation/contracts/journal-types.json` 里的类型项（组、层级、提交时机、写权、
  成对关系、内容字段、相关约束）；
- 地基规范 J-06 写的类型总数（`journal.md`）、类型目录表（`journal-types.md`）、C-03 的提交点种数、
  C-09 的租约类型列表（`journal.md`）。

## `coverage.mjs`

覆盖率：标 `test` 的约束必须真的有证据。证据 = 某个测试文件的 `@proves` 或某个**绑定指纹仍然吻合**
的场景的 `proves:`；只写在故事里、或绑定已失效的 proves 不算，因为没有人按当前故事跑过它。

它检查以下追踪关系：

- 标 `test` 却没有证据 → 假覆盖，按模块列出编号（有测试就补 `@proves`，没测试就把 `checks` 改成 `review`）；
- 只标 `review` 却已经有测试证据 → 进度被低估，`checks` 应补上 `test`（`review` 可以留着）；
- 已废除的约束标着 `test` → 没有测试能证明一条已经不存在的约束。
- 有效约束的归属必须在 `config.json` 声明非空路径；尚无文件的模块仍可显示“未开工”，不能把未声明归属当成未开工。
- `sources` 声明的每个源码或机器契约文件必须关联到承担有效约束的模块，不能只匹配零约束的模块名；验证指纹独立包含完整 `sources` 和规范完整正文（含续行）。
- 每行异常场景必须有场景故事指向，并有绑定指纹仍然吻合的测试；约束级单元测试不能替代这条链。

改约束的检查方式时（`checks`），同时想清楚：这条约束由哪种手段守护，以及那种手段真的存在。

## `docs-schemas.mjs`

接入手册里的 Schema 副本必须等于规范机器契约。`docs/integration/references/schemas/` 是规范契约面向接入方的发布副本（拍平到一个目录，所以 `$ref` 只差相对路径前缀），没有任何脚本同步它，所以这里把"副本 = 规范"钉成门禁。

- 目录里每个文件要么在 `PAIRS` 里有规范来源，要么登记在 `DOCS_ONLY`（手册独有的契约）；两者都不是 → 未登记来源的副本，阻塞；
- 有规范来源的副本，规范化 `$ref` 后必须与规范来源深度相等，且除 `$ref` 前缀外文本逐字相同——结构相等会放过多出的逗号、调换的键序和重新排版；规范改了副本没跟上（或反过来）→ 阻塞；
- `DOCS_ONLY` 里的文件若规范侧出现了同名契约，登记必须改成 `PAIRS`，否则它一直逃过比对；
- `PAIRS` / `DOCS_ONLY` 指向的文件必须存在；
- 规范 `05-sdk/contracts/` 顶层的每份 `*.schema.json` 要么有手册副本（在 `PAIRS` 里），要么登记在 `SPEC_ONLY`（有意不发布副本的契约，登记时写明理由）；两者都不是 → 阻塞。`SPEC_ONLY` 登记的契约在规范侧消失、或同一份既在 `PAIRS` 又在 `SPEC_ONLY` → 阻塞。只查这一层目录：`next-design-schemas/` 下的各份已按目录逐一登记在 `PAIRS`，由副本那一侧带进来。

两个方向都有人管：手册目录里多出一份副本而没有规范来源，报的是"未登记来源"；规范顶层多出一份契约而没有副本，报的是"既没有手册副本也不在 SPEC_ONLY"。后者不要求一定发布副本——`admin`、`request-config`、`device-endpoints`、`result-certainty` 四份经各自的包（`engine-sdk`、`device-protocol`）发布或被 `openapi.json` 引用，接入手册不另发副本——但这个决定要写进 `SPEC_ONLY`，不能靠没人注意。

## `scenario-evidence.mjs`

绑定了测试的场景必须真的有证据。`npm test` 报 `outcome: pass` 只说明"跑过的都过了"：场景绑定的测试若没有任何 lane 执行，它就没有任何结论，而套件的那行绿看不出来。集群夹具没启动、门控用例没有标准 lane 编译，在绿线上长得一模一样。

- 场景绑定的每个测试文件都有新鲜的 pass 记录才算有结论；记录缺失、过期或失败都是缺口，缺口不会被读成通过；
- 缺口阻塞，并在信息里点名证据该从哪条 lane 来：声明为 PostgreSQL / MySQL 的文件 → 对应的 `npm test -- --with-cluster=pg|mysql`；`shared` 文件 → 完整集群档；其余 → 标准档。没有手工名单，`config.json` 里把文件放进 `cluster_files` 就决定了它；
- Windows 原生文件的证据只能在 Windows 测试主机上形成；在别的系统上它和其他缺口一样阻塞，除非调用方传 `--defer-windows`——推迟会被列出来，不会被藏起来；
- 镜像的一条：POSIX 原生文件（bash、sandbox-exec、macOS 的测试，以及完整集群档）的证据只能在非 Windows 测试主机上形成；在 Windows 上它和其他缺口一样阻塞，除非调用方传 `--defer-posix`——同样列出来，不藏起来。两份声明（`windows_native_evidence` / `posix_native_evidence`）里的文件都必须被同一声明里的场景绑定才算数，一个文件不能两边都声明；
- 推迟只覆盖本主机写不出的记录。本主机上跑过且失败的记录不算：缺口里有 `fail` 记录时，两份声明都不把它推迟，照样阻塞；此时另报一行 `N scenario(s) bound to tests have a failing record; run \`<lane>\`: <scenario> (<file>)`，点名场景、失败的文件和它的 lane——再跑这条 lane 看到的是失败本身，不是补一条记录；
- 证据库还不存在（新 clone 没跑过 `npm test`）→ 只打印"先跑 `npm test`"，不阻塞。

## 术语表

- **Schema 副本**：接入手册里规范机器契约面向接入方的发布副本，结构必须与规范侧逐字相同，只差 `$ref` 的相对路径前缀。
- **场景证据**：场景绑定的测试在某个 lane 里留下的新鲜 pass 记录；没有记录就是没有结论，不能被读成通过。
- **扩展检查**：项目自己的一致性检查模块，默认导出 `(ctx) => 摘要字符串`，发现问题时调用 `ctx.fail`。
- **流水类型注册表**：定义每种流水行的组、层级、提交时机、写权和内容字段的机器契约。
