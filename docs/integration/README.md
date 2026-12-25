---
name: product-integration
description: 解释 Anywhere Harness 的设计取舍、能力边界和产品接入方式。用于回答为什么不管理产品用户、会话目录与名称、模型目录、插件或设备分配，设计多人共享与资源授权，以及使用 HTTP API 直连、集成 Java 或 Node 后端 SDK、会话观察、前端数据层、骨架、可选内嵌部署和故障恢复。
---

# Anywhere Harness 接入手册

Anywhere Harness 是代理执行引擎，负责让代理持续完成工作：调用模型、维护上下文、调度工具、协调子代理、处理审批和等待，并从已提交的状态恢复执行。产品决定谁能使用它、使用哪些资源、工作在哪里执行，以及结果交给谁。

**产品自行管理会话目录和访问关系。** 引擎保存会话的执行历史与状态，但不知道某位用户能看到哪些会话。引擎没有会话名称这一概念；需要名称时，由产品自行命名和改名。一条会话可以由多人共享；能看到会话、能发送输入、能使用某台设备是不同的授权。

## 这份交付件怎么用

本目录可单独复制给开发者或 Agent。所有说明、字段契约和示例都在目录内。执行真实请求仍需服务方交付地址和产品凭据，模型与设备由产品提供或获授权使用。

1. **新接入方**看[接入准备与独立验证](references/start-here.md)，先分清产品和引擎的职责，按场景选择能力。
2. **查某个接口**看[41 个接口索引](references/api-index.md)，按用途进入对应章节。实现某个接口时同时阅读调用条件、响应分支、权限范围和失败语义，不能只复制路径。
3. **查参数和示例**看[执行配置实用例](references/configuration-examples.md)、[直接 HTTP 调用](references/http-api.md)和[错误码](references/api-errors.md)。不使用后端 SDK 也能接入。

## 解释设计与能力边界

遇到“为什么没有这个功能”“这应该由谁管理”或共享、隔离问题，先读[设计取舍：哪些事交给产品，为什么](references/design-decisions.md)。

- 先分清提问中的对象。例如，“没有用户”指引擎不维护产品的最终用户体系；“没有模型配置”要区分产品的模型目录与引擎实际接受的执行配置。
- 解释这项决定需要哪些信息、为什么由这一方掌握、换一种分工会带来什么问题，以及接入方因此要承担的工作。用提问者的场景举例，不默认一个人、一台机器或一个聊天窗口。
- 区分明确的设计取舍、已有但入口不同的能力和当前版本尚未支持的功能。没有规范或实现依据时，不把缺少接口解释成刻意排除。

## 后端有三种接法，任选其一

| 产品后端 | 接入方式 |
|---|---|
| 任意语言，不装后端 SDK | [HTTP API 直连](references/http-api.md)：JWT、传输密钥封装、请求响应和 SSE 帧格式 |
| Java 17 及以上 | [Java SDK](references/java-sdk.md)：Maven 依赖、远程客户端、会话与事件流，不含内嵌引擎 |
| Node.js | [Node SDK](references/session-flow.md) · [TypeScript 示例](assets/backend.ts) |

三种方式共用[产品会话目录与授权规则](references/session-flow.md#产品如何管理会话目录)。后端语言不限制前端使用浏览器 SDK。

## 按任务选入口

| 任务 | 手册与示例 |
|---|---|
| 选择模型、权限、工具、技能、设备和工作空间 | [执行配置](references/request-config.md) |
| 在产品中展示对话、定制分组和折叠 | [前端集成](references/views-and-events.md) · [浏览器示例](assets/frontend.ts) |
| 约定产品 API、联调与排错 | [接口及验收清单](references/integration-checks.md) · [错误与恢复](references/errors-and-reliability.md) |
| 自行部署服务或由宿主管理引擎进程 | [部署、离线升级与启停](references/engine-forms.md) |

## 按实际形态接入

默认已有可访问的引擎服务。产品后端保管产品凭据，核对引擎身份，按操作者权限解析会话与资源。后端任务可以直接通过 SDK 提交和观察，不需要浏览器、桌面进程或本机设备。

需要界面时，客户端经产品后端访问已授权的数据。浏览器可以复用观察、数据转换和骨架，也可以自行渲染；原生客户端不需要引入依赖浏览器 DOM 的视图。需要在设备上操作文件或执行命令时，由产品提供获授权的设备。**引擎部署在哪里与工具在哪里执行是两个选择。**

## npm 安装与版本边界

以下是一组匹配的版本。在可访问公网 npm 的环境中，包作用域使用 `@anywhere-x`。凭据由用户级配置或 CI 密钥管理提供，不写入项目。

```ini
@anywhere-x:registry=https://registry.npmjs.org/
```

分别在需要该能力的应用目录安装。若无法访问镜像，可走 HTTP 直连，或向交付方获取可达的软件源。

```sh
# Node 后端；浏览器只用观察协议时也只需安装此包，导入 /browser
npm install --save-exact @anywhere-x/engine-sdk@0.6.1
# 需要统一对话条目时，在前端追加
npm install --save-exact @anywhere-x/conversation-data@0.1.1
# 需要分组、折叠或 DOM 骨架时，在前端追加
npm install --save-exact @anywhere-x/conversation-skeleton@0.1.1
# 仅自行管理本机引擎进程的宿主追加，Rust 可执行文件另备
npm install --save-exact @anywhere-x/engine-runtime@0.1.1
```

`@anywhere-x/engine-sdk/browser`、`@anywhere-x/conversation-data/observation`、`@anywhere-x/conversation-skeleton/classic` 和 `classic.css` 都是包的导出路径，不单独安装。SDK 依赖 `@anywhere-x/device-protocol@0.1.1`；仅直接导入时才把它加为直接依赖。提交应用锁文件，干净安装用 `npm ci`。排查版本差异时，以目标应用的锁定版本、服务声明的版本和随附字段契约为准。

## 术语表

| 术语 | 含义 |
|---|---|
| 产品 | 通过引擎认证、向自己的用户或业务系统提供能力的调用方 |
| 会话 / 代理 / 执行（Run） | 保存历史与执行状态的单元 / 其中的执行者 / 一次工作 |
| 观察 | 读一致的首屏，再从该位置接收变化；SSE 是持续返回事件的 HTTP 响应 |
| 数据层 / 骨架 | 把公开事实变成有序条目 / 决定条目如何组织，不替产品画业务卡片 |
