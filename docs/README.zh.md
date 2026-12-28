# Anywhere Harness 文档

[English](README.md) | 中文

这里是 Anywhere Harness 的公开安装、部署和接入文档入口。

<a id="start-here"></a>

## 从这里开始

- [什么属于引擎？](engine-design.zh.md) 解释引擎、产品插件与 Device 的分工。
- [仓库准备](../CONTRIBUTING.zh.md#setting-up) 说明本机工具链和验证命令。
- [部署说明](../deploy/README.zh.md) 介绍单节点和集群部署形态。
- [贡献指南](../CONTRIBUTING.zh.md) 说明规范、场景和测试流程。
- [语义规范](../semantic/specs/README.md) 定义引擎的当前行为和约束。
- [接入手册](integration/README.md) 介绍 HTTP、Node、Java 和设备接入。
- [双语文档规则](../.agents/skills/bilingual-docs/SKILL.zh.md) 说明如何保持中英文文档配对。

规范、契约和场景是实现的权威来源。手册解释这些契约的使用方式，涉及规范行为时应链接回对应规范。

<a id="glossary"></a>

## 术语表

| 术语 | 含义 |
|---|---|
| 规范 | 约束的原文；每条约束带唯一编号。规范、契约和场景是实现的权威来源。 |
| 约束编号 | 形如 `L-09` 的唯一标识，永不复用；废除时保留编号并标"已废除"。 |
| 机器契约 | 规范旁的机器可读 JSON，定义接口字段与不变量，由代码直接读取。 |
| 场景 | 一段"前提、经过、应该看到"的故事，声明它证明哪些约束。 |
| 接入手册 | `integration/` 下介绍 HTTP、Node、Java 和设备接入的文档。手册解释这些契约的使用方式，涉及规范行为时链接回对应规范。 |
| 说明文档 | 解释某个东西怎么用的文档，不是行为的权威来源。 |
