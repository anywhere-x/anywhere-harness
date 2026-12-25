---
id: mcp-anywhere-outcome
title: Anywhere MCP 单次调用声明结局
proves: [TL-10, A-08]
edge: [工具与权限：调用结果声明 `anywhere-v1` 并返回合法的 `suspended`, 工具与权限：调用结果声明未知 `anywhere-*` 版本或违反出口字段契约]
---

# Anywhere MCP 单次调用声明结局

[English](mcp-anywhere-outcome.md) | 中文

<a id="given"></a>

## 前提

产品会话已配置一个可以通过 HTTP 发现和调用的 MCP 工具。引擎和模型通过实际 HTTP 请求调用夹具。

<a id="when"></a>

## 经过

1. 工具源以标准 MCP 返回清单。一次调用在结果中声明 `anywhere-v1`，返回 `suspended` 和合法的待答复事项。
2. 引擎重启后，产品用原事项编号提交答复。
3. 调用结果声明未知的 `anywhere-*` 版本，或在 `anywhere-v1` 下返回契约不允许的字段组合。

<a id="then"></a>

## 应该看到

- 引擎向产品公开待答复事项，答复后原 Run 和原工具调用接续，工具正文为产品答复内容。
- 未知版本和非法组合均以 `mcp_invalid_result` 结束当次调用，无待答复事项。工具源清单保持可用，Run 可以继续完成。

<a id="glossary"></a>

## 术语表

- **待答复事项**：挂起时由引擎生成编号的会话事项，产品使用该编号提交答复。
