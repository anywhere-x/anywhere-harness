---
id: context-request-meter
title: 首轮与压缩后的圆环和详情共用当前请求估算
proves: [SV-09, CP-02, V-19]
edge: []
---

[English](context-request-meter.md) | 中文

<a id="given"></a>

## 前提

代理已生效模型配置，当前请求含系统提示词、工具定义和对话；供应商可能只报告部分 usage。

<a id="when"></a>

## 经过

1. 首轮尚无 usage 时读取代理文档和 context 详情；完成压缩后再次读取。
2. 分别按 Chat、Responses、Anthropic 协议提供只有输入、只有输出以及明确为零的 usage。
3. 在无基线时执行自动压缩预判，加入已知尺寸和未知尺寸的图片。
4. 保留含大段 Responses 加密推理续接的历史，完整 usage 后接未知足迹用户图再接下一条消息；经真实 Runtime、StepModelPort、ProviderModelPort 执行预判，再提供达到阈值的完整 usage。

<a id="then"></a>

## 应该看到

- 首轮和成功压缩后的文档立即有请求估算，basis 为 estimate；详情总量、分项合计与文档一致。
- 缺失 usage 侧保留未知，不能校准旧基线；明确的输入零和输出零可以校准为零。
- 生产自动压缩使用相同请求投影，计入系统提示词与工具定义；usage 基线仍优先。
- 计量不读取附件设备；未知图片或加密推理只计已知部分，complete 为 false。
- 图片后下一条消息使旧 usage 基线不可用时，加密续接密文不作为文本把估算推过阈值，不误触发预判压缩；新的真实 usage 达到阈值仍触发压缩。

<a id="glossary"></a>

## 术语表

- **请求估算**：Provider 按实际协议生成的当前输入的估算占用。
