---
id: image-pipeline
title: 图片链路：Read 附件、投影过滤、用户图片物化
proves: [M-06, TL-13, SK-11]
edge: []
---

# 图片链路：Read 附件、投影过滤、用户图片物化

[English](image-pipeline.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。模型能力声明
（`model.input_types`）是全链路的唯一判据。

<a id="when"></a>

## 经过

1. **Read 读图片**（TL-13）：按扩展名识别（png/jpg/jpeg/webp/gif）——
   模型支持图片（input_types 命中）→ 字节落当前设备的媒体目录
   （数据根的 `media/`），结果消息带 `Attachment` 引用；不支持 →
   工具错误（“当前模型不支持查看图片”），不落盘；run 继续执行其他工具并回答。
   文本文件照旧返回正文。
2. **投影过滤**（M-06）：三个适配器（openai_chat / anthropic_messages /
   openai_responses）把 user/tool 消息的附件投成各自的内容块
   （image_url data URI / image source / input_image）；按 input_types
   过滤——不允许的**降级为提示文本**（模型可见"有此附件、为何没进来"），
   不静默丢弃；附件读取失败同样降级，不炸调用。无附件消息保持字符串形态，正文按 M-09 包裹来源边界。
3. **用户图片物化**（SK-11）：API 的 `images` 数组（media_type + base64）
   → 校验（白名单 png/jpeg/webp/gif、≤10 张、单张 ≤20MB、总量 ≤50MB、
   base64 合法）→ 物化到当前设备的媒体目录 → 消息带 `Attachment` 进
   收件箱与上下文。**base64 永不落流水**（含请求指纹）。

<a id="then"></a>

## 应该看到

- 支持图片的模型：Read 结果带附件、wire 里有 image_url 块。
- 纯文字模型：Read 明确返回工具错误，run 不被终止；用户合法上传图片照常接收与留存，wire 里不支持的附件降级为提示文本。
- 用户图片端到端：流水与指纹搜不到 base64；附件是设备路径引用；
  文件真的落盘；重建上下文附件还在。

<a id="glossary"></a>

## 术语表

- **Attachment**：设备文件引用（device_id/path/mime_type/filename/size），
  消息里媒体数据的唯一形态。
- **媒体目录**：数据根的 `media/`（会话工作区之外，DV-20）。
- **降级文本**：不允许或读不到的媒体的提示块（不静默丢弃）。
