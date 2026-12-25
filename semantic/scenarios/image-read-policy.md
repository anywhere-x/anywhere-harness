---
id: image-read-policy
title: Insufficient image-reading capability is fed back to the tool only, and user images are still accepted
proves: [TL-13, SK-11, M-06, K-10, M-03]
edge: [工具与权限：纯文字模型调用 Read 读取图片, 服务接口：纯文字模型接收合法用户图片]
---

English | [中文](image-read-policy.zh.md)

## Given

The model supports text only; there are images on the device, and the user may also actively upload a legitimate image.

## When

1. In one answer the model calls Read to read an image and calls another tool, then goes on answering.
2. The user sends a message with a legitimate image to the same text model, then reads the current model input.

## Then

- Read explicitly returns the tool error "the current model does not support viewing images", does not claim to have read the image, and returns no image attachment.
- The other tool completes and the run continues to the next answer; calls and results are paired completely.
- The user image is accepted and saved normally, and the message keeps the attachment reference; when projected to the text model it becomes an insufficient-capability notice, and the user message is not rejected because of the model's capability.

## Glossary

- **Effective configuration**: the product configuration this run actually adopts.
