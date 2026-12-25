---
id: mcp-image-attachments
title: MCP images land as device files and enter the model context as attachments
proves: [TL-27, M-06, DV-20, EX-07]
edge: [工具与权限：MCP 完成结果包含标准图片块, 工具与权限：MCP 图片非法、超限或没有可用媒体设备, 工具与权限：MCP 返回失败、挂起或媒体写入前失去执行权]
---

# MCP images land as device files and enter the model context as attachments

English | [中文](mcp-image-attachments.zh.md)

## Given

The agent calls MCP tools over HTTP or STDIO, and the server can return standard text blocks and image blocks.
The agent's current workspace references a device with a declared data root, and the device can be a local device
or a remote one. The current model may support images or text only.

## When

1. An MCP tool completes, returning text with a JPEG image, an image only, or several images; after the engine
   verifies all images, it writes the images to the current device's media directory and hands the tool result
   back as attachment references.
2. After the tool result is saved, restore the model context; the Provider reads the attachments and builds the
   vendor's native image input; when switched to a text-only model, the Provider gives an insufficient-capability
   notice.
3. Return the same image repeatedly, or return different images for the same call; observe where the files land,
   the original file content and the device request identity. When a single device read returns only part of an
   image, keep reading the remaining bytes.
4. Return an invalid MIME, missing or damaged base64, or images exceeding the count or byte limit respectively;
   receive images when there is no current workspace, no device, no data root, and when the device write fails.
5. MCP returns failure, suspended or an invalid outcome; also withdraw the execution right before the image
   write, before the second image is written or before a conflicting file is read, or cancel a write in progress.

## Then

- Both ordinary MCP and MCP declaring the extension protocol keep the text and all images in the completed
  result; an image-only result still has attachments. The text is in the tool body, the image order is kept in
  the attachment list, and the tool status declaration keeps its original value.
- Image bytes are written to the media directory of its data root only through the selected device's file
  interface; the restored attachments keep the real device, path, MIME, size and image token estimate, and the
  journal and the body do not copy the image blocks' base64.
- An image-capable Provider's request contains the native image input; for OpenAI Responses the tool body and the
  image form the tool output and the image input immediately following it. A text-only model receives an explicit
  notice, and attachments are not silently dropped.
- The same image reuses the same file; a repeated write to disk first writes in create-only mode and checks the
  complete existing content on conflict; a different image does not overwrite the original file, and the request
  identity is stable and distinguishes call from content. The device's single-read limit does not truncate the
  verification or the image the model receives.
- Images land through the device interface provided by the currently effective configuration, the attachment
  records the device id and absolute path, and the mapping from device id to the actual device is guaranteed by
  the caller. A plain-text HTTP MCP does not gain a new failure because the media device does not exist.
- An invalid image fails explicitly before any media write, and the error contains no image data. An unavailable
  device or a failed write fails explicitly, fakes no attachment and does not write to the engine host instead.
- Failure, suspended and invalid outcomes write no media file; stop, cancellation and execution-right
  invalidation propagate as is, after which no more media is written or read, and no successful tool result is
  formed.

## Glossary

- **Standard image block**: MCP's `{type:"image", data:"<base64>", mimeType:"image/jpeg"}` content block.
- **Attachment reference**: the `Attachment` in a message, pointing at a device file and containing no raw image
  bytes.
- **Media directory**: `media/` under the device data root, not taking the engine host or the workspace directory
  as a substitute.
