---
id: context-media-projection
title: The context debug view omits image data without misreporting a read failure
proves: [SV-01, M-06]
edge: [服务接口：图片不存在或设备不可达]
---

English | [中文](context-media-projection.zh.md)

## Given

A user message or tool result carries image attachments. The model declares image support, and the product views the model context.

## When

1. View the user message and tool result carrying images under each of the three model protocols.
2. View the image references through the authorised context interface. Select model configurations that support and that do not support their media type.
3. When actually calling the model, make the attachment read succeed and fail respectively; make the text and image of one tool result be split by the protocol into two messages.
4. Compare images of different sizes, images of the same size but different file sizes, and several images from the same source; make the request configuration override the native input field where the image sits.

## Then

- The authorised detail marks a supported image as `omitted`, stating that this read the reference and read no data from the Device. The byte count is empty, and the estimated distribution is incomplete. An attachment the model does not support is marked `unsupported`.
- Images in an actual call are sent in each protocol's native shape. The text message and the image message of the same tool result belong to the same source even when their roles differ.
- When the actual call reads successfully it carries the image data; when the actual read fails, the read failure is reported explicitly.
- The image estimate is counted into the model entry and card it belongs to, at about 1 token per 32×32-pixel block of the actual size; a compressed file of the same size does not change the reading, and several images are computed separately; the interface shows only the approximate result, not the calculation method. An unknown size is explicitly marked as not counted; images that failed to read, are unsupported or are overridden by configuration do not pass themselves off as counted.

## Glossary

- **Debug view**: the view for the product to inspect the next model input; not a capture of a past request.
- **Attachment**: a device file reference carried by a message, containing the device id, path, media type and so on.
