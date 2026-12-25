---
id: read-paging-and-images
title: Read pages back over text by bytes, and ignores the range argument for images, reading the whole image
proves: [TL-19, TL-13]
edge: [工具与权限：模型分段回查全文或试图分段读图, 工具与权限：纯文字模型调用 Read 读取图片]
---

English | [中文](read-paging-and-images.zh.md)

## Given

The device of the current space has a data root. On the device there is a retained full text containing Chinese characters and emoji, and a PNG image. The model's capability is decided by this configuration.

## When

1. The model uses Read to read back the retained full text: first 40 bytes, then 8 bytes from the byte position declared as 1, then 3 bytes from byte 2, and finally the next page from the continuation position declared by the first page.
2. A model that supports images calls Read for this image twice in one round of answers: once without the range argument, and once with a non-zero byte position and length.
3. A model that supports text only makes the same two calls.

## Then

- The first text page is exactly 40 bytes (five complete `a字🙂`), `file_read_range` declares `offset=0, next_offset=40, eof=false`, and the result declares `source_bounded`. Byte 1 is the start of `字`, and reading 8 bytes from there yields `字🙂a`. Reading 3 bytes from byte 2, the two ends fall in the middle of `字` and of `🙂` respectively, and `字🙂` is returned. The range reminder says the start was adjusted from 2 to 1 and the end from 5 to 8, and reading continues from 8. The next page starts from the 40 declared by the first page, and the two pages joined in order form the beginning of the original text, leaving the file content unchanged.
- The model that supports images gets the same complete image both times: the result carries one `Attachment`, the device is the current device, the media type is `image/png`, the byte count equals the whole image, and the file name is the original file name; the image is saved under the device data root's `media/`, and its content equals the original image byte for byte; the two calls share the same file, producing no copy. The byte position and length have no effect on the image, the result carries no text range reminder and no source-bounded declaration, and no `tool-results/` file is generated. The model request receives the image itself.
- The model that supports text only gets an explicit insufficient-capacity error both times (`model_not_multimodal`), and the body says the current model does not support viewing images; no attachment is carried, and no file is written under `media/`. The failed call does not end the run, and the run continues to the next round of answers.

## Glossary

- **Full-text reference** means the device file location the producer declares, used for reading the complete result on demand.
- **Source-bounded declaration** means a tool uses `text_result_policy="source_bounded"` to state explicitly that the body is already bound by this allocated quota, and consumers skip the generic trimming and offloading accordingly.
- **Effective configuration** means the product configuration this run actually adopts.
