---
id: image-pipeline
title: The image path: Read attachments, projection filtering, materialising user images
proves: [M-06, TL-13, SK-11]
edge: []
---

# The image path: Read attachments, projection filtering, materialising user images

English | [中文](image-pipeline.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The model capability declaration
(`model.input_types`) is the sole criterion along the whole path.

## When

1. **Read reads an image** (TL-13): recognised by extension (png/jpg/jpeg/webp/gif) — the model
   supports images (input_types matches) → the bytes land in the current device's media directory
   (`media/` under the data root), and the result message carries an `Attachment` reference; not
   supported → a tool error ("the current model does not support viewing images"), nothing written to
   disk; the run goes on executing other tools and answering. Text files return the body as before.
2. **Projection filtering** (M-06): three adapters (openai_chat / anthropic_messages /
   openai_responses) project the attachments of user/tool messages into each one's own content
   blocks (image_url data URI / image source / input_image); filtered by input_types — what is not
   allowed **degrades to a notice text** (the model can see "this attachment exists, and why it did
   not come in"), not silently dropped; a failed attachment read degrades the same way and does not
   blow up the call. Messages without attachments keep the string form, and the body is wrapped
   with source boundaries per M-09.
3. **Materialising user images** (SK-11): the API's `images` array (media_type + base64)
   → validation (allowlist png/jpeg/webp/gif, ≤10 images, each ≤20MB, total ≤50MB, valid
   base64) → materialised into the current device's media directory → the message carries an
   `Attachment` into the inbox and context. **base64 never lands in the journal** (the request
   fingerprint included).

## Then

- A model that supports images: the Read result carries attachments, and there are image_url blocks on the wire.
- A text-only model: Read explicitly returns a tool error, and the run is not terminated; a legal image uploaded by the user is received and kept as usual, and an unsupported attachment degrades to a notice text on the wire.
- User images end to end: base64 is found nowhere in the journal or the fingerprint; the attachment is a device path reference; the file really is written to disk; after rebuilding the context the attachment is still there.

## Glossary

- **Attachment**: a device file reference (device_id/path/mime_type/filename/size), the only form of
  media data in a message.
- **Media directory**: `media/` under the data root (outside the session workspace, DV-20).
- **Degraded text**: the notice block for media that is not allowed or cannot be read (not silently dropped).
