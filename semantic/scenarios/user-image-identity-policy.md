---
id: user-image-identity-policy
title: User-image retries keep a stable reference and follow the deployment's device policy
proves: [CF-13, DV-01, IB-03, SK-11, M-06]
---

English | [中文](user-image-identity-policy.zh.md)

## Given

The product sends a message with an image to a newly created session; the request explicitly declares the local device, the data root and the active workspace. The image uses test bytes and a temporary directory only, and no model is started.

## When

1. Through the ordinary engine assembly and message entry, send the image in a deployment that forbids the local device.
2. Switch to a deployment that allows the local device, send the image and retry with the same request id, body, configuration and image.
3. At the same moment send a different image from a different request, then retry another image under the original request id.
4. Intake the first image into the journal, then retry the original request.

## Then

- When the local device is forbidden, it is explicitly rejected by the device factory's existing policy, the media directory produces no file, and the inbox and journal produce no message.
- A retry with the same content uses the same attachment reference; whether the original message is still in the inbox or has been intaken, it returns already delivered and produces no duplicate message.
- Different images have different media paths; a retry with different content is rejected as a request conflict, and the already-accepted historical attachment bytes stay unchanged.
- Synchronous and asynchronous materialisation follow the same image identity; the journal and the message body save only the attachment reference, no base64.

## Glossary

- Image identity: the identity determined by the image content, used to generate the stable media path.
- Materialisation: writing the image bytes of the request to the device media directory and generating the attachment reference.
