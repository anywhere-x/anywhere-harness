---
id: context-detail-matches-request
title: The context detail carries the complete text of every card and entry
proves: [SV-01]
---

English | [中文](context-detail-matches-request.zh.md)

## Given

The active model context holds a 50 KB user message, and a tool call whose arguments are an object with 200 keys. One user message carries an image attachment the model supports. The product opens the context detail.

## When

1. The product reads the context detail and opens the 50 KB message's popup and its protocol body.
2. The product opens the tool call's popup and expands its arguments.
3. The product previews the image attachment.
4. The model is called for real with the same context, and the request of that call is compared with the detail's request preview.

## Then

- The popup text and the protocol body both carry the complete 50 KB; the tool call lists all 200 argument keys; nothing ends in an engine-added ellipsis (SV-01).
- The list row's `preview` is the complete body of the message; that the row shows one line and clips by width is the product's display decision, not a shortening by the engine (SV-01).
- The image attachment is declared `omitted` with its device file reference, and the product previews it by that reference; the detail itself read no bytes from the device (SV-01, M-06).
- The detail's request preview equals the request of the real call except for the omitted image data and the withheld credentials (SV-01).

## Glossary

- **context detail**: the developer read surface showing the input the model will receive, one card per logical source.
- **protocol body**: the native request entry a Provider generated for a model entry, shown as JSON.
