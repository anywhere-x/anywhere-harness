---
id: rewind-completion-receipt
title: A disconnect after the rewind commit, and an exact retry restored to the editing stage with the original completion receipt
proves: [RW-05, RW-09, SK-09]
edge: [地基：回退已提交但首次响应丢失]
---


# A disconnect after the rewind commit, and an exact retry restored to the editing stage with the original completion receipt

English | [中文](rewind-completion-receipt.zh.md)

## Given

The product edits the main agent's conversation with an authenticated identity; the rewind and the ordinary send each have a stable, mutually different request id.

## When

1. The engine completes the rewind, but the product does not receive the first response; the product retries as-is.
2. Another path goes on producing history after the original rewind and rewinds again, putting the original rewind row into the dead zone, then retries the original request.
3. Change the original request's target, switch the authenticated caller or drop authentication, then request the original rewind identity again; also test a new request meeting a busy agent.

## Then

- The first commit and a retry under the same number and the same checkpoint both return `{session_id, request_id, status:"rewound"}`, and the original request writes only one rewind journal row (RW-05, RW-09).
- When the original rewind has entered the dead zone or the session is active again, the exact retry still returns the same receipt and the later history is kept. After checking the receipt, the product enters the sending stage with an independent request id (RW-05, RW-09).
- The same number with a different target returns `REQUEST_CONFLICT`, and a new rewind of a busy session returns `AGENT_BUSY`. Another product's request or an unauthenticated request cannot obtain the original receipt (RW-09, SK-09).
- The SDK checks the receipt's session, original request id, success status and field shape (RW-09).

## Glossary

- **Rewind completion receipt**: the producer's explicit proof of a committed rewind; it describes past facts only and does not mean the rewind is executed again.
