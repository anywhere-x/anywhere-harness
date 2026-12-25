---
id: stream-auth-expiry-renewal
title: Stream authentication expiry and renewal
proves: [SV-03, SK-09, DI-03, DI-04, DO-13]
edge: [服务接口：长连接产品凭据到期或授权被撤销]
---

English | [中文](stream-auth-expiry-renewal.zh.md)

## Given

The product issues a short-lived JWT for a new engine request. A conversation event connection or a process-log observation connection has already passed complete identity authentication, and the client holds a confirmed position and the currently displayed content.

## When

1. Keep the same physical connection through the original JWT's expiry point and several five-minute periods; during this there is both body and log output and idle heartbeats.
2. After a network disconnect, reconnect respectively with the old expired credential and with a valid credential newly issued by the product.
3. On an existing connection whose original credential has already expired, respectively delete or disable the product, change the authorisation version or the signing key version, and have the read just have returned the next batch of business content.
4. Make the authorisation database read fail, and separately use the expired credential to initiate an ordinary request, a device execution or a stop operation.

## Then

- The original JWT's expiry does not close the authenticated observation connection, sends no expiry-recovery instruction, adds no physical connection or periodic signing, and body, logs and heartbeats continue to be delivered on the same connection; the product shows no fault prompt and consumes no retry budget.
- A new connection still fully verifies the signature, checking the audience, validity, maximum validity and the current product authorisation; the expired old credential gets HTTP 401, and the new valid credential recovers by the confirmed position. Connection authorisation rewrites neither the original subject nor the versions.
- When the product is deleted or disabled or the original auth/key version no longer matches, the stream is closed promptly, still re-checking after reading and before sending, not leaking the next batch of business content; the conversation stream gives closed/access_revoked, the log stream gives UNAUTHORIZED; the hint does not claim an automatic reconnection is in progress.
- When the authorisation database fails, it neither continues sending nor lets through by cache; the conversation stream reports observation unavailable, and the log stream reports DEVICE_UNAVAILABLE. Ordinary device admission still rejects the expired credential, the log-observation dedicated callback enlarges no execution permission, and the device's independent credentials and path checks are unchanged.

## Glossary

- request admission: the complete check of a JWT's signature, validity and real-time authorisation when a new request is established.
- connection authorisation re-check: an admitted observation connection continuously comparing the product status and the auth/key versions at connection time, not treating JWT expiry as connection expiry.
