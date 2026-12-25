---
id: device-response-loss-certainty
title: A response lost after the device may have executed is reported as unknown
proves: [DV-30, EX-04, DC-01]
edge: [执行设备环境：设备已经执行但响应丢失]
---

English | [中文](device-response-loss-certainty.zh.md)

## Given

The device provides no execution deduplication, request ledger or request-status recovery interface. The engine
can only confirm a result by the stage the sender declares and a trustworthy device response.

## When

1. One request fails before the connection is established, or fails during local request-body validation, the
   pre-execution capability probe or parameter preparation; the sender declares explicitly that the original
   operation was not sent.
2. Another request reaches the device and produces a side effect, but the connection drops before the device
   returns the result.
3. The engine hands the error to the tool result, the historical tool card and the product; the SDK receives a
   network failure or device error at the same time.

## Then

- An original operation that was not sent declares `dispatch_stage=not_sent` and `result_certainty=not_executed`;
  the sending stage MUST NOT be concluded from the exception body.
- An original operation that was sent but has no trustworthy response declares `dispatch_stage=sent` and
  `result_certainty=unknown`, keeping the original connection error identity such as `DEVICE_UNREACHABLE`.
- The tool records `outcome=interrupted` and `interruption=unknown`, and the model result is unknown; the tool
  card and the product keep the structured error and do not fake a background registration.
- The engine and the SDK MUST NOT resend automatically; hint that it may have executed and to check the device
  first. The SDK MUST NOT declare a resend safe because of a request id or an HTTP 5xx; only when the
  request's producer explicitly declares a resend safe may it be marked resendable.
