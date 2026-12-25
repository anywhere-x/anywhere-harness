---
id: sse-concurrent-http-admission
title: Two hundred live event streams and two hundred ordinary HTTP connections working at the same time
proves: [EW-01]
---

English | [中文](sse-concurrent-http-admission.zh.md)

## Given

A single engine node provides HTTP service to the outside. The product has opened two hundred event streams and received the opening screen.

## When

The product sends ordinary requests over two hundred independent HTTP connections. Each connection is held for the duration of the request's answer, and every event stream stays open.

## Then

- The requests on the two hundred ordinary connections all receive a successful answer, and the connections need not wait for other ordinary connections or event streams to close.
- After the requests are answered, the original event streams remain connected.
