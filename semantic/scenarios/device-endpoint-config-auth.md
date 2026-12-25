---
id: device-endpoint-config-auth
title: A local device reference configures the reverse channel; being online does not substitute for operation authorisation
proves: [DE-01, DE-02, DV-35]
edge: [执行设备环境：配置局部设备引用与 WS endpoint 混用, 服务接口：首次连接并发或确认响应丢失, 服务接口：hello 非法、冒用 endpoint 或通道超过限额]
---

English | [中文](device-endpoint-config-auth.zh.md)

## Given

The product declares the same display-only device reference `desktop` for two independent configurations, connecting to the desktop device in the target engine service separately. The host saves the legitimate device's endpoint and configures a device authorisation separately for each device operation. The product puts neither the endpoint nor the key into the model context.

## When

1. The two configurations are loaded separately; within one configuration a duplicated device reference, or a ws entry lacking endpoint/token or mixed with base_url, is rejected.
2. The first hello arrives concurrently with a legitimate connection; after authentication the host saves the endpoint obtained from the connection, then reconnects with the original endpoint.
3. A Runtime not bound to this product and stable device attempts to use this endpoint; another connected device sends an operation lacking the device authorisation or with a wrong one.

## Then

- Different configurations may reuse the local reference `desktop`, but their device connection identities are each isolated by the endpoint and the stable device facts (DV-35, DE-02).
- The same `(product_id, device_id)` obtains only one stable endpoint; a new binding comes from ordinary product JWT authentication and adds no JWT identity claim (DE-01, DE-02).
- A usurping binding cannot rebind the endpoint; the endpoint does not authorise operations, and when operation authorisation fails the device does not execute (DE-02, DV-28).
- The endpoint, the product JWT and the device authorisation material do not enter the URI, logs or model-visible configuration fields (DE-01, DV-35).
