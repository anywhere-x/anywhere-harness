---
id: context-view-transforms
title: Transformation, provenance and failure boundaries of the current model input
proves: [SV-01, PV-04, M-02, M-04, M-06]
edge: [服务接口：一次工具结果拆出文字与图片两条消息, 服务接口：连续两条助手消息, 服务接口：并发工具按相反顺序完成, 服务接口：Anthropic 合并系统位、嵌套工具图片, 服务接口：当前配置覆盖协议输入字段, 服务接口：刷新时配置或消息发生变化, 服务接口：无配置、转换失败或接口离线]
---

English | [中文](context-view-transforms.zh.md)

## Given

The engine holds the current messages, configuration and tool definitions. The product reads the transformed input and its provenance through the context interface.

## When

1. Transform a tool result with images, two consecutive assistant messages, and tool results that complete in reverse order, respectively.
2. Read the transformed result under the three protocols, checking the merging of system slots, nested images and the provenance of native entries.
3. Override the protocol input fields with the configuration, then transform a new body and a new model configuration under the same source identity.
4. Read the context of a session that has no configuration yet; let the transformation meet an unsupported message kind; let the SDK's context read fail on the network.

## Then

- The text and images of the same tool result belong to the same card, and a different protocol role does not change the attribution; consecutive assistant messages are not merged by mistake.
- Concurrent tool results are transformed in the declared order of the calls, all provenance is kept when system slots are merged, and nested images are not lost.
- Configuration overrides are reflected in the final request, and a superseded entry no longer passes itself off as the actual input; reading the same source again yields the new body and the new configuration.
- With no configuration, it explicitly returns that there is no model input; a transformation or network failure is reported explicitly as an error, and no successful context data is fabricated.

## Glossary

- **Provenance**: the correspondence, declared by the Provider, between the original messages and the model entries.
- **Current model input**: the request obtained by running the messages and configuration present at read time through the real transformation chain; it is not a historical snapshot.
