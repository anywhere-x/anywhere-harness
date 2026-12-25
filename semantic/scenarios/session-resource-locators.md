---
id: session-resource-locators
title: The session selects working directories and system resources by resource locator
proves: [DV-49, SW-01, TL-28, TL-34]
---

# The session selects working directories and system resources by resource locator

English | [中文](session-resource-locators.zh.md)

## Given

The product declares a development device, a workspace, skills, a STDIO MCP and an HTTP MCP for the session.

## When

1. The product declares the working root and the skill source with `file://`, and declares the STDIO MCP program package with a download address.
2. The product separately submits a configuration with legacy split fields, an unknown protocol or a mismatched transport.
3. The product declares the HTTP MCP with `url` and the connecting device, and separately sends a declaration omitting the connecting device.

## Then

- A legal working root and resource source may be accepted with the configuration; legacy split fields and unsupported protocols are rejected by the submission contract.
- The HTTP MCP's service address and connecting device are expressed independently, and omitting the connecting device leaves no device reference.

## Glossary

- **Resource locator**: a URI declaring where a resource is located.
