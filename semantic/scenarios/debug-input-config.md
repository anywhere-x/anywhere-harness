---
id: debug-input-config
title: Checking the historical configuration of a user input from the public journal
proves: [CF-21, SV-15]
---

# Checking the historical configuration of a user input from the public journal

English | [中文](debug-input-config.zh.md)

## Given

The product creates a session, and the first user input carries model, permission and tool configuration. The configuration carries model credentials and request headers.

## When

1. Intake the first user input, and in a later run intake a user input that changes the permission.
2. Read the ordinary Debug journal as the product owning the session. Attempt to read the same journal as another product.

## Then

- The first user input keeps the public configuration at that time. Later inputs keep the diff against the configuration in effect at intake, including the historically declared permission name.
- The public journal keeps the configuration structure and the non-sensitive parameters; the key envelopes, credentials and pass-through request headers within it are not delivered to the client.
- The other product gets `AGENT_NOT_FOUND`.
