---
id: saas-admin-ws-http-mcp
title: After the admin creates a product, fixed HTTP MCP is called through a reverse device
proves: [AM-01, AM-02, AM-03, AM-04, CF-16, DE-01, DE-02, DE-06, DV-35, TL-07, TL-09, TL-11, TL-12, TL-28, TL-30]
edge: []
---

English | [中文](saas-admin-ws-http-mcp.zh.md)

## Given

The engine runs in the SaaS shape with the admin enabled: anonymous product registration is off, and the engine host's local device is forbidden. Admin authentication, product signing credentials, device operation credentials and MCP upstream authentication are mutually independent. The product holds a running device that connects in reverse on its own initiative; the fixed HTTP MCP's URL is interpreted on that device itself, and the connecting device need not become an agent workspace.

## When

1. The admin logs in with the initial password, first sets the formal password and logs in again, then creates a product. Contrast an anonymous registration request and a request accessing the admin interface with product credentials.
2. The product signs an ordinary JWT with the private key delivered the first time; the running device establishes a reverse WS channel on its own initiative and accepts explicit per-operation device authorisation.
3. An agent prepares and calls fixed-device HTTP MCP while in another workspace or with no workspace, completing the protocol handshake, tool and resource and prompt-template discovery, calls and resource reads; when the engine itself attempts to connect to that MCP directly, it is explicitly rejected by the test.
4. The admin recovers the key for the original product; the product attempts to keep using the old signature, to newly establish the old authorisation channel, or to call while the original device is offline. It then reconnects with the new key and the current version.

## Then

- The initial admin session can only set the formal password; admin and product authentication cannot be interchanged. Anonymous registration is explicitly rejected, a creation retry has only a non-secret receipt, and the private key is delivered only in the first successful response (AM-01, AM-02, AM-03, CF-16).
- Real product credentials created by the admin can authenticate the reverse channel; connecting returns a stable endpoint, and a device reference within a configuration does not pass itself off as a physical identity or an execution authorisation (DE-01, DE-02, DV-35).
- initialize, initialized, manifest discovery, tool calls, resource reads, prompt templates and the protocol session header are completed by the fixed device's Runtime, not through a direct engine connection; `_meta.workspace` still points at the calling agent's location, explicitly empty with no space (TL-07, TL-09, TL-11, TL-12, TL-28).
- Recovery keeps the original product id and changes the auth/key version; the old signature and the old connection cannot obtain the subsequent dispatch right, and the channel is closed by the bounded current-authorisation check. An offline call explicitly fails, falling back to neither the engine nor automatically replaying an already-sent call (AM-04, DE-06, TL-30).
- The new key and the current version can restore the same legitimate stable binding, not treating admin-side success, a socket being online or MCP headers as clearance for a device operation (DE-01, DE-02, DE-06, TL-30).

## Glossary

- Reverse WS: the channel by which a device connects to the engine on its own initiative and the engine requests device operations along that connection.
- Fixed-device HTTP MCP: a tool source for which the running device is explicitly designated by the configuration and the complete HTTP MCP protocol life cycle is completed on that device.
- endpoint: the non-secret addressing string the engine allocates for a product and a stable device; it grants no device operation permission.
