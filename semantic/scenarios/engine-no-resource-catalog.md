---
id: engine-no-resource-catalog
title: The engine does not manage resources - definitions live only in the request configuration, and facts from use are only a cache
proves: [RS-01, RS-02, RS-03, RS-04]
edge: []
---

# The engine does not manage resources - definitions live only in the request configuration, and facts from use are only a cache

English | [中文](engine-no-resource-catalog.zh.md)

## Given

The engine starts by the deployment configuration (only storage, bus, listening and nodes, the key ring, the `local_devices` switch). The product declares models, devices, skills, MCP servers, hooks and permission rules in the request configuration.

## When

1. The engine starts: it scans no skill directory, probes no device for presence and connects to no MCP for a handshake — loading the configuration validates only the shape and touches no resource (RS-02).
2. The product wants to list devices: there is no "device list" to list in the engine — device definitions come with each request, and there is no entry for listing devices (RS-01).
3. The request configuration declares a device called `build`: the engine connects by the declaration and routes by the capability report, looking up no built-in table and giving no default behaviour because it "knows the name" (RS-03).
4. The skill description index in the first model request is generated from this request's configuration (SW-02). Using a skill produces synchronous tool state. After that state is cleared, the next call re-syncs by the current request definition. The background-process registration serves recovery waiting; after the user abandons an old registration, a new process started by the request configuration generates its own registration (RS-04, BP-01, BP-05, BP-11).
5. The deployment configuration tries to write a `devices` section or a `provider` section: loading rejects it as an unknown configuration section (RS-01, CF-13).

## Then

- No resource probing happens from startup to ready; the first contact with every resource is at time of use (RS-02).
- There is no entry to "list devices / list models / list skills"; definitions come only from the request configuration (RS-01).
- The same name with a different definition makes behaviour follow the new definition; the engine fills in no default by name (RS-03).
- The skill description index is generated from this request's declaration. After the skill sync state is cleared, the next call regenerates that state by the current definition. After a background process is abandoned, the old registration no longer takes part in waiting or settlement, and a newly started one generates its own. Resource definitions always come from the request configuration (RS-04).
