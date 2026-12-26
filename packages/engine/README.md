# @anywhere-x/engine

English | [中文](README.zh.md)

Resolves the anywhere engine executable of the current platform from its npm platform package. The Rust engine is not inside this package: each platform package `@anywhere-x/engine-<os>-<cpu>` carries one `anywhere-engine` executable and a manifest naming its platform, architecture and the executable's SHA-256, and this entry package lists all six of them as optional dependencies. npm installs only the one matching the operating system and CPU of the machine, and a machine whose platform has no package published yet still installs this package. Node 22.16 or later is required.

## Resolve the executable

`engineExecutable()` returns the absolute path of the engine executable for the platform it runs on:

```js
import { engineExecutable } from "@anywhere-x/engine";

const executable = await engineExecutable();
```

The result is read from exactly one package, named from `process.platform` and `process.arch`. Nothing is searched on `PATH` or anywhere else on the file system, no other platform's package is tried, and a machine on an unsupported platform is refused by name.

Before the path is returned, the platform package's manifest must state the current platform and architecture and name the executable this platform uses. Otherwise the path is not handed out.

`engineExecutable()` does not open the executable. A file that is missing or cannot be run is reported by the operating system when the launcher spawns it, exactly as for an executable the host designated itself. To also prove that the file was not altered, call `verifyEngineExecutable()` with the path; it reads the executable and compares it with the SHA-256 in the manifest:

```js
import { engineExecutable, verifyEngineExecutable } from "@anywhere-x/engine";

const executable = await engineExecutable();
await verifyEngineExecutable(executable);
```

Verification is opt-in: `@anywhere-x/engine-runtime` does not call it, because reading the whole engine on every start is the slowest part of launching. A file that cannot be read is reported by the operating system's own error, not wrapped.

## Which errors are raised

- `ERR_ENGINE_PLATFORM_PACKAGE_MISSING`: the platform package of the current platform is not installed. The message names the missing package.
- `ERR_ENGINE_PLATFORM_PACKAGE_INVALID`: the package is installed, but its manifest does not describe the current platform. From `verifyEngineExecutable()` it also means the executable does not match the digest in its manifest, or the path given is not the one the platform package names.

Both are thrown before any process is started. `@anywhere-x/engine-runtime` catches them when the host has not designated an engine executable itself.

## Terms

- **Platform package**: `@anywhere-x/engine-<os>-<cpu>`, an npm package that carries the engine executable of one platform with the device executor beside it, their manifest and its package manifest.
- **Entry package**: this package. It carries no executable and only names the platform packages.
