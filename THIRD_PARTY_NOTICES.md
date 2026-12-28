# Third-party notices

This repository contains code adapted from the projects below. Each is distributed under its own license; the original license and notice files sit beside the code and are kept as they are.

| Component | Where | Upstream | License |
|---|---|---|---|
| SQLx core and PostgreSQL driver | `packages/engine/vendor/sqlx-core`, `packages/engine/vendor/sqlx-postgres` | [launchbadge/sqlx](https://github.com/launchbadge/sqlx) | MIT OR Apache-2.0 — `LICENSE-MIT`, `LICENSE-APACHE` in each directory |
| Patch application (`apply_patch`) | `packages/engine/crates/engine-server/src/device_tools/patch` | [openai/codex](https://github.com/openai/codex), revision `c38deaad741577294d6fc4769532ec6c3d07dc79` | Apache-2.0 — `LICENSE` and `NOTICE` in that directory |
| Ratatui-derived code, included by the patch module above | same directory | [ratatui/ratatui](https://github.com/ratatui/ratatui) | MIT — credited in the `NOTICE` above |
| Windows write-restricted sandbox | `packages/engine/crates/device-job-windows` | adapted from the earlier Anywhere Windows launcher | see `NOTICE` in that directory |

Anywhere adapts module imports, path handling, errors, file I/O and test fixtures of the upstream code. The upstream license texts are reproduced unchanged.

Dependencies installed by npm and Cargo are not listed here; each carries its own license in its package.

## Terms

- **Device**: where a tool really runs. The Windows write-restricted sandbox listed above is the part of the Device executor that confines a command process.
- **Core tool**: one of the tools the engine itself provides, with no tool source name. `apply_patch`, whose patch application is listed above, is one of them (TL-02).
- **Upstream**: the project a listed component was adapted from. Its license and notice files stay beside the adapted code and are reproduced unchanged.
