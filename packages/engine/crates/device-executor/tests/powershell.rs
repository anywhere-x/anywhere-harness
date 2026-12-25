//! PowerShell as the Windows command interpreter (DV-21).
//!
//! Cargo builds one test target per `tests/*.rs` file. This is that file: it
//! is the caller of the Device's own `powershell_rules` module and pulls in
//! the checks beside it under `tests/powershell/`, which are reached through
//! `#[path]`, the same way `tests/local_ipc.rs` reaches its sibling files.
//!
//! The rules used to live here, under `tests/`, and were the only copy. They
//! now live in the Device (`local_ipc::powershell_rules`) so a production
//! caller can reach them; this test re-exports that module under the name the
//! sibling checks already use, and adds no rules of its own. What is pinned
//! is still the data half of DV-21, which holds on every host.
//!
//! The Device does not declare `exec` on Windows yet, because that needs a
//! Job Object owner accepted on a real Windows host (DV-11). Moving the rules
//! changes none of that.

use anywhere_device_executor::local_ipc::powershell_rules as powershell;

#[path = "powershell/selection.rs"]
mod selection;

// The real interpreter is started only where one exists: Windows.
#[cfg(windows)]
#[path = "powershell/probe.rs"]
mod probe;
