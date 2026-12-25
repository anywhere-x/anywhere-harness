//! Windows Job Object ownership for one launched process tree (DV-07, DV-11,
//! DV-19), plus the pseudoconsole (ConPTY) terminal that runs a client inside
//! such a tree (DV-21), plus the handle-bound file access primitives a file
//! publication needs (DV-16, DV-34).
//!
//! This crate is the one place in the engine workspace where `unsafe` exists.
//! The workspace sets `unsafe_code = "forbid"`, delivered on the rustc command
//! line, which no in-source attribute can override; so the Job Object FFI
//! cannot live inside the Device crate and lives here instead, behind a
//! narrower contract: the crate root denies `unsafe`, and the process, terminal, filesystem, file access and sandbox FFI modules
//! allow it. Their safe wrappers own the audited surface.
//!
//! Everything the crate publishes is an owned handle or a safe wrapper around
//! one. There are exactly three ways to start a process — [`job::launch`],
//! with two pipes and stdin at EOF; [`job::launch_with_stdio`], the same
//! launch with both pipes left open for a caller that talks to the child
//! (its stderr merged into stdout, or discarded through
//! [`job::launch_with_stdio_stderr_discarded`] for a strict protocol peer);
//! and [`conpty::launch`], attached to a pseudoconsole — and all three create
//! it already inside its Job. There is exactly one way to terminate a tree
//! (`terminate`, which reaches the whole Job); and no way to build a `Tree`
//! or a `Terminal` from a PID, so a recycled PID confers nothing.
//!
//! [`file_access`] is the file half. It reads a file's owner, group and
//! discretionary access list through a handle that stays bound to the object
//! it opened, copies that access metadata onto a staged file and confirms the
//! copy by reading it back, and renames a file by its handle over an existing
//! name. The Device calls it from the common file publication path. Its
//! failure contract is deliberate — see
//! [`file_access`]: a failed rename settles nothing, and a caller must keep
//! the result unknown rather than infer that nothing was published.
//!
//! A bidirectional launch sends the child's stderr merged into its stdout
//! by default; [`job::launch_with_stdio_stderr_discarded`] is the same launch
//! with the child's stderr sent to the null device, for a protocol peer whose
//! output stream must carry nothing but frames.
//!
//! The crate is empty off Windows. Nothing in it runs on macOS or Linux. The
//! Device depends on `job` for its foreground `exec`; `conpty` is published
//! but not yet wired into any `terminal.*` operation.

#![cfg(windows)]
#![deny(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]

pub mod conpty;
pub mod file_access;
pub mod filesystem;
pub mod job;
pub mod sandbox_account;
mod sandbox_account_secret;
mod sandbox_provision;
mod sandbox_acl;
mod sandbox_roots;
mod sandbox_token;
mod sandbox_worker_pipe;

pub use sandbox_token::create_private_directory;

pub use conpty::{Terminal, conpty_available, conpty_unavailable};
pub use file_access::{Access, Destination, Identity, ParentDirectory, RenameFailure};
pub use job::{
    LaunchError, LeaderView, Output, PreparedSandbox, Program, Started, StartedStdio, Stdio, Tree,
    Unconfirmed, command_line_for, launch, launch_with_stdio, launch_with_stdio_stderr_discarded,
};

#[cfg(any(test, feature = "test-cleanup"))]
pub use job::LeaderControl;
