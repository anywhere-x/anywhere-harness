#!/bin/sh
# Cargo supplies the command, package directory and dynamic library paths.
# Keep that environment out of the build transcript. Cargo runs this once per
# test executable, so the recorder is a POSIX shell script using only shell and
# environment builtins: starting Node here cost more than the whole discovery
# pass it feeds (126 targets × ~25 ms).
#
# Usage: cargo-test-recorder.sh <frame-dir> <executable> [args...]
# Frame layout, read back by parseFrame in parallel-rust-tests.mjs:
#   <argc>\n                      number of argv fields that follow
#   <argv field>\0 …              exactly argc fields
#   <working directory>\0         Cargo's cwd, which is the package directory
#   <env -0 block>                raw environment, NAME=value\0, last unterminated
# The argv count makes the boundary between arguments, cwd and the environment
# unambiguous even though `env -0` ends with a trailing NUL. The frame is named
# by the recorder's pid, unique per launch. Nothing is printed: Cargo still
# sees the empty test output a discovery run expects.
directory=$1
shift
{
  printf '%s\n' "$#"
  printf '%s\0' "$@"
  printf '%s\0' "$PWD"
  # `env -u` rather than a shell `unset`: the shell re-exports `_` (as the path
  # of the command it is about to run) for the next command, so only env's own
  # drop removes it. Both names are shell/terminal noise the recorded test
  # process never reads; dropping them keeps the frame's environment
  # deterministic instead of echoing the caller's terminal. Every other
  # variable is forwarded untouched.
  env -u SHLVL -u _ -0
} > "$directory/$$.frame"