import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { homedir } from "node:os";
import { delimiter, dirname, resolve } from "node:path";
import test from "node:test";
import { hostTriples, resolveCargo, toolchainChannel } from "./with-cargo.mjs";

const root = resolve(import.meta.dirname, "..");

test("cargo resolves from the rustup toolchain when PATH has no cargo", () => {
  const channel = toolchainChannel(root);
  const rustupHome = process.env.RUSTUP_HOME || resolve(homedir(), ".rustup");
  const cargo = process.platform === "win32" ? "cargo.exe" : "cargo";
  const expected = hostTriples().map(triple => resolve(rustupHome, "toolchains", `${channel}-${triple}`, "bin", cargo))
    .find(existsSync);
  assert.ok(expected, `no locked toolchain found in ${rustupHome}`);
  const found = resolveCargo(root, { ...process.env, PATH: "" });
  assert.equal(found?.cargo, expected);
  assert.equal(found.env.PATH.split(delimiter)[0], dirname(expected));
});
