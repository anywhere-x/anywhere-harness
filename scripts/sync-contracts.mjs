#!/usr/bin/env node
/** Regenerate the published Node contracts from their semantic schemas and build their consumers.
 * Run from the repository root: npm run sync:contracts
 */
import { execFileSync } from "node:child_process";
import { resolve } from "node:path";

const root = resolve(import.meta.dirname, "..");
const npm = process.env.npm_execpath;
const npmCommand = npm ? process.execPath : "npm";
const npmBuild = npm ? [npm, "run", "build"] : ["run", "build"];
const steps = [
  ["device-protocol (manifest + generated TS)", npmCommand, npmBuild, "packages/device-protocol"],
  ["sdk-typescript (generated schemas and types)", npmCommand, npmBuild, "packages/sdk-typescript"],
  ["sdk-typescript request config check", process.execPath, ["scripts/build-config-contract.mjs", "--check"], "packages/sdk-typescript"],
];

for (const [label, command, args, cwd] of steps) {
  process.stdout.write(`[sync-contracts] ${label} ... `);
  try {
    const out = execFileSync(command, args, {
      cwd: resolve(root, cwd), stdio: ["ignore", "pipe", "pipe"], encoding: "utf8",
    });
    console.log(out.trim().split("\n").at(-1) || "OK");
  } catch (error) {
    console.error("FAILED");
    console.error(String(error.stderr || error.stdout || error.message).slice(-2000));
    process.exit(1);
  }
}
