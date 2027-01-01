const { writeFileSync } = require("node:fs");

const mode = process.env.RUNTIME_FIXTURE_MODE;
const args = process.argv.slice(2);
writeFileSync(process.env.RUNTIME_FIXTURE_REPORT ?? "fixture.json", JSON.stringify({
  args,
  cwd: process.cwd(),
  deployment: process.env.ANYWHERE_DEPLOYMENT ?? null,
  deploymentId: process.env.ANYWHERE_DEPLOYMENT_ID ?? null,
}));

function writeFixtureStderr() {
  if (process.env.RUNTIME_FIXTURE_STDERR === undefined) return;
  // Separate writes exercise stream framing without assuming chunk boundaries.
  const [before, after] = JSON.parse(process.env.RUNTIME_FIXTURE_STDERR);
  process.stderr.write(before, () => process.stderr.write(after));
}

if (args[0] === "db") {
  process.exitCode = args[3] === "reject.db" ? 23 : 0;
} else if (mode === "exit" || mode === "exit-with-holder") {
  process.stdout.write("fixture private stdout\n");
  process.stderr.write("fixture private stderr\n");
  writeFixtureStderr();
  if (mode === "exit-with-holder") {
    // A descendant that inherits this process's streams and outlives it, as a Device started by an
    // Engine that then fails does: the Engine exits, and its stdio stays open until this one is gone.
    // It ends when the file named in RUNTIME_FIXTURE_HOLDER_STOP appears, or after 30s on its own,
    // and leaves a `${stop}.exited` marker so a test can wait for the fact instead of sleeping.
    const { spawn } = require("node:child_process");
    const holder = spawn(process.execPath, ["-e", `
      const fs = require("node:fs"); const stop = process.env.RUNTIME_FIXTURE_HOLDER_STOP;
      const started = Date.now();
      (function wait() {
        if ((stop && fs.existsSync(stop)) || Date.now() - started > 30_000) { if (stop) { try { fs.writeFileSync(stop + ".exited", ""); } catch {} } process.exit(0); }
        else setTimeout(wait, 50);
      })();
    `], { stdio: ["ignore", "inherit", "inherit"], env: { ...process.env }, detached: false });
    holder.on("error", () => {});
    holder.unref();
  }
  process.exitCode = 23;
} else {
  writeFixtureStderr();
  const ignoreShutdown = mode === "ignore-shutdown";
  const parentControl = args.includes("--parent-control");
  if (!parentControl) {
    process.on("SIGTERM", () => {
      if (!ignoreShutdown) process.exit(0);
    });
  }

  if (mode === "split-ready") {
    const { createInterface } = require("node:readline");
    const input = createInterface({ input: process.stdin });
    const fragments = ["769\r", "\n"];
    input.on("line", command => {
      if (command === "next" && fragments.length > 0) process.stdout.write(fragments.shift());
      if (command === "shutdown" && parentControl) process.exit(0);
    });
    process.stdout.write("Engine started: http://127.0.0.1:32");
  } else {
    if (parentControl) {
      let command = "";
      process.stdin.setEncoding("utf8");
      process.stdin.on("data", chunk => { command += chunk; });
      process.stdin.once("end", () => {
        if (!ignoreShutdown) process.exit(command === "shutdown\n" ? 0 : 2);
      });
    }
    if (mode !== "no-ready") {
      process.stdout.write("Engine started: http://127.0.0.1:32769 (lifecycle fixture)\n");
    }
  }
  // Limit the fixture lifetime even if a regression leaves it unsupervised.
  setTimeout(() => process.exit(124), 30_000);
}
