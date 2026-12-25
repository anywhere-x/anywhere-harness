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
} else if (mode === "exit") {
  process.stdout.write("fixture private stdout\n");
  process.stderr.write("fixture private stderr\n");
  writeFixtureStderr();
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
