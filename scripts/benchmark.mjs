import { spawnSync } from 'node:child_process';
import { mkdirSync, realpathSync } from 'node:fs';
import { homedir, loadavg } from 'node:os';
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { parseArgs } from 'node:util';
import { databasePath, readMachine } from './machine.mjs';

const help = `Usage: npm run bench -- mysql|postgres|both [--report PATH]

Run the workflow benchmark at 2,32,120 concurrent sessions with 1000 ms model calls.
Database installations come from npm run setup or its environment overrides.
Set ANYWHERE_BENCH_ENGINE_BIN, ANYWHERE_BENCH_ENGINE_SHA256, ANYWHERE_BENCH_ENGINE_BUILD,
ANYWHERE_BENCH_DEVICE_BIN and ANYWHERE_BENCH_DEVICE_SHA256 for the verified artifacts.
The report defaults to a new file under ~/bench-runs. Use a location outside /tmp.
`;

function reportPath(path) {
  const absolute = resolve(path);
  const parent = dirname(absolute);
  const temporary = realpathSync('/tmp');
  if (under('/tmp', parent) || under(temporary, parent)) {
    throw new Error('Choose a benchmark report path outside /tmp.');
  }
  const resolvedParent = realpathSync(parent);
  if (under(temporary, resolvedParent)) {
    throw new Error('Choose a benchmark report path outside /tmp.');
  }
  return absolute;
}

function under(directory, path) {
  const fromDirectory = relative(directory, path);
  return !isAbsolute(fromDirectory) && fromDirectory !== '..' && !fromDirectory.startsWith('..' + sep);
}

function rejectActiveCompilers() {
  const processes = spawnSync('ps', ['-ax', '-o', 'comm='], { encoding: 'utf8', timeout: 5000 });
  if (processes.status !== 0) throw new Error('Could not check for running Cargo or rustc processes.');
  if (processes.stdout.split('\n').some(name => ['cargo', 'rustc'].includes(basename(name.trim())))) {
    throw new Error('Cargo or rustc is running. Rerun the benchmark after compilation finishes.');
  }
}

function run() {
  const { values, positionals } = parseArgs({ allowPositionals: true, options: {
    help: { type: 'boolean' }, report: { type: 'string', multiple: true },
  } });
  if (values.help) {
    process.stdout.write(help);
    return;
  }
  const [backend] = positionals;
  if (positionals.length !== 1 || !['mysql', 'postgres', 'both'].includes(backend)) {
    throw new Error('Choose mysql, postgres or both. See npm run bench -- --help.');
  }
  if (values.report && (values.report.length !== 1 || !values.report[0])) {
    throw new Error('Supply one --report PATH.');
  }

  rejectActiveCompilers();
  const defaultDirectory = join(homedir(), 'bench-runs');
  if (!values.report) mkdirSync(reportPath(defaultDirectory), { recursive: true });
  const timestamp = new Date().toISOString().replaceAll(':', '-');
  const report = reportPath(values.report?.[0] ?? join(defaultDirectory, `${backend}-${timestamp}-${process.pid}.json`));
  let machine;
  try { machine = readMachine(); }
  catch { throw new Error('Invalid machine configuration. Run npm run doctor.'); }
  const env = { ...process.env,
    ANYWHERE_BENCH_PG_BIN: process.env.ANYWHERE_BENCH_PG_BIN || databasePath('postgres', machine),
    ANYWHERE_BENCH_MYSQL_BASE: process.env.ANYWHERE_BENCH_MYSQL_BASE || databasePath('mysql', machine),
    ANYWHERE_BENCH_REDIS_BIN: process.env.ANYWHERE_BENCH_REDIS_BIN || dirname(databasePath('redis', machine)),
  };
  process.stderr.write(`Load average (1, 5, 15 min) ${loadavg().map(load => load.toFixed(2)).join(', ')}\n`);

  // Replace the wrapper so the launcher directly owns signals and fixture cleanup.
  process.execve(process.execPath, [process.execPath, join(import.meta.dirname, 'benchmark-engine-local.mjs'),
    backend, '--workload', 'workflow', '--mock-delay-ms', '1000', '--concurrency-staircase', '2,32,120',
    '--report', report], env);
}

try {
  run();
} catch (error) {
  process.stderr.write(`${error.message}\n`);
  process.exitCode = 2;
}
