/* @proves DV-11 DV-28 DV-30 DV-32 */
import assert from 'node:assert/strict';
import { mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import test, { type TestContext } from 'node:test';
import type { LocalDevice } from '../src/device-local.js';
import type { TerminalStreamEvent } from '@anywhere-x/device-protocol';

const { connectLocalDevice } = await import(process.env.PTY_FOLLOW_SDK_ENTRY
  ? pathToFileURL(resolve(process.env.PTY_FOLLOW_SDK_ENTRY)).href : '../dist/device-local.js') as typeof import('../src/device-local.js');
const binary = process.env.ANYWHERE_TEST_DEVICE_BIN
  ? resolve(process.env.ANYWHERE_TEST_DEVICE_BIN)
  : resolve(import.meta.dirname, '../../engine', process.env.CARGO_TARGET_DIR ?? 'target', 'debug',
    process.platform === 'win32' ? 'anywhere-device.exe' : 'anywhere-device');
const context = { kind: 'direct_device', authorization_context_id: 'local-pty-fixture-user' } as const;
const deviceId = 'local-pty-fixture-device';
const policy = { cols: 80, rows: 24, apply_sandbox: true, outside_sandbox: false,
  sandbox_paths: { writable: ['.'] } } satisfies Parameters<LocalDevice['terminalOpen']>[1];
const input = (text: string) => Buffer.from(text + '\n');

async function localFixture(t: TestContext, bound = true): Promise<LocalDevice> {
  const directory = await mkdtemp(join(tmpdir(), 'local-pty-code-'));
  const root = await realpath(directory);
  const device = await connectLocalDevice({ executablePath: binary, root, deviceId, ...(bound && { authContext: context }) });
  t.after(async () => {
    await device.close();
    await rm(directory, { recursive: true, force: true });
  });
  return device;
}

function start(device: LocalDevice, id: string, offset = 0, signal?: AbortSignal) {
  const established = Promise.withResolvers<void>();
  let callbacks = 0;
  const output = device.terminalOutput(id, offset, { follow: true, signal, onEstablished: () => {
    callbacks++;
    established.resolve();
  } });
  const first = output.next();
  return { output, first, established: established.promise, callbacks: () => callbacks };
}

async function through(output: AsyncGenerator<TerminalStreamEvent>, first: Promise<IteratorResult<TerminalStreamEvent>>,
    expected: string, offset = 0) {
  let text = '';
  let event = await first;
  while (text !== expected) {
    assert.equal(event.done, false);
    assert.equal(event.value.event, 'output', `Unexpected event: ${JSON.stringify(event.value)}`);
    const chunk = Buffer.from(event.value.data_base64, 'base64');
    assert(chunk.length > 0);
    assert.equal(event.value.base_offset, offset);
    offset += chunk.length;
    assert.equal(event.value.next_offset, offset);
    text += chunk.toString();
    assert(expected.startsWith(text), `Unexpected PTY text: ${JSON.stringify(text)}`);
    if (text !== expected) event = await output.next();
  }
  return offset;
}

if (process.platform === 'darwin') {
  test('Local Follow establishes before output, leaves idle input/resize free and resumes to natural EOF', { timeout: 20_000 }, async t => {
    const unbound = await localFixture(t, false);
    const device = unbound.withContext(context);
    const outside = await mkdtemp(join(tmpdir(), 'local-pty-outside-'));
    t.after(() => rm(outside, { recursive: true, force: true }));
    const denied = join(outside, 'outside-sandbox.txt');
    const facts = await device.localCapabilities();
    assert.equal(facts.terminal_follow, true);
    assert.equal(facts.sandbox, 'seatbelt');
    assert.equal(facts.shell, '/bin/sh');
    const { terminal_id: id } = await device.terminalOpen(
      `test -t 0 && test -t 1 && test -t 2 || exit 20
       if (printf forbidden > "$PTY_FIXTURE_DENIED") 2>/dev/null; then exit 24; fi
       /bin/stty -echo
       printf 'fixture:first>'
       IFS= read -r a || exit 21
       printf 'input:%s;size:' "$a"
       /bin/stty size
       IFS= read -r b || exit 22
       printf 'last:%s' "$b"
       exit 7`, { ...policy, env: { PTY_FIXTURE_DENIED: denied } });
    await assert.rejects(unbound.terminalOutput(id, 0, { follow: true }).next(), { code: 'INVALID_ARGUMENT' });
    const aborted = new AbortController();
    const stream = start(device, id, 0, aborted.signal);
    await Promise.race([stream.established, stream.first.then(() => assert.equal(stream.callbacks(), 1))]);
    let offset = await through(stream.output, stream.first, 'fixture:first>');
    assert.equal((await device.files.stat(denied)).exists, false);
    const idle = stream.output.next();
    const resized = await device.terminalResize(id, 91, 33, { resizeSeq: '2' });
    assert.equal(resized.applied, true);
    const stale = await device.terminalResize(id, 80, 24, { resizeSeq: '1' });
    assert.equal(stale.applied, false);
    const accepted = await device.terminalInput(id, 'first-input', input('alpha'));
    assert.equal(accepted.accepted, true);
    offset = await through(stream.output, idle, 'input:alpha;size:33 91\r\n', offset);
    const blocked = stream.output.next();
    aborted.abort();
    assert.equal((await blocked).done, true);
    assert.equal((await device.terminalStatus(id)).state, 'running');
    const resumed = start(device, id, offset);
    await Promise.race([resumed.established, resumed.first.then(() => assert.equal(resumed.callbacks(), 1))]);
    await device.terminalInput(id, 'second-input', input('beta'));
    await through(resumed.output, resumed.first, 'last:beta', offset);
    assert.deepEqual(await resumed.output.next(), { done: false, value: {
      event: 'end', state: 'exited', exit_code: 7, reason: 'terminal_exited',
    } });
    assert.equal((await resumed.output.next()).done, true);
    assert.equal((await device.terminalStatus(id)).exit_code, 7);
    assert.equal(stream.callbacks(), 1);
    assert.equal(resumed.callbacks(), 1);
  });

  test('A stalled reader gets a real gap and never blocks resize, input or close', { timeout: 20_000 }, async t => {
    const device = await localFixture(t);
    const length = 1400 * 1024;
    const contents = Buffer.alloc(length, 0x78);
    contents.fill(0xa5, length - 4096);
    await writeFile(join(device.root, 'pty-payload.bin'), contents);
    const { terminal_id: id } = await device.terminalOpen(
      `/bin/stty -echo -opost
       printf begin
       IFS= read -r start || exit 21
       /bin/cat pty-payload.bin || exit 22
       printf tail
       IFS= read -r finish || exit 23`, policy);
    const stream = start(device, id);
    const offset = await through(stream.output, stream.first, 'begin');
    await device.terminalInput(id, 'flood', input('go'));
    // A separate observation sees the last PTY bytes, so the gap assertion
    // cannot race the worker draining already-written bytes from the kernel.
    const total = offset + length + 4;
    let last = Buffer.alloc(0);
    for await (const observed of device.terminalOutput(id, offset, { follow: true })) {
      assert.equal(observed.event, 'output');
      last = Buffer.concat([last, Buffer.from(observed.data_base64, 'base64')]).subarray(-4);
      if (observed.next_offset === total) break;
    }
    assert.equal(last.toString(), 'tail');
    const gap = (await stream.output.next()).value as TerminalStreamEvent;
    assert.equal(gap.event, 'output');
    assert.equal(gap.data_base64, '');
    assert.equal(gap.base_offset, total - 1024 * 1024);
    assert.equal(gap.next_offset, gap.base_offset);
    const data = (await stream.output.next()).value as TerminalStreamEvent;
    assert.equal(data.event, 'output');
    assert.equal(data.base_offset, gap.next_offset);
    const bytes = Buffer.from(data.data_base64, 'base64');
    assert.deepEqual(bytes, contents.subarray(data.base_offset - offset, data.next_offset - offset));
    assert(bytes.length > 0 && bytes.length <= 16 * 1024);
    assert.equal((await device.terminalResize(id, 100, 40)).applied, true);
    const tail = start(device, id, offset + length + 4);
    await Promise.race([tail.established, tail.first.then(() => assert.fail('idle observer must wait for close'))]);
    const close = await device.terminalClose(id);
    assert.equal(close.state, 'closed');
    const end = await tail.first;
    assert.equal(end.value.event, 'end');
    assert.equal(end.value.state, 'closed');
    assert.equal((await tail.output.next()).done, true);
    await stream.output.return(undefined);
    assert.equal((await device.terminalStatus(id)).state, 'closed');
  });

  test('Iterator return releases a parked observation and pipe EOF fails outstanding reads', { timeout: 20_000 }, async t => {
    const device = await localFixture(t);
    const { terminal_id: id } = await device.terminalOpen('/bin/stty -echo; IFS= read -r x', policy);
    for (let run = 0; run < 20; run++) {
      const stream = start(device, id);
      await Promise.race([stream.established, stream.first.then(() => assert.fail('unexpected idle PTY output'))]);
      assert.equal((await stream.output.return(undefined)).done, true);
      assert.equal((await stream.first).done, true);
    }
    assert.equal((await device.terminalStatus(id)).state, 'running');
    const stream = start(device, id);
    await Promise.race([stream.established, stream.first.then(() => assert.fail('unexpected idle PTY output'))]);
    const failure = assert.rejects(stream.first, { code: 'DEVICE_UNAVAILABLE' });
    await device.close();
    await failure;
  });
} else {
  test('Local Device rejects Follow on an unknown terminal before establishing', { timeout: 10_000 }, async t => {
    const device = await localFixture(t);
    const ready = await device.localCapabilities();
    let established = false;
    const stream = device.terminalOutput('terminal-fixture', 0, { follow: true, onEstablished: () => { established = true; } });
    await assert.rejects(stream.next(), { code: ready.terminal_follow ? 'TERMINAL_NOT_FOUND' : 'DEVICE_UNSUPPORTED' });
    assert.equal(established, false);
  });
}
