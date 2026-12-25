import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const root = fileURLToPath(new URL('..', import.meta.url)).replace(/\/$/, '');
const script = resolve(root, 'scripts/build-engine-image.sh');
const dockerfile = resolve(root, 'docker/engine/Dockerfile');

function invocation(t) {
  const directory = mkdtempSync(join(tmpdir(), 'engine-image-test-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const log = join(directory, 'docker.log');
  writeFileSync(join(directory, 'docker'), '#!/bin/sh\nprintf "%s\\n" "$@" > "$ENGINE_IMAGE_TEST_LOG"\n', { mode: 0o700 });
  return {
    run: (...args) => spawnSync('bash', [script, ...args], {
      cwd: directory, encoding: 'utf8',
      env: { ...process.env, PATH: `${directory}:${process.env.PATH}`, ENGINE_IMAGE_TEST_LOG: log },
    }),
    dockerArgs: () => readFileSync(log, 'utf8').trimEnd().split('\n'),
  };
}

test('loads a single Engine image from the repository context regardless of caller directory', t => {
  const docker = invocation(t);
  const result = docker.run('--image', 'anywhere-engine:test');
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(docker.dockerArgs(), [
    'buildx', 'build', '--file', dockerfile, '--platform', 'linux/amd64',
    '--tag', 'anywhere-engine:test', '--load', root,
  ]);
});

test('pushes the requested multi-platform image through the selected builder', t => {
  const docker = invocation(t);
  const image = 'localhost:5000/engine:revision';
  const result = docker.run('--image', image, '--platform', 'linux/amd64,linux/arm64', '--builder', 'ci', '--push');
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(docker.dockerArgs(), [
    'buildx', 'build', '--builder', 'ci', '--file', dockerfile,
    '--platform', 'linux/amd64,linux/arm64', '--tag', image, '--push', root,
  ]);
});

test('rejects an ambiguous or unsupported release before invoking Docker', t => {
  const docker = invocation(t);
  assert.match(docker.run('--image', 'registry:5000/engine').stderr, /NAME:TAG/);
  assert.match(docker.run('--image', 'engine:tag', '--platform', 'linux/arm64,linux/amd64').stderr, /requires --push/);
  assert.match(docker.run('--image', 'engine:tag', '--platform', 'linux/s390x').stderr, /Supported platforms/);
  assert.match(docker.run('--builder', '--push').stderr, /Missing value/);
  assert.throws(docker.dockerArgs, { code: 'ENOENT' });
});
