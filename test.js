'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { setTimeout: delay } = require('node:timers/promises');
const { test } = require('node:test');

async function unusedPort() {
  const socket = net.createServer();
  await new Promise((resolve, reject) => {
    socket.once('error', reject);
    socket.listen(0, '127.0.0.1', resolve);
  });
  const { port } = socket.address();
  await new Promise((resolve, reject) => socket.close(err => err ? reject(err) : resolve()));
  return port;
}

test('only explicit public files are served', async t => {
  const port = await unusedPort();
  const privateFile = path.join(__dirname, `.test-private-${process.pid}.json`);
  assert.equal(fs.existsSync(privateFile), false, 'test fixture path must not already exist');
  fs.writeFileSync(privateFile,
    '{"private":{"tgId":"private-id","nick":"Private","balance":100,"stats":{}}}');

  const child = spawn(process.execPath, [path.join(__dirname, 'server.js')], {
    cwd: __dirname,
    env: { ...process.env, PORT: String(port), PROFILE_DB_PATH: privateFile },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', data => { output += data; });
  child.stderr.on('data', data => { output += data; });

  t.after(async () => {
    if (child.exitCode === null) {
      child.kill('SIGTERM');
      await new Promise(resolve => child.once('exit', resolve));
    }
    fs.rmSync(privateFile, { force: true });
    fs.rmSync(privateFile + '.tmp', { force: true });
  });

  let home;
  for (let attempt = 0; attempt < 50; attempt++) {
    if (child.exitCode !== null) throw new Error(`server exited early:\n${output}`);
    try {
      home = await fetch(`http://127.0.0.1:${port}/`);
      break;
    } catch {
      await delay(100);
    }
  }
  assert.equal(home && home.status, 200, `server did not become ready:\n${output}`);
  assert.equal((await fetch(`http://127.0.0.1:${port}/voice.js`)).status, 200);
  assert.equal((await fetch(`http://127.0.0.1:${port}/igra-21-deploy.html`)).status, 200);

  for (const file of ['server.js', 'package.json', path.basename(privateFile)]) {
    assert.equal((await fetch(`http://127.0.0.1:${port}/${file}`)).status, 404, file);
  }
  assert.equal((await fetch(`http://127.0.0.1:${port}/`, { method: 'POST' })).status, 405);
});
