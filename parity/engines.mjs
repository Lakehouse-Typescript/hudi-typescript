import { spawn } from 'node:child_process';
import { readdirSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

/** Where setup.sh puts what the scripts here need, and where they make their tables. */
export const work = process.env.PARITY_WORK ?? fileURLToPath(new URL('.work', import.meta.url));

function start(name) {
  const [jar] = readdirSync(work).filter((file) => file.endsWith('.jar'));
  const child = spawn(`${work}/venv/bin/python`, ['-I', fileURLToPath(new URL('engines.py', import.meta.url)), name], {
    stdio: ['pipe', 'pipe', process.env.PARITY_DEBUG ? 'inherit' : 'ignore'], env: { ...process.env, TZ: 'UTC', HUDI_SPARK_JAR: `${work}/${jar}` },
  });
  const waiting = [];
  child.on('exit', (code) => {for (const { reject } of waiting.splice(0)) {reject(new Error(`${name} ended with ${code}`));}});
  createInterface({ input: child.stdout }).on('line', (line) => {
    if (!line.startsWith('answer ')) {return;}
    const { resolve, reject } = waiting.shift();
    const { rows, error } = JSON.parse(line.slice(7));
    if (error === undefined) {resolve(rows);} else {reject(new Error(`${name}: ${error}`));}
  });
  return {
    ask: (request) => new Promise((resolve, reject) => {
      waiting.push({ resolve, reject });
      child.stdin.write(`${JSON.stringify(request)}\n`);
    }),
    stop: () => {child.stdin.end();},
  };
}

const started = new Map();

/** Sends a request to `spark` or `hudi-rs`, which starts with the first one. */
export function ask(name, request) {
  if (!started.has(name)) {started.set(name, start(name));}
  return started.get(name).ask(request);
}

export function stopEngines() {
  for (const engine of started.values()) {engine.stop();}
  started.clear();
}
