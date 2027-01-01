#!/usr/bin/env node
import { createRequire } from 'node:module';
import { realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { getHudiErrorCode, invalid } from './errors.js';
import { openTable } from './table.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'hudi-ts' || invokedName === 'hudi-typescript'
  ? invokedName
  : 'hudi';

const usage = `Usage:
  ${cliName} inspect <table> [--as-of <time>]
  ${cliName} read <table> [--columns a,b] [--where "a > 1"] [--limit 20] [--as-of <time>] [--since <time>]

inspect prints what a table is made of as JSON. read prints one JSON object per row.

Options:
  -h, --help  Show this help
  --version   Print the installed version

Example:
  ${cliName} read ./warehouse/events --limit 20`;

function jsonValue(_key: string, value: unknown): unknown {
  if (typeof value === 'bigint') {return Number.isSafeInteger(Number(value)) ? Number(value) : value.toString();}
  if (value instanceof Uint8Array) {return Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('base64');}
  if (ArrayBuffer.isView(value)) {return [...value as unknown as Iterable<unknown>];}
  if (value instanceof Map) {return [...value].map(([key, item]) => ({ key, value: item }));}
  return value;
}

/** Runs one command, and prints its result with `print`. */
export async function main(args: readonly string[], print: (text: string) => void | Promise<void>): Promise<void> {
  if (args.length === 1 && args[0] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    await print(version + '\n');
    return;
  }
  let parsed;
  try {
    parsed = parseArgs({ args: [...args], allowPositionals: true, options: {
      'columns': { type: 'string' }, 'where': { type: 'string' }, 'limit': { type: 'string' },
      'as-of': { type: 'string' }, 'since': { type: 'string' }, 'help': { type: 'boolean', short: 'h' },
    } });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw invalid(`${message.split('. To specify a positional argument')[0]}\n\n${usage}`, error);
  }
  const { values: { columns, where, limit, since, help, 'as-of': asOf }, positionals: [command, location, ...others] } = parsed;
  if (help) {return print(`${usage}\n`);}
  if (command !== 'inspect' && command !== 'read' || location === undefined || others.length > 0) {throw invalid(usage);}
  const table = await openTable(location, asOf === undefined ? {} : { asOf });
  if (command === 'inspect') {
    const [indexes, savepoints, history] = await Promise.all([table.indexes(), table.savepoints(), table.history({ limit: 20 })]);
    const { name, type, tableVersion, instant, recordKey, partitionBy, orderingFields, schema, properties } = table;
    return print(`${JSON.stringify({
      name, location: table.location, type, tableVersion, instant, recordKey, partitionBy, orderingFields, schema, indexes, savepoints, history, properties,
    }, jsonValue, 2)}\n`);
  }
  if (limit !== undefined && !/^\d+$/u.test(limit)) {throw invalid(`--limit takes a whole number, not ${limit}`);}
  const rows = table.scan({
    ...(columns !== undefined && { columns: columns.split(',').map((column) => column.trim()) }),
    ...(where !== undefined && { where }), ...(limit !== undefined && { limit: Number(limit) }), ...(since !== undefined && { since }),
  });
  for await (const row of rows) {await print(`${JSON.stringify(row, jsonValue)}\n`);}
}

/** Waits while a slow reader, such as a pager, catches up. */
function toStdout(text: string): Promise<void> | void {
  if (!process.stdout.write(text)) {return new Promise((resolve) => {process.stdout.once('drain', resolve);});}
}

function isDirectlyRun(): boolean {
  try {return process.argv[1] !== undefined && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url);} catch {return false;}
}

if (isDirectlyRun()) {
  // The reader of a pipe, such as head, can stop early.
  process.stdout.on('error', (error: NodeJS.ErrnoException) => {process.exit(error.code === 'EPIPE' ? 0 : 1);});
  main(process.argv.slice(2), toStdout).catch((error: unknown) => {
    const code = getHudiErrorCode(error);
    process.stderr.write(`${code === undefined && error instanceof Error ? error.stack ?? error.message : (error as Error).message ?? String(error)}\n`);
    process.exitCode = 1;
  });
}
