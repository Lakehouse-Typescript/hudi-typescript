import { randomUUID } from 'node:crypto';
import { readFileSync, readlinkSync } from 'node:fs';
import { hostname } from 'node:os';
import { md5 } from './hash.js';
import { encodeUtf8, toHex } from './text.js';

let machine: string | undefined;

/** Containers can share a host name but not their process numbers, so Linux adds the boot and the process namespace. */
function machineName(): string {
  if (process.platform !== 'linux') {return hostname();}
  try {
    return `${hostname()} ${readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim()} ${readlinkSync('/proc/self/ns/pid')}`;
  } catch {return randomUUID();}
}

function machineTag(): string {
  machine ??= toHex(md5(encodeUtf8(machineName()))).slice(0, 12);
  return machine;
}

/** @internal Names this process, so that others on the machine can tell whether it still runs. */
export function processTag(): string {
  return `${process.pid}@${machineTag()}`;
}

/** @internal Whether a tag names a process of this machine that is gone. */
export function isGone(tag: string | undefined): boolean {
  const match = /^(\d+)@([0-9a-f]{12})$/u.exec(tag ?? '');
  if (!match || match[2] !== machineTag()) {return false;}
  try {
    process.kill(Number(match[1]), 0);
    return false;
  } catch (error) {
    return error instanceof Error && 'code' in error && error.code === 'ESRCH';
  }
}
