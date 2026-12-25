import { Buffer as NodeBuffer } from 'node:buffer';

// Buffer is much faster than TextDecoder for short strings, and absent in browsers.
const HasBuffer = typeof NodeBuffer === 'function' ? NodeBuffer : undefined;
const decoder = new TextDecoder('utf-8', { ignoreBOM: true });
const encoder = new TextEncoder();
const asciiLimit = 24;

/** @internal Decodes UTF-8 and keeps a leading byte order mark. */
export function decodeUtf8(bytes: Uint8Array, start = 0, end = bytes.length): string {
  if (end - start <= asciiLimit) {
    let text = '';
    for (let index = start; index < end; index++) {
      const byte = bytes[index] as number;
      if (byte > 127) {return decodeSlow(bytes, start, end);}
      text += String.fromCharCode(byte);
    }
    return text;
  }
  return decodeSlow(bytes, start, end);
}

function decodeSlow(bytes: Uint8Array, start: number, end: number): string {
  if (HasBuffer) {return HasBuffer.from(bytes.buffer, bytes.byteOffset + start, end - start).toString('utf8');}
  return decoder.decode(bytes.subarray(start, end));
}

/** @internal */
export function encodeUtf8(text: string): Uint8Array {
  return encoder.encode(text);
}

/** @internal */
export function parseJson(bytes: Uint8Array): unknown {
  return JSON.parse(decodeUtf8(bytes)) as unknown;
}

/** @internal */
export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array) && !(value instanceof Map);
}

/** @internal */
export function concatBytes(parts: readonly Uint8Array[]): Uint8Array {
  let length = 0;
  for (const part of parts) {length += part.length;}
  const result = new Uint8Array(length);
  let offset = 0;
  for (const part of parts) {result.set(part, offset); offset += part.length;}
  return result;
}

/** @internal */
export function toHex(bytes: Uint8Array): string {
  let text = '';
  for (const byte of bytes) {text += byte.toString(16).padStart(2, '0');}
  return text;
}

/** @internal */
export function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.length !== right.length) {return false;}
  for (let index = 0; index < left.length; index++) {if (left[index] !== right[index]) {return false;}}
  return true;
}

/** @internal */
export function compareBytes(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index++) {
    const difference = (left[index] as number) - (right[index] as number);
    if (difference !== 0) {return difference;}
  }
  return left.length - right.length;
}

/** @internal The entries of a map from a file, whose reader may have made an object of it. */
export function entriesOf(value: unknown): [string, unknown][] {
  if (value instanceof Map) {return [...value as Map<string, unknown>];}
  return isRecord(value) ? Object.entries(value) : [];
}
