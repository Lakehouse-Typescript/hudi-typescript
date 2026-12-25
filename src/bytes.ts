import { corrupt } from './errors.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const lenientDecoder = new TextDecoder('utf-8', { ignoreBOM: true });

/**
 * A number that sorts like the UTF-8 bytes of the UTF-16 unit at `index`: its code point, or U+FFFD for half a surrogate
 * pair. The second unit of a pair sorts after everything, since it is only compared where the other string has no pair or
 * a pair that starts with the same unit.
 */
function utf8Rank(text: string, index: number, unit: number): number {
  if (unit < 0xd800 || unit > 0xdfff) {return unit;}
  if (unit < 0xdc00) {
    const next = text.charCodeAt(index + 1);
    return next >= 0xdc00 && next <= 0xdfff ? 0x10000 + ((unit - 0xd800) << 10) + next - 0xdc00 : 0xfffd;
  }
  const previous = text.charCodeAt(index - 1);
  return previous >= 0xd800 && previous <= 0xdbff ? 0x200000 + unit : 0xfffd;
}

/** @internal
 * Orders two strings by their UTF-8 bytes, which is how Hudi sorts record keys. JavaScript's own order differs for
 * characters outside the Basic Multilingual Plane.
 */
export function compareUtf8(a: string, b: string): number {
  const length = Math.min(a.length, b.length);
  for (let index = 0; index < length; index++) {
    const left = a.charCodeAt(index);
    const right = b.charCodeAt(index);
    if (left === right) {continue;}
    const order = utf8Rank(a, index, left) - utf8Rank(b, index, right);
    if (order !== 0) {return order;}
  }
  return a.length - b.length;
}

/** @internal Orders two byte ranges as unsigned bytes. */
export function compareBytes(
  a: Uint8Array, aStart: number, aEnd: number, b: Uint8Array, bStart: number, bEnd: number,
): number {
  const length = Math.min(aEnd - aStart, bEnd - bStart);
  for (let index = 0; index < length; index++) {
    const order = a[aStart + index]! - b[bStart + index]!;
    if (order !== 0) {return order;}
  }
  return aEnd - aStart - (bEnd - bStart);
}

/** @internal */
export function encodeUtf8(text: string): Uint8Array {
  return encoder.encode(text);
}

/** @internal Decodes UTF-8 and replaces invalid bytes only when `lenient` is set. Throws `CORRUPT_DATA` otherwise. */
export function decodeUtf8(bytes: Uint8Array, lenient = false): string {
  if (lenient) {return lenientDecoder.decode(bytes);}
  try {
    return decoder.decode(bytes);
  } catch (error) {
    throw corrupt('Text is not valid UTF-8', error);
  }
}

/** @internal Writes text as UTF-8 and returns the end offset. `target` needs three bytes per UTF-16 unit. */
export function writeUtf8(text: string, target: Uint8Array, offset: number): number {
  const length = text.length;
  for (let index = 0; index < length; index++) {
    const unit = text.charCodeAt(index);
    if (unit > 0x7f) {
      return offset + index + encoder.encodeInto(text.slice(index), target.subarray(offset + index)).written;
    }
    target[offset + index] = unit;
  }
  return offset + length;
}

const base64Alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
const base64Codes = encoder.encode(base64Alphabet);
const base64Values = new Int8Array(0x10000).fill(-1);
for (let value = 0; value < base64Codes.length; value++) {base64Values[base64Codes[value]!] = value;}

/** @internal Standard Base64 with padding, as Java's `Base64.getEncoder()` writes it. */
export function encodeBase64(bytes: Uint8Array): string {
  const text = new Uint8Array(Math.ceil(bytes.length / 3) * 4);
  let offset = 0;
  for (let index = 0; index < bytes.length; index += 3) {
    const bits = (bytes[index]! << 16) | ((bytes[index + 1] ?? 0) << 8) | (bytes[index + 2] ?? 0);
    text[offset++] = base64Codes[bits >> 18]!;
    text[offset++] = base64Codes[(bits >> 12) & 63]!;
    text[offset++] = index + 1 < bytes.length ? base64Codes[(bits >> 6) & 63]! : 0x3d;
    text[offset++] = index + 2 < bytes.length ? base64Codes[bits & 63]! : 0x3d;
  }
  return decoder.decode(text);
}

/** @internal Reads standard Base64. Padding may be missing, as in Java. Anything else throws `CORRUPT_DATA`. */
export function decodeBase64(text: string): Uint8Array {
  let length = text.length;
  if (length % 4 === 0 && text.endsWith('=')) {length -= text.endsWith('==') ? 2 : 1;}
  if (length % 4 === 1) {throw corrupt('Base64 text ends in the middle of a byte');}
  const bytes = new Uint8Array(Math.floor(length / 4) * 3 + Math.max(0, length % 4 - 1));
  const value = (index: number): number => index < length ? base64Values[text.charCodeAt(index)]! : 0;
  let offset = 0;
  for (let index = 0; index < length; index += 4) {
    const bits = (value(index) << 18) | (value(index + 1) << 12) | (value(index + 2) << 6) | value(index + 3);
    if (bits < 0) {throw corrupt(`Invalid Base64 text near character ${index}`);}
    bytes[offset++] = bits >> 16;
    if (offset < bytes.length) {bytes[offset++] = (bits >> 8) & 0xff;}
    if (offset < bytes.length) {bytes[offset++] = bits & 0xff;}
  }
  return bytes;
}
