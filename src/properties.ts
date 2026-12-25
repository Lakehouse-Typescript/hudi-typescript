import { corrupt } from './errors.js';
import { decodeUtf8, encodeUtf8 } from './text.js';

const escapes: Readonly<Record<string, string>> = { t: '\t', n: '\n', r: '\r', f: '\f' };

function unescape(text: string): string {
  if (!text.includes('\\')) {return text;}
  return text.replace(/\\(?:u([0-9a-fA-F]{4})|([\s\S])|$)/gu, (_, code: string | undefined, char: string | undefined) => {
    if (code !== undefined) {return String.fromCharCode(parseInt(code, 16));}
    return char === undefined ? '' : escapes[char] ?? char;
  });
}

function endsInOddBackslashes(line: string): boolean {
  let count = 0;
  for (let index = line.length - 1; index >= 0 && line[index] === '\\'; index--) {count++;}
  return count % 2 === 1;
}

/** @internal Reads a Java `.properties` file. */
export function parseProperties(bytes: Uint8Array): Map<string, string> {
  const result = new Map<string, string>();
  const lines = decodeUtf8(bytes).split(/\r\n|\n|\r/u);
  for (let index = 0; index < lines.length; index++) {
    let line = (lines[index] as string).replace(/^[ \t\f]+/u, '');
    if (line === '' || line.startsWith('#') || line.startsWith('!')) {continue;}
    while (endsInOddBackslashes(line) && index + 1 < lines.length) {
      line = line.slice(0, -1) + (lines[++index] as string).replace(/^[ \t\f]+/u, '');
    }
    const match = /^((?:\\[\s\S]|[^\\=: \t\f])*)[ \t\f]*(?:[=:][ \t\f]*)?([\s\S]*)$/u.exec(line);
    if (!match) {throw corrupt('Invalid line in a properties file');}
    result.set(unescape(match[1] ?? ''), unescape(match[2] ?? ''));
  }
  return result;
}

function escape(text: string, key: boolean): string {
  let result = '';
  for (let index = 0; index < text.length; index++) {
    const char = text[index] as string;
    const code = text.charCodeAt(index);
    if (char === ' ') {result += key || index === 0 ? '\\ ' : ' ';}
    else if (char === '\t') {result += '\\t';}
    else if (char === '\n') {result += '\\n';}
    else if (char === '\r') {result += '\\r';}
    else if (char === '\f') {result += '\\f';}
    else if ('\\=:#!'.includes(char)) {result += `\\${char}`;}
    else if (code < 0x20 || code > 0x7e) {result += `\\u${code.toString(16).toUpperCase().padStart(4, '0')}`;}
    else {result += char;}
  }
  return result;
}

const days = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

function javaDate(date: Date): string {
  const two = (value: number): string => String(value).padStart(2, '0');
  return `${days[date.getUTCDay()]} ${months[date.getUTCMonth()]} ${two(date.getUTCDate())} ${two(date.getUTCHours())}:`
    + `${two(date.getUTCMinutes())}:${two(date.getUTCSeconds())} UTC ${date.getUTCFullYear()}`;
}

/** @internal Writes a Java `.properties` file with sorted keys. */
export function formatProperties(values: ReadonlyMap<string, string>, comment: string, now = new Date()): Uint8Array {
  const lines = [...values].sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0)
    .map(([key, value]) => `${escape(key, true)}=${escape(value, false)}`);
  return encodeUtf8(`#${comment}\n#${javaDate(now)}\n${lines.join('\n')}\n`);
}

const crcTable = /* @__PURE__ */ (() => {
  const table = new Uint32Array(256);
  for (let index = 0; index < 256; index++) {
    let value = index;
    for (let bit = 0; bit < 8; bit++) {value = value & 1 ? value >>> 1 ^ 0xedb88320 : value >>> 1;}
    table[index] = value >>> 0;
  }
  return table;
})();

/** @internal */
export function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff;
  for (let index = 0; index < bytes.length; index++) {
    crc = crc >>> 8 ^ (crcTable[(crc ^ (bytes[index] as number)) & 255] as number);
  }
  return (crc ^ 0xffffffff) >>> 0;
}
