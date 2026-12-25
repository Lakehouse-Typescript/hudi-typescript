import { invalid, UnsupportedHudiFeatureError } from './errors.js';

const dot = String.raw`[^\n\r\u0085\u2028\u2029]`;
/** The end of a text, or the last line break before it. */
const lineEnd = String.raw`(?=(?:\r\n|[\n\r\u0085\u2028\u2029])?$)(?!\n(?<=\r\n))`;
/** What Java means by these. JavaScript has them too, but with more characters. */
const space = String.raw`\t\n\x0B\f\r `;
const notSpace = String.raw`\0-\x08\x0E-\x1F!-\u{10FFFF}`;
const syntax = new Set('^$\\.*+?()[]{}|/');

/**
 * @internal Translates a regular expression of Java, which is what Spark takes, to one of JavaScript. Rejects what only Java has, so that
 * a pattern never matches something else than it does in Spark.
 */
export function javaRegex(pattern: string): RegExp {
  const refuse = (what: string): Error => new UnsupportedHudiFeatureError(`The pattern ${JSON.stringify(pattern)} uses ${what}, which this package leaves to Java`);
  let source = '';
  let index = 0;
  /** An escape, inside or outside of a class. */
  const escape = (inClass: boolean): string => {
    const char = pattern[index + 1];
    if (char === undefined) {throw invalid(`The pattern ${JSON.stringify(pattern)} ends with a backslash`);}
    index += 2;
    if (char === 's' || char === 'S') {
      const range = char === 's' ? space : notSpace;
      if (inClass && (pattern[index] === '-' && pattern[index + 1] !== ']' || pattern[index - 3] === '-')) {throw refuse(`\\${char} next to a -`);}
      return inClass ? range : `[${range}]`;
    }
    if ('dDwWtnrf'.includes(char)) {return `\\${char}`;}
    const digits = char === 'x' ? /^[0-9A-Fa-f]{2}/u.exec(pattern.slice(index)) : char === 'u' ? /^[0-9A-Fa-f]{4}/u.exec(pattern.slice(index)) : undefined;
    if (digits) {
      index += digits[0].length;
      return `\\${char}${digits[0]}`;
    }
    if (/[A-Za-z0-9]/u.test(char)) {throw refuse(`\\${char}`);}
    return syntax.has(char) || char === '-' && inClass ? `\\${char}` : char;
  };
  const characterClass = (): string => {
    let text = '[';
    index++;
    if (pattern[index] === '^') {text += '^'; index++;}
    for (let first = true; ; first = false) {
      const char = pattern[index];
      if (char === undefined) {throw invalid(`The pattern ${JSON.stringify(pattern)} has an open [`);}
      if (char === ']' && !first) {index++; return `${text}]`;}
      if (char === '\\') {text += escape(true); continue;}
      if (char === '[' || char === ']' || char === '&' && pattern[index + 1] === '&') {throw refuse('a class within a class');}
      text += char;
      index++;
    }
  };
  while (index < pattern.length) {
    const char = pattern[index] as string;
    if (char === '\\') {source += escape(false); continue;}
    if (char === '[') {source += characterClass(); continue;}
    if (char === '(' && pattern[index + 1] === '?' && !/^\(\?(?::|=|!|<[=!]|<[A-Za-z][A-Za-z0-9]*>)/u.test(pattern.slice(index))) {throw refuse('a group with flags');}
    index++;
    if (char === '.') {source += dot;}
    else if (char === '$') {source += lineEnd;}
    else {source += char === ']' || char === '}' && !/\{\d+(?:,\d*)?\}$/u.test(pattern.slice(0, index)) ? `\\${char}` : char;}
    if ('*+?}'.includes(char) && pattern[index] === '+') {throw refuse('a quantifier that gives nothing back');}
  }
  try {return new RegExp(source, 'gu');} catch (error) {throw invalid(`${JSON.stringify(pattern)} is not a regular expression`, error);}
}

/** @internal Compiles the replacement of Java's `Matcher.appendReplacement`, in which `$1` stands for a group and a backslash takes the meaning away. */
export function javaReplacement(text: string): (match: RegExpExecArray) => string {
  const parts: (string | number)[] = [];
  const groups: { at: number; digits: string }[] = [];
  for (let index = 0; index < text.length; index++) {
    const char = text[index] as string;
    if (char === '\\') {
      if (++index === text.length) {throw invalid(`The replacement ${JSON.stringify(text)} ends with a backslash`);}
      parts.push(text[index] as string);
    } else if (char === '$') {
      const digits = /^\d+/u.exec(text.slice(index + 1))?.[0];
      if (digits === undefined) {throw new UnsupportedHudiFeatureError(`The replacement ${JSON.stringify(text)} has a $ without the number of a group`);}
      groups.push({ at: parts.push(digits) - 1, digits });
      index += digits.length;
    } else {parts.push(char);}
  }
  const isGroup = new Map(groups.map(({ at, digits }) => [at, digits]));
  return (match) => parts.map((part, at) => {
    const digits = isGroup.get(at);
    if (digits === undefined) {return part;}
    // As many digits as there are groups for. The rest is text.
    let length = 1;
    if (Number(digits[0]) >= match.length) {throw invalid(`The replacement ${JSON.stringify(text)} names a group that the pattern does not have`);}
    while (length < digits.length && Number(digits.slice(0, length + 1)) < match.length) {length++;}
    return `${match[Number(digits.slice(0, length))] ?? ''}${digits.slice(length)}`;
  }).join('');
}
