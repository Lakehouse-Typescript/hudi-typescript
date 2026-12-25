import { invalid } from './errors.js';
import type { Predicate } from './predicate.js';

type Token =
  | { readonly kind: 'name' | 'text' | 'number' | 'symbol'; readonly text: string; readonly at: number }
  | { readonly kind: 'end'; readonly text: ''; readonly at: number };

const tokenPattern = /\s*(?:(`(?:[^`]|``)*`|[\p{L}_][\p{L}\p{N}_]*)|('(?:[^']|'')*')|([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)|(<>|<=|>=|!=|==|[=<>(),.]))/yu;

function tokenize(source: string): Token[] {
  const tokens: Token[] = [];
  const end = source.trimEnd().length;
  tokenPattern.lastIndex = 0;
  while (tokenPattern.lastIndex < end) {
    const at = tokenPattern.lastIndex;
    const match = tokenPattern.exec(source);
    if (!match) {throw invalid(`The filter has something unexpected at "${source.slice(at).trim().slice(0, 20)}"`);}
    const [, name, text, number, symbol = ''] = match;
    if (name !== undefined) {tokens.push({ kind: 'name', text: name, at });}
    else if (text !== undefined) {tokens.push({ kind: 'text', text: text.slice(1, -1).replaceAll("''", "'"), at });}
    else if (number !== undefined) {tokens.push({ kind: 'number', text: number, at });}
    else {tokens.push({ kind: 'symbol', text: symbol, at });}
  }
  tokens.push({ kind: 'end', text: '', at: end });
  return tokens;
}

const comparisons = { '=': 'eq', '==': 'eq', '!=': 'neq', '<>': 'neq', '<': 'lt', '<=': 'lte', '>': 'gt', '>=': 'gte' } as const;
const mirrored = { eq: 'eq', neq: 'neq', lt: 'gt', lte: 'gte', gt: 'lt', gte: 'lte' } as const;
type Comparison = keyof typeof mirrored;

const reserved = new Set(['and', 'or', 'not', 'in', 'is', 'like', 'between', 'null', 'true', 'false']);
const maxDepth = 200;

class FilterParser {
  private readonly tokens: readonly Token[];
  private position = 0;
  private depth = 0;

  constructor(private readonly source: string) {
    this.tokens = tokenize(source);
  }

  parse(): Predicate {
    const result = this.any();
    if (this.next.kind !== 'end') {throw this.unexpected();}
    return result;
  }

  private get next(): Token {
    return this.tokens[Math.min(this.position, this.tokens.length - 1)] as Token;
  }

  private unexpected(): Error {
    const { kind, at } = this.next;
    return invalid(kind === 'end' ? 'The filter ends too early' : `The filter has something unexpected at "${this.source.slice(at).trim().slice(0, 20)}"`);
  }

  private word(...words: string[]): boolean {
    const { kind, text } = this.next;
    if (kind !== 'name' || !words.includes(text.toLowerCase())) {return false;}
    this.position++;
    return true;
  }

  private symbol(symbol: string): boolean {
    if (this.next.kind !== 'symbol' || this.next.text !== symbol) {return false;}
    this.position++;
    return true;
  }

  private expect(found: boolean): void {
    if (!found) {throw this.unexpected();}
  }

  private any(): Predicate {
    if (++this.depth > maxDepth) {throw invalid('The filter is nested too deeply');}
    const items = [this.all()];
    while (this.word('or')) {items.push(this.all());}
    this.depth--;
    return items.length === 1 ? items[0] as Predicate : { op: 'or', predicates: items };
  }

  private all(): Predicate {
    const items = [this.not()];
    while (this.word('and')) {items.push(this.not());}
    return items.length === 1 ? items[0] as Predicate : { op: 'and', predicates: items };
  }

  private not(): Predicate {
    let negated = false;
    while (this.word('not')) {negated = !negated;}
    const item = this.term();
    return negated ? { op: 'not', predicate: item } : item;
  }

  private term(): Predicate {
    if (this.symbol('(')) {
      const inner = this.any();
      this.expect(this.symbol(')'));
      return inner;
    }
    if (this.startsLiteral()) {
      const value = this.literal();
      const op = this.comparison();
      if (!op) {throw this.unexpected();}
      return { column: this.column(), op: mirrored[op], value };
    }
    return this.condition(this.column());
  }

  private condition(column: string): Predicate {
    const op = this.comparison();
    if (op) {return { column, op, value: this.literal() };}
    if (this.word('is')) {
      const negated = this.word('not');
      if (this.word('null')) {return { column, op: negated ? 'not-null' : 'is-null' };}
      this.expect(this.word('nan'));
      return { column, op: negated ? 'not-nan' : 'is-nan' };
    }
    const negated = this.word('not');
    if (this.word('in')) {
      this.expect(this.symbol('('));
      const values = [this.literal()];
      while (this.symbol(',')) {values.push(this.literal());}
      this.expect(this.symbol(')'));
      return { column, op: negated ? 'not-in' : 'in', values };
    }
    if (this.word('like')) {
      const { kind, text } = this.next;
      this.expect(kind === 'text');
      this.position++;
      return { column, op: negated ? 'not-like' : 'like', value: text };
    }
    if (this.word('between')) {
      const from = this.literal();
      this.expect(this.word('and'));
      const range: Predicate = { op: 'and', predicates: [{ column, op: 'gte', value: from }, { column, op: 'lte', value: this.literal() }] };
      return negated ? { op: 'not', predicate: range } : range;
    }
    if (negated) {throw this.unexpected();}
    return { column, op: 'eq', value: true };
  }

  private comparison(): Comparison | undefined {
    const { kind, text } = this.next;
    if (kind !== 'symbol' || !Object.hasOwn(comparisons, text)) {return undefined;}
    this.position++;
    return comparisons[text as keyof typeof comparisons];
  }

  private column(): string {
    const parts: string[] = [];
    do {
      const { kind, text } = this.next;
      if (kind !== 'name' || reserved.has(text.toLowerCase())) {throw this.unexpected();}
      parts.push(text.startsWith('`') ? text.slice(1, -1).replaceAll('``', '`') : text);
      this.position++;
    } while (this.symbol('.'));
    return parts.join('.');
  }

  private startsLiteral(): boolean {
    const { kind, text } = this.next;
    if (kind === 'text' || kind === 'number') {return true;}
    const word = kind === 'name' ? text.toLowerCase() : '';
    return word === 'null' || (word === 'true' || word === 'false' || word === 'date' || word === 'timestamp') && this.followsLiteral(word);
  }

  /** `date` and `timestamp` are also good names for columns. */
  private followsLiteral(word: string): boolean {
    const following = this.tokens[this.position + 1];
    return word === 'true' || word === 'false' || following?.kind === 'text';
  }

  private literal(): unknown {
    if (!this.startsLiteral()) {throw this.unexpected();}
    const { kind, text } = this.next;
    this.position++;
    if (kind === 'text') {return text;}
    if (kind === 'number') {return numberValue(text);}
    switch (text.toLowerCase()) {
      case 'true': return true;
      case 'false': return false;
      case 'null': return null;
      default: {
        const value = this.next.text;
        this.position++;
        return value;
      }
    }
  }
}

/** Numbers that a double cannot hold stay text, which the column's type then decides on. */
function numberValue(text: string): unknown {
  const value = Number(text);
  if (/^[+-]?\d+$/u.test(text)) {return Number.isSafeInteger(value) ? value : BigInt(text.replace('+', ''));}
  return text.replace(/^[+-]?0*|\D/gu, '').length <= 15 ? value : text;
}

/** @internal Reads a SQL condition. */
export function parseFilter(source: string): Predicate {
  return new FilterParser(source).parse();
}
