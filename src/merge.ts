import { UnsupportedHudiFeatureError } from './errors.js';
import type { DeleteEntry } from './log-format.js';
import { columnPath, Ordering } from './ordering.js';
import type { ColumnPath } from './ordering.js';
import type { HudiField } from './schema.js';
import { IS_DELETED_FIELD, OPERATION_FIELD } from './schema.js';
import type { MergeRules } from './table-config.js';
import { bytesEqual, decodeUtf8 } from './text.js';
import { defaultValue } from './values.js';

/** @internal A change to one key, taken from a log file. */
export interface Change {
  /** The row's values. Null for a delete that carries none. */
  readonly values: unknown[] | null;
  readonly deleted: boolean;
  readonly ordering: unknown;
  /** Set for updates that hold only some columns: whether each column has a value. */
  readonly present?: readonly boolean[] | undefined;
}

/** Merges two rows with the same key. Returning undefined deletes the row. */
export type CustomMerge = (older: unknown[] | undefined, newer: unknown[] | undefined) => unknown[] | undefined;

type FillGap = (value: unknown, column: number) => boolean;

/** @internal The operations of `_hoodie_operation` that take a row away: a delete, and the old side of an update. */
const removals = new Set(['D', '-U']);

/** @internal Applies a table's merge rules to rows with a fixed list of columns. */
export class Merger {
  private readonly ordering: Ordering;
  private readonly orderingSlots: readonly ColumnPath[];
  private readonly deletedSlot: number;
  private readonly operationSlot: number;
  private readonly customSlot: number;
  private readonly isGap: FillGap | undefined;
  private partialSeen = false;

  constructor(private readonly rules: MergeRules, readonly columns: readonly HudiField[], private readonly custom?: CustomMerge) {
    const slotOf = (name: string): number => columns.findIndex((column) => column.name === name);
    this.orderingSlots = rules.mode === 'event-time' ? rules.orderingFields.flatMap((name) => columnPath(columns, name) ?? []) : [];
    this.ordering = new Ordering(this.orderingSlots.map(({ type }) => type));
    this.deletedSlot = slotOf(IS_DELETED_FIELD);
    this.operationSlot = slotOf(OPERATION_FIELD);
    this.customSlot = rules.deleted ? slotOf(rules.deleted.field) : -1;
    this.isGap = gapTest(rules, columns);
    if (rules.mode === 'custom' && !custom) {
      throw new UnsupportedHudiFeatureError(`The table merges rows with ${rules.custom ?? 'its own class'}. Pass a merge function to read it`);
    }
  }

  /** Whether rows can say about themselves that they are deletes. */
  get marksDeletes(): boolean {return this.deletedSlot >= 0 || this.operationSlot >= 0 || this.customSlot >= 0;}

  /** Columns that merging needs besides the ones a reader asked for. */
  static requiredColumns(rules: MergeRules): string[] {
    return [
      ...(rules.mode === 'event-time' ? rules.orderingFields : []), IS_DELETED_FIELD, OPERATION_FIELD,
      ...(rules.deleted ? [rules.deleted.field] : []),
    ];
  }

  /** A row from a data block. */
  row(values: unknown[], present?: readonly boolean[]): Change {
    if (present) {this.partialSeen = true;}
    return { values, deleted: this.isDelete(values), ordering: this.ordering.of(values, this.orderingSlots), present };
  }

  delete(entry: DeleteEntry): Change {
    return { values: null, deleted: true, ordering: this.ordering.ofDelete(entry.ordering) };
  }

  private isDelete(values: readonly unknown[]): boolean {
    if (this.deletedSlot >= 0) {
      const flag = values[this.deletedSlot];
      if (flag === true || flag === 'true') {return true;}
    }
    if (this.operationSlot >= 0 && removals.has(String(values[this.operationSlot]))) {return true;}
    if (this.customSlot < 0) {return false;}
    const marker = values[this.customSlot];
    return marker !== null && marker !== undefined && String(marker) === this.rules.deleted?.marker;
  }

  /** The change that is left when a newer one follows an older one. */
  combine(older: Change | undefined, newer: Change): Change {
    if (!older) {return newer;}
    if (this.rules.mode === 'custom') {return this.combineCustom(older, newer);}
    if (this.rules.mode === 'commit-time') {return this.fill(newer, older);}
    const { ordering } = this;
    const newerWins = newer.deleted && ordering.isMissing(newer.ordering)
      // Where the older delete has no ordering, a plain row brings the key back, and a further delete changes nothing.
      || older.deleted && ordering.isMissing(older.ordering)
      || ordering.compare(newer.ordering, older.ordering) >= 0;
    return newerWins ? this.fill(newer, older) : this.fill(older, newer);
  }

  private combineCustom(older: Change, newer: Change): Change {
    const values = this.custom?.(older.deleted ? undefined : older.values ?? undefined, newer.deleted ? undefined : newer.values ?? undefined);
    if (values === undefined) {return { values: null, deleted: true, ordering: newer.ordering };}
    return { values, deleted: false, ordering: this.ordering.of(values, this.orderingSlots) };
  }

  /** Applies a change to the row in the base file. Null when the row goes away. */
  apply(base: unknown[], change: Change): unknown[] | null {
    const result = this.combine({ values: base, deleted: false, ordering: this.ordering.of(base, this.orderingSlots) }, change);
    return result.deleted ? null : result.values;
  }

  /** Takes the values that the winning change lacks from the other one. */
  private fill(winner: Change, other: Change): Change {
    if (winner.deleted || !winner.values || !other.values || other.deleted) {return winner;}
    const { present } = winner;
    if (present) {
      const values = winner.values.map((value, column) => present[column] ? value : (other.values as unknown[])[column]);
      const known = other.present && present.map((own, column) => own || (other.present as readonly boolean[])[column] === true);
      return { ...winner, values, present: known };
    }
    const { isGap } = this;
    if (!isGap || this.partialSeen) {return winner;}
    let values: unknown[] | undefined;
    for (const [column, value] of winner.values.entries()) {
      if (!isGap(value, column)) {continue;}
      values ??= winner.values.slice();
      values[column] = other.values[column];
    }
    return values ? { ...winner, values } : winner;
  }
}

function gapTest({ partial, unavailable }: MergeRules, columns: readonly HudiField[]): FillGap | undefined {
  if (partial === 'ignore-defaults') {
    const defaults = columns.map(({ default: json, type }) => defaultValue(json, type));
    return (value, column) => {
      const own = defaults[column];
      return value === own || value instanceof Uint8Array && own instanceof Uint8Array && bytesEqual(value, own);
    };
  }
  if (partial === 'fill-unavailable' && unavailable !== undefined) {
    const texts = columns.map(({ type }) => type === 'string' || type === 'binary');
    return (value, column) => texts[column] === true
      && (value === unavailable || value instanceof Uint8Array && decodeUtf8(value) === unavailable);
  }
  return undefined;
}
