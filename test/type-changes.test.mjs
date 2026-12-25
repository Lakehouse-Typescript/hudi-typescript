import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { createTable, MemoryStorage, s } from '../dist/index.js';

const numbers = { integer: [-2147483648, -10, -9, 0, 7, 10, 90, 2147483647], long: [-(2n ** 60n), -10n, -9n, 0n, 7n, 10n, 90n, 2n ** 60n], float: [-1e10, -2.5, 0, 0.1, 7, 10, 1e10, 2, 5], double: [-1e10, -2.5, 0, 0.1, 7, 10, 1e10, 2, 5] };
const changes = [
  ['integer', s.long()], ['integer', s.float()], ['integer', s.double()], ['integer', s.decimal(12, 2)], ['integer', s.string()],
  ['long', s.float()], ['long', s.double()], ['long', s.decimal(38, 2)], ['long', s.string()],
  ['float', s.double()], ['float', s.string()], ['float', s.decimal(38, 4)], ['double', s.string()], ['double', s.decimal(38, 4)],
  ['date', s.string(), ['1969-12-31', '1970-01-01', '2024-02-29', '9999-12-31']],
  ['string', s.date(), ['1969-12-31', '1970-01-01', '2024-02-29', '9999-12-31']],
  ['string', s.decimal(10, 2), ['-10', '-9.5', '0', '7', '10', '90']],
  ['string', s.binary(), ['', 'A', 'a', 'é', 'z', '😀']],
  ['binary', s.string(), ['', 'A', 'a', 'é', 'z', '😀'].map((value) => new TextEncoder().encode(value))],
];

const rank = (value, kind) => value instanceof Uint8Array ? Buffer.from(value).toString('latin1') : kind === 'decimal' ? Number(value) : value;
const compare = (left, right) => left < right ? -1 : Number(left > right);
const operators = { eq: (order) => order === 0, neq: (order) => order !== 0, lt: (order) => order < 0, lte: (order) => order <= 0, gt: (order) => order > 0, gte: (order) => order >= 0 };

describe('filters after a change of a type', () => {
  for (const type of ['copy-on-write', 'merge-on-read']) {
    for (const [from, to, values = numbers[from]] of changes) {
      const [{ type: wide }] = s.struct({ v: to }).fields;
      const kind = typeof wide === 'string' ? wide : wide.type;
      test(`${from} to ${kind} in a ${type} table`, async () => {
        const schema = s.struct({ id: s.string(), part: s.string(), v: s[from]().nullable() });
        const row = (v, index) => ({ id: `${index}`, part: `p${index % 3}`, v });
        const empty = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', partitionBy: 'part' });
        // Files have several values, whose order can change with the type. Some of them come from an update.
        const filled = await (await empty.append([...values.map((_, index) => row(values[0], index)), row(null, 99)])).upsert(values.map(row).slice(1));
        const table = await filled.changeColumn('v', { type: to });
        const rows = await table.read();
        assert.equal(rows.length, values.length + 1);
        assert.equal(rows.filter(({ v }) => v === null).length, 1);
        for (const { v: value } of rows.filter(({ v }) => v !== null)) {
          for (const [op, matches] of Object.entries(operators)) {
            const found = (await table.read({ where: { column: 'v', op, value } })).map(({ id }) => id).sort();
            const wanted = rows.filter(({ v }) => v !== null && matches(compare(rank(v, kind), rank(value, kind)))).map(({ id }) => id).sort();
            assert.deepEqual(found, wanted, `v ${op} ${value}`);
          }
        }
      });
    }
  }
});
