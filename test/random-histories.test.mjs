import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';

const schema = s.struct({ id: s.string(), city: s.string(), n: s.integer().nullable(), ts: s.long(), note: s.string().nullable() });

/** Numbers that are the same in every run. */
function dice(seed) {
  let state = seed * 7919 + 13;
  const roll = (sides) => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    return Math.floor(state / 65_536) % sides;
  };
  return { roll, pick: (list) => list[roll(list.length)] };
}

/** Changes a table and a plain list of rows in the same way, and compares them after each step. Many rows share their key. */
async function live(seed, steps) {
  const { roll, pick } = dice(seed);
  const type = pick(['copy-on-write', 'merge-on-read', 'merge-on-read']);
  const isPartitioned = roll(2) === 0;
  const byTime = roll(2) === 0;
  const repeats = roll(2) === 0;
  const settings = { 'hoodie.parquet.small.file.limit': pick([0, 104_857_600]), 'hoodie.write.record.positions': roll(4) > 0, 'hoodie.metadata.enable': roll(4) > 0 };
  const storage = new MemoryStorage();
  let table = await createTable(storage, schema, {
    type, recordKey: 'id', ...isPartitioned && { partitionBy: 'city' }, ...byTime && { orderingFields: 'ts' }, recordIndex: !repeats && settings['hoodie.metadata.enable'] && roll(3) === 0, changeDataCapture: roll(3) === 0, ...settings,
  });
  let rows = [];
  let serial = 0;
  const log = [`${type} partitioned=${isPartitioned} byTime=${byTime} repeats=${repeats} ${JSON.stringify(settings)}`];
  const next = (id = `k${roll(12)}`) => ({ id, city: isPartitioned && !repeats ? 'xy'[Number(id.slice(1)) % 2] : pick(['x', 'y']), n: roll(5) === 0 ? null : serial++, ts: BigInt(roll(20)), note: pick([null, '', 'ü']) });
  const same = (left, right) => left.id === right.id && (!isPartitioned || left.city === right.city);
  const wins = (older, newer) => !byTime || newer.ts >= older.ts;
  const some = () => Array.from({ length: 1 + roll(8) }, () => next());
  const operations = {
    async append() {
      const added = repeats ? some() : [next(`n${serial}${roll(10)}`)];
      table = await table.append(added);
      rows.push(...added);
    },
    async upsert() {
      const latest = [];
      const given = some();
      for (const row of given) {
        const at = latest.findIndex((one) => same(one, row));
        if (at < 0) {latest.push(row);} else if (wins(latest[at], row)) {latest[at] = row;}
      }
      table = await table.upsert(given);
      for (const row of latest) {
        if (rows.some((one) => same(one, row))) {rows = rows.map((one) => same(one, row) && wins(one, row) ? row : one);} else {rows.push(row);}
      }
    },
    async update() {
      const [part, up] = [2 + roll(3), BigInt(roll(5) - 1)];
      const isWanted = ({ n }) => n !== null && n % part === 0;
      table = await table.update({ where: isWanted, values: ({ ts }) => ({ ts: ts + up, note: 'changed' }) });
      rows = rows.map((row) => isWanted(row) ? { ...row, ts: row.ts + up, note: 'changed' } : row);
    },
    async remove() {
      const n = roll(serial + 1);
      table = await table.delete({ where: `n between ${n} and ${n + 2}` });
      rows = rows.filter((row) => row.n === null || row.n < n || row.n > n + 2);
    },
    async removeKeys() {
      const keys = [`k${roll(12)}`, `k${roll(12)}`];
      table = await table.delete({ keys });
      rows = rows.filter(({ id }) => !keys.includes(id));
    },
    async overwrite() {
      const added = [next(`o${serial}`)];
      table = await table.overwrite(added, { partitions: 'written' });
      rows = [...rows.filter(({ city }) => isPartitioned && city !== added[0].city), ...added];
    },
    async compact() {if (type === 'merge-on-read') {table = await table.compact();}},
    async cluster() {table = await table.cluster({ by: pick([undefined, 'n', ['city', 'ts']]) });},
    async clean() {table = await table.clean({ retainCommits: 3 });},
  };
  const text = (list) => list.map(({ id, city, n, ts, note }) => `${id} ${city} ${n} ${ts} ${note}`).sort();
  const states = [];
  for (let step = 0; step < steps; step++) {
    const name = pick([...Object.keys(operations), 'append', 'upsert', 'upsert', 'update', 'remove']);
    log.push(name);
    const told = `seed ${seed}\n${log.join('\n')}`;
    try {await operations[name]();} catch (error) {throw new Error(`${told} failed`, { cause: error });}
    assert.deepEqual(text(await (await openTable(storage)).read()), text(rows), told);
    if (table.instant) {
      states.push([table.instant, text(rows)]);
      assert.deepEqual(text(await table.read({ where: 'n > 3 and n < 30' })), text(rows.filter(({ n }) => n > 3 && n < 30)), told);
    }
  }
  for (const [instant, expected] of states) {
    const found = await table.asOf(instant).then((then) => then.read()).catch((error) => {
      if (error.code !== 'SNAPSHOT_UNAVAILABLE') {throw error;}
    });
    if (found) {assert.deepEqual(text(found), expected, `seed ${seed} at ${instant}\n${log.join('\n')}`);}
  }
}

const seeds = Number(process.env.SEEDS ?? 24);
for (let first = 1; first <= 4; first++) {
  test(`random histories give the same rows as a plain list: ${first} of 4`, async () => {
    for (let seed = first; seed <= seeds; seed += 4) {await live(seed, 14);}
  });
}
