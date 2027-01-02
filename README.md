# Hudi TypeScript - Upsert rows and query snapshots in Apache Hudi

Update Apache Hudi records by key, read an earlier snapshot or follow changes since a commit. Write tables in TypeScript or JavaScript on Node.js, Bun or Deno. You can also read them in browsers, Spark or hudi-rs.

Node.js 22.15+ · [`hudi-typescript` on npm](https://www.npmjs.com/package/hudi-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Update a trip fare and query the latest prices. Install the package in a fresh directory so the example can create its own `trips` table.

```sh
npm install hudi-typescript
```

Save this as `example.mjs`. The `trips` table uses `id` to identify each trip and `ts` to choose its latest fare.

```js
import { createTable, s } from 'hudi-typescript';

const schema = s.struct({
  id: s.string(),
  city: s.string(),
  fare: s.double(),
  ts: s.long(),
});

const trips = await createTable('./trips', schema, {
  type: 'merge-on-read',
  recordKey: 'id',
  partitionBy: 'city',
  orderingFields: 'ts',
});

const first = await trips.upsert([
  { id: 'a', city: 'hanoi', fare: 4.5, ts: 1 },
  { id: 'b', city: 'paris', fare: 12, ts: 1 },
]);
const second = await first.upsert([{ id: 'a', city: 'hanoi', fare: 5, ts: 2 }]);

console.log(await second.read({ columns: ['id', 'fare'], where: 'fare < 10' }));
```

Run `node example.mjs` to get `[{ id: 'a', fare: 5 }]`. The second upsert changes the Hanoi fare from 4.5 to 5. The Paris fare is 12, so only Hanoi matches `fare < 10`.

## Command line

Run `npx hudi --help` to see available options. Run `npx hudi --version` to check the installed version.

After `example.mjs`, run `npx hudi read ./trips --limit 20` to inspect the latest fares before filtering. Compare the two cities with the one row below the cutoff in the TypeScript query.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `hudi`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `hudi` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/hudi" --version
```

## Guides

[Compare snapshots](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/GUIDE.md#compare-snapshots) · [Table maintenance](docs/guide.md) · [Spark and hudi-rs interoperability](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/parity/README.md) · [Development](https://github.com/Lakehouse-Typescript/hudi-typescript/blob/main/GUIDE.md#development)
