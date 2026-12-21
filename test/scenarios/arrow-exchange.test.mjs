import assert from 'node:assert/strict';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

async function importBuiltPackage(paths, exportName) {
  for (const path of paths) {
    const entry = new URL(path, import.meta.url);
    try {
      await access(entry);
      return (await import(entry.href))[exportName];
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
  }
  throw new Error(`Build the local ${exportName} package before running Arrow integration tests`);
}

const LocalTable = await importBuiltPackage([
  '../../../iceberg-typescript/dist/entrypoints/table.js',
], 'LocalTable');
const scanArrow = await importBuiltPackage([
  '../../../iceberg-typescript/dist/entrypoints/arrow.js',
], 'scanArrow');
const createTable = await importBuiltPackage([
  '../../../delta-typescript/dist/index.js',
  '../../../delta%20typescript/dist/index.js',
  '../../../delta-lake-ts/dist/index.js',
], 'createTable');

test('Iceberg Arrow batches append to Delta across package boundaries', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'lakehouse-arrow-exchange-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  let source = await LocalTable.create(join(root, 'iceberg'), {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
      {
        id: 3,
        name: 'profile',
        type: {
          type: 'struct',
          fields: [
            { id: 4, name: 'city', type: 'string', required: false },
            { id: 5, name: 'scores', type: { type: 'list', 'element-id': 6, 'element-required': false, element: 'int' }, required: true },
          ],
        },
        required: true,
      },
      { id: 7, name: 'tags', type: { type: 'map', 'key-id': 8, key: 'string', 'value-id': 9, 'value-required': false, value: 'long' }, required: false },
      { id: 10, name: 'amount', type: 'decimal(20,2)', required: false },
    ],
  }, { formatVersion: 2 });
  const expected = [
    {
      id: 9_007_199_254_740_993n,
      label: 'iceberg to delta',
      profile: { city: 'Berlin', scores: [1, null, 3] },
      tags: new Map([['priority', 7n], ['optional', null]]),
      amount: '123456789012345.67',
    },
    {
      id: 2n,
      label: null,
      profile: { city: null, scores: [] },
      tags: new Map(),
      amount: null,
    },
  ];
  source = await source.append(expected);

  const batches = await Array.fromAsync(scanArrow(source, { batchSize: 1 }));
  const destination = await createTable(join(root, 'delta'), {
    type: 'struct',
    fields: [
      { name: 'id', type: 'long', nullable: false, metadata: {} },
      { name: 'label', type: 'string', nullable: true, metadata: {} },
      {
        name: 'profile',
        type: {
          type: 'struct',
          fields: [
            { name: 'city', type: 'string', nullable: true, metadata: {} },
            { name: 'scores', type: { type: 'array', elementType: 'integer', containsNull: true }, nullable: false, metadata: {} },
          ],
        },
        nullable: false,
        metadata: {},
      },
      { name: 'tags', type: { type: 'map', keyType: 'string', valueType: 'long', valueContainsNull: true }, nullable: true, metadata: {} },
      { name: 'amount', type: 'decimal(20,2)', nullable: true, metadata: {} },
    ],
  }, { rows: [] });

  const result = await destination.appendArrowBatches(batches);
  assert.deepEqual(await result.read(), expected);
});

test('Iceberg Arrow batches evolve a Delta destination schema', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'lakehouse-arrow-evolution-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  let source = await LocalTable.create(join(root, 'iceberg'), {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  }, { formatVersion: 2 });
  const expected = { id: 9_007_199_254_740_993n, label: 'schema evolution' };
  source = await source.append([expected]);
  const [batch] = await Array.fromAsync(scanArrow(source, { batchSize: 1 }));
  assert.ok(batch);

  const destination = await createTable(join(root, 'delta'), {
    type: 'struct',
    fields: [{ name: 'id', type: 'long', nullable: false, metadata: {} }],
  }, { rows: [] });
  const updated = await destination.appendArrow(batch, {
    sourceSchema: {
      type: 'struct',
      fields: [
        { name: 'id', type: 'long', nullable: false, metadata: {} },
        { name: 'label', type: 'string', nullable: true, metadata: {} },
      ],
    },
  });

  assert.deepEqual(await updated.read(), [expected]);
  assert.deepEqual(updated.schema.fields.map(({ name }) => name), ['id', 'label']);
});
