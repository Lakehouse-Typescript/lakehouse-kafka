import assert from 'node:assert/strict';
import { access, mkdtemp, readFile, readdir, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

async function importBuiltPackage(paths, exportName) {
  for (const path of paths) {
    const entry = new URL(path, import.meta.url);
    try {
      await access(entry);
      return { value: (await import(entry.href))[exportName], entry };
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
  }
  throw new Error(`Build the local ${exportName} package before running the Arrow soak`);
}

async function packageVersion(entry) {
  for (const relativePath of ['../package.json', '../../package.json']) {
    try {
      const metadata = JSON.parse(await readFile(new URL(relativePath, entry), 'utf8'));
      if (typeof metadata.version === 'string') return metadata.version;
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
  }
  throw new Error(`Package metadata was not found for ${entry.href}`);
}

function positiveInteger(value, name) {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new Error(`${name} must be a positive safe integer`);
  }
  return parsed;
}

const iterations = positiveInteger(
  process.env.LAKEHOUSE_ARROW_SOAK_ITERATIONS ?? '100',
  'LAKEHOUSE_ARROW_SOAK_ITERATIONS',
);
const boundedIterations = positiveInteger(
  process.env.LAKEHOUSE_ARROW_SOAK_BOUNDED_ITERATIONS ?? String(iterations),
  'LAKEHOUSE_ARROW_SOAK_BOUNDED_ITERATIONS',
);
const root = await mkdtemp(join(tmpdir(), 'lakehouse-arrow-soak-'));
const sourceRows = 1024;
const batchSize = 128;
let completedIterations = 0;
let completedBoundedIterations = 0;
let lastVerifiedRowCount = 0;
let phase = 'loading packages';
const growingMemorySamples = [];
const boundedMemorySamples = [];
const versions = { iceberg: null, delta: null };

function sampleMemory(samples, iteration) {
  globalThis.gc?.();
  const { rss, heapUsed } = process.memoryUsage();
  samples.push({
    iteration,
    rssMiB: Number((rss / 1_048_576).toFixed(1)),
    heapMiB: Number((heapUsed / 1_048_576).toFixed(1)),
  });
}

async function measureTableStorage(directory) {
  const totals = {
    files: 0,
    bytes: 0,
    parquetFiles: 0,
    parquetBytes: 0,
    logFiles: 0,
    logBytes: 0,
  };

  async function visit(path, insideLog) {
    for (const entry of await readdir(path, { withFileTypes: true })) {
      const entryPath = join(path, entry.name);
      if (entry.isDirectory()) {
        await visit(entryPath, insideLog || entry.name === '_delta_log');
      } else if (entry.isFile()) {
        const bytes = (await stat(entryPath)).size;
        totals.files++;
        totals.bytes += bytes;
        if (entry.name.endsWith('.parquet')) {
          totals.parquetFiles++;
          totals.parquetBytes += bytes;
        }
        if (insideLog) {
          totals.logFiles++;
          totals.logBytes += bytes;
        }
      }
    }
  }

  await visit(directory, false);
  return totals;
}

try {
  const LocalTablePackage = await importBuiltPackage([
    '../../iceberg-typescript/dist/entrypoints/table.js',
  ], 'LocalTable');
  const scanArrowPackage = await importBuiltPackage([
    '../../iceberg-typescript/dist/entrypoints/arrow.js',
  ], 'scanArrow');
  const createTablePackage = await importBuiltPackage([
    '../../delta-typescript/dist/index.js',
    '../../delta%20typescript/dist/index.js',
    '../../delta-lake-ts/dist/index.js',
  ], 'createTable');
  versions.iceberg = await packageVersion(LocalTablePackage.entry);
  versions.delta = await packageVersion(createTablePackage.entry);

  let source = await LocalTablePackage.value.create(join(root, 'iceberg'), {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'label', type: 'string', required: false },
    ],
  }, { formatVersion: 2 });
  source = await source.append(Array.from({ length: sourceRows }, (_, id) => ({ id: BigInt(id), label: `record-${id}` })));
  const batches = await Array.fromAsync(scanArrowPackage.value(source, { batchSize }));
  const deltaSchema = {
    type: 'struct',
    fields: [
      { name: 'id', type: 'long', nullable: false, metadata: {} },
      { name: 'label', type: 'string', nullable: true, metadata: {} },
    ],
  };

  phase = 'running fixed-size repetitions';
  const boundedSampleInterval = Math.max(1, Math.floor(boundedIterations / 10));
  sampleMemory(boundedMemorySamples, 0);
  async function writeBoundedTable(iteration) {
    const path = join(root, 'bounded', String(iteration));
    try {
      let destination = await createTablePackage.value(path, deltaSchema, { rows: [] });
      destination = await destination.appendArrowBatches(batches);
      let rowCount = 0;
      for await (const batch of destination.scanColumnar({ columns: ['id'], batchSize: 4096 })) {
        rowCount += batch.rowCount;
      }
      assert.equal(rowCount, sourceRows);
      return rowCount;
    } finally {
      await rm(path, { recursive: true, force: true });
    }
  }
  for (let iteration = 1; iteration <= boundedIterations; iteration++) {
    await writeBoundedTable(iteration);
    completedBoundedIterations = iteration;
    if (iteration % boundedSampleInterval === 0 || iteration === boundedIterations) {
      sampleMemory(boundedMemorySamples, iteration);
    }
  }

  phase = 'running growing-table writes';
  const growingPath = join(root, 'delta-growing');
  let destination = await createTablePackage.value(growingPath, deltaSchema, { rows: [] });
  sampleMemory(growingMemorySamples, 0);

  const sampleInterval = Math.max(1, Math.floor(iterations / 10));
  for (let iteration = 1; iteration <= iterations; iteration++) {
    destination = await destination.appendArrowBatches(batches);
    completedIterations = iteration;
    if (iteration % sampleInterval === 0 || iteration === iterations) {
      sampleMemory(growingMemorySamples, iteration);
    }
  }

  phase = 'verifying growing-table row count';
  for await (const batch of destination.scanColumnar({ columns: ['id'], batchSize: 4096 })) {
    lastVerifiedRowCount += batch.rowCount;
  }
  assert.equal(lastVerifiedRowCount, sourceRows * iterations);
  const growingStorage = await measureTableStorage(growingPath);
  console.log(JSON.stringify({
    status: 'passed',
    runtime: process.version,
    versions,
    workload: {
      sourceRows,
      batchSize,
      growingTable: { iterations, rowsWritten: lastVerifiedRowCount, storage: growingStorage },
      fixedSize: { iterations: boundedIterations, rowsPerTable: sourceRows, rowsWritten: sourceRows * boundedIterations },
    },
    memory: {
      sampledAfterGarbageCollection: typeof globalThis.gc === 'function',
      growingTable: growingMemorySamples,
      fixedSize: boundedMemorySamples,
    },
  }, null, 2));
} catch (error) {
  console.error(JSON.stringify({
    status: 'failed',
    runtime: process.version,
    versions,
    phase,
    workload: {
      growingTable: { iterations, completedIterations, rowsVerified: lastVerifiedRowCount },
      fixedSize: { iterations: boundedIterations, completedIterations: completedBoundedIterations },
      sourceRows,
      batchSize,
    },
    memory: { growingTable: growingMemorySamples, fixedSize: boundedMemorySamples },
    error: { name: error?.name, message: error?.message, stack: error?.stack },
  }, null, 2));
  process.exitCode = 1;
} finally {
  await rm(root, { recursive: true, force: true });
}
