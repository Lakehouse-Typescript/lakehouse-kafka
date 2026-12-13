import { execFileSync } from 'node:child_process';
import {
  mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const consumer = mkdtempSync(join(tmpdir(), 'lakehouse-published-consumer-'));
const artifacts = join(consumer, 'artifacts');
const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';
const deltaVersion = process.env.PUBLISHED_DELTA_VERSION ?? '0.3.0';
const icebergVersion = process.env.PUBLISHED_ICEBERG_VERSION ?? '0.8.0';
const sqlVersion = process.env.PUBLISHED_SQL_VERSION ?? '0.7.0';
const catalogVersion = process.env.PUBLISHED_CATALOG_VERSION ?? '0.6.1';

try {
  mkdirSync(artifacts, { recursive: true });
  const report = execFileSync(npm, [
    'pack', '--json', '--pack-destination', artifacts,
  ], {
    cwd: root, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'],
  });
  const [{ filename }] = JSON.parse(report);
  const archive = join(artifacts, filename);
  const dependencies = {
    '@opentelemetry/api': '1.10.0',
    'delta-typescript': deltaVersion,
    'iceberg-catalog': catalogVersion,
    'iceberg-sql': sqlVersion,
    'iceberg-typescript': icebergVersion,
    'kafka-platform': '0.1.0',
    kafkajs: '2.2.4',
  };
  writeFileSync(join(consumer, 'package.json'), `${JSON.stringify({
    private: true,
    type: 'module',
    dependencies,
  }, null, 2)}\n`);
  execFileSync(npm, [
    'install', '--omit=optional', '--no-audit', '--no-fund', archive,
  ], { cwd: consumer, stdio: 'inherit' });

  const smoke = readFileSync(join(root, 'test/published-consumer.mjs'));
  const smokePath = join(consumer, 'published-consumer.mjs');
  writeFileSync(smokePath, smoke);
  execFileSync(process.execPath, [smokePath], {
    cwd: consumer, stdio: 'inherit',
  });
} finally {
  rmSync(consumer, { recursive: true, force: true });
}
