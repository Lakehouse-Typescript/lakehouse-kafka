import { randomBytes } from 'node:crypto';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { Kafka, logLevel } from 'kafkajs';

const runFile = promisify(execFile);

export async function waitFor(description, read, timeout = 90_000) {
  const deadline = Date.now() + timeout;
  let cause;
  while (Date.now() < deadline) {
    try {
      const value = await read();
      if (value) return value;
    } catch (error) {
      cause = error;
    }
    await delay(300);
  }
  throw new Error(`Timed out waiting for ${description}`, { cause });
}

async function reservePorts(count) {
  const servers = Array.from({ length: count }, () => createServer());
  try {
    return await Promise.all(servers.map(async (server) => {
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
      return server.address().port;
    }));
  } finally {
    await Promise.all(servers.filter((server) => server.listening).map(
      (server) => new Promise((resolve) => server.close(resolve)),
    ));
  }
}

function configuration(node, nodes) {
  const voters = nodes.map(({ id, controllerPort }) =>
    `${id}@127.0.0.1:${controllerPort}`).join(',');
  return [
    'process.roles=broker,controller',
    `node.id=${node.id}`,
    `controller.quorum.voters=${voters}`,
    `listeners=PLAINTEXT://127.0.0.1:${node.port},CONTROLLER://127.0.0.1:${node.controllerPort}`,
    `advertised.listeners=PLAINTEXT://127.0.0.1:${node.port}`,
    'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
    'inter.broker.listener.name=PLAINTEXT',
    'controller.listener.names=CONTROLLER',
    `log.dirs=${node.data}`,
    'offsets.topic.replication.factor=3',
    'offsets.topic.num.partitions=3',
    'transaction.state.log.replication.factor=3',
    'transaction.state.log.min.isr=2',
    'transaction.state.log.num.partitions=3',
    'min.insync.replicas=2',
    'group.initial.rebalance.delay.ms=0',
    'auto.create.topics.enable=false',
    'num.network.threads=2',
    'num.io.threads=2',
    'num.replica.fetchers=1',
    'log.cleaner.enable=false',
  ].join('\n') + '\n';
}

export async function startKafkaCluster(t, home) {
  const root = await mkdtemp(join(tmpdir(), 'lakehouse-kafka-cluster-'));
  const nodes = [];
  const bin = (name) => join(home, 'bin', name);

  async function stopBroker(id, signal = 'SIGTERM') {
    const node = nodes.find((entry) => entry.id === id);
    const child = node?.child;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, 'exit');
    child.kill(signal);
    await Promise.race([exited, delay(10_000, undefined, { ref: false })]);
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
      await exited;
    }
  }

  t.after(async () => {
    await Promise.all(nodes.map(({ id }) => stopBroker(id)));
    await rm(root, { recursive: true, force: true });
  });

  const ports = await reservePorts(6);
  for (let index = 0; index < 3; index += 1) {
    const id = index + 1;
    const directory = join(root, String(id));
    await mkdir(directory);
    await mkdir(join(directory, 'logs'));
    nodes.push({
      id,
      port: ports[index * 2],
      controllerPort: ports[index * 2 + 1],
      data: join(directory, 'data'),
      config: join(directory, 'server.properties'),
      env: {
        ...process.env,
        LOG_DIR: join(directory, 'logs'),
        KAFKA_HEAP_OPTS: '-Xms128m -Xmx384m',
        KAFKA_OPTS: '-XX:ActiveProcessorCount=2',
      },
      output: '',
    });
  }
  const clusterId = randomBytes(16).toString('base64url');
  for (const node of nodes) {
    await writeFile(node.config, configuration(node, nodes));
    await runFile(bin('kafka-storage.sh'), [
      'format', '--cluster-id', clusterId, '--config', node.config,
    ], { env: node.env, maxBuffer: 8 * 1024 * 1024 });
  }

  function startBroker(id) {
    const node = nodes.find((entry) => entry.id === id);
    if (!node) throw new Error(`Unknown broker ${id}`);
    if (node.child && node.child.exitCode === null && node.child.signalCode === null) {
      throw new Error(`Broker ${id} is already running`);
    }
    const child = spawn(bin('kafka-server-start.sh'), [node.config], {
      env: node.env, stdio: ['ignore', 'pipe', 'pipe'],
    });
    node.child = child;
    child.on('error', (error) => { node.output += String(error); });
    for (const stream of [child.stdout, child.stderr]) {
      stream.on('data', (chunk) => { node.output = (node.output + chunk).slice(-24_000); });
    }
  }

  const brokers = nodes.map(({ port }) => `127.0.0.1:${port}`);
  function diagnostics() {
    return nodes.map(({ id, output }) => {
      const important = output.split('\n')
        .filter((line) => /\b(?:WARN|ERROR|FATAL)\b|Kafka Server started/.test(line))
        .slice(-20).join('\n');
      return `Broker ${id}:\n${important || output.slice(-2000)}`;
    }).join('\n');
  }
  try {
    for (const { id } of nodes) startBroker(id);
    await waitFor('three Kafka brokers', async () => {
      const kafka = new Kafka({
        clientId: 'cluster-readiness', brokers, logLevel: logLevel.NOTHING,
        connectionTimeout: 1_500, requestTimeout: 2_000,
        retry: { retries: 1, initialRetryTime: 100, maxRetryTime: 500 },
      });
      const admin = kafka.admin();
      try {
        await admin.connect();
        const cluster = await admin.describeCluster();
        return cluster.brokers.length === 3 && cluster.controller !== null;
      } finally {
        await admin.disconnect().catch(() => {});
      }
    }, 120_000);
  } catch (error) {
    t.diagnostic(diagnostics());
    throw error;
  }
  return { brokers, startBroker, stopBroker, diagnostics };
}
