# Local Kafka to Iceberg and Delta

This guide runs a local Kafka broker, an Iceberg REST catalog, and a Node.js
consumer that writes each Kafka record to Iceberg and Delta Lake. Use Node.js
24 or later for the Delta package.

## Start the local services

From the OpenSource workspace root, choose the host directory that will hold
the catalog database and Iceberg warehouse, then start the local stack:

```sh
export LAKEHOUSE_LOCAL_DATA="$PWD/iceberg-catalog/.local-stack"
export ICEBERG_BEARER_TOKEN=local-lakehouse-token
mkdir -p "$LAKEHOUSE_LOCAL_DATA"
docker compose -f iceberg-catalog/compose.local-stack.yaml up --build -d
```

The stack builds `kafka-platform` from the current checkout and starts the
SQLite-backed Iceberg catalog. Kafka is available at `127.0.0.1:9092` and the
catalog at `http://127.0.0.1:8181`. The catalog sees the warehouse at the same
absolute path as the host, so `allowLocalFileIO: true` can open the table files
from the application below. Kafka keeps its log in a named Docker volume; the
catalog database and warehouse stay in `iceberg-catalog/.local-stack`.

Stop the services while keeping their data with:

```sh
docker compose -f iceberg-catalog/compose.local-stack.yaml down
```

## Install the packages

Create an application directory and install the packages used by the example:

```sh
mkdir lakehouse-local
cd lakehouse-local
npm init -y
npm install lakehouse-kafka kafka-platform \
  iceberg-typescript delta-typescript
```

For maintainers with both repositories checked out, run
`npm run typecheck:kafka:local` from the lakehouse package root. It builds the
sibling `kafka-platform` checkout and checks the adapter types against its
current declarations. The regular `typecheck:kafka` target checks the installed
Kafka Platform package.

Keep the local services running while you create tables and run the consumer.
For an application started outside the Compose stack, `allowLocalFileIO: true`
works with this setup because the catalog and application share the warehouse
directory on the host filesystem.

## Create the tables

Save this as `setup.mjs` in the application directory. Run it once against a
new local warehouse and Delta path:

```js
import { join } from 'node:path';
import { DeltaTable } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';

const namespace = ['bronze'];
const identifier = { namespace, name: 'orders' };
const catalog = await RestCatalog.connect('http://127.0.0.1:8181', {
  token: process.env.ICEBERG_BEARER_TOKEN,
  allowLocalFileIO: true,
});
await catalog.createNamespace(namespace, { owner: 'local' });
await catalog.createTable(identifier, defineSchema([
  required('topic_id', 'string'),
  required('kafka_partition', 'int'),
  required('kafka_offset', 'long'),
  required('order_id', 'long'),
  required('amount', 'decimal(12,2)'),
]));

const deltaSchema = {
  type: 'struct',
  fields: [
    { name: 'topic_id', type: 'string', nullable: false, metadata: {} },
    { name: 'kafka_partition', type: 'integer', nullable: false, metadata: {} },
    { name: 'kafka_offset', type: 'long', nullable: false, metadata: {} },
    { name: 'order_id', type: 'long', nullable: false, metadata: {} },
    { name: 'cents', type: 'long', nullable: false, metadata: {} },
  ],
};
await DeltaTable.create(
  join(process.cwd(), 'data', 'delta', 'orders'),
  deltaSchema,
);
```

```sh
export ICEBERG_BEARER_TOKEN=local-lakehouse-token
node setup.mjs
```

## Produce records

Save this as `produce-orders.mjs`. Running it again publishes another set of
orders to the topic:

```js
import { KafkaClient } from 'kafka-platform/client';

const kafka = new KafkaClient({
  clientId: 'orders-producer-local',
  brokers: ['127.0.0.1:9092'],
});
try {
  await kafka.send({
    topic: 'orders',
    acks: -1,
    messages: Array.from({ length: 12 }, (_, index) => ({
      key: String(index + 1),
      value: JSON.stringify({ orderId: index + 1, cents: (index + 1) * 125 }),
    })),
  });
} finally {
  kafka.disconnect();
}
```

```sh
node produce-orders.mjs
```

## Run both sinks

Save this as `sink-orders.mjs`. Each table stores the Kafka partition and
offset with the row. The consumer continues running until you press Ctrl+C.

```js
import { join } from 'node:path';
import { DeltaTable } from 'delta-typescript';
import { KafkaClient } from 'kafka-platform/client';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  DeltaSinkAdapter,
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  runKafkaClientSink,
} from 'lakehouse-kafka';

const topic = 'orders';
const namespace = ['bronze'];
const identifier = { namespace, name: 'orders' };
const source = {
  topic,
  groupId: 'orders-lakehouse-local',
  topicIdentity: 'orders-local-v1',
};
const catalog = await RestCatalog.connect('http://127.0.0.1:8181', {
  token: process.env.ICEBERG_BEARER_TOKEN,
  allowLocalFileIO: true,
});
const deltaTable = await DeltaTable.open(
  join(process.cwd(), 'data', 'delta', 'orders'),
);

function payload(record) {
  if (record.value === null) throw new Error('Order record has no value');
  const text = typeof record.value === 'string'
    ? record.value
    : new TextDecoder().decode(record.value);
  return JSON.parse(text);
}

function amount(cents) {
  const value = BigInt(cents);
  return `${value / 100n}.${String(value % 100n).padStart(2, '0')}`;
}

const sink = new KafkaLakehouseSink(source, [
  {
    adapter: new IcebergSinkAdapter(catalog, identifier, source),
    mapRecord: (record) => {
      const order = payload(record);
      return {
        topic_id: source.topicIdentity,
        kafka_partition: record.partition,
        kafka_offset: BigInt(record.offset),
        order_id: BigInt(order.orderId),
        amount: amount(order.cents),
      };
    },
  },
  {
    adapter: new DeltaSinkAdapter(deltaTable, source),
    mapRecord: (record) => {
      const order = payload(record);
      return {
        topic_id: source.topicIdentity,
        kafka_partition: record.partition,
        kafka_offset: BigInt(record.offset),
        order_id: BigInt(order.orderId),
        cents: BigInt(order.cents),
      };
    },
  },
], { writerEpoch: 1n });

const kafka = new KafkaClient({
  clientId: 'orders-lakehouse-local',
  brokers: ['127.0.0.1:9092'],
});
const stop = new AbortController();
process.once('SIGINT', () => stop.abort());
process.once('SIGTERM', () => stop.abort());
try {
  await runKafkaClientSink(kafka, sink, {
    initialOffset: 'earliest',
    maxBatchWaitMs: 1_000,
    signal: stop.signal,
    onProgress: () => console.info('Committed an Iceberg and Delta batch'),
  });
} finally {
  kafka.disconnect();
}
```

```sh
export ICEBERG_BEARER_TOKEN=local-lakehouse-token
node sink-orders.mjs
```

`maxBatchWaitMs` is one second here so a small local workload reaches the
tables promptly. The 60-second default combines more records per write for
steady workloads. The `onProgress` callback reports each completed batch.

The sink commits table checkpoints before it commits Kafka group offsets, so
restarting `sink-orders.mjs` resumes from the saved table positions. Keep the
warehouse and Delta directory between runs; use fresh directories for a
separate local stream.
