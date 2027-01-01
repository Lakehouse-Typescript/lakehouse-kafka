# Resume a Paimon stream

[Project overview](../README.md) · [Quick start](../README.md#quick-start-iceberg) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use a Paimon append table to retain every event or a primary-key table to
keep the current row for each key. Both accept the same adapter. The
[restart example](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/examples/paimon.mjs)
writes both and confirms the consumer group offset after both writes.

## Run the example

Use sibling checkouts of `lakehouse-kafka`, `kafka-platform` and
`paimon-typescript` with their development dependencies installed.
From the `lakehouse-kafka` checkout, run the helper to install the built
packages together in a temporary directory.

```sh
./examples/run-paimon.sh
```

Kafka Platform writes two updates for one 64-bit order ID. The broker
restarts, KafkaJS consumes a tombstone and the mapper filters it out.
Both tables save offset 3. After compaction the original client resumes
at 3 and writes the last update. The audit table has three rows, the
primary-key table has one, and the group and both tables end at 4.

## Connect a table

Use a `paimon-typescript` build that supports `latestProperty` and
`commitEmpty`. Supply the identity of the current topic incarnation.
Here the message key holds a decimal order ID and the value holds a total.

```ts
import { openTable } from 'paimon-typescript';
import { KafkaLakehouseSink, PaimonSinkAdapter } from 'lakehouse-kafka';

const source = { topic: 'orders', groupId: 'reports', topicIdentity };
const table = await openTable('warehouse/orders');
const adapter = new PaimonSinkAdapter(table, source);
const sink = new KafkaLakehouseSink(source, [{
  adapter,
  mapRecord({ key, value }) {
    if (value === null) return undefined;
    if (!(key instanceof Uint8Array) || !(value instanceof Uint8Array)) {
      throw new Error('Expected an order key and total as bytes');
    }
    return { id: BigInt(Buffer.from(key).toString()), total: Number(Buffer.from(value).toString()) };
  },
}]);
```

Pass `sink` to `runKafkaClientSink` or `runKafkaJsSink`. Choose a distinct
adapter name for each table when writing to several destinations. Each
snapshot stores the mapped rows and the next partition offsets together.
A filtered batch publishes a metadata-only snapshot with the new offsets.

## Recover a worker

Keep the source identity stable across restarts. After the first commit,
save `adapter.streamId` alongside the job configuration and pass it back
as `expectedStreamId` to detect a replacement stream across restarts.
`await adapter.checkpoint()` reads the latest matching snapshot property,
including across compaction and unrelated writes. Retain snapshot history
through that checkpoint so a new reader can find it.

If the snapshot history has a gap or a newer snapshot omits a matching checkpoint
after an append, the runner stops and leaves the group offset in place.
Restore any missing history and open the table again. Check
`await adapter.checkpoint()` before restarting the consumer. A lost response
can mean the rows are already in the table.

Use a fresh table by default. For an existing table with an independently
verified starting position, choose `initialization: 'allow-existing'`.
When two writers race, the adapter refreshes the table and submits only
the remaining offsets. A higher writer epoch fences older writers.
