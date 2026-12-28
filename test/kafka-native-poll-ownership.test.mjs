import assert from 'node:assert/strict';
import test from 'node:test';
import { runKafkaClientSink } from '../dist/index.js';

for (const change of ['topic recreation', 'partition loss', 'reassignment']) {
  test(`native consumer drops the rest of an old poll after ${change}`, async () => {
    const controller = new AbortController();
    const assignment = [0, 1].map(partition => ({ topic: 'orders', partition }));
    const writes = [];
    const commits = [];
    let identity = 'one';
    let listener;
    let polls = 0;
    const records = (label, offset) => assignment.map(partition => ({
      ...partition, offset, key: null, value: Buffer.from(label + partition.partition), timestamp: 0n, headers: [],
    }));
    const client = {
      consumer({ rebalanceListener }) {
        listener = rebalanceListener;
        return {
          assignment,
          subscribe() {},
          async poll() {
            if (++polls === 1) {
              await listener.onPartitionsAssigned(assignment);
              const fetched = records('old', 0n);
              if (change === 'topic recreation') identity = 'two';
              return fetched;
            }
            // The replacement assignment also sought to zero. Its first visible offset is five.
            if (polls === 2) return records('new', 5n);
            controller.abort();
            return [];
          },
          async seek() {},
          async commit(offsets) { commits.push(...offsets); },
          async close() {},
        };
      },
    };
    const sink = {
      async resolveSource() {
        return { topic: 'orders', groupId: 'sink', sourceId: 'orders', topicIdentity: identity };
      },
      async checkpoints() { return new Map(); },
      async processBatch([record], { source }) {
        writes.push([source.topicIdentity, record.value.toString()]);
        if (record.value.toString() === 'old0') {
          if (change === 'partition loss') await listener.onPartitionsLost(assignment);
          await listener.onPartitionsAssigned(assignment);
        }
        return { statuses: new Map(), safeOffsets: new Map([[record.partition, BigInt(record.offset) + 1n]]) };
      },
    };
    await runKafkaClientSink(client, sink, {
      signal: controller.signal,
      maxBatchWaitMs: 0,
      partitionsConsumedConcurrently: 1,
    });
    assert.deepEqual(writes, [
      ...(change === 'topic recreation' ? [] : [['one', 'old0']]),
      [identity, 'new0'], [identity, 'new1'],
    ]);
    assert.deepEqual(commits, assignment.map(partition => ({ ...partition, offset: 6n })));
  });
}
