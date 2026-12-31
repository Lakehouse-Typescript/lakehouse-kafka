import { KafkaClient } from 'kafka-platform/client';
import type { KafkaLakehouseSink } from '../src/coordinator.js';
import { runKafkaClientSink } from '../src/kafka-client.js';

declare const sink: KafkaLakehouseSink;

const client = new KafkaClient({ brokers: ['127.0.0.1:9092'] });

void runKafkaClientSink(client, sink, {
  signal: new AbortController().signal,
  consumerOptions: {
    groupProtocol: 'classic',
    fetchRetryTimeoutMs: 15_000,
    isolationLevel: 'read_committed',
  },
});
