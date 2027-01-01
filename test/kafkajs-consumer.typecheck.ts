import type { Consumer } from 'kafkajs';
import { runKafkaJsSink } from '../src/kafka-js.js';
import type { KafkaLakehouseSink } from '../src/coordinator.js';
import type { KafkaHeaders, KafkaJsEachBatchLike, KafkaJsMessageLike } from '../src/index.js';

declare const consumer: Consumer;
declare const sink: KafkaLakehouseSink;

void runKafkaJsSink(consumer, sink, { signal: new AbortController().signal });

export function firstHeaders({ batch }: KafkaJsEachBatchLike): KafkaHeaders | undefined {
  const message: KafkaJsMessageLike | undefined = batch.messages[0];
  return message?.headers;
}
