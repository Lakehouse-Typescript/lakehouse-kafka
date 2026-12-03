import type { Consumer } from 'kafkajs';
import { runKafkaJsSink } from '../src/kafka-js.js';
import type { KafkaLakehouseSink } from '../src/coordinator.js';

declare const consumer: Consumer;
declare const sink: KafkaLakehouseSink;

void runKafkaJsSink(consumer, sink, { signal: new AbortController().signal });
