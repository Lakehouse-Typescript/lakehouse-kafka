export class DeterministicTopic {
  constructor(name, identity, partitions = 2) {
    this.name = name;
    this.identity = identity;
    this.partitionCount = partitions;
    this.nextOffsets = Array(partitions).fill(0n);
    this.records = [];
    this.nextOrderId = 1n;
  }

  produce(count) {
    const produced = [];
    for (let index = 0; index < count; index += 1) {
      const partition = index % this.partitionCount;
      const offset = this.nextOffsets[partition]++;
      const value = Buffer.from(JSON.stringify({
        topicIdentity: this.identity,
        orderId: this.nextOrderId.toString(),
        cents: String((index + 1) * 137),
      }));
      const record = {
        topic: this.name,
        partition,
        offset,
        key: Buffer.from(String(this.nextOrderId)),
        value,
        timestamp: String(1_700_000_000_000 + Number(this.nextOrderId)),
      };
      this.nextOrderId += 1n;
      this.records.push(record);
      produced.push(record);
    }
    return produced;
  }

  recreate(identity) {
    this.identity = identity;
    this.nextOffsets = Array(this.partitionCount).fill(0n);
    this.records = [];
    this.nextOrderId = 1n;
  }
}

export class FakeKafkaJsConsumer {
  constructor(topic, records, groupOffsets = [], options = {}) {
    this.topic = topic;
    this.records = records;
    this.groupOffsets = Array.from({ length: topic.partitionCount }, (_, partition) =>
      BigInt(groupOffsets[partition] ?? 0));
    this.failCommit = options.failCommit ?? false;
    this.ignoreSeek = options.ignoreSeek ?? false;
    this.connectCalls = 0;
    this.disconnectCalls = 0;
    this.commitCalls = [];
    this.seekCalls = [];
    this.resolved = [];
    this.subscribed = undefined;
    this.events = { GROUP_JOIN: 'group_join', CRASH: 'crash' };
    this.listeners = new Map();
    this.pendingSeeks = new Map();
  }

  async connect() {
    this.connectCalls += 1;
  }

  async subscribe(options) {
    this.subscribed = options;
  }

  on(event, listener) {
    const listeners = this.listeners.get(event) ?? [];
    listeners.push(listener);
    this.listeners.set(event, listeners);
    return () => this.listeners.set(event, listeners.filter((entry) => entry !== listener));
  }

  async emit(event, value) {
    for (const listener of this.listeners.get(event) ?? []) {
      await listener(value);
    }
  }

  async run({ eachBatch }) {
    for (const listener of this.listeners.get(this.events.GROUP_JOIN) ?? []) {
      await listener({
        payload: {
          memberAssignment: {
            [this.topic.name]: Array.from({ length: this.topic.partitionCount }, (_, index) => index),
          },
        },
      });
    }
    for (let partition = 0; partition < this.topic.partitionCount; partition += 1) {
      let start = this.groupOffsets[partition];
      const initialSeek = this.pendingSeeks.get(partition);
      this.pendingSeeks.delete(partition);
      if (initialSeek && !this.ignoreSeek) {
        start = BigInt(initialSeek.offset);
      }
      for (let attempt = 0; attempt < 3; attempt += 1) {
        const messages = this.records
          .filter((record) => record.partition === partition && record.offset >= start)
          .sort((left, right) => left.offset < right.offset ? -1 : 1)
          .map(({ offset, key, value, timestamp }) => ({
            offset: offset.toString(),
            key,
            value,
            timestamp,
          }));
        if (messages.length === 0) {
          break;
        }
        let requestedSeek;
        await eachBatch({
          batch: {
            topic: this.topic.name,
            partition,
            fetchedOffset: start.toString(),
            messages,
          },
          isRunning: () => true,
          isStale: () => false,
          resolveOffset: (offset) => this.resolved.push({ partition, offset }),
          heartbeat: async () => {},
        });
        requestedSeek = this.pendingSeeks.get(partition);
        this.pendingSeeks.delete(partition);
        if (!requestedSeek) {
          break;
        }
        if (!this.ignoreSeek) {
          start = BigInt(requestedSeek.offset);
        }
      }
    }
  }

  commitOffsets(offsets) {
    this.commitCalls.push(offsets);
    if (this.failCommit) {
      throw new Error('deterministic group offset commit failure');
    }
    for (const { partition, offset } of offsets) {
      this.groupOffsets[partition] = BigInt(offset);
    }
    return Promise.resolve();
  }

  seek(options) {
    this.seekCalls.push(options);
    this.pendingSeeks.set(options.partition, options);
  }

  async disconnect() {
    this.disconnectCalls += 1;
  }
}
