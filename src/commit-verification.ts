import { KafkaLakehouseError } from './errors.js';

export function verificationTimeout(value = 5_000): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'verificationTimeoutMs must be a positive timer duration');
  }
  return value;
}

/** One deadline per attempt, starting at the first receipt read, after staging and publication. */
export class CommitVerification {
  private controller?: AbortController;
  private timer?: ReturnType<typeof setTimeout>;

  constructor(private readonly timeoutMs: number) {}

  readonly signal = (): AbortSignal => {
    if (!this.controller) {
      const controller = new AbortController();
      this.controller = controller;
      this.timer = setTimeout(() => controller.abort(), this.timeoutMs);
    }
    return this.controller.signal;
  };

  async check<T>(read: (signal: AbortSignal) => Promise<T>): Promise<T | undefined> {
    const signal = this.signal();
    if (signal.aborted) { return; }
    // Custom catalogs may ignore cancellation. Their late results cannot confirm the write.
    let abort!: () => void;
    const expired = new Promise<undefined>((resolve) => { abort = () => resolve(undefined); });
    signal.addEventListener('abort', abort, { once: true });
    try {
      return await Promise.race([read(signal), expired]);
    } catch {
      return undefined;
    } finally {
      signal.removeEventListener('abort', abort);
    }
  }

  close(): void {
    clearTimeout(this.timer);
    this.controller?.abort();
  }
}
