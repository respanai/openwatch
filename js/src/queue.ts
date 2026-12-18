import { OpenWatchError } from "./error.js";

/** Bounded FIFO. Close wakes every reader and preserves previously queued items. */
export class BoundedQueue<T extends object> {
  private items: T[] = [];
  private readonly readers = new Set<(value: T | null) => void>();
  private terminal: Error | null | undefined;

  constructor(
    private readonly capacity: number,
    private readonly preserve?: (item: T) => boolean,
  ) {}

  /** Final state endings may exceed the live limit by one event per active signal. */
  push(item: T, final = false): boolean {
    if (this.terminal !== undefined) return false;
    const reader = this.readers.values().next().value;
    if (reader) {
      reader(item);
      return true;
    }
    if (!final && this.items.length >= this.capacity) {
      const index = this.preserve ? this.items.findIndex((x) => !this.preserve!(x)) : 0;
      if (index < 0) return !this.preserve?.(item);
      this.items.splice(index, 1);
    }
    this.items.push(item);
    return true;
  }

  close(terminal: Error | null = null, finalItems: Iterable<T> = []): void {
    if (this.terminal !== undefined) return;
    for (const item of finalItems) this.push(item, true);
    this.terminal = terminal;
    for (const reader of this.readers) reader(null);
  }

  async receive(timeoutMs?: number): Promise<T | null> {
    if (this.items.length) return this.items.shift()!;
    if (this.terminal !== undefined) return this.end();
    if (timeoutMs === 0) throw this.timeout();
    const next = await new Promise<T | null>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const deliver = (item: T | null) => {
        clearTimeout(timer);
        this.readers.delete(deliver);
        resolve(item);
      };
      this.readers.add(deliver);
      if (timeoutMs !== undefined) {
        timer = setTimeout(() => {
          this.readers.delete(deliver);
          reject(this.timeout());
        }, timeoutMs);
      }
    });
    return next ?? this.end();
  }

  private end(): null {
    if (this.terminal) throw this.terminal;
    return null;
  }

  private timeout(): OpenWatchError {
    return new OpenWatchError("receive timed out", "timeout", undefined, true);
  }
}
