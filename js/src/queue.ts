/** Bounded FIFO. Close wakes every reader and preserves previously queued items. */
export class BoundedQueue<T extends object> {
  private items: T[] = [];
  private readonly readers = new Set<(value: T | null) => void>();
  private terminal: T | null | undefined;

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

  close(terminal: T | null = null): void {
    if (this.terminal !== undefined) return;
    this.terminal = terminal;
    for (const reader of this.readers) reader(terminal);
  }

  async receive(timeoutMs?: number): Promise<T | null> {
    if (this.items.length) return this.items.shift()!;
    if (this.terminal !== undefined) return this.terminal;
    return new Promise((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const deliver = (item: T | null) => {
        clearTimeout(timer);
        this.readers.delete(deliver);
        resolve(item);
      };
      this.readers.add(deliver);
      if (timeoutMs !== undefined) timer = setTimeout(() => deliver(null), timeoutMs);
    });
  }
}
