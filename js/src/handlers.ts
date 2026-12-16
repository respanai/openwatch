/**
 * Event handlers: functions routed by event type.
 *
 * Handlers run concurrently with the frame loop, so a slow handler (an LLM
 * call, a webhook) never holds it up. A handler that throws is reported as a
 * {@link HandlerFailed} event and the session continues.
 */

import { CustomEvent, HandlerFailed, type EventClass, type SessionEvent } from "./events.js";
import { Mutex, sleep } from "./internal/async.js";
import { EventSelector } from "./signals/base.js";

/**
 * What happens when events arrive faster than a handler finishes:
 * `"parallel"` runs every call concurrently, `"serial"` queues calls and runs
 * them one at a time, `"skip_if_busy"` drops events while it runs.
 */
export type HandlerMode = "parallel" | "serial" | "skip_if_busy";

/** A signal selector (`fall.fired`), an event class (`FrameAnswered`) or a custom event name. */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type Target = EventSelector<any> | EventClass | string;

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type HandlerFn<E = any> = (event: E) => unknown;

function matches(target: Target, event: SessionEvent): boolean {
  if (target instanceof EventSelector) return target.matches(event);
  if (typeof target === "string") return event instanceof CustomEvent && event.name === target;
  return event instanceof target;
}

export class Handler {
  busy = false;
  private readonly queue = new Mutex();

  constructor(
    readonly fn: HandlerFn,
    readonly targets: readonly Target[],
    readonly mode: HandlerMode,
    readonly name: string,
  ) {}

  matches(event: SessionEvent): boolean {
    return this.targets.some((target) => matches(target, event));
  }

  run(event: SessionEvent): Promise<unknown> {
    return this.mode === "serial"
      ? this.queue.run(async () => this.fn(event))
      : Promise.resolve().then(() => this.fn(event));
  }
}

/** Matches events to handlers and tracks the work they start. */
export class HandlerRegistry {
  private readonly handlers: Handler[] = [];
  private readonly tasks = new Set<Promise<void>>();

  constructor(private readonly report: (event: SessionEvent) => void) {}

  add(fn: HandlerFn, targets: readonly Target[], mode: HandlerMode, name?: string): Handler {
    if (!targets.length) {
      throw new Error("on() needs at least one event selector, event class or name");
    }
    if (typeof fn !== "function") throw new TypeError("a handler must be a function");
    const handler = new Handler(fn, targets, mode, name || fn.name || "handler");
    this.handlers.push(handler);
    return handler;
  }

  remove(handler: Handler): void {
    const i = this.handlers.indexOf(handler);
    if (i >= 0) this.handlers.splice(i, 1);
  }

  /** Event-hub listener: start every matching handler. */
  readonly listener = (event: SessionEvent): void => {
    if (event instanceof HandlerFailed) return; // never re-trigger on our own reports
    for (const handler of this.handlers) {
      if (!handler.matches(event)) continue;
      if (handler.mode === "skip_if_busy" && handler.busy) continue;
      handler.busy = true;
      this.spawn(this.runHandler(handler, event));
    }
  };

  /** Track `work` so {@link drain} waits for it. */
  spawn(work: Promise<void>): void {
    const task = work.catch((error: unknown) => {
      console.error("openwatch: background task failed", error);
    });
    this.tasks.add(task);
    void task.finally(() => this.tasks.delete(task));
  }

  private async runHandler(handler: Handler, event: SessionEvent): Promise<void> {
    try {
      await handler.run(event);
    } catch (error) {
      console.error(`openwatch: handler ${handler.name} failed on ${event.type}`, error);
      this.report(new HandlerFailed({ t: event.t, handler: handler.name, error, trigger: event }));
    } finally {
      handler.busy = false;
    }
  }

  get pending(): number {
    return this.tasks.size;
  }

  /**
   * Wait for running handlers (including ones they trigger), up to `maxWait`
   * seconds. Returns how many were still running when it gave up.
   */
  async drain(maxWait: number | null): Promise<number> {
    const deadline = maxWait === null ? null : performance.now() + maxWait * 1000;
    while (this.tasks.size) {
      const all = Promise.all([...this.tasks]).then(() => true);
      if (deadline === null) {
        await all;
        continue;
      }
      const remaining = deadline - performance.now();
      let done = false;
      if (remaining > 0) {
        const timer = new AbortController();
        const timeout = sleep(remaining / 1000, timer.signal).then(
          () => false,
          () => false,
        );
        done = await Promise.race([all, timeout]);
        timer.abort();
      }
      if (!done && this.tasks.size) {
        console.warn(
          `openwatch: ${this.tasks.size} handlers still running at session end; not waiting`,
        );
        return this.tasks.size;
      }
    }
    return 0;
  }
}
