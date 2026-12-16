/** Count signals: smoothed counts with a deadband. */

import { CountChanged, type SignalEvent } from "../events.js";
import { median, roundHalfEven, toFloat } from "../internal/py.js";
import type { Observation } from "../observations.js";
import type { Watch } from "../watches.js";
import { EventSelector, Signal, checkOptions } from "./base.js";

export interface CountSignalOptions {
  /** Seconds of answers the median is taken over. */
  window?: number;
  /** How far the median must move from the last reported level to report a change. */
  deadband?: number;
  /** Round levels to whole numbers (counts). */
  integer?: boolean;
  /** Ignore answers below this confidence. */
  minConf?: number | null;
}

/**
 * Emits {@link CountChanged} when a {@link Count} settles on a new level.
 *
 * The level is the median of the answers in the last `window` seconds. A change
 * is reported when the median moves at least `deadband` away from the last
 * reported level. With `integer` (the default) levels are rounded half to even.
 */
export class CountSignal extends Signal {
  readonly window: number;
  readonly deadband: number;
  readonly integer: boolean;
  readonly minConf: number | null;
  private samples: [t: number, value: number][] = [];
  private level: number | null = null;

  constructor(watch: Watch, opts: CountSignalOptions = {}) {
    checkOptions("CountSignal", opts, ["window", "deadband", "integer", "minConf"]);
    if (watch.type !== "number") {
      throw new TypeError(`CountSignal needs a Count watch, got ${watch.constructor.name}`);
    }
    const window = opts.window ?? 1.0;
    const deadband = opts.deadband ?? 0.6;
    if (window < 0 || deadband < 0) throw new RangeError("window and deadband must be >= 0");
    super(watch);
    this.window = window;
    this.deadband = deadband;
    this.integer = opts.integer ?? true;
    this.minConf = opts.minConf ?? null;
  }

  get changed(): EventSelector<CountChanged> {
    return new EventSelector(CountChanged, this.name);
  }

  /** Last reported level. */
  get value(): number | null {
    return this.level;
  }

  reset(): void {
    this.last = null;
    this.samples = [];
    this.level = null;
  }

  update(observation: Observation): SignalEvent[] {
    this.last = observation;
    if (this.minConf !== null && (observation.conf ?? 0) < this.minConf) return [];
    const value = toFloat(observation.value);
    if (value === null) return [];
    this.samples.push([observation.t, value]);
    while (this.samples.length && observation.t - this.samples[0]![0] > this.window) {
      this.samples.shift();
    }
    const smoothed = median(this.samples.map(([, v]) => v));
    if (this.level !== null && Math.abs(smoothed - this.level) < this.deadband) return [];
    const level = this.integer ? roundHalfEven(smoothed) : smoothed;
    if (level === this.level) return [];
    const previous = this.level;
    this.level = level;
    return [
      new CountChanged({
        t: observation.t,
        name: this.name,
        source: observation.source,
        value: level,
        previous,
      }),
    ];
  }

  override options(): Record<string, unknown> {
    return {
      window: this.window,
      deadband: this.deadband,
      integer: this.integer,
      minConf: this.minConf,
    };
  }
}
