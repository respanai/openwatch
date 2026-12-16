/** Event signals: things that happen at a moment, with a throttle. */

import { EventFired, type SignalEvent } from "../events.js";
import { truthy } from "../internal/py.js";
import type { Observation } from "../observations.js";
import type { Watch } from "../watches.js";
import { EventSelector, Signal, checkOptions } from "./base.js";

export interface EventSignalOptions {
  /**
   * Notify at most once per this many seconds of video time (0, the default,
   * notifies every occurrence). Applied when an event is delivered, after any
   * verification, so a fire that verification rejects does not hold back the
   * next real one.
   */
  throttle?: number;
  /** Ignore fires below this confidence (uncalibrated; tune it per weight). */
  minConf?: number | null;
}

/**
 * Emits {@link EventFired} when the model reports the moment.
 *
 * Every occurrence the model reports becomes an `EventFired`; the server already
 * merges the frames of one occurrence into a single fire.
 */
export class EventSignal extends Signal {
  throttle: number;
  readonly minConf: number | null;
  /** Onset of the latest fire. */
  lastFired: number | null = null;
  /** Fires seen so far. */
  count = 0;
  private lastDelivered: number | null = null;

  constructor(watch: Watch, opts: EventSignalOptions = {}) {
    checkOptions("EventSignal", opts, ["throttle", "minConf"]);
    if (watch.type !== "moment") {
      throw new TypeError(`EventSignal needs an Event watch, got ${watch.constructor.name}`);
    }
    const throttle = opts.throttle ?? 0;
    if (throttle < 0) throw new RangeError("throttle must be >= 0");
    super(watch);
    this.throttle = throttle;
    this.minConf = opts.minConf ?? null;
  }

  get fired(): EventSelector<EventFired> {
    return new EventSelector(EventFired, this.name);
  }

  update(observation: Observation): SignalEvent[] {
    this.last = observation;
    if (!truthy(observation.fired)) return [];
    const conf = observation.conf ?? 0;
    if (this.minConf !== null && conf < this.minConf) return [];
    const onset = Number(observation.meta.onset ?? observation.t);
    this.lastFired = onset;
    this.count += 1;
    return [
      new EventFired({
        t: onset,
        name: this.name,
        source: observation.source,
        conf,
        where: observation.where,
      }),
    ];
  }

  /** Delivery gate for `throttle`: whether a fire at `t` may reach handlers now. */
  admit(t: number): boolean {
    if (this.throttle <= 0) return true;
    if (this.lastDelivered !== null && t - this.lastDelivered < this.throttle) return false;
    this.lastDelivered = t;
    return true;
  }

  reset(): void {
    this.last = null;
    this.lastFired = null;
    this.lastDelivered = null;
  }

  override options(): Record<string, unknown> {
    return { throttle: this.throttle, minConf: this.minConf };
  }
}
