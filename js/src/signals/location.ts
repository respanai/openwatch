/** Location signals: where something is, kept as current state. */

import type { Box, Point } from "../client/types.js";
import type { SignalEvent } from "../events.js";
import type { Observation } from "../observations.js";
import type { Watch } from "../watches.js";
import { Signal, checkOptions } from "./base.js";

export interface LocationSignalOptions {
  /** Keep the previous location when an answer is below this confidence. */
  minConf?: number | null;
}

/**
 * Keeps the latest location from a {@link Location} watch.
 *
 * Locations are state, not events: read {@link box} / {@link point} when you
 * need them, for example to prompt a segmentation model when another watch fires.
 */
export class LocationSignal extends Signal {
  readonly minConf: number | null;

  constructor(watch: Watch, opts: LocationSignalOptions = {}) {
    checkOptions("LocationSignal", opts, ["minConf"]);
    if (watch.type !== "point" && watch.type !== "box") {
      throw new TypeError(`LocationSignal needs a Location watch, got ${watch.constructor.name}`);
    }
    super(watch);
    this.minConf = opts.minConf ?? null;
  }

  get box(): Box | null {
    return this.last?.where?.box ?? null;
  }

  get point(): Point | null {
    return this.last?.where?.point ?? null;
  }

  update(observation: Observation): SignalEvent[] {
    if (this.minConf === null || (observation.conf ?? 0) >= this.minConf) this.last = observation;
    return [];
  }

  reset(): void {
    this.last = null;
  }

  override options(): Record<string, unknown> {
    return { minConf: this.minConf };
  }
}
