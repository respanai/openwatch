/**
 * Observations: model outputs on a shared timeline.
 *
 * Every model's output becomes an {@link Observation}: Span-03's per-frame
 * answers now, and on-demand perceivers (vision LLMs, SAM) later. Signals and
 * the timeline work on observations, so they do not care which model produced
 * them.
 */

import type { Where } from "./client/types.js";
import type { FrameAnswered } from "./events.js";

/**
 * One model output about one moment.
 *
 * `name` is the watch (or perceiver prompt) it answers, `kind` its answer type,
 * `source` the model that produced it (`span-03-v14`, `sam3`, ...). `where` is
 * in frame fractions. `conf` is model-specific and uncalibrated.
 */
export interface Observation {
  t: number;
  name: string;
  kind: string;
  value: unknown;
  source: string;
  conf: number | null;
  where: Where | null;
  probs: Record<string, number>;
  fired: boolean | null;
  meta: Record<string, unknown>;
}

/** Build an observation, filling optional fields with their empty values. */
export function observation(
  init: Pick<Observation, "t" | "name" | "kind" | "value" | "source"> & Partial<Observation>,
): Observation {
  return {
    conf: null,
    where: null,
    probs: {},
    fired: null,
    meta: {},
    ...init,
  };
}

/** Split a frame's answers into one observation per watch. */
export function observationsFrom(event: FrameAnswered): Observation[] {
  const out: Observation[] = [];
  for (const answer of event.result.answers) {
    if (answer.name === null) continue;
    const meta: Record<string, unknown> = { stream_id: event.streamId };
    if (answer.type === "moment" && answer.t !== null) meta.onset = answer.t; // when it began
    const probs: Record<string, number> = { ...answer.probs };
    if (answer.p_yes !== null && !Object.hasOwn(probs, "yes")) {
      probs.yes = answer.p_yes;
    }
    out.push({
      t: event.result.t,
      name: answer.name,
      kind: answer.type,
      value: answer.value,
      source: event.model,
      conf: answer.conf,
      where: answer.where,
      probs,
      fired: answer.fired,
      meta,
    });
  }
  return out;
}
