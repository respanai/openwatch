/**
 * Verifiers: second opinions on signal events.
 *
 * A cheap, always-on watch proposes an event and a verifier confirms it before
 * handlers see it. {@link AskVerifier} asks Span-03 a follow-up question from the
 * stream's memory; other models (vision LLMs) provide their own verifiers.
 */

import type { Answer } from "../client/types.js";
import type { SignalEvent, Verification } from "../events.js";
import { truthy } from "../internal/py.js";
import { coerceWatch, type Watch, type WatchLike } from "../watches.js";
import type { VerifierContext } from "./base.js";

/** Decides whether a signal event is real. */
export type VerifierFn = (event: SignalEvent, session: VerifierContext) => Promise<Verification>;

/** A verifier function, or an object with a `verify` method (like {@link AskVerifier}). */
export type VerifierLike = VerifierFn | { verify: VerifierFn };

function defaultAccept(answer: Answer): boolean {
  return answer.type === "yes_no" || answer.type === "moment"
    ? answer.value === true
    : truthy(answer.value);
}

/**
 * Verify by asking Span-03 a follow-up question about the same moment.
 *
 * By default a yes/no question passes on "yes". Pass `accept` for other answer
 * types, e.g. `accept: (a) => a.value === "visitor"`.
 */
export class AskVerifier {
  readonly question: Watch;
  readonly accept: (answer: Answer) => boolean;
  readonly minConf: number | null;

  constructor(
    question: WatchLike,
    opts: { accept?: (answer: Answer) => boolean; minConf?: number | null } = {},
  ) {
    this.question = coerceWatch(question);
    this.accept = opts.accept ?? defaultAccept;
    this.minConf = opts.minConf ?? null;
  }

  async verify(event: SignalEvent, session: VerifierContext): Promise<Verification> {
    const result = await session.ask(this.question, { t: event.t });
    const answer = result.answer;
    let passed = this.accept(answer);
    if (this.minConf !== null && answer.conf < this.minConf) passed = false;
    return {
      passed,
      source: `${session.weight ?? "span-03"} ask`,
      answer: answer.value,
      conf: answer.conf,
      detail: this.question.text,
    };
  }

  toString(): string {
    return `AskVerifier(${JSON.stringify(this.question.text)})`;
  }
}
