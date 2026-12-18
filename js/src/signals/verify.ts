/**
 * Verifiers: second opinions on signal events.
 *
 * A signal proposes an event and a verifier confirms it before
 * handlers see it. {@link AskVerifier} calls the application-provided context.
 */

import type { Answer } from "../streaming.js";
import type { SignalEvent, Verification } from "../events.js";
import { truthy } from "../internal/py.js";
import { questionKind, validateQuestion, type Question } from "../questions.js";
import type { VerifierContext } from "./base.js";

/** Decides whether a signal event is real. */
export type VerifierFn = (event: SignalEvent, session: VerifierContext) => Promise<Verification>;

/** A verifier function, or an object with a `verify` method (like {@link AskVerifier}). */
export type VerifierLike = VerifierFn | { verify: VerifierFn };

function defaultAccept({ value }: Answer): boolean {
  if ("yes_no" in value) return value.yes_no === true;
  if ("moment" in value) return value.moment === true;
  return truthy(Object.values(value)[0]);
}

/**
 * Verify using the application's follow-up question provider.
 *
 * By default a yes/no question passes on "yes". Pass `accept` for other answer
 * types, e.g. `accept: (a) => a.value.choice === "visitor"`.
 */
export class AskVerifier {
  readonly question: Question;
  readonly accept: (answer: Answer) => boolean;
  readonly minConf: number | null;

  constructor(
    question: Question,
    opts: { accept?: (answer: Answer) => boolean; minConf?: number | null } = {},
  ) {
    this.question = validateQuestion(question);
    this.accept = opts.accept ?? defaultAccept;
    this.minConf = opts.minConf ?? null;
  }

  async verify(event: SignalEvent, session: VerifierContext): Promise<Verification> {
    const answer = await session.ask(this.question, { t: event.t });
    const kind = questionKind(this.question);
    if (answer.question !== this.question.id || !Object.hasOwn(answer.value, kind)) {
      throw new TypeError("verifier answer does not match the question");
    }
    let passed = this.accept(answer);
    if (this.minConf !== null && answer.confidence < this.minConf) passed = false;
    return {
      passed,
      source: `${session.weight ?? "span-03"} ask`,
      answer: answer.value[kind],
      conf: answer.confidence,
      detail: this.question.text,
    };
  }

  toString(): string {
    return `AskVerifier(${JSON.stringify(this.question.text)})`;
  }
}
