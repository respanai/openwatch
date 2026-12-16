import { Span03, type Wait } from "../src/index.js";
import { API_KEY, BASE_URL, FakeSpan03, type FakeOptions } from "./fakes/span03.js";

export interface Harness {
  fake: FakeSpan03;
  client: Span03;
  waits: Wait[];
  sleeps: number[];
}

/** A client wired to an in-process fake, with retry sleeps recorded instead of slept. */
export function harness(opts: FakeOptions = {}, apiKey = API_KEY): Harness {
  const fake = new FakeSpan03(opts);
  const waits: Wait[] = [];
  const sleeps: number[] = [];
  const client = new Span03({
    apiKey,
    baseUrl: BASE_URL,
    fetch: fake.fetch,
    onWait: (w) => waits.push(w),
    sleep: async (s) => {
      sleeps.push(s);
    },
  });
  return { fake, client, waits, sleeps };
}
