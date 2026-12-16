import { describe, expectTypeOf, it } from "vitest";
import type { FrameResult, LiveConnection, LiveStateChange, SignalEvent } from "../../src/index.js";
import { OpenWatch } from "../../src/index.js";

describe("types", () => {
  it("types LiveConnection listeners and async iterators cleanly", () => {
    const client = new OpenWatch({ apiKey: "k" });
    expectTypeOf(() => client.live.connect()).returns.toEqualTypeOf<Promise<LiveConnection>>();

    const check = (conn: LiveConnection) => {
      conn.on("result", (r) => expectTypeOf(r).toEqualTypeOf<FrameResult>());
      conn.on("event", (e) => expectTypeOf(e).toEqualTypeOf<SignalEvent>());
      conn.on("state", (s) => expectTypeOf(s).toEqualTypeOf<LiveStateChange>());
      conn.on("error", (err) => expectTypeOf(err).toEqualTypeOf<Error>());
      expectTypeOf(conn.events()).toEqualTypeOf<AsyncGenerator<SignalEvent>>();
    };
    expectTypeOf(check).toBeFunction();
  });
});
