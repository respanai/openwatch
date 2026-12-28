/**
 * Shared Span-03 v2 protocol conformance tests (`spec/protocol/*.json`).
 *
 * Auto-discovers and asserts 100% of every JSON file in `spec/protocol/`:
 * - `vp9.json`
 * - `replay_buffer.json`
 * - `close_codes.json`
 * - `http_errors.json`
 * - `questions.json`
 * - `state_machine.json`
 */

import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { OpenWatchError } from "../../src/index.js";
import {
  HTTP_RETRY_STATUSES,
  LIMITS,
  STREAM_STATES,
  TIMEOUTS_S,
  classifyCloseCode,
  classifyHttpError,
  type CloseAction,
  type HttpErrorType,
} from "@respan/respan/dist/span03/protocol.js";
import { Vp9ReplayBuffer, encodeFrame, parseVp9Header } from "@respan/respan/dist/span03/vp9.js";
import { decodeFrame, syntheticVp9Delta, syntheticVp9Keyframe } from "../fakes/vp9.js";
import { validateQuestion } from "@respan/respan/dist/span03/questions.js";
import {
  ImageResend,
  MAX_RESEND_BYTES,
  MAX_RESEND_IMAGES,
} from "@respan/respan/dist/span03/internal/image-resend.js";

interface ImageResendStep {
  op: "send" | "result" | "reattach";
  size?: number;
  client_seq?: number;
  expect_delivered?: boolean;
  expect_image_base?: number | null;
  expect_resend?: number[];
}
interface ImageResendSpec {
  limits: { max_images: number; max_bytes: number };
  cases: {
    description: string;
    max_images?: number;
    max_bytes?: number;
    steps: ImageResendStep[];
  }[];
}

const SPEC_DIR = join(import.meta.dirname, "../../../spec/protocol");

function loadSpec<T>(filename: string): T {
  return JSON.parse(readFileSync(join(SPEC_DIR, filename), "utf8")) as T;
}

function fromHex(hex: string): Uint8Array {
  if (hex.length === 0) return new Uint8Array(0);
  return new Uint8Array(Buffer.from(hex, "hex"));
}

function toHex(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString("hex");
}

interface Vp9ParseCase {
  description: string;
  hex: string;
  ok: boolean;
  profile?: number;
  is_keyframe?: boolean;
  show_frame?: boolean;
  width?: number | null;
  height?: number | null;
}

interface Vp9FramingCase {
  t_ms: number;
  description: string;
  seq: number;
  vp9_hex: string;
  wire_hex: string;
}

interface Vp9InvalidWireCase {
  description: string;
  wire_hex: string;
}

interface Vp9Spec {
  parse_cases: Vp9ParseCase[];
  framing_cases: Vp9FramingCase[];
  invalid_wire_cases: Vp9InvalidWireCase[];
}

interface ReplayStep {
  op:
    | "push_keyframe"
    | "push_delta"
    | "apply_server_ack"
    | "resume"
    | "frames_from"
    | "record_result";
  seq?: number;
  expect_error?: boolean;
  expect_seq?: number;
  expect_seqs?: number[];
  expect_client_ack?: number;
}

interface ReplayCase {
  description: string;
  max_bytes: number;
  max_frames: number;
  steps: ReplayStep[];
}

interface ReplaySpec {
  cases: ReplayCase[];
}

interface CloseCodeCase {
  code: number;
  action: CloseAction;
  retryable: boolean;
}

interface CloseCodeSpec {
  cases: CloseCodeCase[];
}

interface HttpErrorCase {
  status: number;
  body_code: string;
  error_type: HttpErrorType;
  retryable: boolean;
}

interface HttpErrorSpec {
  cases: HttpErrorCase[];
}

interface QuestionCase {
  description: string;
  question: unknown;
}

interface QuestionsSpec {
  valid_cases: QuestionCase[];
  invalid_cases: QuestionCase[];
}

interface StateMachineSpec {
  states: string[];
  timeouts_s: Record<string, number>;
  limits: Record<string, number>;
  http_retry_statuses: number[];
  transitions: Array<{ from: string; event: string; to: string }>;
  invariants: string[];
}

const discoveredFiles = readdirSync(SPEC_DIR)
  .filter((f) => f.endsWith(".json"))
  .sort();

const HANDLED_FILES = new Set<string>();

describe("spec/protocol/*.json auto-discovery", () => {
  it("discovers and handles every protocol spec JSON file without pinning", () => {
    expect(discoveredFiles.length).toBeGreaterThanOrEqual(6);
    for (const file of discoveredFiles) {
      expect(HANDLED_FILES.has(file), `unhandled protocol spec file: ${file}`).toBe(true);
    }
  });
});

for (const file of discoveredFiles) {
  if (file === "vp9.json") {
    HANDLED_FILES.add(file);
    const vp9Spec = loadSpec<Vp9Spec>(file);
    describe(`spec/protocol/${file}`, () => {
      describe("parse_cases", () => {
        for (const c of vp9Spec.parse_cases) {
          it(c.description, () => {
            const bytes = fromHex(c.hex);
            if (!c.ok) {
              expect(() => parseVp9Header(bytes)).toThrow(OpenWatchError);
              return;
            }
            const info = parseVp9Header(bytes);
            expect(info.profile).toBe(c.profile);
            expect(info.isKeyframe).toBe(c.is_keyframe);
            expect(info.showFrame).toBe(c.show_frame);
            expect(info.width ?? null).toBe(c.width ?? null);
            expect(info.height ?? null).toBe(c.height ?? null);
          });
        }
      });

      describe("framing_cases", () => {
        for (const c of vp9Spec.framing_cases) {
          it(c.description, () => {
            const vp9 = fromHex(c.vp9_hex);
            const wire = encodeFrame(c.seq, vp9, c.t_ms);
            expect(toHex(wire)).toBe(c.wire_hex);

            const decoded = decodeFrame(fromHex(c.wire_hex));
            expect(decoded.seq).toBe(c.seq);
            expect(decoded.tMs).toBe(BigInt(c.t_ms));
            expect(toHex(decoded.vp9)).toBe(c.vp9_hex);
          });
        }
      });

      describe("invalid_wire_cases", () => {
        for (const c of vp9Spec.invalid_wire_cases) {
          it(c.description, () => {
            expect(() => decodeFrame(fromHex(c.wire_hex))).toThrow(OpenWatchError);
          });
        }
      });
    });
  } else if (file === "replay_buffer.json") {
    HANDLED_FILES.add(file);
    const replaySpec = loadSpec<ReplaySpec>(file);
    describe(`spec/protocol/${file}`, () => {
      const kf = syntheticVp9Keyframe(640, 480, new Uint8Array([0xaa, 0xbb]));
      const delta = syntheticVp9Delta(new Uint8Array([0xde, 0xad]));

      it("retains buffered VP9 until sent, including when a previous live GOP was evicted", () => {
        const buf = new Vp9ReplayBuffer({ maxBytes: kf.length + delta.length });
        buf.push(kf);
        buf.push(delta, 1, "buffered");
        expect(() => buf.push(delta, 2, "buffered")).toThrow(/backpressure/);
        expect(buf.framesFrom(0).map((frame) => frame.seq)).toEqual([0, 1]);
        expect(buf.push(delta, 2)).toBe(2);
        expect(() => buf.push(delta, 3, "buffered")).toThrow(/backpressure/);
        expect(buf.push(kf, 3, "buffered")).toBe(3);
      });

      it("evicts an oversized keyframe and its deltas", () => {
        const buf = new Vp9ReplayBuffer({ maxBytes: 65536 });
        buf.push(syntheticVp9Keyframe(640, 480, new Uint8Array(65536)));
        buf.push(delta);
        expect(buf.framesFrom(0)).toEqual([]);
      });

      for (const c of replaySpec.cases) {
        it(c.description, () => {
          const buf = new Vp9ReplayBuffer({ maxBytes: c.max_bytes, maxFrames: c.max_frames });
          for (const step of c.steps) {
            if (step.op === "push_keyframe" || step.op === "push_delta") {
              const payload = step.op === "push_keyframe" ? kf : delta;
              if (step.expect_error) {
                expect(() => buf.push(payload)).toThrow(OpenWatchError);
              } else {
                expect(buf.push(payload)).toBe(step.expect_seq);
              }
            } else if (step.op === "apply_server_ack") {
              buf.applyServerAck(step.seq!);
              expect(buf.framesFrom(0).map((f) => f.seq)).toEqual(step.expect_seqs);
            } else if (step.op === "resume") {
              if (step.expect_error) {
                expect(() => buf.resume(step.seq!)).toThrow(
                  expect.objectContaining({ code: "transport_error" }),
                );
              } else {
                expect(buf.resume(step.seq!).map((f) => f.seq)).toEqual(step.expect_seqs);
              }
            } else if (step.op === "frames_from") {
              expect(buf.framesFrom(step.seq!).map((f) => f.seq)).toEqual(step.expect_seqs);
            } else if (step.op === "record_result") {
              buf.recordResultReceived(step.seq!);
              expect(buf.clientAck).toBe(step.expect_client_ack);
            }
          }
        });
      }

      it("single GOP exceeding max_frames never leaves a delta frame at buffer head", () => {
        const buf = new Vp9ReplayBuffer({ maxBytes: 1024 * 1024, maxFrames: 3 });
        expect(buf.push(kf)).toBe(0);
        expect(buf.push(delta)).toBe(1);
        expect(buf.push(delta)).toBe(2);
        // Pushing 4th frame in same GOP exceeds maxFrames=3 with no later keyframe.
        expect(buf.push(delta)).toBe(3);
        const replayed = buf.framesFrom(0);
        if (replayed.length > 0) {
          expect(replayed[0]!.isKeyframe).toBe(true);
        } else {
          expect(replayed).toEqual([]);
        }
        // Subsequent keyframe establishes a fresh decodable head.
        expect(buf.push(kf)).toBe(4);
        expect(buf.push(delta)).toBe(5);
        expect(buf.framesFrom(0).map((f) => f.seq)).toEqual([4, 5]);
        expect(buf.framesFrom(0)[0]!.isKeyframe).toBe(true);
      });
    });
  } else if (file === "image_resend.json") {
    HANDLED_FILES.add(file);
    const spec = loadSpec<ImageResendSpec>(file);
    describe(`spec/protocol/${file}`, () => {
      it("limits match", () => {
        expect([MAX_RESEND_IMAGES, MAX_RESEND_BYTES]).toEqual([
          spec.limits.max_images,
          spec.limits.max_bytes,
        ]);
      });
      for (const c of spec.cases) {
        it(c.description, () => {
          const images = new ImageResend(
            c.max_images ?? spec.limits.max_images,
            c.max_bytes ?? spec.limits.max_bytes,
          );
          for (const step of c.steps) {
            if (step.op === "send") {
              // Each image's first byte is its index, so a resend names what it carries.
              images.recordSent(new Uint8Array(step.size!).fill(images.sent));
            } else if (step.op === "result") {
              expect(images.answered(step.client_seq!)).toBe(step.expect_delivered);
            } else {
              expect(images.imageBase() ?? null).toBe(step.expect_image_base);
              expect(images.unanswered().map((image) => image[0])).toEqual(step.expect_resend);
            }
          }
        });
      }
    });
  } else if (file === "close_codes.json") {
    HANDLED_FILES.add(file);
    const closeCodesSpec = loadSpec<CloseCodeSpec>(file);
    describe(`spec/protocol/${file}`, () => {
      for (const c of closeCodesSpec.cases) {
        it(`code ${c.code} -> ${c.action} (retryable=${c.retryable})`, () => {
          const action = classifyCloseCode(c.code);
          expect(action).toBe(c.action);
          expect(action === "reconnect").toBe(c.retryable);
        });
      }
      it("reconnects on close codes this SDK does not know", () => {
        for (const code of [1002, 4005, 4777]) expect(classifyCloseCode(code)).toBe("reconnect");
      });
    });
  } else if (file === "http_errors.json") {
    HANDLED_FILES.add(file);
    const httpSpec = loadSpec<HttpErrorSpec>(file);
    describe(`spec/protocol/${file}`, () => {
      for (const c of httpSpec.cases) {
        it(`HTTP ${c.status} (${c.body_code}) -> ${c.error_type} (retryable=${c.retryable})`, () => {
          const mapped = classifyHttpError(c.status, c.body_code);
          expect(mapped.errorType).toBe(c.error_type);
          expect(mapped.retryable).toBe(c.retryable);
        });
      }
    });
  } else if (file === "questions.json") {
    HANDLED_FILES.add(file);
    const questionsSpec = loadSpec<QuestionsSpec>(file);
    describe(`spec/protocol/${file}`, () => {
      describe("valid_cases", () => {
        for (const c of questionsSpec.valid_cases) {
          it(c.description, () => {
            const validated = validateQuestion(c.question);
            expect(validated).toEqual(c.question);
          });
        }
      });

      describe("invalid_cases", () => {
        for (const c of questionsSpec.invalid_cases) {
          it(c.description, () => {
            expect(() => validateQuestion(c.question)).toThrow(OpenWatchError);
          });
        }
      });
    });
  } else if (file === "state_machine.json") {
    HANDLED_FILES.add(file);
    const smSpec = loadSpec<StateMachineSpec>(file);
    describe(`spec/protocol/${file}`, () => {
      it("matches canonical states, timeouts, limits, and HTTP retry statuses", () => {
        expect([...STREAM_STATES]).toEqual(smSpec.states);
        expect(TIMEOUTS_S).toEqual(smSpec.timeouts_s);
        expect(LIMITS).toEqual(smSpec.limits);
        expect([...HTTP_RETRY_STATUSES]).toEqual(smSpec.http_retry_statuses);
      });

      it("every transition references valid canonical states", () => {
        const stateSet = new Set<string>(STREAM_STATES);
        for (const t of smSpec.transitions) {
          expect(stateSet.has(t.from)).toBe(true);
          expect(stateSet.has(t.to)).toBe(true);
        }
      });
    });
  }
}
