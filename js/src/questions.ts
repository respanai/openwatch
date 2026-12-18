import { OpenWatchError } from "./error.js";

export type QuestionKind =
  | "yes_no"
  | "count"
  | "moment"
  | { choice: string[] }
  | { points: { heatmap: boolean } }
  | { boxes: { heatmap: boolean } };

export interface Question {
  id: string;
  text: string;
  type: QuestionKind;
}

/** Validate a single Span-03 v2 question against `spec/protocol/questions.json`. */
export function validateQuestion(q: unknown): Question {
  if (!q || typeof q !== "object" || Array.isArray(q)) {
    throw new OpenWatchError("question must be an object", "invalid_config");
  }
  const rec = q as Record<string, unknown>;
  if (typeof rec.id !== "string" || rec.id.trim().length === 0) {
    throw new OpenWatchError("question id must be a non-empty string", "invalid_config");
  }
  if (typeof rec.text !== "string" || rec.text.trim().length === 0) {
    throw new OpenWatchError(
      `question '${rec.id}' text must be a non-empty string`,
      "invalid_config",
    );
  }
  const t = rec.type;
  if (t === "yes_no" || t === "count" || t === "moment") {
    return { id: rec.id, text: rec.text, type: t };
  }
  if (t && typeof t === "object" && !Array.isArray(t)) {
    const typeObj = t as Record<string, unknown>;
    const keys = Object.keys(typeObj);
    if (keys.length === 1 && keys[0] === "choice") {
      const choices = typeObj.choice;
      if (!Array.isArray(choices) || choices.length < 2 || choices.length > 32) {
        throw new OpenWatchError(
          `choice question '${rec.id}' must have 2 to 32 options`,
          "invalid_config",
        );
      }
      const seen = new Set<string>();
      for (const opt of choices) {
        if (typeof opt !== "string" || opt.trim().length === 0) {
          throw new OpenWatchError(
            `choice question '${rec.id}' options must be non-empty strings`,
            "invalid_config",
          );
        }
        if (seen.has(opt)) {
          throw new OpenWatchError(
            `choice question '${rec.id}' contains duplicate option '${opt}'`,
            "invalid_config",
          );
        }
        seen.add(opt);
      }
      return { id: rec.id, text: rec.text, type: { choice: choices as string[] } };
    }
    if (keys.length === 1 && (keys[0] === "points" || keys[0] === "boxes")) {
      const cfg = typeObj[keys[0]];
      if (
        !cfg ||
        typeof cfg !== "object" ||
        Array.isArray(cfg) ||
        typeof (cfg as Record<string, unknown>).heatmap !== "boolean"
      ) {
        throw new OpenWatchError(
          `${keys[0]} question '${rec.id}' must specify { heatmap: boolean }`,
          "invalid_config",
        );
      }
      const heatmap = (cfg as { heatmap: boolean }).heatmap;
      return {
        id: rec.id,
        text: rec.text,
        type: keys[0] === "points" ? { points: { heatmap } } : { boxes: { heatmap } },
      };
    }
  }
  throw new OpenWatchError(`question '${rec.id}' has unknown type`, "invalid_config");
}

/** Extract the v2 discriminator for signals and verifiers. */
export function questionKind({ type }: Question) {
  if (type === "yes_no" || type === "moment" || type === "count") return type;
  if (typeof type === "object" && type !== null) {
    if ("choice" in type) return "choice";
    if ("points" in type) return "points";
    if ("boxes" in type) return "boxes";
  }
  throw new TypeError("unsupported question type");
}
