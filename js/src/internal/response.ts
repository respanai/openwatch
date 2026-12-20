import { OpenWatchError } from "../error.js";

export function responseObject(text: string, operation: string): Record<string, unknown> {
  let data: unknown;
  try {
    data = JSON.parse(text);
  } catch {
    // SyntaxError may include a snippet of the response.
    throw new OpenWatchError(`invalid ${operation} JSON`, "transport_error");
  }
  if (!data || typeof data !== "object" || Array.isArray(data)) {
    throw new OpenWatchError(`invalid ${operation} response`, "transport_error");
  }
  return data as Record<string, unknown>;
}
