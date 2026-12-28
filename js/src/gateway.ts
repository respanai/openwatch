// Resolve the original OpenWatch environment independently of RESPAN_GATEWAY_URL.
// In particular, a Respan URL must never redirect an OpenWatch key to another host.
export function gateway(explicit?: string) {
  return explicit?.trim() || globalThis.process?.env?.OPENWATCH_BASE_URL?.trim();
}
export const defaultGateway = "https://gateway.respan.ai";
export function apiKey() {
  const env = globalThis.process?.env;
  return (
    env?.RESPAN_API_KEY?.trim() ||
    env?.OPENWATCH_API_KEY?.trim() ||
    env?.SPAN03_API_KEY?.trim() ||
    ""
  );
}
