import { createSpanProxy, type SpanProxy, type SpanProxyOptions } from "@respan/respan/next";
import { apiKey, defaultGateway, gateway } from "./gateway.js";

export type {
  AuthorizeResult,
  SpanProxyOptions as OpenWatchProxyOptions,
  RouteContext,
  RouteHandler,
  SpanProxy as OpenWatchProxy,
} from "@respan/respan/next";

export function createOpenWatchProxy(options: SpanProxyOptions): SpanProxy {
  return createSpanProxy({
    ...options,
    get baseUrl() {
      return gateway(options.baseUrl) || defaultGateway;
    },
    apiKey: () => {
      const key = typeof options.apiKey === "function" ? options.apiKey() : options.apiKey;
      return key || apiKey();
    },
  });
}
