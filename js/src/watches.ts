/**
 * Watches: plain-English questions with an answer type.
 *
 * A watch is what Span-03 is asked to track on every frame. Any sentence works;
 * there is no fixed label set. Watch text may contain `{placeholders}`:
 *
 * ```ts
 * new Condition("is the gripper holding {thing}").format({ thing: "the red cup" });
 * ```
 */

export const WATCH_TYPES = ["moment", "yes_no", "choice", "number", "point", "box"] as const;
export type WatchType = (typeof WATCH_TYPES)[number];

export const MIN_OPTIONS = 2;
export const MAX_OPTIONS = 32;

/** One entry of `watches` when opening a stream. */
export interface WatchSpec {
  name: string;
  type: WatchType;
  text: string;
  options?: string[];
  threshold?: number;
}

/** The body of `POST /ask`. */
export type QuestionSpec = Omit<WatchSpec, "name">;

/** Anything accepted where a watch is expected. */
export type WatchLike =
  | Watch
  | string
  | {
      text: string;
      type?: WatchType;
      name?: string;
      options?: readonly string[];
      threshold?: number;
    };

/** Either an iterable of watches or a name-keyed JSON map of watches. */
export type WatchesInput = Iterable<WatchLike> | Record<string, WatchLike>;

export interface WatchOptions {
  type?: WatchType;
  name?: string;
  options?: readonly string[];
  threshold?: number;
}

function slug(text: string, limit = 40): string {
  const s = text
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
  return s.slice(0, limit).replace(/_+$/, "") || "watch";
}

/** Placeholder names in a template, following Python's `str.format` rules. */
function fields(text: string): Set<string> {
  const out = new Set<string>();
  let i = 0;
  while (i < text.length) {
    const ch = text[i];
    if (ch === "{") {
      if (text[i + 1] === "{") {
        i += 2;
        continue;
      }
      const close = text.indexOf("}", i);
      if (close < 0) return new Set(); // unbalanced braces are literal text
      const inner = text.slice(i + 1, close);
      const name = inner.split(/[!:]/, 1)[0] ?? "";
      if (name) out.add(name);
      i = close + 1;
    } else if (ch === "}") {
      if (text[i + 1] !== "}") return new Set();
      i += 2;
    } else {
      i += 1;
    }
  }
  return out;
}

function fill(text: string, values: Record<string, unknown>): string {
  return text.replace(/\{\{|\}\}|\{([^{}]*)\}/g, (match, inner: string | undefined) => {
    if (match === "{{") return "{";
    if (match === "}}") return "}";
    const name = (inner ?? "").split(/[!:]/, 1)[0] ?? "";
    return String(values[name]);
  });
}

function isWatchType(value: string): value is WatchType {
  return (WATCH_TYPES as readonly string[]).includes(value);
}

function specType(name: string): WatchType | null {
  return isWatchType(name) ? name : null;
}

/** A plain-English watch. Prefer the typed subclasses below. */
export class Watch {
  readonly type: WatchType;
  readonly text: string;
  readonly name: string;
  readonly options: readonly string[] | null;
  readonly threshold: number | null;
  /** @internal */
  protected readonly autoName: boolean;

  constructor(text: string, opts: WatchOptions = {}) {
    const type = opts.type;
    if (type === undefined || !isWatchType(type)) {
      throw new Error(
        `watch type must be one of ${WATCH_TYPES.join(", ")}; got ${JSON.stringify(type ?? null)}`,
      );
    }
    const trimmed = text.trim();
    if (!trimmed) throw new Error("watch text must not be empty");
    const options = opts.options != null ? opts.options.map((o) => o.trim()) : null;
    if (type === "choice") {
      if (
        options === null ||
        options.length < MIN_OPTIONS ||
        options.length > MAX_OPTIONS ||
        !options.every(Boolean)
      ) {
        throw new Error(`choice watches need ${MIN_OPTIONS} to ${MAX_OPTIONS} options`);
      }
    } else if (options !== null) {
      throw new Error(`only choice watches take options, not '${type}'`);
    }
    if (opts.threshold !== undefined) {
      if (
        typeof opts.threshold !== "number" ||
        !Number.isFinite(opts.threshold) ||
        opts.threshold < 0 ||
        opts.threshold > 1
      ) {
        throw new RangeError(`watch threshold must be between 0 and 1, got ${opts.threshold}`);
      }
    }
    this.type = type;
    this.text = trimmed;
    this.options = options ? Object.freeze([...options]) : null;
    this.threshold = opts.threshold ?? null;
    this.autoName = !opts.name;
    this.name = opts.name || slug(trimmed);
  }

  // Templates ----------------------------------------------------------------

  /** Placeholders still to fill. */
  get variables(): ReadonlySet<string> {
    return new Set([...fields(this.text), ...fields(this.name)]);
  }

  /** Fill every placeholder and return a new watch. */
  format(values: Record<string, unknown>): this {
    const missing = [...this.variables].filter((v) => !(v in values)).sort();
    if (missing.length) throw new Error(`missing template values: ${missing.join(", ")}`);
    const text = fields(this.text).size ? fill(this.text, values) : this.text;
    let name: string | undefined;
    if (this.autoName) name = undefined;
    else if (fields(this.name).size) name = fill(this.name, values);
    else name = this.name;
    return this.replace(text, name);
  }

  /** Fill some placeholders and keep the rest. */
  partial(values: Record<string, unknown>): this {
    const keep: Record<string, string> = {};
    for (const v of this.variables) if (!(v in values)) keep[v] = `{${v}}`;
    return this.format({ ...values, ...keep });
  }

  renamed(name: string): this {
    return this.replace(this.text, name);
  }

  private replace(text: string, name: string | undefined): this {
    const clone = Object.create(Object.getPrototypeOf(this) as object) as this;
    const fresh = new Watch(text, {
      type: this.type,
      ...(name !== undefined ? { name } : {}),
      ...(this.options ? { options: this.options } : {}),
      ...(this.threshold !== null ? { threshold: this.threshold } : {}),
    });
    Object.assign(clone, fresh);
    return clone;
  }

  // Wire format --------------------------------------------------------------

  /** Body of one entry in `watches` when opening a stream. */
  toApi(): WatchSpec {
    const variables = [...this.variables].sort();
    if (variables.length) {
      throw new Error(`watch '${this.name}' has unfilled placeholders: ${variables.join(", ")}`);
    }
    const body: WatchSpec = { name: this.name, type: this.type, text: this.text };
    if (this.options) body.options = [...this.options];
    if (this.threshold !== null) body.threshold = this.threshold;
    return body;
  }

  /** Body of `POST /ask` (no name). */
  asQuestion(): QuestionSpec {
    const { name: _name, ...question } = this.toApi();
    return question;
  }

  equals(other: unknown): boolean {
    return (
      other instanceof Watch &&
      other.type === this.type &&
      other.text === this.text &&
      other.name === this.name &&
      other.threshold === this.threshold &&
      JSON.stringify(other.options) === JSON.stringify(this.options)
    );
  }

  toJSON(): WatchSpec {
    const body: WatchSpec = { name: this.name, type: this.type, text: this.text };
    if (this.options) body.options = [...this.options];
    if (this.threshold !== null) body.threshold = this.threshold;
    return body;
  }

  toString(): string {
    const options = this.options ? `, options=${JSON.stringify(this.options)}` : "";
    return `${this.constructor.name}(${JSON.stringify(this.text)}, type=${this.type}${options}, name=${this.name})`;
  }
}

/** Something that happens at a moment: `new Event("a person enters the room")`. */
export class Event extends Watch {
  declare readonly type: "moment";

  constructor(text: string, opts: { name?: string; threshold?: number } = {}) {
    super(text, { ...opts, type: "moment" });
  }
}

/** Something that is true or false over time: `new Condition("the door is open")`. */
export class Condition extends Watch {
  declare readonly type: "yes_no";

  constructor(text: string, opts: { name?: string; threshold?: number } = {}) {
    super(text, { ...opts, type: "yes_no" });
  }
}

/** Which of 2 to 32 options: `new Category("traffic light", ["red", "yellow", "green"])`. */
export class Category extends Watch {
  declare readonly type: "choice";

  constructor(
    text: string,
    options: readonly string[],
    opts: { name?: string; threshold?: number } = {},
  ) {
    super(text, { ...opts, type: "choice", options });
  }
}

/** How many: `new Count("people in line")`. Values are raw floats. */
export class Count extends Watch {
  declare readonly type: "number";

  constructor(text: string, opts: { name?: string; threshold?: number } = {}) {
    super(text, { ...opts, type: "number" });
  }
}

export type LocationShape = "box" | "point";

/** Where something is: `new Location("the yellow cup")` (a box) or `{ shape: "point" }`. */
export class Location extends Watch {
  declare readonly type: LocationShape;

  constructor(
    text: string,
    opts: { shape?: LocationShape; name?: string; threshold?: number } = {},
  ) {
    const shape = opts.shape ?? "box";
    if (shape !== "box" && shape !== "point") {
      throw new Error(`shape must be 'box' or 'point', got ${JSON.stringify(shape)}`);
    }
    super(text, {
      type: shape,
      ...(opts.name !== undefined ? { name: opts.name } : {}),
      ...(opts.threshold !== undefined ? { threshold: opts.threshold } : {}),
    });
  }

  get shape(): LocationShape {
    return this.type;
  }
}

const TYPED: Record<WatchType, abstract new (...args: never[]) => Watch> = {
  moment: Event,
  yes_no: Condition,
  choice: Category,
  number: Count,
  point: Location,
  box: Location,
};

/** Return `watch` as an instance of the typed subclass for its type (same fields). */
function retype(watch: Watch): Watch {
  const cls = TYPED[watch.type];
  if (watch instanceof cls) return watch;
  const clone = Object.create(cls.prototype as object) as Watch;
  Object.assign(clone, watch);
  return clone;
}

/**
 * Parse `[name=]type:text[|option|option...]`, e.g. `light=choice:light|red|green`.
 *
 * `type` must be one of the 6 Span-03 API watch types:
 * `moment`, `yes_no`, `choice`, `number`, `point`, or `box`.
 */
export function parseWatch(spec: string): Watch {
  const colon = spec.indexOf(":");
  if (colon < 0) throw new Error(`watch spec must look like 'type:text', got '${spec}'`);
  const head = spec.slice(0, colon);
  const rest = spec.slice(colon + 1);
  const eq = head.lastIndexOf("=");
  const name = eq >= 0 ? head.slice(0, eq).trim() : "";
  const rawType = (eq >= 0 ? head.slice(eq + 1) : head).trim();
  const type = specType(rawType);
  if (type === null) {
    const known = WATCH_TYPES.join(", ");
    throw new Error(`unknown watch type '${rawType}'; use one of ${known}`);
  }
  const [text = "", ...options] = rest.split("|");
  const watch = new Watch(text, {
    type,
    ...(name ? { name } : {}),
    ...(options.length ? { options: options.map((o) => o.trim()) } : {}),
  });
  return retype(watch);
}

/** Accept a {@link Watch}, an API-shaped object, a spec string or a plain question. */
export function coerceWatch(value: WatchLike, defaultType: WatchType = "yes_no"): Watch {
  if (value instanceof Watch) return value;
  if (typeof value === "string") {
    const head = value.split(":", 1)[0] ?? "";
    const typeName = head.slice(head.lastIndexOf("=") + 1).trim();
    if (value.includes(":") && specType(typeName) !== null) return parseWatch(value);
    return retype(new Watch(value, { type: defaultType }));
  }
  const { text, type: rawType, name, options, threshold, ...extra } = value;
  const type = specType(String(rawType ?? defaultType));
  if (type === null) {
    throw new Error(
      `unknown watch type '${String(rawType)}'; use one of ${WATCH_TYPES.join(", ")}`,
    );
  }
  const unknown = Object.keys(extra).sort();
  if (unknown.length) throw new Error(`unknown watch fields: ${unknown.join(", ")}`);
  if (typeof text !== "string" || !text.trim()) {
    throw new TypeError("watch must include non-empty 'text'");
  }
  const watch = new Watch(text, {
    type,
    ...(name != null ? { name } : {}),
    ...(options != null ? { options } : {}),
    ...(threshold !== undefined ? { threshold } : {}),
  });
  return retype(watch);
}

function coerceNamedWatch(name: string, value: WatchLike): Watch {
  const cleanName = name.trim();
  if (!cleanName) throw new Error("watch name must not be empty");
  if (value instanceof Watch) {
    const autoName = (value as unknown as { autoName: boolean }).autoName;
    if (!autoName && value.name !== cleanName) {
      throw new Error(`watch map key '${cleanName}' conflicts with watch name '${value.name}'`);
    }
    return value.renamed(cleanName);
  }
  if (typeof value === "string") {
    const watch = coerceWatch(value);
    const autoName = (watch as unknown as { autoName: boolean }).autoName;
    if (!autoName && watch.name !== cleanName) {
      throw new Error(`watch map key '${cleanName}' conflicts with watch name '${watch.name}'`);
    }
    return watch.renamed(cleanName);
  }
  if (value.name !== undefined && value.name.trim() !== cleanName) {
    throw new Error(`watch map key '${cleanName}' conflicts with watch name '${value.name}'`);
  }
  return coerceWatch({ ...value, name: cleanName });
}

function isIterableWatches(value: WatchesInput): value is Iterable<WatchLike> {
  return typeof (value as Iterable<WatchLike>)[Symbol.iterator] === "function";
}

/** Coerce a list or name-keyed object of watches and verify unique names. */
export function coerceWatches(values: WatchesInput, opts: { allowEmpty?: boolean } = {}): Watch[] {
  const watches = isIterableWatches(values)
    ? [...values].map((v) => coerceWatch(v))
    : Object.entries(values).map(([name, raw]) => coerceNamedWatch(name, raw));
  if (!watches.length && !opts.allowEmpty) throw new Error("at least one watch is required");
  const seen = new Set<string>();
  for (const watch of watches) {
    if (seen.has(watch.name)) {
      throw new Error(`watch names must be unique; '${watch.name}' is repeated`);
    }
    seen.add(watch.name);
  }
  return watches;
}
