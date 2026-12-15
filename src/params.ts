export type CampaignConfig = {
  totalSeeds: number;
  startSeed: number;
  chunk: number; // seeds per Explorer call
  parallelism: number; // Explorers running at once (one wave)
  maxTime: number; // simulated ms per run
  fixed: boolean;
};

export type ReplayParams = { seed: number; maxTime: number; fixed: boolean; on: string };

export type Parsed<T> = { ok: true; value: T } | { ok: false; error: string };

type Range = { min: number; max: number; default: number };

export const LIMITS = {
  totalSeeds: { min: 1, max: 10_000_000, default: 100_000 },
  startSeed: { min: 0, max: 2 ** 52, default: 0 },
  chunk: { min: 1, max: 100_000, default: 2_000 },
  // 40 stays under the Free plan's 50 subrequests per invocation.
  parallelism: { min: 1, max: 40, default: 32 },
  maxTime: { min: 100, max: 1_000_000, default: 10_000 },
} satisfies Record<string, Range>;

// Any seed a campaign can reach must be replayable.
const SEED: Range = { min: 0, max: LIMITS.startSeed.max + LIMITS.totalSeeds.max - 1, default: 0 };

// Simulated ms (seeds * maxTime) allowed in one Explorer call. CPU time is
// proportional to it: 2e8 took up to 5.5 s in Node on a busy M1, against the
// 30 s a Durable Object request gets.
export const MAX_CALL_COST = 200_000_000;

// At 3 attempts each, a campaign where every call fails stays well under the
// Free plan's 100,000 requests a day.
export const MAX_CHUNKS = 10_000;

export const chunksIn = ({ totalSeeds, chunk }: Pick<CampaignConfig, "totalSeeds" | "chunk">) =>
  Math.ceil(totalSeeds / chunk);

class InvalidInput extends Error {}

function parsed<T>(parse: () => T): Parsed<T> {
  try {
    return { ok: true, value: parse() };
  } catch (e) {
    if (e instanceof InvalidInput) return { ok: false, error: e.message };
    throw e;
  }
}

const show = (v: unknown) => {
  // Never stringified: a deeply nested value would overflow the stack.
  if (typeof v === "object" && v !== null) return Array.isArray(v) ? "an array" : "an object";
  const text = JSON.stringify(v);
  return text.length > 60 ? `${text.slice(0, 60)}...` : text;
};

function integer(name: string, v: unknown, range: Range): number {
  if (v === undefined) return range.default;
  if (typeof v !== "number" || !Number.isInteger(v) || v < range.min || v > range.max) {
    throw new InvalidInput(`${name} must be an integer from ${range.min} to ${range.max}, got ${show(v)}`);
  }
  return v;
}

function rejectUnknown(kind: string, names: Iterable<string>, known: string[]) {
  for (const name of names) {
    if (!known.includes(name)) {
      throw new InvalidInput(`unknown ${kind} ${show(name)}; expected ${known.join(", ")}`);
    }
  }
}

export function parseCampaign(text: string): Parsed<CampaignConfig> {
  return parsed(() => {
    let body: unknown;
    try {
      body = JSON.parse(text);
    } catch {
      throw new InvalidInput("body is not valid JSON");
    }
    if (typeof body !== "object" || body === null || Array.isArray(body)) {
      throw new InvalidInput(`body must be a JSON object, got ${show(body)}`);
    }
    rejectUnknown("field", Object.keys(body), [...Object.keys(LIMITS), "fixed"]);
    const fields = body as Record<string, unknown>;
    const field = (name: keyof typeof LIMITS) => integer(name, fields[name], LIMITS[name]);
    const { fixed = false } = fields;
    if (typeof fixed !== "boolean") throw new InvalidInput(`fixed must be true or false, got ${show(fixed)}`);

    const cfg: CampaignConfig = {
      totalSeeds: field("totalSeeds"),
      startSeed: field("startSeed"),
      chunk: field("chunk"),
      parallelism: field("parallelism"),
      maxTime: field("maxTime"),
      fixed,
    };
    const seedsPerCall = Math.min(cfg.chunk, cfg.totalSeeds);
    if (seedsPerCall * cfg.maxTime > MAX_CALL_COST) {
      throw new InvalidInput(
        `each call would simulate ${seedsPerCall} seeds * ${cfg.maxTime} ms = ${seedsPerCall * cfg.maxTime} ms, ` +
          `over the limit of ${MAX_CALL_COST}; lower chunk or maxTime`,
      );
    }
    if (chunksIn(cfg) > MAX_CHUNKS) {
      throw new InvalidInput(
        `${cfg.totalSeeds} seeds at ${cfg.chunk} per call is ${chunksIn(cfg)} calls, ` +
          `over the limit of ${MAX_CHUNKS}; raise chunk or lower totalSeeds`,
      );
    }
    return cfg;
  });
}

export function parseReplay(query: URLSearchParams): Parsed<ReplayParams> {
  return parsed(() => {
    rejectUnknown("parameter", query.keys(), ["seed", "maxTime", "fixed", "on"]);
    const one = (name: string) => {
      const values = query.getAll(name);
      if (values.length > 1) throw new InvalidInput(`${name} is given more than once`);
      return values[0];
    };
    const digits = (name: string, range: Range) => {
      const v = one(name);
      return integer(name, v !== undefined && /^\d+$/.test(v) ? Number(v) : v, range);
    };
    const fixed = one("fixed") ?? "0";
    if (fixed !== "0" && fixed !== "1") throw new InvalidInput(`fixed must be 0 or 1, got ${show(fixed)}`);
    const on = one("on") ?? "replay";
    if (!/^[\w/-]{1,64}$/.test(on)) {
      throw new InvalidInput(`on must be 1 to 64 letters, digits, "_", "-" or "/", got ${show(on)}`);
    }
    return { seed: digits("seed", SEED), maxTime: digits("maxTime", LIMITS.maxTime), fixed: fixed === "1", on };
  });
}
