import { DurableObject } from "cloudflare:workers";
import unkernelModule from "./unkernel.wasm?module";
import dashboard from "./dashboard.html?raw";

// ---------- the unkernel: a zero-import WASM module ----------
type Unkernel = {
  memory: WebAssembly.Memory;
  run(seed: bigint, maxTime: number, flags: number): number;
  trace_hash(): bigint;
  steps(): number;
  trace_ptr(): number;
  trace_len(): number;
};

const VERBOSE = 1;
const FIXED = 2;

function instantiate(): Unkernel {
  // No imports object: the module cannot touch time, randomness, I/O or the
  // host in any way. Its behavior is a pure function of its inputs.
  return new WebAssembly.Instance(unkernelModule, {}).exports as unknown as Unkernel;
}

// WASM i64 arrives as a signed BigInt; show it as the u64 the module computed.
const hex = (h: bigint) => BigInt.asUintN(64, h).toString(16).padStart(16, "0");

export type Failure = { seed: number; hash: string; steps: number };
export type ChunkResult = { ran: number; failures: Failure[]; steps: number };
export type Replay = { seed: number; failed: boolean; hash: string; steps: number; trace: string };

// ---------- Explorer: one shard of the state-space search ----------
export class Explorer extends DurableObject<Env> {
  #vm?: Unkernel;
  get vm() {
    return (this.#vm ??= instantiate());
  }

  explore(start: number, count: number, maxTime: number, fixed: boolean): ChunkResult {
    const vm = this.vm;
    const flags = fixed ? FIXED : 0;
    const failures: Failure[] = [];
    let steps = 0;
    for (let s = start; s < start + count; s++) {
      const failed = vm.run(BigInt(s), maxTime, flags);
      steps += vm.steps();
      if (failed) failures.push({ seed: s, hash: hex(vm.trace_hash()), steps: vm.steps() });
    }
    return { ran: count, failures, steps };
  }

  replay(seed: number, maxTime: number, fixed: boolean): Replay {
    const vm = this.vm;
    const failed = vm.run(BigInt(seed), maxTime, VERBOSE | (fixed ? FIXED : 0)) === 1;
    const bytes = new Uint8Array(vm.memory.buffer, vm.trace_ptr(), vm.trace_len());
    return {
      seed,
      failed,
      hash: hex(vm.trace_hash()),
      steps: vm.steps(),
      trace: new TextDecoder().decode(bytes),
    };
  }
}

// ---------- Campaign: fans chunks of seeds out to many Explorers ----------
export type CampaignConfig = {
  totalSeeds: number;
  startSeed: number;
  chunk: number; // seeds per Explorer call
  parallelism: number; // Explorers running at once (one wave)
  maxTime: number; // simulated ms per run
  fixed: boolean;
};

type State = CampaignConfig & {
  id: string;
  nextChunk: number;
  retry: number[];
  seedsDone: number;
  steps: number;
  errors: number;
  waves: number;
  startedAt: number;
  finishedAt: number | null;
  perExplorer: { seeds: number; fails: number }[];
  lastError: string | null;
};

const MAX_PARALLELISM = 40; // stays under the Free plan's 50 subrequests per invocation
const MAX_LISTED = 200;
const VERIFY = 5;

export class Campaign extends DurableObject<Env> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS failures (
        seed INTEGER PRIMARY KEY, hash TEXT, steps INTEGER, explorer INTEGER,
        replay_hash TEXT, replay_explorer TEXT
      )`);
  }

  async start(id: string, cfg: CampaignConfig) {
    const parallelism = Math.max(1, Math.min(MAX_PARALLELISM, cfg.parallelism));
    const state: State = {
      ...cfg,
      parallelism,
      id,
      nextChunk: 0,
      retry: [],
      seedsDone: 0,
      steps: 0,
      errors: 0,
      waves: 0,
      startedAt: Date.now(),
      finishedAt: null,
      perExplorer: Array.from({ length: parallelism }, () => ({ seeds: 0, fails: 0 })),
      lastError: null,
    };
    await this.ctx.storage.put("state", state);
    await this.ctx.storage.setAlarm(Date.now());
  }

  explorer(name: string) {
    return this.ctx.exports.Explorer.getByName(name);
  }

  async alarm() {
    const s = (await this.ctx.storage.get<State>("state"))!;
    const totalChunks = Math.ceil(s.totalSeeds / s.chunk);

    // Dispatch one wave: up to `parallelism` chunks, each to its own Explorer.
    const jobs: { chunk: number; k: number }[] = [];
    for (let k = 0; k < s.parallelism; k++) {
      const chunk = s.retry.shift() ?? (s.nextChunk < totalChunks ? s.nextChunk++ : undefined);
      if (chunk === undefined) break;
      jobs.push({ chunk, k });
    }

    if (jobs.length > 0) {
      const results = await Promise.allSettled(
        jobs.map(({ chunk, k }) => {
          const start = s.startSeed + chunk * s.chunk;
          const count = Math.min(s.chunk, s.totalSeeds - chunk * s.chunk);
          return this.explorer(`${s.id}/${k}`).explore(start, count, s.maxTime, s.fixed);
        }),
      );
      results.forEach((r, i) => {
        const { chunk, k } = jobs[i];
        if (r.status === "rejected") {
          s.errors++;
          s.lastError = String(r.reason).slice(0, 300);
          if (s.errors < 50) s.retry.push(chunk);
          return;
        }
        s.seedsDone += r.value.ran;
        s.steps += r.value.steps;
        s.perExplorer[k].seeds += r.value.ran;
        s.perExplorer[k].fails += r.value.failures.length;
        for (const f of r.value.failures) {
          this.ctx.storage.sql.exec(
            "INSERT OR IGNORE INTO failures (seed, hash, steps, explorer) VALUES (?, ?, ?, ?)",
            f.seed, f.hash, f.steps, k,
          );
        }
      });
      s.waves++;
    }

    const done = s.nextChunk >= totalChunks && s.retry.length === 0;
    if (done) {
      await this.verifyDeterminism(s);
      s.finishedAt = Date.now();
    }
    await this.ctx.storage.put("state", s);
    if (!done) await this.ctx.storage.setAlarm(Date.now());
  }

  // Re-run the first few failing seeds on a *different* Explorer (fresh WASM
  // instance, likely another machine) and check the trace hash is identical.
  async verifyDeterminism(s: State) {
    const rows = this.ctx.storage.sql
      .exec<{ seed: number }>("SELECT seed FROM failures ORDER BY seed LIMIT ?", VERIFY)
      .toArray();
    const name = `${s.id}/verify`;
    const replays = await Promise.all(
      rows.map((r) => this.explorer(name).replay(r.seed, s.maxTime, s.fixed)),
    );
    for (const r of replays) {
      this.ctx.storage.sql.exec(
        "UPDATE failures SET replay_hash = ?, replay_explorer = ? WHERE seed = ?",
        r.hash, name, r.seed,
      );
    }
  }

  async status() {
    const s = await this.ctx.storage.get<State>("state");
    if (!s) return null;
    const failures = this.ctx.storage.sql
      .exec("SELECT seed, hash, steps, explorer, replay_hash FROM failures ORDER BY seed LIMIT ?", MAX_LISTED)
      .toArray();
    const failureCount = this.ctx.storage.sql
      .exec<{ n: number }>("SELECT count(*) AS n FROM failures")
      .one().n;
    const elapsed = ((s.finishedAt ?? Date.now()) - s.startedAt) / 1000;
    const { retry: _retry, ...rest } = s;
    return {
      ...rest,
      done: s.finishedAt !== null,
      failureCount,
      failures,
      elapsedSec: elapsed,
      seedsPerSec: elapsed > 0 ? Math.round(s.seedsDone / elapsed) : 0,
    };
  }
}

// ---------- HTTP front door ----------
const int = (v: unknown, def: number, min: number, max: number) => {
  const n = Number(v ?? def);
  return Number.isFinite(n) ? Math.max(min, Math.min(max, Math.floor(n))) : def;
};

export default {
  async fetch(req, env, ctx): Promise<Response> {
    const url = new URL(req.url);
    const path = url.pathname;

    if (path === "/") {
      return new Response(dashboard, { headers: { "content-type": "text/html; charset=utf-8" } });
    }

    if (path === "/api/campaigns" && req.method === "POST") {
      const body = (await req.json().catch(() => ({}))) as Record<string, unknown>;
      const cfg: CampaignConfig = {
        totalSeeds: int(body.totalSeeds, 100_000, 1, 10_000_000),
        startSeed: int(body.startSeed, 0, 0, 2 ** 52),
        chunk: int(body.chunk, 2_000, 1, 100_000),
        parallelism: int(body.parallelism, 32, 1, MAX_PARALLELISM),
        maxTime: int(body.maxTime, 10_000, 100, 1_000_000),
        fixed: body.fixed === true,
      };
      const id = crypto.randomUUID().slice(0, 8);
      await ctx.exports.Campaign.getByName(id).start(id, cfg);
      return Response.json({ id, ...cfg });
    }

    const m = path.match(/^\/api\/campaigns\/([\w-]+)$/);
    if (m) {
      const status = await ctx.exports.Campaign.getByName(m[1]).status();
      return status ? Response.json(status) : Response.json({ error: "not found" }, { status: 404 });
    }

    if (path === "/api/replay") {
      const seed = int(url.searchParams.get("seed"), 0, 0, 2 ** 52);
      const maxTime = int(url.searchParams.get("maxTime"), 10_000, 100, 1_000_000);
      const fixed = url.searchParams.get("fixed") === "1";
      const on = url.searchParams.get("on") ?? "replay";
      const r = await ctx.exports.Explorer.getByName(on).replay(seed, maxTime, fixed);
      return Response.json(r);
    }

    return new Response("not found", { status: 404 });
  },
} satisfies ExportedHandler<Env>;
