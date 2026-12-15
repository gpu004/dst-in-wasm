import { DurableObject } from "cloudflare:workers";
import unkernelModule from "./unkernel.wasm?module";
import dashboard from "./dashboard.html?raw";
import { parseCampaign, parseReplay, type CampaignConfig } from "./params.ts";
import {
  initialState, isFinal, plan, settle, statusOf,
  type ChunkResult, type Failure, type ReplayResult, type SchedulerState, type Wave, type WaveResults,
} from "./scheduler.ts";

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

export type Trace = ReplayResult & { seed: number; trace: string };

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
    return { failures, steps };
  }

  replay(seed: number, maxTime: number, fixed: boolean): Trace {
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
type Saved = {
  id: string;
  startedAt: number;
  finishedAt: number | null;
  scheduler: SchedulerState;
};

export class Campaign extends DurableObject<Env> {
  #alarmRunning = false;

  #load() {
    return this.ctx.storage.kv.get<Saved>("campaign");
  }

  async start(id: string, config: CampaignConfig) {
    const saved: Saved = { id, startedAt: Date.now(), finishedAt: null, scheduler: initialState(config) };
    this.ctx.storage.kv.put("campaign", saved);
    await this.ctx.storage.setAlarm(Date.now());
  }

  async alarm() {
    this.#alarmRunning = true;
    try {
      await this.#step();
    } finally {
      this.#alarmRunning = false;
    }
  }

  async #step() {
    const saved = this.#load();
    if (!saved || saved.finishedAt !== null) return;
    if (saved.scheduler.wave) {
      // The last alarm died between sending this wave and saving its results.
      // Settling it as lost uses up an attempt, so a wave that always kills the
      // alarm still ends; a fresh alarm also gets a fresh set of alarm retries.
      return this.#finishWave(saved, { kind: "lost", reason: "the alarm was interrupted before the wave was saved" });
    }
    const planned: Saved = { ...saved, scheduler: plan(saved.scheduler) };
    const { wave, config } = planned.scheduler;
    if (!wave) return;
    this.ctx.storage.kv.put("campaign", planned);
    await this.#finishWave(planned, await this.#send(saved.id, wave, config));
  }

  async #send(id: string, wave: Wave, { maxTime, fixed }: CampaignConfig): Promise<WaveResults> {
    const explorer = (name: string) => this.ctx.exports.Explorer.getByName(`${id}/${name}`);
    if (wave.kind === "explore") {
      const results = await Promise.allSettled(
        wave.jobs.map(async (job): Promise<ChunkResult> =>
          explorer(`${job.explorer}`).explore(job.start, job.count, maxTime, fixed)),
      );
      return { kind: "explore", results };
    }
    // Replays go to an Explorer that did not find the failure (fresh WASM
    // instance, likely another machine), and to another one on each retry.
    const results = await Promise.allSettled(
      wave.jobs.map(async (job): Promise<ReplayResult> =>
        explorer(`verify-${job.attempt}`).replay(job.seed, maxTime, fixed)),
    );
    return { kind: "replay", results };
  }

  // No awaits before setAlarm, so storage commits the results and the alarm together.
  async #finishWave(saved: Saved, results: WaveResults) {
    const scheduler = settle(saved.scheduler, results);
    const finishedAt = isFinal(statusOf(scheduler)) ? Date.now() : null;
    this.ctx.storage.kv.put<Saved>("campaign", { ...saved, scheduler, finishedAt });
    if (finishedAt === null) await this.ctx.storage.setAlarm(Date.now());
  }

  async status() {
    const saved = this.#load();
    if (!saved) return null;
    const { id, startedAt, finishedAt, scheduler: s } = saved;
    // Cloudflare drops an alarm after 6 failed retries (storage down or over
    // quota, say). Asking for the status picks such a campaign up again.
    if (finishedAt === null && !this.#alarmRunning && (await this.ctx.storage.getAlarm()) === null) {
      await this.ctx.storage.setAlarm(Date.now());
    }
    const replays = new Map(s.replays.map((r) => [r.seed, r.outcome]));
    const failures = s.failures.map((f) => ({ ...f, replay: replays.get(f.seed) ?? null }));
    const elapsedSec = ((finishedAt ?? Date.now()) - startedAt) / 1000;
    return {
      id,
      ...s.config,
      status: statusOf(s),
      seedsDone: s.seedsRun,
      failureCount: s.failingSeeds,
      failures,
      steps: s.steps,
      waves: s.waves,
      errors: s.failedCalls,
      lastError: s.lastError,
      perExplorer: s.perExplorer,
      startedAt,
      finishedAt,
      elapsedSec,
      seedsPerSec: elapsedSec > 0 ? Math.round(s.seedsRun / elapsedSec) : 0,
    };
  }
}

// ---------- HTTP front door ----------
const badRequest = (error: string) => Response.json({ error }, { status: 400 });

export default {
  async fetch(req, env, ctx): Promise<Response> {
    const url = new URL(req.url);
    const path = url.pathname;

    if (path === "/") {
      return new Response(dashboard, { headers: { "content-type": "text/html; charset=utf-8" } });
    }

    if (path === "/api/campaigns" && req.method === "POST") {
      const cfg = parseCampaign(await req.text());
      if (!cfg.ok) return badRequest(cfg.error);
      const id = crypto.randomUUID().slice(0, 8);
      await ctx.exports.Campaign.getByName(id).start(id, cfg.value);
      return Response.json({ id, ...cfg.value });
    }

    const m = path.match(/^\/api\/campaigns\/([\w-]+)$/);
    if (m) {
      const status = await ctx.exports.Campaign.getByName(m[1]).status();
      return status ? Response.json(status) : Response.json({ error: "not found" }, { status: 404 });
    }

    if (path === "/api/replay") {
      const params = parseReplay(url.searchParams);
      if (!params.ok) return badRequest(params.error);
      const { seed, maxTime, fixed, on } = params.value;
      const r = await ctx.exports.Explorer.getByName(on).replay(seed, maxTime, fixed);
      return Response.json(r);
    }

    return new Response("not found", { status: 404 });
  },
} satisfies ExportedHandler<Env>;
