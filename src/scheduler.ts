// Decides what a campaign runs next and what its results mean. Pure: the
// Campaign Durable Object does the storing, calling and timekeeping.
//
//   plan(state)            -> the next wave, to be saved before it is sent
//   settle(state, results) -> the wave's results counted, and the wave cleared
//
// Only a wave in the saved state can be settled, and settling clears it, so
// re-running either step from saved state cannot count a chunk twice.
import { chunksIn, type CampaignConfig } from "./params.ts";

export const MAX_ATTEMPTS = 3; // per chunk and per replay
export const MAX_REPLAYS = 5; // the lowest failing seeds are replayed
export const MAX_LISTED = 200; // the lowest failing seeds are kept; the rest are only counted

export type Run = { hash: string; steps: number };
export type Failure = Run & { seed: number };
export type FoundFailure = Failure & { explorer: number };
export type ChunkResult = { failures: Failure[]; steps: number };
export type ReplayResult = Run & { failed: boolean };

export type ExploreJob = { chunk: number; start: number; count: number; explorer: number; attempt: number };
export type ReplayJob = { seed: number; attempt: number };
export type Wave = { kind: "explore"; jobs: ExploreJob[] } | { kind: "replay"; jobs: ReplayJob[] };

// Results line up with the wave's jobs. A missing one counts as a failed call.
export type WaveResults =
  | { kind: "explore"; results: PromiseSettledResult<ChunkResult>[] }
  | { kind: "replay"; results: PromiseSettledResult<ReplayResult>[] }
  | { kind: "lost"; reason: string };

export type Replay = Failure & {
  attempts: number;
  outcome: "pending" | "identical" | "diverged" | "unavailable";
};

export type SchedulerState = {
  config: CampaignConfig;
  nextChunk: number;
  retries: ExploreJob[]; // never longer than one wave: plan() sends retries first
  wave: Wave | null;
  failures: FoundFailure[];
  replays: Replay[];
  seedsRun: number;
  failingSeeds: number;
  steps: number;
  waves: number;
  failedCalls: number;
  lastError: string | null;
  perExplorer: { seeds: number; fails: number }[];
};

type Shortfall = { failingSeeds: number; missingSeeds: number };

export type Status =
  | { kind: "running" }
  | { kind: "verifying" }
  | { kind: "passed" }
  | ({ kind: "bug-found" } & Shortfall)
  | ({ kind: "nondeterministic"; divergedSeeds: number[] } & Shortfall)
  | ({ kind: "incomplete"; unverifiedSeeds: number[] } & Shortfall);

export function initialState(config: CampaignConfig): SchedulerState {
  return {
    config,
    nextChunk: 0,
    retries: [],
    wave: null,
    failures: [],
    replays: [],
    seedsRun: 0,
    failingSeeds: 0,
    steps: 0,
    waves: 0,
    failedCalls: 0,
    lastError: null,
    perExplorer: Array.from({ length: config.parallelism }, () => ({ seeds: 0, fails: 0 })),
  };
}

const exploring = (s: SchedulerState) =>
  s.wave?.kind === "explore" || s.retries.length > 0 || s.nextChunk < chunksIn(s.config);

export function statusOf(s: SchedulerState): Status {
  if (exploring(s)) return { kind: "running" };
  if (s.replays.some((r) => r.outcome === "pending")) return { kind: "verifying" };

  const seedsWith = (outcome: Replay["outcome"]) =>
    s.replays.filter((r) => r.outcome === outcome).map((r) => r.seed);
  const divergedSeeds = seedsWith("diverged");
  const unverifiedSeeds = seedsWith("unavailable");
  const shortfall = { failingSeeds: s.failingSeeds, missingSeeds: s.config.totalSeeds - s.seedsRun };

  if (divergedSeeds.length > 0) return { kind: "nondeterministic", divergedSeeds, ...shortfall };
  if (unverifiedSeeds.length > 0) return { kind: "incomplete", unverifiedSeeds, ...shortfall };
  if (s.failingSeeds > 0) return { kind: "bug-found", ...shortfall };
  if (s.seedsRun === s.config.totalSeeds) return { kind: "passed" };
  return { kind: "incomplete", unverifiedSeeds, ...shortfall };
}

export const isFinal = (status: Status) => status.kind !== "running" && status.kind !== "verifying";

// Leaves a wave that is already planned alone, and plans none once the status is final.
export function plan(s: SchedulerState): SchedulerState {
  if (s.wave) return s;
  if (!exploring(s)) {
    const jobs = s.replays
      .filter((r) => r.outcome === "pending")
      .map((r) => ({ seed: r.seed, attempt: r.attempts + 1 }));
    return jobs.length > 0 ? { ...s, wave: { kind: "replay", jobs } } : s;
  }

  const { totalSeeds, startSeed, chunk: size, parallelism } = s.config;
  // Every retry comes from the previous wave, so moving each one along by one
  // gives it another Explorer without putting two on the same one.
  const jobs = s.retries.map((job) => ({
    ...job,
    explorer: (job.explorer + 1) % parallelism,
    attempt: job.attempt + 1,
  }));
  const busy = new Set(jobs.map((job) => job.explorer));
  let nextChunk = s.nextChunk;
  for (let explorer = 0; explorer < parallelism && nextChunk < chunksIn(s.config); explorer++) {
    if (busy.has(explorer)) continue;
    const chunk = nextChunk++;
    const offset = chunk * size;
    jobs.push({ chunk, start: startSeed + offset, count: Math.min(size, totalSeeds - offset), explorer, attempt: 1 });
  }
  return { ...s, nextChunk, retries: [], wave: { kind: "explore", jobs } };
}

const lowest = <T extends { seed: number }>(n: number, failures: T[]) =>
  failures.sort((a, b) => a.seed - b.seed).slice(0, n);

export function settle(s: SchedulerState, wave: WaveResults): SchedulerState {
  if (!s.wave) return s;
  const next: SchedulerState = {
    ...s,
    wave: null,
    retries: [],
    waves: s.waves + 1,
    perExplorer: s.perExplorer.map((p) => ({ ...p })),
  };
  const callFailed = (result?: PromiseRejectedResult) => {
    const reason = result ? result.reason : wave.kind === "lost" ? wave.reason : "no result";
    next.failedCalls++;
    next.lastError = String(reason).slice(0, 300);
  };

  if (s.wave.kind === "explore") {
    const results = wave.kind === "explore" ? wave.results : [];
    const found: FoundFailure[] = [];
    s.wave.jobs.forEach((job, i) => {
      const result = results[i];
      if (result?.status !== "fulfilled") {
        callFailed(result);
        if (job.attempt < MAX_ATTEMPTS) next.retries.push(job);
        return;
      }
      const { failures, steps } = result.value;
      next.seedsRun += job.count;
      next.steps += steps;
      next.failingSeeds += failures.length;
      next.perExplorer[job.explorer].seeds += job.count;
      next.perExplorer[job.explorer].fails += failures.length;
      for (const f of failures) found.push({ ...f, explorer: job.explorer });
    });
    const replays = found.map(({ explorer: _, ...f }): Replay => ({ ...f, attempts: 0, outcome: "pending" }));
    next.failures = lowest(MAX_LISTED, [...s.failures, ...found]);
    next.replays = lowest(MAX_REPLAYS, [...s.replays, ...replays]);
  } else {
    const { jobs } = s.wave;
    const results = wave.kind === "replay" ? wave.results : [];
    next.replays = s.replays.map((replay): Replay => {
      const i = jobs.findIndex((job) => job.seed === replay.seed);
      if (i < 0) return replay;
      const attempts = jobs[i].attempt;
      const result = results[i];
      if (result?.status !== "fulfilled") {
        callFailed(result);
        return { ...replay, attempts, outcome: attempts < MAX_ATTEMPTS ? "pending" : "unavailable" };
      }
      const { failed, hash, steps } = result.value;
      const same = failed && hash === replay.hash && steps === replay.steps;
      return { ...replay, attempts, outcome: same ? "identical" : "diverged" };
    });
  }
  return next;
}
