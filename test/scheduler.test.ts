import assert from "node:assert/strict";
import { test } from "node:test";
import fc from "fast-check";
import { LIMITS, MAX_CHUNKS, chunksIn, type CampaignConfig } from "../src/params.ts";
import {
  MAX_ATTEMPTS, MAX_LISTED, MAX_REPLAYS, initialState, isFinal, plan, settle, statusOf,
  type ChunkResult, type ExploreJob, type Failure, type ReplayResult, type SchedulerState, type Status, type WaveResults,
} from "../src/scheduler.ts";

type Call = "ok" | "throw";
type ReplayCall = Call | "other hash" | "other steps" | "no failure";

type World = {
  fails(seed: number): boolean;
  explore(): Call;
  replay(): ReplayCall;
  alarmDies(): boolean; // after the wave was sent, before its results were saved
};

const runOf = (seed: number) => ({ hash: `h${seed}`, steps: seed % 97 });
const seedsOf = (job: ExploreJob) => Array.from({ length: job.count }, (_, i) => job.start + i);
const ok = <T>(value: T): PromiseSettledResult<T> => ({ status: "fulfilled", value });
const thrown = (): PromiseRejectedResult => ({ status: "rejected", reason: new Error("call failed") });

function exploreResult(world: World, job: ExploreJob): PromiseSettledResult<ChunkResult> {
  if (world.explore() === "throw") return thrown();
  const failures: Failure[] = seedsOf(job).filter(world.fails).map((seed) => ({ seed, ...runOf(seed) }));
  return ok({ failures, steps: job.count });
}

function replayResult(call: ReplayCall, seed: number): PromiseSettledResult<ReplayResult> {
  const run = { ...runOf(seed), failed: true };
  switch (call) {
    case "throw": return thrown();
    case "ok": return ok(run);
    case "other hash": return ok({ ...run, hash: "other" });
    case "other steps": return ok({ ...run, steps: run.steps + 1 });
    case "no failure": return ok({ ...run, failed: false });
  }
}

function deepFreeze<T>(value: T): T {
  if (typeof value === "object" && value !== null) Object.values(Object.freeze(value)).forEach(deepFreeze);
  return value;
}

// Stated bounds. Every wave but the last MAX_ATTEMPTS exploring ones is full, then come the replays.
const maxCalls = (c: CampaignConfig) => MAX_ATTEMPTS * (chunksIn(c) + MAX_REPLAYS);
const maxWaves = (c: CampaignConfig) =>
  Math.floor((MAX_ATTEMPTS * chunksIn(c)) / c.parallelism) + MAX_ATTEMPTS + MAX_ATTEMPTS;

// Drives the scheduler as the Campaign DO does, keeping its own record of what was saved.
// Gives up far beyond the stated bounds, so only the bounds test depends on them.
function runCampaign(config: CampaignConfig, world: World) {
  const ran = new Set<number>();
  const countedTwice: number[] = [];
  const diverged = new Set<number>();
  const replayFailures = new Map<number, number>();
  let calls = 0;
  let waves = 0;
  let saved = deepFreeze(initialState(config));

  while (!isFinal(statusOf(saved))) {
    assert.ok(++waves <= 100 * maxWaves(config), "the campaign never ends");
    const previous = saved.retries;
    const planned = deepFreeze(plan(saved));
    assert.equal(plan(planned), planned, "planning again keeps the wave");
    const { wave } = planned;
    assert.ok(wave && wave.jobs.length > 0, "a campaign that is not finished has work to do");
    calls += wave.jobs.length;

    const lost = world.alarmDies();
    let results: WaveResults;
    if (wave.kind === "explore") {
      const explorers = wave.jobs.map((job) => job.explorer);
      assert.equal(new Set(explorers).size, explorers.length, "one job per Explorer");
      assert.ok(explorers.every((e) => e >= 0 && e < config.parallelism));
      if (config.parallelism > 1) {
        for (const before of previous) {
          assert.notEqual(wave.jobs.find((job) => job.chunk === before.chunk)?.explorer, before.explorer);
        }
      }
      results = { kind: "explore", results: wave.jobs.map((job) => exploreResult(world, job)) };
      if (!lost) {
        results.results.forEach((r, i) => {
          if (r.status !== "fulfilled") return;
          for (const seed of seedsOf(wave.jobs[i])) {
            if (ran.has(seed)) countedTwice.push(seed);
            ran.add(seed);
          }
        });
      }
    } else {
      const calls = wave.jobs.map(() => world.replay());
      results = { kind: "replay", results: wave.jobs.map((job, i) => replayResult(calls[i], job.seed)) };
      wave.jobs.forEach(({ seed }, i) => {
        if (lost || calls[i] === "throw") replayFailures.set(seed, (replayFailures.get(seed) ?? 0) + 1);
        else if (calls[i] !== "ok") diverged.add(seed);
      });
    }

    const outcome = settle(planned, lost ? { kind: "lost", reason: "alarm died" } : results);
    saved = deepFreeze(structuredClone(outcome));
    assert.equal(settle(saved, results), saved, "settling again changes nothing");
    assert.ok(saved.retries.length <= config.parallelism);
  }

  assert.equal(plan(saved), saved, "a finished campaign plans nothing");
  const found = new Set(saved.failures.map((f) => f.seed));
  const unverified = [...replayFailures].filter(([, n]) => n === MAX_ATTEMPTS).map(([seed]) => seed);
  return { state: saved, status: statusOf(saved), calls, waves, ran, countedTwice, found, diverged, unverified };
}

const configs: fc.Arbitrary<CampaignConfig> = fc.record({
  totalSeeds: fc.integer({ min: 1, max: 400 }),
  startSeed: fc.oneof(fc.constant(0), fc.integer(LIMITS.startSeed)),
  chunk: fc.integer({ min: 1, max: 60 }),
  parallelism: fc.integer(LIMITS.parallelism),
  maxTime: fc.constant(LIMITS.maxTime.default),
  fixed: fc.boolean(),
});

// Draws each answer from the weighted choices, so whole campaigns range from healthy to hopeless.
const answers = <T>(good: T, ...bad: T[]): fc.Arbitrary<() => T> =>
  fc.oneof(
    fc.constant([good]),
    fc.array(fc.oneof({ weight: 4, arbitrary: fc.constant(good) }, { weight: 1, arbitrary: fc.constantFrom(...bad) }), { minLength: 1, maxLength: 60 }),
    fc.array(fc.constantFrom(good, ...bad), { minLength: 1, maxLength: 60 }),
    fc.constantFrom(...bad).map((b) => [b]),
  ).map((list) => {
    let i = 0;
    return Object.assign(() => list[i++ % list.length], { [fc.toStringMethod]: () => JSON.stringify(list) });
  });

const worlds: fc.Arbitrary<World> = fc.record({
  fails: fc.oneof(
    fc.constant<number[]>([]),
    fc.array(fc.nat(400), { maxLength: 12 }),
  ).map((offsets) => Object.assign((seed: number) => offsets.includes(seed % 401), { [fc.toStringMethod]: () => JSON.stringify(offsets) })),
  explore: answers<Call>("ok", "throw"),
  replay: answers<ReplayCall>("ok", "throw", "other hash", "other steps", "no failure"),
  alarmDies: answers<boolean>(false, true),
});

const property = (name: string, check: (config: CampaignConfig, world: World) => void) =>
  test(name, () => fc.assert(fc.property(configs, worlds, check), { numRuns: 2_000 }));

property("ends within the stated bounds", (config, world) => {
  const { calls, waves } = runCampaign(config, world);
  assert.ok(waves <= maxWaves(config), `${waves} waves, bound ${maxWaves(config)}`);
  assert.ok(calls <= maxCalls(config), `${calls} calls, bound ${maxCalls(config)}`);
});

property("each seed is counted at most once", (config, world) => {
  const { state, ran, countedTwice, found } = runCampaign(config, world);
  assert.deepEqual(countedTwice, []);
  assert.equal(state.seedsRun, ran.size);
  assert.equal(state.failingSeeds, found.size);
});

property("passed means every seed ran and none failed", (config, world) => {
  const { status, ran } = runCampaign(config, world);
  if (status.kind !== "passed") return;
  assert.equal(ran.size, config.totalSeeds);
  for (let i = 0; i < config.totalSeeds; i++) {
    const seed = config.startSeed + i;
    assert.ok(ran.has(seed), `seed ${seed} never ran`);
    assert.ok(!world.fails(seed), `seed ${seed} failed`);
  }
});

property("a failure that was found is never hidden", (config, world) => {
  const { status, ran, found } = runCampaign(config, world);
  const expected = [...ran].filter(world.fails);
  assert.deepEqual([...found].sort((a, b) => a - b), expected.sort((a, b) => a - b));
  if (expected.length === 0) return;
  assert.notEqual(status.kind, "passed");
  assert.equal("failingSeeds" in status && status.failingSeeds, expected.length);
});

property("the final status follows the rules in order", (config, world) => {
  const { status, ran, found, diverged, unverified } = runCampaign(config, world);
  const ascending = (seeds: Iterable<number>) => [...seeds].sort((a, b) => a - b);
  const counts = { failingSeeds: found.size, missingSeeds: config.totalSeeds - ran.size };
  const expected: Status =
    diverged.size > 0 ? { kind: "nondeterministic", divergedSeeds: ascending(diverged), ...counts }
    : unverified.length > 0 ? { kind: "incomplete", unverifiedSeeds: ascending(unverified), ...counts }
    : found.size > 0 ? { kind: "bug-found", ...counts }
    : counts.missingSeeds > 0 ? { kind: "incomplete", unverifiedSeeds: [], ...counts }
    : { kind: "passed" };
  assert.deepEqual(status, expected);
});

const healthy: World = { fails: () => false, explore: () => "ok", replay: () => "ok", alarmDies: () => false };
const defaults: CampaignConfig = { totalSeeds: 20_000, startSeed: 0, chunk: 2_000, parallelism: 32, maxTime: 10_000, fixed: false };

test("every call throwing is incomplete with every seed missing", () => {
  const { status } = runCampaign(defaults, { ...healthy, explore: () => "throw" });
  assert.deepEqual(status, { kind: "incomplete", failingSeeds: 0, missingSeeds: 20_000, unverifiedSeeds: [] });
});

test("a chunk that failed once is retried and the campaign passes", () => {
  let calls = 0;
  const { status } = runCampaign(defaults, { ...healthy, explore: () => (calls++ === 0 ? "throw" : "ok") });
  assert.deepEqual(status, { kind: "passed" });
});

test("only the lowest failing seeds are kept, and all are counted", () => {
  const { state, status } = runCampaign(defaults, { ...healthy, fails: () => true });
  assert.deepEqual(state.failures.map((f) => f.seed), Array.from({ length: MAX_LISTED }, (_, i) => i));
  assert.deepEqual(state.replays.map((r) => r.seed), [0, 1, 2, 3, 4]);
  assert.deepEqual(status, { kind: "bug-found", failingSeeds: 20_000, missingSeeds: 0 });
  assert.ok(JSON.stringify(state).length < 65_536);
});

test("a result that never arrives counts as a failed call", () => {
  const state = settle(plan(initialState(defaults)), { kind: "explore", results: [] });
  assert.equal(state.seedsRun, 0);
  assert.equal(state.failedCalls, 10);
  assert.equal(state.retries.length, 10);
});

test("the campaign with the most calls ends with small state when every call fails", () => {
  const config: CampaignConfig = {
    totalSeeds: LIMITS.totalSeeds.max,
    startSeed: LIMITS.startSeed.max,
    chunk: LIMITS.totalSeeds.max / MAX_CHUNKS,
    parallelism: LIMITS.parallelism.max,
    maxTime: LIMITS.maxTime.default,
    fixed: false,
  };
  let state: SchedulerState = initialState(config);
  let largest = 0;
  let calls = 0;
  while (!isFinal(statusOf(state))) {
    state = plan(state);
    calls += state.wave!.jobs.length;
    largest = Math.max(largest, JSON.stringify(state).length);
    state = settle(state, { kind: "lost", reason: "x".repeat(1_000) });
    assert.ok(state.waves <= maxWaves(config));
  }
  assert.equal(calls, MAX_ATTEMPTS * MAX_CHUNKS);
  assert.ok(largest > 0 && largest < 16_384, `state reached ${largest} bytes`);
  assert.equal(statusOf(state).kind, "incomplete");
});
