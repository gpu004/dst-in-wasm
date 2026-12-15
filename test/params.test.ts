import assert from "node:assert/strict";
import { test } from "node:test";
import { LIMITS, MAX_CALL_COST, MAX_CHUNKS, parseCampaign, parseReplay, type Parsed } from "../src/params.ts";

const DEFAULTS = { totalSeeds: 100_000, startSeed: 0, chunk: 2_000, parallelism: 32, maxTime: 10_000, fixed: false };

function rejects(result: Parsed<unknown>, message: RegExp) {
  assert.ok(!result.ok, `accepted as ${JSON.stringify(result)}`);
  assert.match(result.error, message);
}

test("an empty object means the defaults", () => {
  assert.deepEqual(parseCampaign("{}"), { ok: true, value: DEFAULTS });
});

test("given fields replace the defaults", () => {
  const given = { totalSeeds: 200_000, startSeed: 7, chunk: 500, parallelism: 40, maxTime: 100, fixed: true };
  assert.deepEqual(parseCampaign(JSON.stringify(given)), { ok: true, value: given });
});

for (const [body, message] of [
  ["not json", /not valid JSON/],
  ["", /not valid JSON/],
  ["null", /must be a JSON object, got null/],
  ["[]", /must be a JSON object, got an array/],
  ["5", /must be a JSON object, got 5/],
  ['{"seeds":5}', /unknown field "seeds"/],
  ['{"toString":5}', /unknown field "toString"/],
  ['{"__proto__":5}', /unknown field "__proto__"/],
  ['{"totalSeeds":"5"}', /totalSeeds must be an integer from 1 to 10000000, got "5"/],
  ['{"totalSeeds":null}', /totalSeeds must be an integer .*got null/],
  ['{"totalSeeds":0}', /totalSeeds must be .*got 0/],
  ['{"totalSeeds":10000001}', /totalSeeds must be .*got 10000001/],
  ['{"chunk":1.5}', /chunk must be .*got 1.5/],
  ['{"startSeed":-1}', /startSeed must be .*got -1/],
  ['{"parallelism":41}', /parallelism must be an integer from 1 to 40, got 41/],
  ['{"maxTime":1e999}', /maxTime must be/],
  ['{"fixed":"true"}', /fixed must be true or false, got "true"/],
  ['{"fixed":null}', /fixed must be true or false, got null/],
  ['{"chunk":100000,"maxTime":1000000}', /lower chunk or maxTime/],
] as const) {
  test(`campaign body ${body || "(empty)"} is rejected`, () => rejects(parseCampaign(body), message));
}

test("deeply nested values are rejected, not a crash", () => {
  const deep = "[".repeat(100_000) + "]".repeat(100_000);
  rejects(parseCampaign(deep), /must be a JSON object, got an array/);
  rejects(parseCampaign(`{"chunk":${deep}}`), /chunk must be .*got an array/);
});

test("the work in one call is capped", () => {
  const chunk = MAX_CALL_COST / LIMITS.maxTime.max;
  const body = (fields: object) => JSON.stringify({ maxTime: LIMITS.maxTime.max, ...fields });
  assert.ok(parseCampaign(body({ chunk })).ok);
  rejects(parseCampaign(body({ chunk: chunk + 1 })), /201 seeds \* 1000000 ms = 201000000 ms, over the limit of 200000000/);
  assert.ok(parseCampaign(body({ totalSeeds: chunk, chunk: chunk + 1 })).ok, "a call never runs more than totalSeeds");
});

test("the calls in one campaign are capped", () => {
  const body = (totalSeeds: number) => JSON.stringify({ totalSeeds, chunk: 10 });
  assert.ok(parseCampaign(body(10 * MAX_CHUNKS)).ok);
  rejects(parseCampaign(body(10 * MAX_CHUNKS + 1)), /100001 seeds at 10 per call is 10001 calls, over the limit of 10000/);
});

const replay = (query: string) => parseReplay(new URLSearchParams(query));

test("replay parameters have defaults", () => {
  assert.deepEqual(replay(""), { ok: true, value: { seed: 0, maxTime: 10_000, fixed: false, on: "replay" } });
  assert.deepEqual(replay("seed=42&maxTime=500&fixed=1&on=ab12/3"), {
    ok: true,
    value: { seed: 42, maxTime: 500, fixed: true, on: "ab12/3" },
  });
});

test("the last seed of the highest campaign can be replayed", () => {
  const last = LIMITS.startSeed.max + LIMITS.totalSeeds.max - 1;
  assert.ok(Number.isSafeInteger(last));
  assert.ok(replay(`seed=${last}`).ok);
  rejects(replay(`seed=${last + 1}`), /seed must be/);
});

for (const [query, message] of [
  ["seed=abc", /seed must be an integer .*got "abc"/],
  ["seed=", /seed must be .*got ""/],
  ["seed=-1", /seed must be .*got "-1"/],
  ["seed=1.5", /seed must be .*got "1.5"/],
  ["seed=0x10", /seed must be .*got "0x10"/],
  ["seed=1&seed=2", /seed is given more than once/],
  ["maxTime=99", /maxTime must be an integer from 100 to 1000000, got 99/],
  ["fixed=true", /fixed must be 0 or 1, got "true"/],
  ["on=", /on must be/],
  ["sede=1", /unknown parameter "sede"/],
] as const) {
  test(`replay query ${query} is rejected`, () => rejects(replay(query), message));
}
