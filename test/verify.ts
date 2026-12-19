// A verdict on the running system: drives the HTTP API as a client would and compares the answers
// with what this checkout's WASM computes in Node. Writes what it saw to evidence/.
//
//   npm run verify                     starts `cf dev` on a free port and stops it again
//   npm run verify -- --url <origin>   checks a Worker that is already running
import assert, { AssertionError } from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { closeSync, mkdirSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type AddressInfo } from "node:net";
import { join } from "node:path";
import { setImmediate as yieldToEvents, setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { isFinal, MAX_LISTED, MAX_REPLAYS, type Failure, type Status } from "../src/scheduler.ts";
import { instantiate, readWasm, run } from "./unkernel.ts";

const ROOT = join(import.meta.dirname, "..");
const EVIDENCE = join(ROOT, "evidence");
// No default values, so that a Worker that ignores one is noticed, and more chunks than fit in one wave.
const CAMPAIGN = { totalSeeds: 20_000, startSeed: 1_000, chunk: 500, parallelism: 30, maxTime: 12_000 };
const MAX_MINUTES = 8;

const save = (name: string, content: string) => writeFileSync(join(EVIDENCE, name), content);
const saveJson = (name: string, value: unknown) => save(name, `${JSON.stringify(value, null, 2)}\n`);

// ---------- checks ----------
type Check = { name: string; pass: boolean; seconds: number; error?: string; expected?: unknown; actual?: unknown };

const checks: Check[] = [];
const early = new AbortController(); // ends the run before it is complete
let context = ""; // what the running check knows that would help if it fails

const secondsSince = (start: number) => Math.round(performance.now() - start) / 1000;

// Runs and records one check. Returns a getter for its value, which throws if the check failed, so
// a check that needs another one's value fails too, and every check that can still run does.
async function check<T>(name: string, maxSeconds: number, body: (signal: AbortSignal) => T | Promise<T>): Promise<() => T> {
  const start = performance.now();
  const timeout = AbortSignal.timeout(maxSeconds * 1000);
  context = "";
  try {
    early.signal.throwIfAborted();
    const value = await body(AbortSignal.any([early.signal, timeout]));
    const seconds = secondsSince(start);
    checks.push({ name, pass: true, seconds });
    console.log(`PASS  ${name} (${seconds} s)`);
    return () => value;
  } catch (e) {
    const failed: Check = { name, pass: false, seconds: secondsSince(start) };
    if (e instanceof AssertionError) {
      Object.assign(failed, { error: e.message, expected: e.expected, actual: e.actual });
    } else {
      const cause = early.signal.aborted ? early.signal.reason : timeout.aborted ? `took longer than ${maxSeconds} s` : e;
      failed.error = cause instanceof Error ? cause.message : String(cause);
    }
    if (context) failed.error += `\n${context}`;
    checks.push(failed);
    const lines = failed.error!.split("\n");
    if (lines.length > 60) lines.splice(60, Infinity, "... the rest is in evidence/verdict.json");
    console.log(`FAIL  ${name} (${failed.seconds} s)\n${lines.map((line) => `      ${line}`).join("\n")}`);
    return () => {
      throw new Error(`not run: it needs "${name}"`);
    };
  }
}

// ---------- child processes ----------
type Child = { name: string; log: string; groups: number[]; end: string | null };

const children = new Set<Child>();

// Each child leads its own process group, so a Ctrl-C in the terminal reaches only this process,
// which then stops the child and everything it started.
function launch(name: string, log: string, command: string, args: string[]): Child {
  const file = openSync(join(EVIDENCE, log), "w");
  const env = { ...process.env, NO_COLOR: "1" };
  const spawned = spawn(command, args, { cwd: ROOT, env, detached: true, stdio: ["ignore", file, file] });
  closeSync(file);
  const child: Child = { name, log, groups: spawned.pid ? [spawned.pid] : [], end: null };
  spawned.once("error", (e) => (child.end = e.message));
  spawned.once("exit", (code, signal) => (child.end = signal ? `killed by ${signal}` : `exit code ${code}`));
  children.add(child);
  return child;
}

// `cf dev` runs Vite and workerd in a process group of their own. It stops that group when it is
// stopped, but leaves workerd behind when Vite is killed, so the group has to be known by then.
function findGroups({ groups }: Child) {
  for (const line of (output("ps", "-A", "-o", "ppid=", "-o", "pgid=") ?? "").split("\n")) {
    const [ppid, pgid] = line.trim().split(/\s+/).map(Number);
    if (ppid === groups[0] && !groups.includes(pgid)) groups.push(pgid);
  }
}

// False if nothing in the process group is left.
function signalGroup(group: number, signal: NodeJS.Signals | 0) {
  try {
    return process.kill(-group, signal);
  } catch {
    return false;
  }
}

// Signals only the first group left: `cf dev` passes the signal on to the other one.
const terminate = ({ groups }: Child) => groups.some((group) => signalGroup(group, "SIGTERM"));

async function stop(child: Child) {
  terminate(child);
  const running = () => child.groups.some((group) => signalGroup(group, 0));
  for (let i = 0; i < 100 && running(); i++) await sleep(100);
  for (const group of child.groups) signalGroup(group, "SIGKILL");
  children.delete(child);
}

process.on("exit", () => children.forEach(terminate)); // after a crash

// What a command prints, or null if it fails.
function output(command: string, ...args: string[]) {
  try {
    return execFileSync(command, args, { cwd: ROOT, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim();
  } catch {
    return null;
  }
}

// ---------- HTTP ----------
async function request(url: string, signal: AbortSignal, body?: string) {
  const name = body === undefined ? `GET ${url}` : `POST ${url}`;
  const method = body === undefined ? "GET" : "POST";
  try {
    const res = await fetch(url, { method, body, signal, redirect: "manual" });
    return { name, status: res.status, type: res.headers.get("content-type"), text: await res.text() };
  } catch (e) {
    const { cause, message } = e as Error & { cause?: Error & { code?: string } };
    throw new Error(`${name}: ${cause?.message || cause?.code || message}`);
  }
}

async function requestJson(...args: Parameters<typeof request>) {
  const { name, status, text } = await request(...args);
  try {
    assert.equal(status, 200);
    return JSON.parse(text);
  } catch {
    throw new Error(`${name}: expected 200 with JSON, got ${status} ${text.slice(0, 500)}`);
  }
}

async function freePort() {
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address() as AddressInfo;
  server.close();
  return port;
}

// ---------- the two sides of the comparison ----------
type Found = { failureCount: number; steps: number; failures: Failure[] };
type Replayed = Failure & { replay: string | null };
type Campaign = Omit<Found, "failures"> & { failures: Replayed[]; status: Status; seedsDone: number; seedsPerSec: number; errors: number; lastError: string | null };

async function runLocally(module: WebAssembly.Module, fixed: boolean, signal: AbortSignal): Promise<Found> {
  const vm = instantiate(module);
  const failures: Failure[] = [];
  let steps = 0;
  for (let i = 0; i < CAMPAIGN.totalSeeds; i++) {
    if (i % 100 === 0) {
      await yieldToEvents();
      signal.throwIfAborted();
    }
    const seed = CAMPAIGN.startSeed + i;
    const result = run(vm, { seed, maxTime: CAMPAIGN.maxTime, fixed, verbose: false });
    steps += result.steps;
    if (result.failed) failures.push({ seed, hash: result.hash, steps: result.steps });
  }
  return { failureCount: failures.length, steps, failures: failures.slice(0, MAX_LISTED) };
}

const failedCalls = ({ errors, lastError }: Campaign) => `${errors} failed Explorer calls, last error: ${lastError}`;

async function runCampaign(origin: string, fixed: boolean, signal: AbortSignal): Promise<Campaign> {
  const body = JSON.stringify({ ...CAMPAIGN, fixed });
  const { id } = await requestJson(`${origin}/api/campaigns`, signal, body);
  for (;;) {
    const campaign: Campaign = await requestJson(`${origin}/api/campaigns/${id}`, signal);
    if (isFinal(campaign.status)) return campaign;
    context = `last seen: campaign ${id} ${campaign.status.kind}, ${campaign.seedsDone} seeds done; ${failedCalls(campaign)}`;
    await sleep(250, undefined, { signal });
  }
}

// ---------- the run ----------
const BAD_INPUT: [path: string, body?: string][] = [
  ["/api/campaigns", "not json"],
  ["/api/campaigns", '{"totalSeeds":0}'],
  ["/api/campaigns", '{"totalSeeds":1,"unknown":1}'],
  ["/api/replay?seed=-1"],
  ["/api/replay?seed=1&fixed=yes"],
];

async function verify(url: string | undefined, verdict: { target: string; wasmSha256: string | null; seedsPerSec: object }) {
  const wasm = await check("the WASM builds", 240, async (signal) => {
    const build = launch("npm run build:wasm", "build.log", "npm", ["run", "build:wasm"]);
    while (build.end === null) await sleep(100, undefined, { signal });
    if (build.end !== "exit code 0") throw new Error(`${build.name}: ${build.end}`);
    await stop(build);
    const bytes = readWasm();
    verdict.wasmSha256 = createHash("sha256").update(bytes).digest("hex");
    return new WebAssembly.Module(bytes);
  });
  const local = {
    buggy: await check("the buggy seeds run in Node", 120, (signal) => runLocally(wasm(), false, signal)),
    fixed: await check("the fixed seeds run in Node", 120, (signal) => runLocally(wasm(), true, signal)),
  };

  const worker = await check("the Worker answers", url ? 30 : 120, async (signal) => {
    let server: Child | undefined;
    if (!url) {
      wasm();
      const port = await freePort();
      verdict.target = `http://127.0.0.1:${port}`;
      const args = ["dev", "--", "--host", "127.0.0.1", "--port", `${port}`, "--strictPort"];
      server = launch("cf dev", "server.log", join(ROOT, "node_modules/.bin/cf"), args);
    }
    for (;;) {
      if (server) findGroups(server);
      if (server?.end) throw new Error(`${server.name} did not start: ${server.end}`);
      try {
        await request(verdict.target, signal);
        return verdict.target;
      } catch (e) {
        if (!signal.aborted) context = `last seen: ${(e as Error).message}`;
        await sleep(250, undefined, { signal });
      }
    }
  });

  await check("the dashboard is served", 30, async (signal) => {
    const { status, type, text } = await request(worker(), signal);
    const sameAsCheckout = text === readFileSync(join(ROOT, "src/dashboard.html"), "utf8");
    assert.deepEqual({ status, type, sameAsCheckout }, { status: 200, type: "text/html; charset=utf-8", sameAsCheckout: true });
  });

  await check("bad input gets a 400", 30, async (signal) => {
    const actual: Record<string, string> = {};
    const expected: Record<string, string> = {};
    for (const [path, body] of BAD_INPUT) {
      const { status, text } = await request(worker() + path, signal, body);
      const name = `${path} ${body ?? ""}`;
      expected[name] = "400 with {error}";
      actual[name] = status === 400 && text.startsWith('{"error":"') ? expected[name] : `${status} ${text.slice(0, 200)}`;
    }
    assert.deepEqual(actual, expected);
  });

  for (const mode of ["buggy", "fixed"] as const) {
    const campaign = await check(`the ${mode} campaign finishes`, 180, async (signal) => {
      const result = await runCampaign(worker(), mode === "fixed", signal);
      saveJson(`campaign-${mode}.json`, result);
      Object.assign(verdict.seedsPerSec, { [mode]: result.seedsPerSec });
      return result;
    });
    // "bug-found" needs a failing seed, so a buggy run that finds nothing cannot match.
    await check(`the ${mode} campaign's final status is right and no seed is missing`, 5, () => {
      const { status, seedsDone } = campaign();
      context = failedCalls(campaign());
      const expected = mode === "fixed"
        ? { kind: "passed" }
        : { kind: "bug-found", failingSeeds: local.buggy().failureCount, missingSeeds: 0 };
      assert.deepEqual({ status, seedsDone }, { status: expected, seedsDone: CAMPAIGN.totalSeeds });
    });
    await check(`the ${mode} campaign's failing seeds, hashes and steps match the local WASM`, 5, () => {
      const { failureCount, steps, failures } = campaign();
      const actual = { failureCount, steps, failures: failures.map(({ seed, hash, steps }) => ({ seed, hash, steps })) };
      assert.deepEqual(actual, local[mode]());
    });
    if (mode === "buggy") {
      await check("every replay in the buggy campaign was identical", 5, () => {
        const { failures } = campaign();
        const actual = failures.filter((f) => f.replay !== null).map(({ seed, replay }) => ({ seed, replay }));
        assert.ok(actual.length > 0, "the campaign replayed nothing");
        assert.deepEqual(actual, failures.slice(0, MAX_REPLAYS).map(({ seed }) => ({ seed, replay: "identical" })));
      });
    }
  }

  for (const mode of ["buggy", "fixed"] as const) {
    await check(`/api/replay of a failing seed, ${mode}, matches the local WASM`, 30, async (signal) => {
      const failure = local.buggy().failures.at(0);
      assert.ok(failure, "no seed fails locally, so there is none to replay");
      const { seed } = failure;
      const fixed = mode === "fixed";
      const { maxTime } = CAMPAIGN;
      const actual = await requestJson(`${worker()}/api/replay?seed=${seed}&maxTime=${maxTime}&fixed=${fixed ? 1 : 0}`, signal);
      save(`trace-${mode}.txt`, String(actual.trace));
      const { failed, hash, steps, trace } = run(instantiate(wasm()), { seed, maxTime, fixed, verbose: true });
      assert.deepEqual(actual, { seed, failed, hash, steps, trace });
    });
  }
}

function parseOrigin(url: string) {
  const { protocol, origin, pathname, search } = URL.parse(url) ?? {};
  if (!origin || !/^https?:$/.test(protocol ?? "") || pathname !== "/" || search) throw new Error(`--url takes an origin such as https://example.com, got ${url}`);
  return origin;
}

rmSync(EVIDENCE, { recursive: true, force: true });
mkdirSync(EVIDENCE);

let url: string | undefined;
try {
  const { values } = parseArgs({ options: { url: { type: "string" } } });
  url = values.url === undefined ? undefined : parseOrigin(values.url);
} catch (e) {
  console.error(`${(e as Error).message}\nusage: npm run verify [-- --url <origin>]`);
  process.exit(1);
}

for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
  process.on(signal, () => early.abort(new Error(`interrupted by ${signal}`)));
}
setTimeout(() => early.abort(new Error(`the whole run took longer than ${MAX_MINUTES} minutes`)), MAX_MINUTES * 60_000).unref();

const start = performance.now();
const changes = output("git", "status", "--porcelain");
const verdict = {
  pass: false,
  target: url ?? "cf dev (not started)",
  commit: output("git", "rev-parse", "HEAD"),
  dirty: changes === null ? null : changes !== "",
  wasmSha256: null as string | null,
  startedAt: new Date().toISOString(),
  seconds: 0,
  campaign: CAMPAIGN,
  seedsPerSec: {},
  checks,
};

let completed = false;
try {
  await verify(url, verdict);
  completed = !early.signal.aborted;
} finally {
  const ends = [...children].map(({ name, log, end }) => ({ name, log, end: end ?? "running until it was stopped" }));
  await Promise.all([...children].map(stop));
  const failed = checks.filter((c) => !c.pass);
  verdict.pass = completed && failed.length === 0;
  verdict.seconds = secondsSince(start);
  saveJson("verdict.json", verdict);
  if (!verdict.pass) {
    process.exitCode = 1;
    for (const { name, log, end } of ends) {
      const tail = readFileSync(join(EVIDENCE, log), "utf8").trimEnd().split("\n").slice(-20);
      console.log(`\n${name}: ${end}. The end of evidence/${log}:\n${tail.map((line) => `  | ${line}`).join("\n")}`);
    }
  }
  console.log(`\n${verdict.pass ? "PASSED" : "FAILED"}: ${checks.length - failed.length} of ${checks.length} checks passed on ${verdict.target} in ${verdict.seconds} s; see evidence/verdict.json`);
}
