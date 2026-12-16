import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import golden from "./golden.json" with { type: "json" };

// The module the Worker ships, built by `npm run build:wasm`. The same vectors
// are checked against the native build in sim/src/lib.rs.
const module = new WebAssembly.Module(readFileSync(new URL("../src/unkernel.wasm", import.meta.url)));

type Unkernel = {
  memory: WebAssembly.Memory;
  run(seed: bigint, maxTime: number, flags: number): number;
  trace_hash(): bigint;
  steps(): number;
  leaders_elected(): bigint;
  trace_ptr(): number;
  trace_len(): number;
};

const VERBOSE = 1;
const FIXED = 2;

const instantiate = () => new WebAssembly.Instance(module, {}).exports as unknown as Unkernel;

test("the module has no imports", () => {
  assert.deepEqual(WebAssembly.Module.imports(module), []);
});

// One instance runs every vector, as an Explorer does.
const shared = instantiate();

for (const { seed, maxTime, fixed, ...expected } of golden) {
  test(`golden seed=${seed} maxTime=${maxTime} fixed=${fixed}`, () => {
    for (const vm of [shared, instantiate()]) {
      for (const verbose of [0, VERBOSE]) {
        const failed = vm.run(BigInt(seed), maxTime, verbose | (fixed ? FIXED : 0));
        const actual = {
          failed: failed === 1,
          steps: vm.steps(),
          leaders_elected: Number(vm.leaders_elected()),
          hash: BigInt.asUintN(64, vm.trace_hash()).toString(16).padStart(16, "0"),
        };
        assert.deepEqual(actual, expected, verbose ? "verbose" : "quiet");
        assert.equal(vm.trace_len() > 0, verbose === VERBOSE);
      }
    }
  });
}

test("a verbose run's trace can be read from memory", () => {
  const vm = instantiate();
  vm.run(29n, 10_000, VERBOSE);
  const trace = new TextDecoder().decode(new Uint8Array(vm.memory.buffer, vm.trace_ptr(), vm.trace_len()));
  const lines = trace.split("\n");
  assert.match(lines[0], /^seed=29 profile: /);
  assert.deepEqual(lines.slice(-4), [
    "t= 6479ms  n0 votes for n3 in term 4",
    "t= 6482ms  n3 becomes LEADER of term 4",
    "t= 6482ms  ELECTION SAFETY VIOLATED: n1 and n3 are both leader of term 4",
    "",
  ]);
});
