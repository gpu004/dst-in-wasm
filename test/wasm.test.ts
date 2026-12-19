import assert from "node:assert/strict";
import { test } from "node:test";
import golden from "./golden.json" with { type: "json" };
import { instantiate, readWasm, run } from "./unkernel.ts";

// The same vectors are checked against the native build in sim/src/lib.rs.
const module = new WebAssembly.Module(readWasm());

test("the module has no imports", () => {
  assert.deepEqual(WebAssembly.Module.imports(module), []);
});

// One instance runs every vector, as an Explorer does.
const shared = instantiate(module);

for (const { seed, maxTime, fixed, ...expected } of golden) {
  test(`golden seed=${seed} maxTime=${maxTime} fixed=${fixed}`, () => {
    for (const vm of [shared, instantiate(module)]) {
      for (const verbose of [false, true]) {
        const { trace, ...actual } = run(vm, { seed, maxTime, fixed, verbose });
        assert.deepEqual(actual, expected, verbose ? "verbose" : "quiet");
        assert.equal(trace.length > 0, verbose);
      }
    }
  });
}

test("a verbose run's trace can be read from memory", () => {
  const { trace } = run(instantiate(module), { seed: 29, maxTime: 10_000, fixed: false, verbose: true });
  const lines = trace.split("\n");
  assert.match(lines[0], /^seed=29 profile: /);
  assert.deepEqual(lines.slice(-4), [
    "t= 6479ms  n0 votes for n3 in term 4",
    "t= 6482ms  n3 becomes LEADER of term 4",
    "t= 6482ms  ELECTION SAFETY VIOLATED: n1 and n3 are both leader of term 4",
    "",
  ]);
});
