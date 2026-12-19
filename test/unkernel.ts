import { readFileSync } from "node:fs";

// Runs the module the Worker ships (built by `npm run build:wasm`) directly in Node.
export type Unkernel = {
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

export const readWasm = () => readFileSync(new URL("../src/unkernel.wasm", import.meta.url));

export const instantiate = (module: WebAssembly.Module) =>
  new WebAssembly.Instance(module, {}).exports as unknown as Unkernel;

export type RunOptions = { seed: number; maxTime: number; fixed: boolean; verbose: boolean };

// The trace is empty unless the run is verbose.
export function run(vm: Unkernel, { seed, maxTime, fixed, verbose }: RunOptions) {
  const failed = vm.run(BigInt(seed), maxTime, (verbose ? VERBOSE : 0) | (fixed ? FIXED : 0)) === 1;
  return {
    failed,
    steps: vm.steps(),
    leaders_elected: Number(vm.leaders_elected()),
    hash: BigInt.asUintN(64, vm.trace_hash()).toString(16).padStart(16, "0"),
    trace: new TextDecoder().decode(new Uint8Array(vm.memory.buffer, vm.trace_ptr(), vm.trace_len())),
  };
}
