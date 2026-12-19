<img src="assets/icon.svg" width="64" height="64" alt="">

# dst_in_wasm

Deterministic simulation testing (DST) on Cloudflare Durable Objects: a deterministic
"unkernel" WASM module, run across many Durable Objects that each explore a slice of the seed space.

## How it works

- **`sim/`** is a Rust crate compiled to a `wasm32-unknown-unknown` module with **zero imports**.
  It simulates 5 Raft-style nodes doing leader election over a lossy network (drops, duplicates, reordering,
  latency), with crash/restart and a disk that has page-cache vs fsync semantics. Time and randomness come
  from one seed, so a run is a pure function `run(seed) -> (failed, trace_hash, trace)`.
  Each seed also picks its own fault profile (swarm testing).
- **Invariant:** at most one leader per term.
  **Planted bug:** `voted_for` is written to the page cache but never fsynced, so a node that crashes and
  restarts in the same term can vote twice. About 1 in 500 seeds finds it.
- **`Explorer` DO** instantiates the WASM once and runs a chunk of seeds per RPC call. DO requests get 30 s
  of CPU on every plan, while a plain Worker on the Free plan gets 10 ms.
- **`Campaign` DO** splits a seed range into chunks and uses its alarm to send waves of chunks to up to
  40 Explorers in parallel (the Free plan allows 50 subrequests per invocation). It keeps the 200
  lowest failing seeds and counts the rest. When the chunks are done, it replays the 5 lowest failing seeds on a
  different Explorer and checks that the result is identical. Each chunk and each replay gets 3 attempts. The decisions are in `src/scheduler.ts`, which is
  pure and property-tested; the DO only stores, calls and sets alarms. If an outage outlasts the alarm's own retries,
  the campaign resumes the next time its status is requested.
- **`/`** is a dashboard where you start campaigns, watch the Explorer grid, and replay any failing seed
  as a full trace, with or without the fix.

## Run

```sh
rustup toolchain install   # the version pinned in rust-toolchain.toml
npm ci
npm run check      # typecheck, clippy, sim tests, wasm build, then the Node tests; stops at the first failure
npm run verify     # runs campaigns and replays on a local Worker and compares them with the wasm run in Node
npm run dev        # builds the wasm, then `cf dev` on http://localhost:5173
npm run deploy     # runs check, then `cf deploy`
```

Needs the Node version in `.nvmrc` and [rustup](https://rustup.rs). CI runs the first four commands on pull requests
and pushes to `main`.

`npm run verify -- --url https://dst-in-wasm.example.workers.dev` checks a Worker that is already running, local or deployed,
against this checkout. Use it with `npm run dev`'s origin while that is running, because Vite allows one dev server per checkout. For the same reason, run one `verify` at a time.
Both forms exit 0 only if every check passes, and write `evidence/`: `verdict.json`, the campaigns, two traces and the logs.

API: `POST /api/campaigns {totalSeeds, parallelism, chunk, startSeed, maxTime, fixed}`,
`GET /api/campaigns/:id`, `GET /api/replay?seed=N&maxTime=MS&fixed=0|1&on=NAME` (`on` picks the Explorer).

A campaign's `status.kind` is `running` or `verifying`, then one of these, checked in this order:

| `kind` | Meaning |
| --- | --- |
| `nondeterministic` | A replay differed from the original run (hash, steps or failed flag) |
| `incomplete` | A replay could not be completed, or no seed failed but some never ran |
| `bug-found` | At least one seed failed |
| `passed` | Every seed ran and none failed |

The first three also report `failingSeeds` and `missingSeeds` (seeds that never ran).

Every field is optional, but a malformed body, an unknown name or a bad value gets a 400 with `{error}`. The limits are in
`src/params.ts`. One call may simulate at most 2e8 ms (`chunk * maxTime`): that took up to 5.5 s of CPU in Node
on a busy M1, against the 30 s limit. One campaign may take at most 10,000 calls (`totalSeeds / chunk`), plus retries.

## Free plan budget

Durable Objects on the Workers Free plan (SQLite-backed only): 100,000 requests/day and 13,000 GB-s/day
of duration (about 29 DO-hours at 128 MB). With 2,000 seeds per call, 1M seeds is about 520 requests.
