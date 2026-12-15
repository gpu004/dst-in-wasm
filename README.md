<img src="assets/icon.svg" width="64" height="64" alt="">

# dst_in_wasm

Deterministic simulation testing (DST) on Cloudflare Durable Objects: a deterministic
"unkernel" WASM module, run across many Durable Objects that each explore a slice of the seed space.

## How it works

- **`sim/`** is a Rust crate compiled to a 31 KB `wasm32-unknown-unknown` module with **zero imports**.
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
  40 Explorers in parallel (the Free plan allows 50 subrequests per invocation). It records failures in
  SQLite. When it finishes, it replays failing seeds on a different Explorer and checks that the trace hash is identical.
- **`/`** is a dashboard where you start campaigns, watch the Explorer grid, and replay any failing seed
  as a full trace, with or without the fix.

## Run

```sh
rustup toolchain install   # the version pinned in rust-toolchain.toml
npm ci
npm run check      # typecheck, clippy, sim tests, wasm build; stops at the first failure
npm run dev        # builds the wasm, then `cf dev` on http://localhost:5173
npm run deploy     # runs check, then `cf deploy`
```

Needs the Node version in `.nvmrc` and [rustup](https://rustup.rs). CI runs the first three commands on pull requests
and pushes to `main`.

API: `POST /api/campaigns {totalSeeds, parallelism, chunk, startSeed, maxTime, fixed}`,
`GET /api/campaigns/:id`, `GET /api/replay?seed=N&fixed=0|1`.

## Free plan budget

Durable Objects on the Workers Free plan (SQLite-backed only): 100,000 requests/day and 13,000 GB-s/day
of duration (about 29 DO-hours at 128 MB). With 2,000 seeds per call, 1M seeds is about 520 requests.
