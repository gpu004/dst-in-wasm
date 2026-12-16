//! A deterministic "unkernel": a whole distributed system (nodes, network,
//! disks, clocks, faults) packed into one WASM module with zero imports.
//!
//! The only input is a 64-bit seed. Time, randomness, message delivery,
//! crashes and disk durability are all simulated from that seed, so the same
//! seed always replays the exact same history, on any host.
//!
//! System under test: Raft-style leader election across 5 nodes.
//! Safety property: at most one leader per term (Raft's "Election Safety").
//! Planted bug (on unless `fixed`): a node records `voted_for` in its page
//! cache but never fsyncs it. If it crashes after voting and restarts inside
//! the same term, it forgets the vote and can vote again.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt::Write;

const N: usize = 5;
const MAJORITY: u32 = (N as u32) / 2 + 1;
const HEARTBEAT_MS: u64 = 50;

// ---------- deterministic PRNG (splitmix64) ----------
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo + 1)
    }
    fn chance(&mut self, permille: u64) -> bool {
        self.next() % 1000 < permille
    }
}

// ---------- trace hash ----------
// A bijection of `hash` for a given `x` and of `x` for a given `hash`, so a
// difference in one word can never cancel out.
fn mix(hash: &mut u64, x: u64) {
    *hash = (*hash ^ x).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    *hash ^= *hash >> 32;
}

// ---------- the world ----------
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Msg {
    RequestVote { term: u64 },
    Vote { term: u64, granted: bool },
    Heartbeat { term: u64 },
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Ev {
    Deliver { to: u8, from: u8, msg: Msg },
    ElectionTimeout { node: u8, gen: u32 },
    HeartbeatTick { node: u8, gen: u32 },
    Chaos,
    Restart { node: u8 },
}

impl Ev {
    /// The node whose state this event can change; None means any of them.
    fn node(self) -> Option<u8> {
        match self {
            Ev::Deliver { to: n, .. }
            | Ev::ElectionTimeout { node: n, .. }
            | Ev::HeartbeatTick { node: n, .. }
            | Ev::Restart { node: n } => Some(n),
            Ev::Chaos => None,
        }
    }

    // Spelled out, because a derived `Hash` feeds the hasher a pointer-sized
    // discriminant: native and WASM would disagree.
    fn words(self) -> [u64; 2] {
        let (tags, x) = match self {
            Ev::Deliver { to, from, msg } => match msg {
                Msg::RequestVote { term } => ([0, to, from, 0], term),
                Msg::Vote { term, granted } => ([1, to, from, granted as u8], term),
                Msg::Heartbeat { term } => ([2, to, from, 0], term),
            },
            Ev::ElectionTimeout { node, gen } => ([3, node, 0, 0], gen as u64),
            Ev::HeartbeatTick { node, gen } => ([4, node, 0, 0], gen as u64),
            Ev::Chaos => ([5, 0, 0, 0], 0),
            Ev::Restart { node } => ([6, node, 0, 0], 0),
        };
        [u32::from_le_bytes(tags) as u64, x]
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Default)]
struct Disk {
    term: u64,
    voted_for: Option<u8>,
}

#[derive(Clone, Copy)]
struct Node {
    alive: bool,
    role: Role,
    term: u64,
    voted_for: Option<u8>,
    votes: u32,     // bitmask of votes received this term
    timer_gen: u32, // invalidates stale timers
    durable: Disk,  // survives crashes
    cache: Disk,    // lost on crash unless fsynced
}

impl Node {
    fn words(&self) -> [u64; 5] {
        // Destructured so that a new field cannot be left out by accident.
        let Node { alive, role, term, voted_for, votes, timer_gen, durable, cache } = *self;
        let vote = |v: Option<u8>| v.unwrap_or(u8::MAX);
        let small = [alive as u8, role as u8, vote(voted_for), vote(durable.voted_for), vote(cache.voted_for), 0, 0, 0];
        [
            u64::from_le_bytes(small),
            ((votes as u64) << 32) | timer_gen as u64,
            term,
            durable.term,
            cache.term,
        ]
    }
}

/// Per-seed fault profile ("swarm testing"): every seed also picks its own
/// network/crash parameters, so different seeds probe different regions.
#[derive(Clone, Copy)]
struct Profile {
    drop_permille: u64,
    dup_permille: u64,
    max_latency: u64,
    crash_permille: u64,
}

struct Sim {
    rng: Rng,
    now: u64,
    seq: u64,
    queue: BinaryHeap<Reverse<(u64, u64, Ev)>>,
    nodes: Vec<Node>,
    profile: Profile,
    fixed: bool,
    leaders: Vec<(u64, u8)>, // (term, leader) - the invariant oracle
    violation: Option<String>,
    hash: u64, // of the config, every event and the state it led to
    steps: u32,
    verbose: bool,
    trace: String,
}

impl Sim {
    fn new(seed: u64, fixed: bool, verbose: bool) -> Sim {
        let mut rng = Rng(seed);
        let profile = Profile {
            drop_permille: rng.range(0, 200),
            dup_permille: rng.range(0, 50),
            max_latency: rng.range(2, 60),
            crash_permille: rng.range(0, 300),
        };
        let nodes = (0..N)
            .map(|_| Node {
                alive: true,
                role: Role::Follower,
                term: 0,
                voted_for: None,
                votes: 0,
                timer_gen: 0,
                durable: Disk::default(),
                cache: Disk::default(),
            })
            .collect();
        let mut sim = Sim {
            rng,
            now: 0,
            seq: 0,
            queue: BinaryHeap::new(),
            nodes,
            profile,
            fixed,
            leaders: Vec::new(),
            violation: None,
            hash: 0xcbf2_9ce4_8422_2325,
            steps: 0,
            verbose,
            trace: String::new(),
        };
        if verbose {
            let p = sim.profile;
            let _ = writeln!(
                sim.trace,
                "seed={seed} profile: drop={}‰ dup={}‰ latency≤{}ms crash={}‰/50ms fixed={fixed}",
                p.drop_permille, p.dup_permille, p.max_latency, p.crash_permille
            );
        }
        let p = sim.profile;
        for x in [seed, p.drop_permille, p.dup_permille, p.max_latency, p.crash_permille, fixed as u64] {
            mix(&mut sim.hash, x);
        }
        for n in 0..N as u8 {
            sim.reset_election_timer(n);
        }
        sim.schedule(HEARTBEAT_MS, Ev::Chaos);
        sim
    }

    fn log(&mut self, f: impl FnOnce() -> String) {
        if self.verbose {
            let line = f();
            let _ = writeln!(self.trace, "t={:>5}ms  {line}", self.now);
        }
    }

    fn mix_node(&mut self, n: usize) {
        for x in self.nodes[n].words() {
            mix(&mut self.hash, x);
        }
    }

    fn mix_outcome(&mut self) {
        for n in 0..N {
            self.mix_node(n);
        }
        for &(term, leader) in &self.leaders {
            mix(&mut self.hash, term);
            mix(&mut self.hash, leader as u64);
        }
        for b in self.violation.iter().flat_map(|v| v.bytes()) {
            mix(&mut self.hash, b as u64);
        }
    }

    fn schedule(&mut self, delay: u64, ev: Ev) {
        self.seq += 1;
        self.queue.push(Reverse((self.now + delay, self.seq, ev)));
    }

    fn send(&mut self, from: u8, to: u8, msg: Msg) {
        if self.rng.chance(self.profile.drop_permille) {
            return;
        }
        let copies = if self.rng.chance(self.profile.dup_permille) { 2 } else { 1 };
        for _ in 0..copies {
            let lat = self.rng.range(1, self.profile.max_latency);
            self.schedule(lat, Ev::Deliver { to, from, msg });
        }
    }

    fn broadcast(&mut self, from: u8, msg: Msg) {
        for to in 0..N as u8 {
            if to != from {
                self.send(from, to, msg);
            }
        }
    }

    fn reset_election_timer(&mut self, n: u8) {
        let node = &mut self.nodes[n as usize];
        node.timer_gen += 1;
        let gen = node.timer_gen;
        let d = self.rng.range(150, 300);
        self.schedule(d, Ev::ElectionTimeout { node: n, gen });
    }

    // --- disk: term is fsynced, vote is (buggy) only written to page cache ---
    fn persist_term(&mut self, n: u8) {
        let node = &mut self.nodes[n as usize];
        node.cache.term = node.term;
        node.cache.voted_for = node.voted_for;
        node.durable = node.cache; // fsync
    }
    fn persist_vote(&mut self, n: u8) {
        let fixed = self.fixed;
        let node = &mut self.nodes[n as usize];
        node.cache.voted_for = node.voted_for;
        if fixed {
            node.durable = node.cache; // the fix: fsync before replying
        }
    }

    fn step_down(&mut self, n: u8, term: u64) {
        let node = &mut self.nodes[n as usize];
        node.term = term;
        node.voted_for = None;
        node.role = Role::Follower;
        node.votes = 0;
        self.persist_term(n);
    }

    fn become_leader(&mut self, n: u8) {
        let term = self.nodes[n as usize].term;
        self.nodes[n as usize].role = Role::Leader;
        self.log(|| format!("n{n} becomes LEADER of term {term}"));
        if let Some(&(_, other)) = self.leaders.iter().find(|(t, _)| *t == term) {
            if other != n && self.violation.is_none() {
                self.violation = Some(format!(
                    "ELECTION SAFETY VIOLATED: n{other} and n{n} are both leader of term {term}"
                ));
                let v = self.violation.clone().unwrap();
                self.log(|| v);
            }
        } else {
            self.leaders.push((term, n));
        }
        self.nodes[n as usize].timer_gen += 1;
        let gen = self.nodes[n as usize].timer_gen;
        self.broadcast(n, Msg::Heartbeat { term });
        self.schedule(HEARTBEAT_MS, Ev::HeartbeatTick { node: n, gen });
    }

    fn handle(&mut self, ev: Ev) {
        match ev {
            Ev::Chaos => {
                if self.rng.chance(self.profile.crash_permille) {
                    let n = self.rng.range(0, N as u64 - 1) as u8;
                    if self.nodes[n as usize].alive {
                        let node = &mut self.nodes[n as usize];
                        node.alive = false;
                        node.cache = node.durable; // unsynced writes are lost
                        node.timer_gen += 1;
                        self.log(|| format!("n{n} CRASHES (page cache lost)"));
                        let down = self.rng.range(5, 400);
                        self.schedule(down, Ev::Restart { node: n });
                    }
                }
                self.schedule(HEARTBEAT_MS, Ev::Chaos);
            }
            Ev::Restart { node: n } => {
                let node = &mut self.nodes[n as usize];
                node.alive = true;
                node.role = Role::Follower;
                node.votes = 0;
                node.term = node.durable.term;
                node.voted_for = node.durable.voted_for;
                let (t, v) = (node.term, node.voted_for);
                self.log(|| format!("n{n} restarts from disk: term={t} voted_for={v:?}"));
                self.reset_election_timer(n);
            }
            Ev::ElectionTimeout { node: n, gen } => {
                let node = &self.nodes[n as usize];
                if !node.alive || node.timer_gen != gen || node.role == Role::Leader {
                    return;
                }
                let node = &mut self.nodes[n as usize];
                node.term += 1;
                node.role = Role::Candidate;
                node.voted_for = Some(n);
                node.votes = 1 << n;
                let term = node.term;
                self.persist_term(n);
                self.log(|| format!("n{n} times out, campaigns for term {term}"));
                self.broadcast(n, Msg::RequestVote { term });
                self.reset_election_timer(n);
            }
            Ev::HeartbeatTick { node: n, gen } => {
                let node = &self.nodes[n as usize];
                if !node.alive || node.timer_gen != gen || node.role != Role::Leader {
                    return;
                }
                let term = node.term;
                self.broadcast(n, Msg::Heartbeat { term });
                self.schedule(HEARTBEAT_MS, Ev::HeartbeatTick { node: n, gen });
            }
            Ev::Deliver { to, from, msg } => {
                if !self.nodes[to as usize].alive {
                    return;
                }
                let msg_term = match msg {
                    Msg::RequestVote { term } | Msg::Vote { term, .. } | Msg::Heartbeat { term } => term,
                };
                if msg_term > self.nodes[to as usize].term {
                    self.step_down(to, msg_term);
                }
                match msg {
                    Msg::RequestVote { term } => {
                        let node = &self.nodes[to as usize];
                        let grant = term == node.term
                            && (node.voted_for.is_none() || node.voted_for == Some(from));
                        if grant {
                            self.nodes[to as usize].voted_for = Some(from);
                            self.persist_vote(to);
                            self.log(|| format!("n{to} votes for n{from} in term {term}"));
                            self.reset_election_timer(to);
                        }
                        let t = self.nodes[to as usize].term;
                        self.send(to, from, Msg::Vote { term: t, granted: grant });
                    }
                    Msg::Vote { term, granted } => {
                        let node = &mut self.nodes[to as usize];
                        if node.role == Role::Candidate && term == node.term && granted {
                            node.votes |= 1 << from;
                            if node.votes.count_ones() >= MAJORITY {
                                self.become_leader(to);
                            }
                        }
                    }
                    Msg::Heartbeat { term } => {
                        let node = &mut self.nodes[to as usize];
                        if term == node.term {
                            if node.role == Role::Candidate {
                                node.role = Role::Follower;
                            }
                            self.reset_election_timer(to);
                        }
                    }
                }
            }
        }
    }

    /// Handles the next event, or returns None when the run is over.
    fn step(&mut self, max_time: u64) -> Option<Ev> {
        let &Reverse((t, seq, ev)) = self.queue.peek()?;
        if t > max_time || self.violation.is_some() {
            return None;
        }
        self.queue.pop();
        self.now = t;
        self.steps += 1;
        self.handle(ev);

        let [tags, x] = ev.words();
        for x in [t, seq, tags, x, self.rng.0] {
            mix(&mut self.hash, x);
        }
        match ev.node() {
            Some(n) => self.mix_node(n as usize),
            None => (0..N).for_each(|n| self.mix_node(n)),
        }
        Some(ev)
    }

    fn run(&mut self, max_time: u64) {
        while self.step(max_time).is_some() {}
        self.mix_outcome();
    }
}

// ---------- the WASM ABI: pure functions of (seed, max_time, flags) ----------
static mut TRACE: String = String::new();
static mut HASH: u64 = 0;
static mut STEPS: u32 = 0;
static mut TERMS: u64 = 0;

/// Runs one simulation. Returns 1 if the safety invariant was violated.
/// flags: bit0 = verbose trace, bit1 = bug fixed.
#[no_mangle]
pub extern "C" fn run(seed: u64, max_time: u32, flags: u32) -> u32 {
    let verbose = flags & 1 != 0;
    let fixed = flags & 2 != 0;
    let mut sim = Sim::new(seed, fixed, verbose);
    sim.run(max_time as u64);
    let failed = sim.violation.is_some() as u32;
    unsafe {
        HASH = sim.hash;
        STEPS = sim.steps;
        TERMS = sim.leaders.len() as u64;
        TRACE = std::mem::take(&mut sim.trace);
    }
    failed
}

#[no_mangle]
pub extern "C" fn trace_hash() -> u64 {
    unsafe { HASH }
}
#[no_mangle]
pub extern "C" fn steps() -> u32 {
    unsafe { STEPS }
}
#[no_mangle]
pub extern "C" fn leaders_elected() -> u64 {
    unsafe { TERMS }
}
#[no_mangle]
pub extern "C" fn trace_ptr() -> *const u8 {
    unsafe { (&*std::ptr::addr_of!(TRACE)).as_ptr() }
}
#[no_mangle]
pub extern "C" fn trace_len() -> u32 {
    unsafe { (&*std::ptr::addr_of!(TRACE)).len() as u32 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet, HashSet};

    const MAX_TIME: u64 = 10_000;

    fn run_sim(seed: u64, fixed: bool, verbose: bool, max_time: u64) -> Sim {
        let mut sim = Sim::new(seed, fixed, verbose);
        sim.run(max_time);
        sim
    }

    /// Everything the host can learn about a run, except the trace text.
    fn outcome(sim: &Sim) -> (u64, u32, &[(u64, u8)], &Option<String>) {
        (sim.hash, sim.steps, &sim.leaders, &sim.violation)
    }

    fn disks(sim: &Sim) -> [(u64, Option<u8>); N] {
        std::array::from_fn(|n| (sim.nodes[n].durable.term, sim.nodes[n].durable.voted_for))
    }

    // ---------- golden vectors, shared with test/wasm.test.ts ----------

    const GOLDEN: &str = include_str!("../../test/golden.json");

    fn golden_field<'a>(entry: &'a str, name: &str) -> &'a str {
        let (_, rest) = entry.split_once(&format!("\"{name}\": ")).unwrap_or_else(|| panic!("no {name} in {entry}"));
        rest.split([',', ' ']).next().unwrap()
    }

    /// Reads only the inputs of each entry and writes the whole file again, so
    /// an entry that is stale, misspelled or skipped shows up as a difference.
    fn golden_as_run(verbose: bool) -> String {
        let entries: Vec<String> = GOLDEN
            .lines()
            .filter(|line| line.contains('{'))
            .map(|line| {
                let seed: u64 = golden_field(line, "seed").parse().unwrap();
                let max_time: u64 = golden_field(line, "maxTime").parse().unwrap();
                let fixed: bool = golden_field(line, "fixed").parse().unwrap();
                let sim = run_sim(seed, fixed, verbose, max_time);
                format!(
                    r#"  {{ "seed": {seed}, "maxTime": {max_time}, "fixed": {fixed}, "failed": {}, "steps": {}, "leaders_elected": {}, "hash": "{:016x}" }}"#,
                    sim.violation.is_some(),
                    sim.steps,
                    sim.leaders.len(),
                    sim.hash
                )
            })
            .collect();
        format!("[\n{}\n]\n", entries.join(",\n"))
    }

    #[test]
    fn golden_vectors() {
        for verbose in [false, true] {
            let now = golden_as_run(verbose);
            assert!(
                now == GOLDEN,
                "runs changed (verbose={verbose}). If that is intended, test/golden.json becomes:\n{now}"
            );
        }
    }

    // ---------- determinism and the trace hash ----------

    #[test]
    fn same_seed_same_run_quiet_or_verbose() {
        for seed in 0..500 {
            for fixed in [false, true] {
                let quiet = run_sim(seed, fixed, false, MAX_TIME);
                let verbose = run_sim(seed, fixed, true, MAX_TIME);
                assert_eq!(outcome(&quiet), outcome(&run_sim(seed, fixed, false, MAX_TIME)), "seed {seed} run twice");
                assert_eq!(outcome(&quiet), outcome(&verbose), "seed {seed} quiet and verbose");
                assert!(quiet.trace.is_empty() && !verbose.trace.is_empty());
            }
        }
    }

    #[test]
    fn hash_tells_runs_apart() {
        let mut hashes = HashSet::new();
        let mut different_disks = 0;
        for seed in 0..20_000 {
            let buggy = run_sim(seed, false, false, MAX_TIME);
            // Fixed only after the config was hashed: any difference between the
            // hashes comes from what happened, not from the flag.
            let mut fixed = Sim::new(seed, false, false);
            fixed.fixed = true;
            fixed.run(MAX_TIME);
            if disks(&buggy) != disks(&fixed) {
                different_disks += 1;
                assert_ne!(buggy.hash, fixed.hash, "seed {seed} ends with different disks");
            }
            assert!(hashes.insert(buggy.hash), "seed {seed} has the hash of another seed");
        }
        println!("{different_disks}/20000 seeds end with different disks, none with the same hash");
        assert!(different_disks > 0);
    }

    #[test]
    fn hash_covers_the_config() {
        let hash = |seed, fixed, verbose| Sim::new(seed, fixed, verbose).hash;
        assert_ne!(hash(1, false, false), hash(2, false, false));
        assert_ne!(hash(1, false, false), hash(1, true, false));
        assert_eq!(hash(1, false, false), hash(1, false, true));
    }

    #[test]
    fn hash_covers_every_part_of_the_state() {
        type Change = fn(&mut Sim);
        let changes: [(&str, Change); 14] = [
            ("nothing", |_| {}),
            ("alive", |s| s.nodes[3].alive ^= true),
            ("role follower", |s| s.nodes[3].role = Role::Follower),
            ("role leader", |s| s.nodes[3].role = Role::Leader),
            ("term", |s| s.nodes[3].term += 1),
            ("voted_for", |s| s.nodes[3].voted_for = Some(4)),
            ("votes", |s| s.nodes[3].votes ^= 1),
            ("timer_gen", |s| s.nodes[3].timer_gen += 1),
            ("durable.term", |s| s.nodes[3].durable.term += 1),
            ("durable.voted_for", |s| s.nodes[3].durable.voted_for = Some(4)),
            ("cache.term", |s| s.nodes[3].cache.term += 1),
            ("cache.voted_for", |s| s.nodes[3].cache.voted_for = Some(4)),
            ("leaders", |s| s.leaders.push((1, 3))),
            ("violation", |s| s.violation = Some("two leaders".into())),
        ];
        let outcome_hash = |change: Change| {
            let mut sim = candidate(3);
            change(&mut sim);
            sim.mix_outcome();
            sim.hash
        };
        // The same changes to the node an event goes to must also show in that step.
        let step_hash = |change: Change| {
            let mut sim = candidate(3);
            change(&mut sim);
            sim.queue.clear();
            sim.schedule(1, Ev::ElectionTimeout { node: 3, gen: 0 }); // stale, so it does nothing
            sim.step(MAX_TIME);
            sim.hash
        };
        let mut outcomes = BTreeMap::new();
        let mut steps = BTreeMap::new();
        for (name, change) in changes {
            if let Some(other) = outcomes.insert(outcome_hash(change), name) {
                panic!("changing {name} hashes like changing {other}");
            }
            if !["leaders", "violation"].contains(&name) {
                if let Some(other) = steps.insert(step_hash(change), name) {
                    panic!("changing {name} before a step hashes like changing {other}");
                }
            }
        }
    }

    #[test]
    fn hash_covers_every_part_of_an_event() {
        let deliver = |to, from, msg| Ev::Deliver { to, from, msg };
        let events = [
            deliver(0, 1, Msg::RequestVote { term: 1 }),
            deliver(2, 1, Msg::RequestVote { term: 1 }),
            deliver(0, 2, Msg::RequestVote { term: 1 }),
            deliver(0, 1, Msg::RequestVote { term: 2 }),
            deliver(0, 1, Msg::Vote { term: 1, granted: false }),
            deliver(0, 1, Msg::Vote { term: 1, granted: true }),
            deliver(0, 1, Msg::Vote { term: 2, granted: true }),
            deliver(0, 1, Msg::Heartbeat { term: 1 }),
            deliver(0, 1, Msg::Heartbeat { term: 2 }),
            Ev::ElectionTimeout { node: 0, gen: 1 },
            Ev::ElectionTimeout { node: 1, gen: 1 },
            Ev::ElectionTimeout { node: 0, gen: 2 },
            Ev::HeartbeatTick { node: 0, gen: 1 },
            Ev::HeartbeatTick { node: 1, gen: 1 },
            Ev::HeartbeatTick { node: 0, gen: 2 },
            Ev::Chaos,
            Ev::Restart { node: 0 },
            Ev::Restart { node: 1 },
        ];
        let mut seen = BTreeMap::new();
        for ev in events {
            // Dead nodes ignore messages and timers, so only the event differs.
            let mut sim = calm(0);
            sim.nodes.iter_mut().for_each(|node| node.alive = false);
            sim.queue.clear();
            sim.schedule(1, ev);
            assert_eq!(sim.step(MAX_TIME), Some(ev));
            if let Some(other) = seen.insert(sim.hash, ev) {
                panic!("{ev:?} hashes like {other:?}");
            }
        }
    }

    /// The only test that may use the ABI: its results live in statics.
    #[test]
    fn abi_reports_the_run() {
        let mut hashes = HashSet::new();
        for seed in 0..100 {
            for flags in 0..4 {
                let sim = run_sim(seed, flags & 2 != 0, flags & 1 != 0, MAX_TIME);
                assert_eq!(run(seed, MAX_TIME as u32, flags), sim.violation.is_some() as u32);
                assert_eq!(trace_hash(), sim.hash);
                assert_eq!(steps(), sim.steps);
                assert_eq!(leaders_elected(), sim.leaders.len() as u64);
                assert_eq!(trace_len() as usize, sim.trace.len());
                hashes.insert(trace_hash());
            }
        }
        assert_eq!(hashes.len(), 200, "one hash per seed and mode");
    }

    // ---------- whole runs, checked after every step ----------

    #[test]
    fn finds_bug_and_fix_holds() {
        let failing = |fixed| (0..20_000).filter(|&s| run_sim(s, fixed, false, MAX_TIME).violation.is_some()).count();
        let (found, fixed) = (failing(false), failing(true));
        println!("buggy: {found}/20000 seeds fail, fixed: {fixed}/20000");
        assert_eq!(found, 40);
        assert_eq!(fixed, 0);
    }

    /// Watches runs from outside, so it does not trust the simulator's own
    /// `votes`, `leaders` and `violation`.
    #[derive(Default, Debug)]
    struct Audit {
        double_votes: u32,
        rival_leaders: u32,
        elections: u32,
        heartbeats_sent: u32,
        dropped: u32,
        duplicated: u32,
        crashes: u32,
        restarts: u32,
        timers_reset_by_heartbeat: u32,
        step_downs_same_term: u32,
        step_downs_higher_term: u32,
    }

    impl Audit {
        fn run(&mut self, seed: u64, fixed: bool) -> Sim {
            let mut sim = Sim::new(seed, fixed, false);
            let mut voted: BTreeMap<(u8, u64), u8> = BTreeMap::new(); // (voter, term) -> candidate
            let mut received: BTreeMap<(u8, u64), BTreeSet<u8>> = BTreeMap::new(); // (candidate, term) -> voters
            let mut leader_of: BTreeMap<u64, u8> = BTreeMap::new();
            loop {
                let before = sim.nodes.clone();
                let seq = sim.seq;
                let Some(ev) = sim.step(MAX_TIME) else { break };
                let at = || format!("seed {seed} fixed={fixed} t={} {ev:?}", sim.now);

                if let Ev::Deliver { to, from, msg: Msg::Vote { term, granted: true } } = ev {
                    received.entry((to, term)).or_default().insert(from);
                    self.double_votes += voted.insert((from, term), to).is_some_and(|c| c != to) as u32;
                }
                for (n, (old, new)) in before.iter().zip(&sim.nodes).enumerate() {
                    let id = n as u8;
                    assert!(new.term >= old.term, "n{n} went back to term {}: {}", new.term, at());
                    assert!(new.durable.term >= old.durable.term, "n{n}'s disk went back a term: {}", at());

                    let votes_anew = (new.term, new.voted_for) != (old.term, old.voted_for);
                    if let (true, Some(candidate)) = (votes_anew, new.voted_for) {
                        let earlier = voted.insert((id, new.term), candidate);
                        self.double_votes += earlier.is_some_and(|c| c != candidate) as u32;
                    }
                    if new.role == Role::Leader && old.role != Role::Leader {
                        let mut voters = received.remove(&(id, new.term)).unwrap_or_default();
                        voters.insert(id);
                        assert_eq!(old.role, Role::Candidate, "{}", at());
                        assert!(voters.len() >= MAJORITY as usize, "n{n} leads with votes from {voters:?}: {}", at());
                        self.elections += 1;
                        self.rival_leaders += leader_of.insert(new.term, id).is_some() as u32;
                    }
                    self.crashes += (old.alive && !new.alive) as u32;
                    self.restarts += (!old.alive && new.alive) as u32;
                }
                match ev {
                    Ev::Deliver { to, msg, .. } => {
                        let (old, new) = (&before[to as usize], &sim.nodes[to as usize]);
                        if old.role == Role::Candidate && new.role == Role::Follower {
                            if new.term > old.term {
                                self.step_downs_higher_term += 1;
                            } else {
                                self.step_downs_same_term += 1;
                            }
                        }
                        let heartbeat = matches!(msg, Msg::Heartbeat { .. });
                        self.timers_reset_by_heartbeat += (heartbeat && new.timer_gen > old.timer_gen) as u32;
                    }
                    Ev::HeartbeatTick { node, .. } if sim.seq > seq => {
                        for to in (0..N as u8).filter(|&to| to != node) {
                            self.heartbeats_sent += 1;
                            match copies_sent(&sim, seq, to) {
                                0 => self.dropped += 1,
                                1 => {}
                                _ => self.duplicated += 1,
                            }
                        }
                    }
                    _ => {}
                }
            }
            sim
        }
    }

    /// Messages to `to` that were put in the queue after `seq`.
    fn copies_sent(sim: &Sim, seq: u64, to: u8) -> usize {
        let sent = |&&Reverse((_, s, ev)): &&Reverse<(u64, u64, Ev)>| {
            s > seq && matches!(ev, Ev::Deliver { to: t, .. } if t == to)
        };
        sim.queue.iter().filter(sent).count()
    }

    #[test]
    fn with_the_fix_every_node_votes_once_per_term() {
        let mut audit = Audit::default();
        for seed in 0..2_000 {
            audit.run(seed, true);
        }
        assert_eq!((audit.double_votes, audit.rival_leaders), (0, 0));
    }

    #[test]
    fn the_planted_bug_is_a_double_vote() {
        let mut failing = 0;
        for seed in 0..2_000 {
            let mut audit = Audit::default();
            let sim = audit.run(seed, false);
            assert_eq!(sim.violation.is_some(), audit.rival_leaders > 0, "seed {seed}");
            if sim.violation.is_some() {
                failing += 1;
                assert!(audit.double_votes > 0, "seed {seed} has rival leaders, but nobody voted twice");
            }
        }
        assert!(failing > 0);
    }

    #[test]
    fn leaders_are_elected_in_both_modes() {
        for fixed in [false, true] {
            let led = (0..1_000).filter(|&s| !run_sim(s, fixed, false, MAX_TIME).leaders.is_empty()).count();
            assert!(led >= 990, "fixed={fixed}: only {led}/1000 seeds elect a leader");
        }
    }

    #[test]
    fn every_fault_happens() {
        for fixed in [false, true] {
            let mut a = Audit::default();
            for seed in 0..200 {
                a.run(seed, fixed);
            }
            println!("fixed={fixed}: {a:?}");
            // Profiles drop 0-20% and duplicate 0-5% of messages, evenly spread.
            let permille = |n: u32| n * 1000 / a.heartbeats_sent;
            assert!((70..130).contains(&permille(a.dropped)), "{a:?}");
            assert!((15..35).contains(&permille(a.duplicated)), "{a:?}");
            for (name, count) in [
                ("election", a.elections),
                ("crash", a.crashes),
                ("restart", a.restarts),
                ("timer reset by a heartbeat", a.timers_reset_by_heartbeat),
                ("same-term step-down", a.step_downs_same_term),
                ("higher-term step-down", a.step_downs_higher_term),
            ] {
                assert!(count > 0, "fixed={fixed}: no {name} in 200 seeds");
            }
        }
    }

    // ---------- one behavior at a time ----------

    /// No drops, duplicates or crashes, and little latency.
    fn calm(seed: u64) -> Sim {
        let mut sim = Sim::new(seed, true, false);
        sim.profile = Profile { drop_permille: 0, dup_permille: 0, max_latency: 5, crash_permille: 0 };
        sim
    }

    /// Node `n` campaigns for term 1 in an otherwise untouched calm world.
    fn candidate(n: u8) -> Sim {
        let mut sim = calm(0);
        sim.handle(Ev::ElectionTimeout { node: n, gen: 1 });
        let node = &sim.nodes[n as usize];
        assert_eq!((node.role, node.term, node.votes), (Role::Candidate, 1, 1 << n));
        sim
    }

    #[test]
    fn messages_are_dropped_and_duplicated_as_the_profile_says() {
        let copies = |drop_permille, dup_permille| {
            let mut sim = calm(0);
            sim.profile = Profile { drop_permille, dup_permille, ..sim.profile };
            let mut counts = [0; 3];
            for _ in 0..10_000 {
                sim.queue.clear();
                sim.send(0, 1, Msg::Heartbeat { term: 1 });
                counts[copies_sent(&sim, 0, 1)] += 1;
            }
            counts
        };
        assert_eq!(copies(0, 0), [0, 10_000, 0]);
        assert_eq!(copies(1000, 0), [10_000, 0, 0]);
        assert_eq!(copies(0, 1000), [0, 0, 10_000]);
        let [dropped, _, _] = copies(200, 0);
        assert!((1_800..2_200).contains(&dropped), "{dropped} of 10000 dropped at 200‰");
        let [_, _, duplicated] = copies(0, 50);
        assert!((400..600).contains(&duplicated), "{duplicated} of 10000 duplicated at 50‰");
    }

    #[test]
    fn a_heartbeat_postpones_the_election_timeout() {
        let mut sim = calm(0);
        sim.step_down(1, 1);
        let old_timer = Ev::ElectionTimeout { node: 1, gen: sim.nodes[1].timer_gen };
        sim.now = 100;
        sim.queue.clear();
        sim.handle(Ev::Deliver { to: 1, from: 0, msg: Msg::Heartbeat { term: 1 } });

        sim.handle(old_timer);
        assert!(sim.nodes[1].role == Role::Follower && sim.nodes[1].term == 1, "campaigned despite the heartbeat");

        let Some(Reverse((t, _, new_timer))) = sim.queue.pop() else { panic!("no new timer") };
        assert!((250..=400).contains(&t), "new timer at {t}");
        sim.handle(new_timer);
        assert!(sim.nodes[1].role == Role::Candidate && sim.nodes[1].term == 2, "{new_timer:?} did not fire");
    }

    #[test]
    fn heartbeats_keep_a_healthy_leader_in_office() {
        for seed in 0..200 {
            let mut sim = calm(seed);
            sim.run(2_000);
            let leaders = sim.leaders.clone();
            assert!(!leaders.is_empty(), "seed {seed} has no leader");
            sim.run(60_000);
            assert_eq!(sim.leaders, leaders, "seed {seed} replaced a healthy leader");
        }
    }

    #[test]
    fn a_candidate_steps_down_on_a_heartbeat_of_its_term() {
        let mut sim = candidate(0);
        sim.handle(Ev::Deliver { to: 0, from: 1, msg: Msg::Heartbeat { term: 1 } });
        assert_eq!((sim.nodes[0].role, sim.nodes[0].term), (Role::Follower, 1));
        assert_eq!(sim.nodes[0].voted_for, Some(0), "the vote still counts in this term");

        for from in 1..N as u8 {
            sim.handle(Ev::Deliver { to: 0, from, msg: Msg::Vote { term: 1, granted: true } });
        }
        assert_eq!(sim.nodes[0].role, Role::Follower, "late votes must not make it leader");
    }

    #[test]
    fn candidates_and_leaders_step_down_on_a_higher_term() {
        let in_role = |role| {
            let mut sim = candidate(0);
            if role == Role::Leader {
                for from in [1, 2] {
                    sim.handle(Ev::Deliver { to: 0, from, msg: Msg::Vote { term: 1, granted: true } });
                }
            }
            assert_eq!(sim.nodes[0].role, role);
            sim
        };
        for role in [Role::Candidate, Role::Leader] {
            for (msg, vote) in [
                (Msg::Heartbeat { term: 5 }, None),
                (Msg::Vote { term: 5, granted: false }, None),
                (Msg::Vote { term: 5, granted: true }, None),
                (Msg::RequestVote { term: 5 }, Some(1)),
            ] {
                let mut sim = in_role(role);
                sim.handle(Ev::Deliver { to: 0, from: 1, msg });
                let node = &sim.nodes[0];
                assert_eq!(
                    (node.role, node.term, node.votes, node.voted_for, node.durable.term, node.durable.voted_for),
                    (Role::Follower, 5, 0, vote, 5, vote),
                    "{role:?} got {msg:?}"
                );
            }
        }
    }
}
