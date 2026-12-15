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

#[derive(Clone, Copy, PartialEq, Eq)]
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
    hash: u64,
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

    fn mix(&mut self, x: u64) {
        for b in x.to_le_bytes() {
            self.hash ^= b as u64;
            self.hash = self.hash.wrapping_mul(0x0100_0000_01b3);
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

    fn run(&mut self, max_time: u64) {
        while let Some(Reverse((t, seq, ev))) = self.queue.pop() {
            if t > max_time || self.violation.is_some() {
                break;
            }
            self.now = t;
            self.steps += 1;
            self.mix(t);
            self.mix(seq);
            self.mix(self.rng.0);
            self.handle(ev);
        }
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

    #[test]
    fn deterministic() {
        for seed in 0..200 {
            let mut a = Sim::new(seed, false, false);
            a.run(10_000);
            let mut b = Sim::new(seed, false, false);
            b.run(10_000);
            assert_eq!(a.hash, b.hash);
        }
    }

    #[test]
    fn finds_bug_and_fix_holds() {
        let found = (0..20_000u64)
            .filter(|&s| {
                let mut sim = Sim::new(s, false, false);
                sim.run(10_000);
                sim.violation.is_some()
            })
            .count();
        let fixed = (0..20_000u64)
            .filter(|&s| {
                let mut sim = Sim::new(s, true, false);
                sim.run(10_000);
                sim.violation.is_some()
            })
            .count();
        println!("buggy: {found}/20000 seeds fail, fixed: {fixed}/20000");
        assert!(found > 0);
        assert_eq!(fixed, 0);
    }
}
