//! `actix 0.13` benchmark engine (single-threaded `Arbiter` for Group A,
//! 4 dedicated `Arbiter` threads for Groups B, C, and E).

use std::{
    hint::black_box,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use actix::prelude::*;
use hdrhistogram::Histogram;
use tokio::sync::{Notify, oneshot};

use crate::{
    BACKPRESSURE_MAILBOX_CAP, BURST_MSGS, BenchRecord, DeterministicRng, ENTITY_COUNT,
    ENTITY_OPS_PER_WORKER, EntityOp, FANIN_MSGS_PER_PRODUCER, GroupId, LOCAL_MAILBOX_CAP,
    MULTICORE_MAILBOX_CAP, MULTICORE_WORKERS, MeasureConfig, RING_ACTORS, RING_HOPS,
    RING_MULTI_HOPS_PER_TOKEN, RING_MULTI_MAILBOX_CAP, RING_MULTI_TOKENS,
    SPAWN_TEARDOWN_ACTORS, TAIL_CONCURRENCY, TAIL_HEAVY_WORK_ITERS, TAIL_MEASURED_ASKS,
    TAIL_WARMUP_ASKS, burst_expected_sum, cpu_work_unit, generate_entity_schedule, measure_sync,
    summarize_histogram,
};

// ============================================================================
// Benchmark Actors & Messages
// ============================================================================

struct Add(u64);
impl Message for Add {
    type Result = ();
}

struct Read;
impl Message for Read {
    type Result = u64;
}

struct StopSelf;
impl Message for StopSelf {
    type Result = ();
}

struct CounterActor {
    sum: u64,
    cap: usize,
    live_counter: Option<(Arc<AtomicUsize>, Arc<Notify>)>,
}

impl Actor for CounterActor {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        ctx.set_mailbox_capacity(self.cap);
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        if let Some((cnt, notify)) = &self.live_counter
            && cnt.fetch_sub(1, Ordering::AcqRel) == 1
        {
            notify.notify_one();
        }
    }
}

impl Handler<Add> for CounterActor {
    type Result = ();
    #[inline]
    fn handle(&mut self, msg: Add, _ctx: &mut Self::Context) {
        self.sum = self.sum.wrapping_add(msg.0);
    }
}

impl Handler<Read> for CounterActor {
    type Result = u64;
    #[inline]
    fn handle(&mut self, _msg: Read, _ctx: &mut Self::Context) -> u64 {
        self.sum
    }
}

impl Handler<StopSelf> for CounterActor {
    type Result = ();
    fn handle(&mut self, _msg: StopSelf, ctx: &mut Self::Context) {
        ctx.stop();
    }
}

struct SetNext(Addr<RingActor>);
impl Message for SetNext {
    type Result = ();
}

struct RingToken {
    remaining: u64,
    done: Option<oneshot::Sender<u64>>,
}
impl Message for RingToken {
    type Result = ();
}

struct RingActor {
    next: Option<Addr<RingActor>>,
    cap: usize,
}

impl Actor for RingActor {
    type Context = Context<Self>;
    fn started(&mut self, ctx: &mut Self::Context) {
        ctx.set_mailbox_capacity(self.cap);
    }
}

impl Handler<SetNext> for RingActor {
    type Result = ();
    fn handle(&mut self, msg: SetNext, _ctx: &mut Self::Context) {
        self.next = Some(msg.0);
    }
}

impl Handler<StopSelf> for RingActor {
    type Result = ();
    fn handle(&mut self, _msg: StopSelf, ctx: &mut Self::Context) {
        ctx.stop();
    }
}

impl Handler<RingToken> for RingActor {
    type Result = ();
    fn handle(&mut self, mut msg: RingToken, _ctx: &mut Self::Context) {
        if msg.remaining == 0 {
            if let Some(tx) = msg.done.take() {
                let _ = tx.send(1);
            }
        } else if let Some(next) = &self.next {
            next.do_send(RingToken {
                remaining: msg.remaining - 1,
                done: msg.done.take(),
            });
        }
    }
}

struct Deposit(u64);
impl Message for Deposit {
    type Result = ();
}

struct Balance;
impl Message for Balance {
    type Result = u64;
}

struct HeavyWork(u64);
impl Message for HeavyWork {
    type Result = u64;
}

struct AccountActor {
    balance: u64,
    cap: usize,
}

impl Actor for AccountActor {
    type Context = Context<Self>;
    fn started(&mut self, ctx: &mut Self::Context) {
        ctx.set_mailbox_capacity(self.cap);
    }
}

impl Handler<Deposit> for AccountActor {
    type Result = ();
    #[inline]
    fn handle(&mut self, msg: Deposit, _ctx: &mut Self::Context) {
        self.balance = self.balance.wrapping_add(msg.0);
    }
}

impl Handler<Balance> for AccountActor {
    type Result = u64;
    #[inline]
    fn handle(&mut self, _msg: Balance, _ctx: &mut Self::Context) -> u64 {
        self.balance
    }
}

impl Handler<HeavyWork> for AccountActor {
    type Result = u64;
    #[inline]
    fn handle(&mut self, msg: HeavyWork, _ctx: &mut Self::Context) -> u64 {
        let v = cpu_work_unit(msg.0, TAIL_HEAVY_WORK_ITERS);
        self.balance = self.balance.wrapping_add(v & 1);
        self.balance ^ v
    }
}

async fn spawn_on_arbiter<A, F>(arb: &Arbiter, make: F) -> Addr<A>
where
    A: Actor<Context = Context<A>> + Send + 'static,
    F: FnOnce() -> A + Send + 'static,
{
    let (tx, rx) = oneshot::channel();
    arb.spawn(async move {
        let addr = make().start();
        let _ = tx.send(addr);
    });
    rx.await.expect("spawn actor on actix Arbiter")
}

// ============================================================================
// Group Entrypoint
// ============================================================================

pub fn run_group(group: GroupId) -> Vec<BenchRecord> {
    match group {
        GroupId::Local => bench_local(),
        GroupId::Multicore => bench_multicore(),
        GroupId::Entities => bench_entities(),
        GroupId::Backpressure => vec![BenchRecord::not_applicable(
            GroupId::Backpressure,
            "backpressure_cap64_slow_consumer_20k",
            "actix",
            &format!("bounded({BACKPRESSURE_MAILBOX_CAP}) / do_send bypasses"),
            MULTICORE_WORKERS,
            "Addr::do_send bypasses capacity; no async bounded fire-and-forget tell",
        )],
        GroupId::TailLatency => bench_tail_latency(),
        GroupId::Wal => Vec::new(),
    }
}

// ============================================================================
// Group A: Single-Core Local (1 Arbiter)
// ============================================================================

fn bench_local() -> Vec<BenchRecord> {
    let sys = System::new();
    sys.block_on(async {
        let mut records = Vec::new();
        let mb_label = format!("cap({LOCAL_MAILBOX_CAP}) / do_send");

        // 1. local_tell_burst_10k
        {
            let addr = CounterActor {
                sum: 0,
                cap: LOCAL_MAILBOX_CAP,
                live_counter: None,
            }
            .start();
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            let mut samples = Vec::new();
            let cfg = MeasureConfig::STANDARD;
            for _ in 0..cfg.warmup_rounds {
                cumulative = cumulative.wrapping_add(expected_step);
                for i in 0..BURST_MSGS {
                    addr.do_send(Add(black_box(i)));
                }
                let sum = addr.send(Read).await.unwrap();
                assert_eq!(sum, cumulative);
            }
            let total_start = Instant::now();
            let mut last = 0u64;
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                cumulative = cumulative.wrapping_add(expected_step);
                let t0 = Instant::now();
                for i in 0..BURST_MSGS {
                    addr.do_send(Add(black_box(i)));
                }
                let sum = addr.send(Read).await.unwrap();
                let ns = (t0.elapsed().as_nanos() as f64).max(1.0);
                assert_eq!(sum, cumulative);
                last = sum;
                samples.push(ns);
            }
            addr.do_send(StopSelf);
            records.push(crate::summarize_samples(
                GroupId::Local,
                "local_tell_burst_10k",
                "actix",
                &mb_label,
                1,
                BURST_MSGS + 1,
                "msg/s",
                &mut samples,
                last,
                Some(String::from("do_send bypasses mailbox cap")),
            ));
        }

        // 2. local_ask_ping_pong
        {
            const ASKS: u64 = 1_000;
            let addr = CounterActor {
                sum: 1,
                cap: LOCAL_MAILBOX_CAP,
                live_counter: None,
            }
            .start();
            let cfg = MeasureConfig::STANDARD;
            for _ in 0..cfg.warmup_rounds {
                for _ in 0..ASKS {
                    assert_eq!(addr.send(Read).await.unwrap(), 1);
                }
            }
            let mut samples = Vec::new();
            let total_start = Instant::now();
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                let t0 = Instant::now();
                let mut acc = 0u64;
                for _ in 0..ASKS {
                    acc += addr.send(Read).await.unwrap();
                }
                let ns = (t0.elapsed().as_nanos() as f64).max(1.0);
                assert_eq!(acc, ASKS);
                samples.push(ns);
            }
            addr.do_send(StopSelf);
            records.push(crate::summarize_samples(
                GroupId::Local,
                "local_ask_ping_pong",
                "actix",
                &format!("bounded({LOCAL_MAILBOX_CAP})"),
                1,
                ASKS,
                "asks/s",
                &mut samples,
                ASKS,
                None,
            ));
        }

        // 3. local_spawn_teardown_1k
        {
            let cfg = MeasureConfig::HEAVY;
            let run_once = || async {
                let live = Arc::new(AtomicUsize::new(SPAWN_TEARDOWN_ACTORS));
                let notify = Arc::new(Notify::new());
                let mut addrs = Vec::with_capacity(SPAWN_TEARDOWN_ACTORS);
                for _ in 0..SPAWN_TEARDOWN_ACTORS {
                    addrs.push(
                        CounterActor {
                            sum: 1,
                            cap: LOCAL_MAILBOX_CAP,
                            live_counter: Some((Arc::clone(&live), Arc::clone(&notify))),
                        }
                        .start(),
                    );
                }
                let v = addrs.last().unwrap().send(Read).await.unwrap();
                assert_eq!(v, 1);
                for a in &addrs {
                    a.do_send(StopSelf);
                }
                drop(addrs);
                while live.load(Ordering::Acquire) > 0 {
                    notify.notified().await;
                }
                SPAWN_TEARDOWN_ACTORS as u64
            };

            for _ in 0..cfg.warmup_rounds {
                let _ = run_once().await;
            }
            let mut samples = Vec::new();
            let total_start = Instant::now();
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                let t0 = Instant::now();
                let _ = run_once().await;
                samples.push((t0.elapsed().as_nanos() as f64).max(1.0));
            }
            records.push(crate::summarize_samples(
                GroupId::Local,
                "local_spawn_teardown_1k",
                "actix",
                &format!("bounded({LOCAL_MAILBOX_CAP})"),
                1,
                SPAWN_TEARDOWN_ACTORS as u64,
                "actors/s",
                &mut samples,
                SPAWN_TEARDOWN_ACTORS as u64,
                Some(String::from("waits for all 1k Actor::stopped() hooks")),
            ));
        }

        records
    })
}

// ============================================================================
// Group B: Multi-Core (4 Arbiters)
// ============================================================================

fn bench_multicore() -> Vec<BenchRecord> {
    let sys = System::new();
    sys.block_on(async {
        let arbiters: Vec<Arbiter> = (0..MULTICORE_WORKERS).map(|_| Arbiter::new()).collect();
        let mut records = Vec::new();
        let mb_label = format!("cap({MULTICORE_MAILBOX_CAP}) / do_send");

        // 1. xcore_ask_rtt (driver -> Arbiter 1)
        {
            const ASKS: u64 = 500;
            let target = spawn_on_arbiter(&arbiters[1], || CounterActor {
                sum: 1,
                cap: MULTICORE_MAILBOX_CAP,
                live_counter: None,
            })
            .await;
            let cfg = MeasureConfig::STANDARD;
            for _ in 0..cfg.warmup_rounds {
                for _ in 0..ASKS {
                    assert_eq!(target.send(Read).await.unwrap(), 1);
                }
            }
            let mut samples = Vec::new();
            let total_start = Instant::now();
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                let t0 = Instant::now();
                let mut acc = 0u64;
                for _ in 0..ASKS {
                    acc += target.send(Read).await.unwrap();
                }
                samples.push((t0.elapsed().as_nanos() as f64).max(1.0));
                assert_eq!(acc, ASKS);
            }
            target.do_send(StopSelf);
            records.push(crate::summarize_samples(
                GroupId::Multicore,
                "xcore_ask_rtt",
                "actix",
                &format!("bounded({MULTICORE_MAILBOX_CAP})"),
                MULTICORE_WORKERS,
                ASKS,
                "asks/s",
                &mut samples,
                ASKS,
                Some(String::from("4 Arbiters, driver -> Arbiter 1")),
            ));
        }

        // 2. xcore_burst_10k
        {
            let target = spawn_on_arbiter(&arbiters[1], || CounterActor {
                sum: 0,
                cap: MULTICORE_MAILBOX_CAP,
                live_counter: None,
            })
            .await;
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            let cfg = MeasureConfig::STANDARD;
            for _ in 0..cfg.warmup_rounds {
                cumulative = cumulative.wrapping_add(expected_step);
                for i in 0..BURST_MSGS {
                    target.do_send(Add(black_box(i)));
                }
                assert_eq!(target.send(Read).await.unwrap(), cumulative);
            }
            let mut samples = Vec::new();
            let total_start = Instant::now();
            let mut last = 0u64;
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                cumulative = cumulative.wrapping_add(expected_step);
                let t0 = Instant::now();
                for i in 0..BURST_MSGS {
                    target.do_send(Add(black_box(i)));
                }
                let sum = target.send(Read).await.unwrap();
                samples.push((t0.elapsed().as_nanos() as f64).max(1.0));
                assert_eq!(sum, cumulative);
                last = sum;
            }
            target.do_send(StopSelf);
            records.push(crate::summarize_samples(
                GroupId::Multicore,
                "xcore_burst_10k",
                "actix",
                &mb_label,
                MULTICORE_WORKERS,
                BURST_MSGS + 1,
                "msg/s",
                &mut samples,
                last,
                Some(String::from("do_send bypasses mailbox cap")),
            ));
        }

        // 3. fanin_4to1_40k
        {
            let target = spawn_on_arbiter(&arbiters[0], || CounterActor {
                sum: 0,
                cap: MULTICORE_MAILBOX_CAP,
                live_counter: None,
            })
            .await;
            let per_round = (MULTICORE_WORKERS as u64) * FANIN_MSGS_PER_PRODUCER;
            let mut cumulative = 0u64;
            let cfg = MeasureConfig::HEAVY;
            let run_round = |cum: &mut u64| {
                *cum = cum.wrapping_add(per_round);
                let expected = *cum;
                let t = target.clone();
                let arb_handles: Vec<ArbiterHandle> = arbiters.iter().map(|a| a.handle()).collect();
                async move {
                    let mut rxs = Vec::with_capacity(arb_handles.len());
                    for ah in arb_handles {
                        let (tx, rx) = oneshot::channel();
                        let tc = t.clone();
                        ah.spawn(async move {
                            for _ in 0..FANIN_MSGS_PER_PRODUCER {
                                tc.do_send(Add(1));
                            }
                            let _ = tx.send(());
                        });
                        rxs.push(rx);
                    }
                    for rx in rxs {
                        rx.await.unwrap();
                    }
                    let sum = t.send(Read).await.unwrap();
                    assert_eq!(sum, expected);
                    sum
                }
            };
            for _ in 0..cfg.warmup_rounds {
                let _ = run_round(&mut cumulative).await;
            }
            let mut samples = Vec::new();
            let total_start = Instant::now();
            let mut last = 0u64;
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                let t0 = Instant::now();
                last = run_round(&mut cumulative).await;
                samples.push((t0.elapsed().as_nanos() as f64).max(1.0));
            }
            target.do_send(StopSelf);
            records.push(crate::summarize_samples(
                GroupId::Multicore,
                "fanin_4to1_40k",
                "actix",
                &mb_label,
                MULTICORE_WORKERS,
                per_round,
                "msg/s",
                &mut samples,
                last,
                Some(String::from("do_send bypasses mailbox cap")),
            ));
        }

        // 4. ring_100_actors_10k_hops (1 token, interleaved i % 4)
        {
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let addr = spawn_on_arbiter(&arbiters[i % MULTICORE_WORKERS], || RingActor {
                    next: None,
                    cap: 64,
                })
                .await;
                nodes.push(addr);
            }
            for i in 0..RING_ACTORS {
                nodes[i]
                    .send(SetNext(nodes[(i + 1) % RING_ACTORS].clone()))
                    .await
                    .unwrap();
            }
            let cfg = MeasureConfig::HEAVY;
            for _ in 0..cfg.warmup_rounds {
                let (tx, rx) = oneshot::channel();
                nodes[0].do_send(RingToken {
                    remaining: RING_HOPS,
                    done: Some(tx),
                });
                assert_eq!(rx.await.unwrap(), 1);
            }
            let mut samples = Vec::new();
            let total_start = Instant::now();
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                let t0 = Instant::now();
                let (tx, rx) = oneshot::channel();
                nodes[0].do_send(RingToken {
                    remaining: RING_HOPS,
                    done: Some(tx),
                });
                assert_eq!(rx.await.unwrap(), 1);
                samples.push((t0.elapsed().as_nanos() as f64).max(1.0));
            }
            for n in &nodes {
                n.do_send(StopSelf);
            }
            records.push(crate::summarize_samples(
                GroupId::Multicore,
                "ring_100_actors_10k_hops",
                "actix",
                "cap(64) / do_send",
                MULTICORE_WORKERS,
                RING_HOPS,
                "hops/s",
                &mut samples,
                RING_HOPS,
                Some(String::from("1 token, interleaved i%4 (100% cross-shard)")),
            ));
        }

        // 5. ring_100_actors_10k_hops_contiguous (1 token, contiguous 25/Arbiter)
        {
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let arb_idx = (i * MULTICORE_WORKERS) / RING_ACTORS;
                let addr = spawn_on_arbiter(&arbiters[arb_idx], || RingActor {
                    next: None,
                    cap: 64,
                })
                .await;
                nodes.push(addr);
            }
            for i in 0..RING_ACTORS {
                nodes[i]
                    .send(SetNext(nodes[(i + 1) % RING_ACTORS].clone()))
                    .await
                    .unwrap();
            }
            let cfg = MeasureConfig::HEAVY;
            for _ in 0..cfg.warmup_rounds {
                let (tx, rx) = oneshot::channel();
                nodes[0].do_send(RingToken {
                    remaining: RING_HOPS,
                    done: Some(tx),
                });
                assert_eq!(rx.await.unwrap(), 1);
            }
            let mut samples = Vec::new();
            let total_start = Instant::now();
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                let t0 = Instant::now();
                let (tx, rx) = oneshot::channel();
                nodes[0].do_send(RingToken {
                    remaining: RING_HOPS,
                    done: Some(tx),
                });
                assert_eq!(rx.await.unwrap(), 1);
                samples.push((t0.elapsed().as_nanos() as f64).max(1.0));
            }
            for n in &nodes {
                n.do_send(StopSelf);
            }
            records.push(crate::summarize_samples(
                GroupId::Multicore,
                "ring_100_actors_10k_hops_contiguous",
                "actix",
                "cap(64) / do_send",
                MULTICORE_WORKERS,
                RING_HOPS,
                "hops/s",
                &mut samples,
                RING_HOPS,
                Some(String::from("1 token, contiguous 25/shard (96% same-shard)")),
            ));
        }

        // 6. ring_100_actors_64_tokens (64 concurrent tokens x 1k hops, interleaved i % 4)
        {
            let total_hops = (RING_MULTI_TOKENS as u64) * RING_MULTI_HOPS_PER_TOKEN;
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let addr = spawn_on_arbiter(&arbiters[i % MULTICORE_WORKERS], || RingActor {
                    next: None,
                    cap: RING_MULTI_MAILBOX_CAP,
                })
                .await;
                nodes.push(addr);
            }
            for i in 0..RING_ACTORS {
                nodes[i]
                    .send(SetNext(nodes[(i + 1) % RING_ACTORS].clone()))
                    .await
                    .unwrap();
            }
            let cfg = MeasureConfig::HEAVY;
            let run_one = || {
                let nodes_ref = &nodes;
                async move {
                    let mut rxs = Vec::with_capacity(RING_MULTI_TOKENS);
                    for t in 0..RING_MULTI_TOKENS {
                        let start = (t * RING_ACTORS) / RING_MULTI_TOKENS;
                        let (tx, rx) = oneshot::channel();
                        nodes_ref[start].do_send(RingToken {
                            remaining: RING_MULTI_HOPS_PER_TOKEN,
                            done: Some(tx),
                        });
                        rxs.push(rx);
                    }
                    let mut completed = 0u64;
                    for rx in rxs {
                        completed += rx.await.unwrap();
                    }
                    assert_eq!(completed, RING_MULTI_TOKENS as u64);
                    total_hops
                }
            };
            for _ in 0..cfg.warmup_rounds {
                let _ = run_one().await;
            }
            let mut samples = Vec::new();
            let total_start = Instant::now();
            while samples.len() < cfg.max_rounds
                && (samples.len() < cfg.min_rounds
                    || total_start.elapsed() < cfg.min_total_duration)
            {
                let t0 = Instant::now();
                let _ = run_one().await;
                samples.push((t0.elapsed().as_nanos() as f64).max(1.0));
            }
            for n in &nodes {
                n.do_send(StopSelf);
            }
            records.push(crate::summarize_samples(
                GroupId::Multicore,
                "ring_100_actors_64_tokens",
                "actix",
                &format!("cap({RING_MULTI_MAILBOX_CAP}) / do_send"),
                MULTICORE_WORKERS,
                total_hops,
                "hops/s",
                &mut samples,
                total_hops,
                Some(String::from("64 concurrent tokens x 1k hops, interleaved i%4")),
            ));
        }

        for arb in arbiters {
            arb.stop();
            let _ = arb.join();
        }
        records
    })
}

// ============================================================================
// Group C: 1,000 Stateful Entities Across 4 Arbiters (Static O(1) Array)
// ============================================================================

fn bench_entities() -> Vec<BenchRecord> {
    vec![
        run_entity_workload("entities_1k_uniform_40k", false),
        run_entity_workload("entities_1k_skewed_40k", true),
    ]
}

fn run_entity_workload(bench_name: &str, skewed: bool) -> BenchRecord {
    let (schedules, expected_deposits) =
        generate_entity_schedule(MULTICORE_WORKERS, ENTITY_OPS_PER_WORKER, skewed);
    let total_ops = (MULTICORE_WORKERS * ENTITY_OPS_PER_WORKER) as u64;

    let sys = System::new();
    sys.block_on(async {
        let arbiters: Vec<Arbiter> = (0..MULTICORE_WORKERS).map(|_| Arbiter::new()).collect();
        let mut addrs = Vec::with_capacity(ENTITY_COUNT);
        for id in 0..ENTITY_COUNT {
            let a = spawn_on_arbiter(&arbiters[id % MULTICORE_WORKERS], || AccountActor {
                balance: 0,
                cap: MULTICORE_MAILBOX_CAP,
            })
            .await;
            addrs.push(a);
        }
        let addrs = Arc::new(addrs);
        let schedules = Arc::new(schedules);
        let arb_handles: Vec<ArbiterHandle> = arbiters.iter().map(|a| a.handle()).collect();

        let cfg = MeasureConfig::HEAVY;
        let run_one = || {
            let addrs_c = Arc::clone(&addrs);
            let sched_c = Arc::clone(&schedules);
            let handles = arb_handles.clone();
            async move {
                let mut rxs = Vec::with_capacity(handles.len());
                for (w_idx, ah) in handles.into_iter().enumerate() {
                    let (tx, rx) = oneshot::channel();
                    let ents = Arc::clone(&addrs_c);
                    let sc = Arc::clone(&sched_c);
                    ah.spawn(async move {
                        let mut acc = 0u64;
                        for &op in &sc[w_idx] {
                            match op {
                                EntityOp::Deposit { entity_id, amount } => {
                                    ents[entity_id].do_send(Deposit(amount));
                                }
                                EntityOp::Balance { entity_id } => {
                                    acc = acc.wrapping_add(ents[entity_id].send(Balance).await.unwrap());
                                }
                            }
                        }
                        let _ = tx.send(acc);
                    });
                    rxs.push(rx);
                }
                let mut total = 0u64;
                for rx in rxs {
                    total = total.wrapping_add(rx.await.unwrap());
                }
                total
            }
        };

        let mut total_rounds = 0u64;
        for _ in 0..cfg.warmup_rounds {
            total_rounds += 1;
            let _ = run_one().await;
        }
        let mut samples = Vec::new();
        let mut last = 0u64;
        let total_start = Instant::now();
        while samples.len() < cfg.max_rounds
            && (samples.len() < cfg.min_rounds || total_start.elapsed() < cfg.min_total_duration)
        {
            total_rounds += 1;
            let t0 = Instant::now();
            last = run_one().await;
            samples.push((t0.elapsed().as_nanos() as f64).max(1.0));
        }

        let mut actual_total = 0u64;
        for a in addrs.iter() {
            actual_total = actual_total.wrapping_add(a.send(Balance).await.unwrap());
        }
        assert_eq!(
            actual_total,
            total_rounds.wrapping_mul(expected_deposits),
            "actix {bench_name} lost deposits"
        );

        for arb in arbiters {
            arb.stop();
            let _ = arb.join();
        }
        crate::summarize_samples(
            GroupId::Entities,
            bench_name,
            "actix",
            &format!("cap({MULTICORE_MAILBOX_CAP}) / do_send"),
            MULTICORE_WORKERS,
            total_ops,
            "ops/s",
            &mut samples,
            last,
            Some(String::from("static Arc<Vec<Addr>> + do_send")),
        )
    })
}

// ============================================================================
// Group E: Tail Latency (p50 / p95 / p99 / p99.9 via HdrHistogram)
// ============================================================================

fn bench_tail_latency() -> Vec<BenchRecord> {
    vec![
        run_tail_workload("tail_uniform_c64_100k", false),
        run_tail_workload("tail_mixed_interference_c64_100k", true),
    ]
}

fn run_tail_workload(bench_name: &str, mixed_interference: bool) -> BenchRecord {
    let sys = System::new();
    sys.block_on(async {
        let arbiters: Vec<Arbiter> = (0..MULTICORE_WORKERS).map(|_| Arbiter::new()).collect();
        let mut addrs = Vec::with_capacity(ENTITY_COUNT);
        for id in 0..ENTITY_COUNT {
            let a = spawn_on_arbiter(&arbiters[id % MULTICORE_WORKERS], || AccountActor {
                balance: 1,
                cap: MULTICORE_MAILBOX_CAP,
            })
            .await;
            addrs.push(a);
        }
        let addrs = Arc::new(addrs);

        let tasks_per_arbiter = TAIL_CONCURRENCY / MULTICORE_WORKERS;
        let warmup_per_task = TAIL_WARMUP_ASKS / TAIL_CONCURRENCY;
        let measured_per_task = TAIL_MEASURED_ASKS / TAIL_CONCURRENCY;
        let total_measured = (measured_per_task * TAIL_CONCURRENCY) as u64;

        let warmup_done = Arc::new(AtomicUsize::new(0));
        let (warm_tx, warm_rx) = oneshot::channel::<()>();
        let warm_tx = Arc::new(std::sync::Mutex::new(Some(warm_tx)));
        let mut go_txs = Vec::with_capacity(TAIL_CONCURRENCY);
        let all_hists: Arc<std::sync::Mutex<Vec<Histogram<u64>>>> =
            Arc::new(std::sync::Mutex::new(Vec::with_capacity(TAIL_CONCURRENCY)));
        let checksum = Arc::new(AtomicU64::new(0));

        let mut done_rxs = Vec::with_capacity(TAIL_CONCURRENCY);
        for (arb_idx, arb) in arbiters.iter().enumerate() {
            for local_t in 0..tasks_per_arbiter {
                let tid = arb_idx * tasks_per_arbiter + local_t;
                let (tx, rx) = oneshot::channel();
                done_rxs.push(rx);
                let (go_tx, go_rx) = oneshot::channel::<()>();
                go_txs.push(go_tx);
                let ents = Arc::clone(&addrs);
                let wd = Arc::clone(&warmup_done);
                let wt = Arc::clone(&warm_tx);
                let hs = Arc::clone(&all_hists);
                let cs = Arc::clone(&checksum);

                arb.spawn(async move {
                    let mut rng =
                        DeterministicRng::new(0x7A11_0000 ^ ((tid as u64 + 1) * 0x9E37_79B9));
                    for _ in 0..warmup_per_task {
                        let id = rng.next_usize(ENTITY_COUNT);
                        let _ = ents[id].send(Balance).await.unwrap();
                    }
                    if wd.fetch_add(1, Ordering::AcqRel) + 1 == TAIL_CONCURRENCY
                        && let Some(wtx) = wt.lock().unwrap().take()
                    {
                        let _ = wtx.send(());
                    }
                    let _ = go_rx.await;

                    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
                        .expect("create hdrhistogram");
                    let mut local_sum = 0u64;
                    for step in 0..measured_per_task {
                        let id = rng.next_usize(ENTITY_COUNT);
                        let is_heavy = mixed_interference && id.is_multiple_of(100);
                        let t0 = Instant::now();
                        let v = if is_heavy {
                            ents[id]
                                .send(HeavyWork((tid as u64) << 32 | step as u64))
                                .await
                                .unwrap()
                        } else {
                            ents[id].send(Balance).await.unwrap()
                        };
                        let elapsed_ns = (t0.elapsed().as_nanos() as u64).max(1);
                        if !is_heavy {
                            let _ = hist.record(elapsed_ns);
                        }
                        local_sum = local_sum.wrapping_add(v);
                    }
                    cs.fetch_add(local_sum, Ordering::Relaxed);
                    hs.lock().unwrap().push(hist);
                    let _ = tx.send(());
                });
            }
        }

        warm_rx.await.unwrap();
        let wall_start = Instant::now();
        for tx in go_txs {
            let _ = tx.send(());
        }
        for rx in done_rxs {
            rx.await.unwrap();
        }
        let wall_elapsed = wall_start.elapsed();

        let mut merged =
            Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("merged histogram");
        for h in all_hists.lock().unwrap().iter() {
            merged.add(h).expect("merge histogram");
        }

        for arb in arbiters {
            arb.stop();
            let _ = arb.join();
        }

        let note = if mixed_interference {
            Some(String::from("4 Arbiters, fast-entity p50..p99.9 under 1% heavy"))
        } else {
            Some(String::from("4 Arbiters, 64 concurrent asks across 1k entities"))
        };

        summarize_histogram(
            GroupId::TailLatency,
            bench_name,
            "actix",
            &format!("bounded({MULTICORE_MAILBOX_CAP})"),
            MULTICORE_WORKERS,
            total_measured,
            wall_elapsed,
            &merged,
            checksum.load(Ordering::Relaxed),
            note,
        )
    })
}

#[allow(dead_code)]
fn _keep_measure_sync_import() {
    let _ = measure_sync::<fn() -> u64>;
}
