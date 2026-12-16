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
use actor_core::{HashPartitioner, Partitioner};
use hdrhistogram::Histogram;
use tokio::sync::{Notify, mpsc, oneshot};

use crate::{
    BURST_MSGS, BenchRecord, DeterministicRng, ENTITY_COUNT,
    ENTITY_OPS_PER_WORKER, EntityOp, FANIN_MSGS_PER_PRODUCER, GroupId, LOCAL_MAILBOX_CAP,
    MULTICORE_MAILBOX_CAP, MULTICORE_WORKERS, MeasureConfig, RING_ACTORS, RING_HOPS,
    RING_MULTI_HOPS_PER_TOKEN, RING_MULTI_MAILBOX_CAP, RING_MULTI_TOKENS,
    SPAWN_TEARDOWN_ACTORS, TAIL_CONCURRENCY, TAIL_HEAVY_WORK_ITERS, TAIL_MEASURED_ASKS,
    TAIL_WARMUP_ASKS, burst_expected_sum, cpu_work_unit, generate_entity_schedule, measure_async,
    summarize_histogram,
};

async fn wait_live_zero(live: &AtomicUsize, notify: &Notify) {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if live.load(Ordering::Acquire) == 0 {
            return;
        }
        notified.await;
    }
}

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
    live_counter: Option<(Arc<AtomicUsize>, Arc<Notify>)>,
}

impl Actor for RingActor {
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
            "unbounded (do_send)",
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
        let mb_do_send = "unbounded (do_send)";

        // 1. local_tell_burst_10k
        {
            let live = Arc::new(AtomicUsize::new(1));
            let notify = Arc::new(Notify::new());
            let addr = CounterActor {
                sum: 0,
                cap: LOCAL_MAILBOX_CAP,
                live_counter: Some((Arc::clone(&live), Arc::clone(&notify))),
            }
            .start();
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            records.push(
                measure_async(
                    GroupId::Local,
                    "local_tell_burst_10k",
                    "actix",
                    mb_do_send,
                    1,
                    BURST_MSGS + 1,
                    "msg/s",
                    MeasureConfig::STANDARD,
                    Some(String::from("do_send bypasses mailbox cap")),
                    || {
                        cumulative = cumulative.wrapping_add(expected_step);
                        let expected = cumulative;
                        let a = addr.clone();
                        async move {
                            for i in 0..BURST_MSGS {
                                a.do_send(Add(black_box(i)));
                            }
                            let sum = a.send(Read).await.unwrap();
                            assert_eq!(sum, expected);
                            sum
                        }
                    },
                )
                .await,
            );
            addr.do_send(StopSelf);
            drop(addr);
            wait_live_zero(&live, &notify).await;
        }

        // 2. local_ask_ping_pong
        {
            const ASKS: u64 = 1_000;
            let live = Arc::new(AtomicUsize::new(1));
            let notify = Arc::new(Notify::new());
            let addr = CounterActor {
                sum: 1,
                cap: LOCAL_MAILBOX_CAP,
                live_counter: Some((Arc::clone(&live), Arc::clone(&notify))),
            }
            .start();
            records.push(
                measure_async(
                    GroupId::Local,
                    "local_ask_ping_pong",
                    "actix",
                    &format!("bounded({LOCAL_MAILBOX_CAP})"),
                    1,
                    ASKS,
                    "asks/s",
                    MeasureConfig::STANDARD,
                    None,
                    || {
                        let a = addr.clone();
                        async move {
                            let mut acc = 0u64;
                            for _ in 0..ASKS {
                                acc += a.send(Read).await.unwrap();
                            }
                            assert_eq!(acc, ASKS);
                            acc
                        }
                    },
                )
                .await,
            );
            addr.do_send(StopSelf);
            drop(addr);
            wait_live_zero(&live, &notify).await;
        }

        // 3. local_spawn_teardown_1k
        {
            records.push(
                measure_async(
                    GroupId::Local,
                    "local_spawn_teardown_1k",
                    "actix",
                    &format!("bounded({LOCAL_MAILBOX_CAP})"),
                    1,
                    SPAWN_TEARDOWN_ACTORS as u64,
                    "actors/s",
                    MeasureConfig::HEAVY,
                    Some(String::from("waits for all 1k Actor::stopped() hooks")),
                    || async {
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
                        wait_live_zero(&live, &notify).await;
                        SPAWN_TEARDOWN_ACTORS as u64
                    },
                )
                .await,
            );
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
        let mb_do_send = "unbounded (do_send)";

        // 1. xcore_ask_rtt (driver -> Arbiter 1)
        {
            const ASKS: u64 = 500;
            let live = Arc::new(AtomicUsize::new(1));
            let notify = Arc::new(Notify::new());
            let target = spawn_on_arbiter(&arbiters[1], {
                let l = Arc::clone(&live);
                let n = Arc::clone(&notify);
                move || CounterActor {
                    sum: 1,
                    cap: MULTICORE_MAILBOX_CAP,
                    live_counter: Some((l, n)),
                }
            })
            .await;
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "xcore_ask_rtt",
                    "actix",
                    &format!("bounded({MULTICORE_MAILBOX_CAP})"),
                    MULTICORE_WORKERS,
                    ASKS,
                    "asks/s",
                    MeasureConfig::STANDARD,
                    Some(String::from("4 Arbiters, driver -> Arbiter 1")),
                    || {
                        let t = target.clone();
                        async move {
                            let mut acc = 0u64;
                            for _ in 0..ASKS {
                                acc += t.send(Read).await.unwrap();
                            }
                            assert_eq!(acc, ASKS);
                            acc
                        }
                    },
                )
                .await,
            );
            target.do_send(StopSelf);
            drop(target);
            wait_live_zero(&live, &notify).await;
        }

        // 2. xcore_burst_10k
        {
            let live = Arc::new(AtomicUsize::new(1));
            let notify = Arc::new(Notify::new());
            let target = spawn_on_arbiter(&arbiters[1], {
                let l = Arc::clone(&live);
                let n = Arc::clone(&notify);
                move || CounterActor {
                    sum: 0,
                    cap: MULTICORE_MAILBOX_CAP,
                    live_counter: Some((l, n)),
                }
            })
            .await;
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "xcore_burst_10k",
                    "actix",
                    mb_do_send,
                    MULTICORE_WORKERS,
                    BURST_MSGS + 1,
                    "msg/s",
                    MeasureConfig::STANDARD,
                    Some(String::from("do_send bypasses mailbox cap")),
                    || {
                        cumulative = cumulative.wrapping_add(expected_step);
                        let expected = cumulative;
                        let t = target.clone();
                        async move {
                            for i in 0..BURST_MSGS {
                                t.do_send(Add(black_box(i)));
                            }
                            let sum = t.send(Read).await.unwrap();
                            assert_eq!(sum, expected);
                            sum
                        }
                    },
                )
                .await,
            );
            target.do_send(StopSelf);
            drop(target);
            wait_live_zero(&live, &notify).await;
        }

        // 3. fanin_4to1_40k (pre-spawned driver tasks on all 4 Arbiters)
        {
            let live = Arc::new(AtomicUsize::new(1));
            let notify = Arc::new(Notify::new());
            let target = spawn_on_arbiter(&arbiters[0], {
                let l = Arc::clone(&live);
                let n = Arc::clone(&notify);
                move || CounterActor {
                    sum: 0,
                    cap: MULTICORE_MAILBOX_CAP,
                    live_counter: Some((l, n)),
                }
            })
            .await;
            let mut driver_txs = Vec::with_capacity(MULTICORE_WORKERS);
            for arb in &arbiters {
                let (cmd_tx, mut cmd_rx) = mpsc::channel::<oneshot::Sender<()>>(1);
                let tc = target.clone();
                arb.spawn(async move {
                    while let Some(done) = cmd_rx.recv().await {
                        for _ in 0..FANIN_MSGS_PER_PRODUCER {
                            tc.do_send(Add(1));
                        }
                        let _ = done.send(());
                    }
                });
                driver_txs.push(cmd_tx);
            }
            let per_round = (MULTICORE_WORKERS as u64) * FANIN_MSGS_PER_PRODUCER;
            let mut cumulative = 0u64;
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "fanin_4to1_40k",
                    "actix",
                    mb_do_send,
                    MULTICORE_WORKERS,
                    per_round,
                    "msg/s",
                    MeasureConfig::HEAVY,
                    Some(String::from("do_send bypasses mailbox cap")),
                    || {
                        cumulative = cumulative.wrapping_add(per_round);
                        let expected = cumulative;
                        let dtxs = &driver_txs;
                        let t = target.clone();
                        async move {
                            let mut rxs = Vec::with_capacity(dtxs.len());
                            for dtx in dtxs {
                                let (tx, rx) = oneshot::channel();
                                dtx.send(tx).await.unwrap();
                                rxs.push(rx);
                            }
                            for rx in rxs {
                                rx.await.unwrap();
                            }
                            let sum = t.send(Read).await.unwrap();
                            assert_eq!(sum, expected);
                            sum
                        }
                    },
                )
                .await,
            );
            drop(driver_txs);
            target.do_send(StopSelf);
            drop(target);
            wait_live_zero(&live, &notify).await;
        }

        // 4. ring_100_actors_10k_hops (1 token, interleaved i % 4)
        {
            let live = Arc::new(AtomicUsize::new(RING_ACTORS));
            let notify = Arc::new(Notify::new());
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let l = Arc::clone(&live);
                let n = Arc::clone(&notify);
                let addr = spawn_on_arbiter(&arbiters[i % MULTICORE_WORKERS], move || RingActor {
                    next: None,
                    cap: 64,
                    live_counter: Some((l, n)),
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
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_10k_hops",
                    "actix",
                    mb_do_send,
                    MULTICORE_WORKERS,
                    RING_HOPS,
                    "hops/s",
                    MeasureConfig::HEAVY,
                    Some(String::from("1 token, interleaved i%4 (100% cross-shard)")),
                    || {
                        let first = nodes[0].clone();
                        async move {
                            let (tx, rx) = oneshot::channel();
                            first.do_send(RingToken {
                                remaining: RING_HOPS,
                                done: Some(tx),
                            });
                            assert_eq!(rx.await.unwrap(), 1);
                            RING_HOPS
                        }
                    },
                )
                .await,
            );
            for n in &nodes {
                n.do_send(StopSelf);
            }
            drop(nodes);
            wait_live_zero(&live, &notify).await;
        }

        // 5. ring_100_actors_10k_hops_contiguous (1 token, contiguous 25/Arbiter)
        {
            let live = Arc::new(AtomicUsize::new(RING_ACTORS));
            let notify = Arc::new(Notify::new());
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let arb_idx = (i * MULTICORE_WORKERS) / RING_ACTORS;
                let l = Arc::clone(&live);
                let n = Arc::clone(&notify);
                let addr = spawn_on_arbiter(&arbiters[arb_idx], move || RingActor {
                    next: None,
                    cap: 64,
                    live_counter: Some((l, n)),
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
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_10k_hops_contiguous",
                    "actix",
                    mb_do_send,
                    MULTICORE_WORKERS,
                    RING_HOPS,
                    "hops/s",
                    MeasureConfig::HEAVY,
                    Some(String::from("1 token, contiguous 25/shard (96% same-shard)")),
                    || {
                        let first = nodes[0].clone();
                        async move {
                            let (tx, rx) = oneshot::channel();
                            first.do_send(RingToken {
                                remaining: RING_HOPS,
                                done: Some(tx),
                            });
                            assert_eq!(rx.await.unwrap(), 1);
                            RING_HOPS
                        }
                    },
                )
                .await,
            );
            for n in &nodes {
                n.do_send(StopSelf);
            }
            drop(nodes);
            wait_live_zero(&live, &notify).await;
        }

        // 6. ring_100_actors_64_tokens (64 concurrent tokens x 1k hops, interleaved i % 4)
        {
            let total_hops = (RING_MULTI_TOKENS as u64) * RING_MULTI_HOPS_PER_TOKEN;
            let live = Arc::new(AtomicUsize::new(RING_ACTORS));
            let notify = Arc::new(Notify::new());
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let l = Arc::clone(&live);
                let n = Arc::clone(&notify);
                let addr = spawn_on_arbiter(&arbiters[i % MULTICORE_WORKERS], move || RingActor {
                    next: None,
                    cap: RING_MULTI_MAILBOX_CAP,
                    live_counter: Some((l, n)),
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
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_64_tokens",
                    "actix",
                    mb_do_send,
                    MULTICORE_WORKERS,
                    total_hops,
                    "hops/s",
                    MeasureConfig::HEAVY,
                    Some(String::from("64 concurrent tokens x 1k hops, interleaved i%4")),
                    || {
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
                    },
                )
                .await,
            );
            for n in &nodes {
                n.do_send(StopSelf);
            }
            drop(nodes);
            wait_live_zero(&live, &notify).await;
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
            let shard = HashPartitioner.shard_for(&id, MULTICORE_WORKERS).as_usize();
            let a = spawn_on_arbiter(&arbiters[shard], || AccountActor {
                balance: 0,
                cap: MULTICORE_MAILBOX_CAP,
            })
            .await;
            addrs.push(a);
        }
        let addrs = Arc::new(addrs);
        let schedules = Arc::new(schedules);

        // Pre-spawn 4 persistent driver tasks on the 4 Arbiters (matching glommio/actors-tokio).
        let mut driver_txs = Vec::with_capacity(MULTICORE_WORKERS);
        for (w_idx, arb) in arbiters.iter().enumerate() {
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<oneshot::Sender<u64>>(1);
            let ents = Arc::clone(&addrs);
            let sc = Arc::clone(&schedules);
            arb.spawn(async move {
                while let Some(done) = cmd_rx.recv().await {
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
                    let _ = done.send(acc);
                }
            });
            driver_txs.push(cmd_tx);
        }

        let rounds_executed = AtomicU64::new(0);
        let rec = measure_async(
            GroupId::Entities,
            bench_name,
            "actix",
            "unbounded (do_send)",
            MULTICORE_WORKERS,
            total_ops,
            "ops/s",
            MeasureConfig::HEAVY,
            Some(String::from("static Arc<Vec<Addr>> + HashPartitioner + do_send")),
            || {
                rounds_executed.fetch_add(1, Ordering::Relaxed);
                let dtxs = &driver_txs;
                async move {
                    let mut rxs = Vec::with_capacity(dtxs.len());
                    for dtx in dtxs {
                        let (tx, rx) = oneshot::channel();
                        dtx.send(tx).await.unwrap();
                        rxs.push(rx);
                    }
                    let mut total = 0u64;
                    for rx in rxs {
                        total = total.wrapping_add(rx.await.unwrap());
                    }
                    total
                }
            },
        )
        .await;

        drop(driver_txs);
        let mut actual_total = 0u64;
        for a in addrs.iter() {
            actual_total = actual_total.wrapping_add(a.send(Balance).await.unwrap());
        }
        assert_eq!(
            actual_total,
            rounds_executed
                .load(Ordering::Relaxed)
                .wrapping_mul(expected_deposits),
            "actix {bench_name} lost deposits"
        );

        for arb in arbiters {
            arb.stop();
            let _ = arb.join();
        }
        rec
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
            let shard = HashPartitioner.shard_for(&id, MULTICORE_WORKERS).as_usize();
            let a = spawn_on_arbiter(&arbiters[shard], || AccountActor {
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

        let final_checksum = checksum.load(Ordering::Relaxed);
        if !mixed_interference {
            assert_eq!(
                final_checksum, total_measured,
                "actix {bench_name} checksum mismatch"
            );
        }

        let note = if mixed_interference {
            Some(String::from("4 Arbiters (HashPartitioner), fast-entity p50..p99.9 under 1% heavy"))
        } else {
            Some(String::from("4 Arbiters (HashPartitioner), 64 concurrent asks across 1k entities"))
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
            final_checksum,
            note,
        )
    })
}
