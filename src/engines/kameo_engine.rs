//! `kameo 0.22` benchmark engine (Tokio `current_thread` for Group A,
//! Tokio `multi_thread` pinned to 4 worker threads for Groups B–E, bounded mailboxes).

use std::{
    hint::black_box,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use hdrhistogram::Histogram;
use kameo::{Actor as KameoActor, prelude::*};
use tokio::{
    runtime::Builder,
    sync::{mpsc, oneshot},
};

use crate::{
    BACKPRESSURE_MAILBOX_CAP, BACKPRESSURE_MSGS, BACKPRESSURE_WORK_ITERS, BURST_MSGS,
    BenchRecord, DeterministicRng, ENTITY_COUNT, ENTITY_OPS_PER_WORKER, EntityOp,
    FANIN_MSGS_PER_PRODUCER, GroupId, LOCAL_MAILBOX_CAP, MULTICORE_MAILBOX_CAP, MULTICORE_WORKERS,
    MeasureConfig, RING_ACTORS, RING_HOPS, RING_MULTI_HOPS_PER_TOKEN, RING_MULTI_MAILBOX_CAP,
    RING_MULTI_TOKENS, SPAWN_TEARDOWN_ACTORS, TAIL_CONCURRENCY, TAIL_HEAVY_WORK_ITERS,
    TAIL_MEASURED_ASKS, TAIL_WARMUP_ASKS, burst_expected_sum, cpu_work_unit,
    generate_entity_schedule, measure_async, summarize_histogram,
};

fn current_thread_rt() -> tokio::runtime::Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio current_thread runtime")
}

fn multi_thread_rt() -> tokio::runtime::Runtime {
    Builder::new_multi_thread()
        .worker_threads(MULTICORE_WORKERS)
        .enable_all()
        .build()
        .expect("build 4-worker tokio multi_thread runtime")
}

// ============================================================================
// Benchmark Actors
// ============================================================================

#[derive(KameoActor)]
struct CounterActor {
    sum: u64,
}

struct Add(u64);
struct Read;

impl Message<Add> for CounterActor {
    type Reply = ();
    async fn handle(&mut self, msg: Add, _ctx: &mut Context<Self, Self::Reply>) {
        self.sum = self.sum.wrapping_add(msg.0);
    }
}

impl Message<Read> for CounterActor {
    type Reply = u64;
    async fn handle(&mut self, _msg: Read, _ctx: &mut Context<Self, Self::Reply>) -> u64 {
        self.sum
    }
}

#[derive(KameoActor)]
struct RingActor {
    next: Option<ActorRef<RingActor>>,
}

struct SetNext(ActorRef<RingActor>);
struct RingToken {
    remaining: u64,
    done: oneshot::Sender<u64>,
}

impl Message<SetNext> for RingActor {
    type Reply = ();
    async fn handle(&mut self, msg: SetNext, _ctx: &mut Context<Self, Self::Reply>) {
        self.next = Some(msg.0);
    }
}

impl Message<RingToken> for RingActor {
    type Reply = ();
    async fn handle(&mut self, msg: RingToken, _ctx: &mut Context<Self, Self::Reply>) {
        if msg.remaining == 0 {
            let _ = msg.done.send(1);
        } else if let Some(next) = &self.next {
            next.tell(RingToken {
                remaining: msg.remaining - 1,
                done: msg.done,
            })
            .send()
            .await
            .unwrap();
        }
    }
}

#[derive(KameoActor)]
struct AccountActor {
    balance: u64,
}

struct Deposit(u64);
struct Balance;
struct HeavyWork(u64);

impl Message<Deposit> for AccountActor {
    type Reply = ();
    async fn handle(&mut self, msg: Deposit, _ctx: &mut Context<Self, Self::Reply>) {
        self.balance = self.balance.wrapping_add(msg.0);
    }
}

impl Message<Balance> for AccountActor {
    type Reply = u64;
    async fn handle(&mut self, _msg: Balance, _ctx: &mut Context<Self, Self::Reply>) -> u64 {
        self.balance
    }
}

impl Message<HeavyWork> for AccountActor {
    type Reply = u64;
    async fn handle(&mut self, msg: HeavyWork, _ctx: &mut Context<Self, Self::Reply>) -> u64 {
        let v = cpu_work_unit(msg.0, TAIL_HEAVY_WORK_ITERS);
        self.balance = self.balance.wrapping_add(v & 1);
        self.balance ^ v
    }
}

#[derive(KameoActor)]
struct SlowConsumer {
    acc: u64,
}

struct WorkItem(u64);

impl Message<WorkItem> for SlowConsumer {
    type Reply = ();
    async fn handle(&mut self, msg: WorkItem, _ctx: &mut Context<Self, Self::Reply>) {
        self.acc ^= cpu_work_unit(msg.0, BACKPRESSURE_WORK_ITERS);
    }
}

impl Message<Read> for SlowConsumer {
    type Reply = u64;
    async fn handle(&mut self, _msg: Read, _ctx: &mut Context<Self, Self::Reply>) -> u64 {
        self.acc
    }
}

// ============================================================================
// Group Entrypoint
// ============================================================================

pub fn run_group(group: GroupId) -> Vec<BenchRecord> {
    match group {
        GroupId::Local => bench_local(),
        GroupId::Multicore => bench_multicore(),
        GroupId::Entities => bench_entities(),
        GroupId::Backpressure => bench_backpressure(),
        GroupId::TailLatency => bench_tail_latency(),
        GroupId::Wal => Vec::new(),
    }
}

// ============================================================================
// Group A: Single-Core Local (Tokio current_thread)
// ============================================================================

fn bench_local() -> Vec<BenchRecord> {
    let mut records = Vec::new();
    let mb_label = format!("bounded({LOCAL_MAILBOX_CAP})");

    // 1. local_tell_burst_10k
    {
        let rt = current_thread_rt();
        records.push(rt.block_on(async {
            let addr = CounterActor::spawn_with_mailbox(
                CounterActor { sum: 0 },
                mailbox::bounded(LOCAL_MAILBOX_CAP),
            );
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            let rec = measure_async(
                GroupId::Local,
                "local_tell_burst_10k",
                "kameo",
                &mb_label,
                1,
                BURST_MSGS + 1,
                "msg/s",
                MeasureConfig::STANDARD,
                Some(String::from("Tokio current_thread")),
                || {
                    cumulative = cumulative.wrapping_add(expected_step);
                    let expected = cumulative;
                    let a = addr.clone();
                    async move {
                        for i in 0..BURST_MSGS {
                            a.tell(Add(black_box(i))).send().await.unwrap();
                        }
                        let sum = a.ask(Read).send().await.unwrap();
                        assert_eq!(sum, expected);
                        sum
                    }
                },
            )
            .await;
            addr.stop_gracefully().await.unwrap();
            addr.wait_for_shutdown().await;
            rec
        }));
    }

    // 2. local_ask_ping_pong
    {
        const ASKS: u64 = 1_000;
        let rt = current_thread_rt();
        records.push(rt.block_on(async {
            let addr = CounterActor::spawn_with_mailbox(
                CounterActor { sum: 1 },
                mailbox::bounded(LOCAL_MAILBOX_CAP),
            );
            let rec = measure_async(
                GroupId::Local,
                "local_ask_ping_pong",
                "kameo",
                &mb_label,
                1,
                ASKS,
                "asks/s",
                MeasureConfig::STANDARD,
                Some(String::from("Tokio current_thread")),
                || {
                    let a = addr.clone();
                    async move {
                        let mut acc = 0u64;
                        for _ in 0..ASKS {
                            acc += a.ask(Read).send().await.unwrap();
                        }
                        assert_eq!(acc, ASKS);
                        acc
                    }
                },
            )
            .await;
            addr.stop_gracefully().await.unwrap();
            addr.wait_for_shutdown().await;
            rec
        }));
    }

    // 3. local_spawn_teardown_1k
    {
        let rt = current_thread_rt();
        records.push(rt.block_on(async {
            measure_async(
                GroupId::Local,
                "local_spawn_teardown_1k",
                "kameo",
                &mb_label,
                1,
                SPAWN_TEARDOWN_ACTORS as u64,
                "actors/s",
                MeasureConfig::HEAVY,
                Some(String::from("stop_gracefully + wait_for_shutdown")),
                || async {
                    let mut addrs = Vec::with_capacity(SPAWN_TEARDOWN_ACTORS);
                    for _ in 0..SPAWN_TEARDOWN_ACTORS {
                        addrs.push(CounterActor::spawn_with_mailbox(
                            CounterActor { sum: 1 },
                            mailbox::bounded(LOCAL_MAILBOX_CAP),
                        ));
                    }
                    let v = addrs.last().unwrap().ask(Read).send().await.unwrap();
                    assert_eq!(v, 1);
                    for a in &addrs {
                        a.stop_gracefully().await.unwrap();
                    }
                    for a in addrs {
                        a.wait_for_shutdown().await;
                    }
                    SPAWN_TEARDOWN_ACTORS as u64
                },
            )
            .await
        }));
    }

    records
}

// ============================================================================
// Group B: Multi-Core (Tokio multi_thread, 4 workers)
// ============================================================================

fn bench_multicore() -> Vec<BenchRecord> {
    let mb_label = format!("bounded({MULTICORE_MAILBOX_CAP})");
    let rt = multi_thread_rt();

    rt.block_on(async {
        let mut records = Vec::new();

        // 1. xcore_ask_rtt (main thread block_on -> Tokio worker actor)
        {
            const ASKS: u64 = 500;
            let target = CounterActor::spawn_with_mailbox(
                CounterActor { sum: 1 },
                mailbox::bounded(MULTICORE_MAILBOX_CAP),
            );
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "xcore_ask_rtt",
                    "kameo",
                    &mb_label,
                    MULTICORE_WORKERS,
                    ASKS,
                    "asks/s",
                    MeasureConfig::STANDARD,
                    Some(String::from("Tokio multi_thread(4), main -> worker")),
                    || {
                        let t = target.clone();
                        async move {
                            let mut acc = 0u64;
                            for _ in 0..ASKS {
                                acc += t.ask(Read).send().await.unwrap();
                            }
                            assert_eq!(acc, ASKS);
                            acc
                        }
                    },
                )
                .await,
            );
            target.stop_gracefully().await.unwrap();
            target.wait_for_shutdown().await;
        }

        // 2. xcore_burst_10k
        {
            let target = CounterActor::spawn_with_mailbox(
                CounterActor { sum: 0 },
                mailbox::bounded(MULTICORE_MAILBOX_CAP),
            );
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "xcore_burst_10k",
                    "kameo",
                    &mb_label,
                    MULTICORE_WORKERS,
                    BURST_MSGS + 1,
                    "msg/s",
                    MeasureConfig::STANDARD,
                    None,
                    || {
                        cumulative = cumulative.wrapping_add(expected_step);
                        let expected = cumulative;
                        let t = target.clone();
                        async move {
                            for i in 0..BURST_MSGS {
                                t.tell(Add(black_box(i))).send().await.unwrap();
                            }
                            let sum = t.ask(Read).send().await.unwrap();
                            assert_eq!(sum, expected);
                            sum
                        }
                    },
                )
                .await,
            );
            target.stop_gracefully().await.unwrap();
            target.wait_for_shutdown().await;
        }

        // 3. fanin_4to1_40k (4 pre-spawned persistent producer tasks)
        {
            let target = CounterActor::spawn_with_mailbox(
                CounterActor { sum: 0 },
                mailbox::bounded(MULTICORE_MAILBOX_CAP),
            );
            let mut driver_txs = Vec::with_capacity(MULTICORE_WORKERS);
            let mut driver_handles = Vec::with_capacity(MULTICORE_WORKERS);
            for _ in 0..MULTICORE_WORKERS {
                let (cmd_tx, mut cmd_rx) = mpsc::channel::<oneshot::Sender<()>>(1);
                let t = target.clone();
                driver_handles.push(tokio::spawn(async move {
                    while let Some(done) = cmd_rx.recv().await {
                        for _ in 0..FANIN_MSGS_PER_PRODUCER {
                            t.tell(Add(1)).send().await.unwrap();
                        }
                        let _ = done.send(());
                    }
                }));
                driver_txs.push(cmd_tx);
            }
            let per_round = (MULTICORE_WORKERS as u64) * FANIN_MSGS_PER_PRODUCER;
            let mut cumulative = 0u64;
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "fanin_4to1_40k",
                    "kameo",
                    &mb_label,
                    MULTICORE_WORKERS,
                    per_round,
                    "msg/s",
                    MeasureConfig::HEAVY,
                    None,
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
                            let sum = t.ask(Read).send().await.unwrap();
                            assert_eq!(sum, expected);
                            sum
                        }
                    },
                )
                .await,
            );
            drop(driver_txs);
            for h in driver_handles {
                h.await.unwrap();
            }
            target.stop_gracefully().await.unwrap();
            target.wait_for_shutdown().await;
        }

        // 4-5. ring_100_actors_10k_hops (1 token) + contiguous N/A
        {
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for _ in 0..RING_ACTORS {
                nodes.push(RingActor::spawn_with_mailbox(
                    RingActor { next: None },
                    mailbox::bounded(64),
                ));
            }
            for i in 0..RING_ACTORS {
                nodes[i]
                    .ask(SetNext(nodes[(i + 1) % RING_ACTORS].clone()))
                    .send()
                    .await
                    .unwrap();
            }
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_10k_hops",
                    "kameo",
                    "bounded(64)",
                    MULTICORE_WORKERS,
                    RING_HOPS,
                    "hops/s",
                    MeasureConfig::HEAVY,
                    Some(String::from(
                        "1 token, Tokio multi_thread(4) (LIFO co-locates on 1 worker)",
                    )),
                    || {
                        let start = nodes[0].clone();
                        async move {
                            let (tx, rx) = oneshot::channel();
                            start
                                .tell(RingToken {
                                    remaining: RING_HOPS,
                                    done: tx,
                                })
                                .send()
                                .await
                                .unwrap();
                            assert_eq!(rx.await.unwrap(), 1);
                            RING_HOPS
                        }
                    },
                )
                .await,
            );
            records.push(BenchRecord::not_applicable(
                GroupId::Multicore,
                "ring_100_actors_10k_hops_contiguous",
                "kameo",
                "bounded(64)",
                MULTICORE_WORKERS,
                "Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker)",
            ));
            for n in &nodes {
                let _ = n.stop_gracefully().await;
            }
            for n in nodes {
                n.wait_for_shutdown().await;
            }
        }

        // 6. ring_100_actors_64_tokens (64 concurrent tokens x 1k hops)
        {
            let total_hops = (RING_MULTI_TOKENS as u64) * RING_MULTI_HOPS_PER_TOKEN;
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for _ in 0..RING_ACTORS {
                nodes.push(RingActor::spawn_with_mailbox(
                    RingActor { next: None },
                    mailbox::bounded(RING_MULTI_MAILBOX_CAP),
                ));
            }
            for i in 0..RING_ACTORS {
                nodes[i]
                    .ask(SetNext(nodes[(i + 1) % RING_ACTORS].clone()))
                    .send()
                    .await
                    .unwrap();
            }
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_64_tokens",
                    "kameo",
                    &format!("bounded({RING_MULTI_MAILBOX_CAP})"),
                    MULTICORE_WORKERS,
                    total_hops,
                    "hops/s",
                    MeasureConfig::HEAVY,
                    Some(String::from("64 concurrent tokens x 1k hops, multi_thread(4)")),
                    || {
                        let nodes_ref = &nodes;
                        async move {
                            let mut rxs = Vec::with_capacity(RING_MULTI_TOKENS);
                            for t in 0..RING_MULTI_TOKENS {
                                let start = (t * RING_ACTORS) / RING_MULTI_TOKENS;
                                let (tx, rx) = oneshot::channel();
                                nodes_ref[start]
                                    .tell(RingToken {
                                        remaining: RING_MULTI_HOPS_PER_TOKEN,
                                        done: tx,
                                    })
                                    .send()
                                    .await
                                    .unwrap();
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
                let _ = n.stop_gracefully().await;
            }
            for n in nodes {
                n.wait_for_shutdown().await;
            }
        }

        records
    })
}

// ============================================================================
// Group C: 1,000 Stateful Entities (Static O(1) Array, 4 Tokio workers)
// ============================================================================

fn bench_entities() -> Vec<BenchRecord> {
    vec![
        run_entity_workload("entities_1k_uniform_40k", false),
        run_entity_workload("entities_1k_skewed_40k", true),
    ]
}

fn run_entity_workload(bench_name: &str, skewed: bool) -> BenchRecord {
    let mb_label = format!("bounded({MULTICORE_MAILBOX_CAP})");
    let (schedules, expected_deposits) =
        generate_entity_schedule(MULTICORE_WORKERS, ENTITY_OPS_PER_WORKER, skewed);
    let total_ops = (MULTICORE_WORKERS * ENTITY_OPS_PER_WORKER) as u64;
    let schedules = Arc::new(schedules);

    let rt = multi_thread_rt();
    rt.block_on(async {
        let mut v = Vec::with_capacity(ENTITY_COUNT);
        for _ in 0..ENTITY_COUNT {
            v.push(AccountActor::spawn_with_mailbox(
                AccountActor { balance: 0 },
                mailbox::bounded(MULTICORE_MAILBOX_CAP),
            ));
        }
        let entities = Arc::new(v);

        let mut driver_txs = Vec::with_capacity(MULTICORE_WORKERS);
        let mut driver_handles = Vec::with_capacity(MULTICORE_WORKERS);
        for w_idx in 0..MULTICORE_WORKERS {
            let (cmd_tx, mut cmd_rx) = mpsc::channel::<oneshot::Sender<u64>>(1);
            let ents = Arc::clone(&entities);
            let sc = Arc::clone(&schedules);
            driver_handles.push(tokio::spawn(async move {
                while let Some(done) = cmd_rx.recv().await {
                    let mut acc = 0u64;
                    for &op in &sc[w_idx] {
                        match op {
                            EntityOp::Deposit { entity_id, amount } => {
                                ents[entity_id].tell(Deposit(amount)).send().await.unwrap();
                            }
                            EntityOp::Balance { entity_id } => {
                                let b = ents[entity_id].ask(Balance).send().await.unwrap();
                                acc = acc.wrapping_add(b);
                            }
                        }
                    }
                    let _ = done.send(acc);
                }
            }));
            driver_txs.push(cmd_tx);
        }

        let rounds_executed = AtomicU64::new(0);
        let rec = measure_async(
            GroupId::Entities,
            bench_name,
            "kameo",
            &mb_label,
            MULTICORE_WORKERS,
            total_ops,
            "ops/s",
            MeasureConfig::HEAVY,
            Some(String::from("static Arc<Vec<ActorRef>>")),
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
        for h in driver_handles {
            h.await.unwrap();
        }

        let expected_total = rounds_executed
            .load(Ordering::Relaxed)
            .wrapping_mul(expected_deposits);
        let mut actual_total = 0u64;
        for a in entities.iter() {
            actual_total = actual_total.wrapping_add(a.ask(Balance).send().await.unwrap());
        }
        assert_eq!(actual_total, expected_total, "kameo {bench_name} lost deposits");

        for a in entities.iter() {
            let _ = a.stop_gracefully().await;
        }
        for a in entities.iter() {
            a.wait_for_shutdown().await;
        }
        rec
    })
}

// ============================================================================
// Group D: Bounded Backpressure (cap=64, Slow Consumer)
// ============================================================================

fn bench_backpressure() -> Vec<BenchRecord> {
    let mb_label = format!("bounded({BACKPRESSURE_MAILBOX_CAP})");
    let rt = multi_thread_rt();
    let rec = rt.block_on(async {
        let target = SlowConsumer::spawn_with_mailbox(
            SlowConsumer { acc: 0 },
            mailbox::bounded(BACKPRESSURE_MAILBOX_CAP),
        );

        let mut expected_step = 0u64;
        for i in 0..BACKPRESSURE_MSGS {
            expected_step ^= cpu_work_unit(i, BACKPRESSURE_WORK_ITERS);
        }
        let mut cumulative = 0u64;

        let rec = measure_async(
            GroupId::Backpressure,
            "backpressure_cap64_slow_consumer_20k",
            "kameo",
            &mb_label,
            MULTICORE_WORKERS,
            BACKPRESSURE_MSGS,
            "msg/s",
            MeasureConfig::HEAVY,
            Some(String::from("async bounded tell().send().await")),
            || {
                cumulative ^= expected_step;
                let expected = cumulative;
                let t = target.clone();
                async move {
                    for i in 0..BACKPRESSURE_MSGS {
                        t.tell(WorkItem(black_box(i))).send().await.unwrap();
                    }
                    let got = t.ask(Read).send().await.unwrap();
                    assert_eq!(got, expected);
                    got
                }
            },
        )
        .await;

        target.stop_gracefully().await.unwrap();
        target.wait_for_shutdown().await;
        rec
    });
    vec![rec]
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
    let mb_label = format!("bounded({MULTICORE_MAILBOX_CAP})");
    let rt = multi_thread_rt();
    let entities = rt.block_on(async {
        let mut v = Vec::with_capacity(ENTITY_COUNT);
        for _ in 0..ENTITY_COUNT {
            v.push(AccountActor::spawn_with_mailbox(
                AccountActor { balance: 1 },
                mailbox::bounded(MULTICORE_MAILBOX_CAP),
            ));
        }
        Arc::new(v)
    });

    let warmup_per_task = TAIL_WARMUP_ASKS / TAIL_CONCURRENCY;
    let measured_per_task = TAIL_MEASURED_ASKS / TAIL_CONCURRENCY;
    let total_measured = (measured_per_task * TAIL_CONCURRENCY) as u64;

    let warmup_done = Arc::new(AtomicUsize::new(0));
    let (warm_tx, warm_rx) = tokio::sync::oneshot::channel::<()>();
    let warm_tx = Arc::new(std::sync::Mutex::new(Some(warm_tx)));
    let mut go_txs = Vec::with_capacity(TAIL_CONCURRENCY);
    let all_hists: Arc<std::sync::Mutex<Vec<Histogram<u64>>>> =
        Arc::new(std::sync::Mutex::new(Vec::with_capacity(TAIL_CONCURRENCY)));
    let checksum = Arc::new(AtomicU64::new(0));

    let (wall_elapsed, merged) = rt.block_on(async {
        let mut handles = Vec::with_capacity(TAIL_CONCURRENCY);
        for tid in 0..TAIL_CONCURRENCY {
            let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
            go_txs.push(go_tx);
            let ents = Arc::clone(&entities);
            let wd = Arc::clone(&warmup_done);
            let wt = Arc::clone(&warm_tx);
            let hs = Arc::clone(&all_hists);
            let cs = Arc::clone(&checksum);
            handles.push(tokio::spawn(async move {
                let mut rng =
                    DeterministicRng::new(0x7A11_0000 ^ ((tid as u64 + 1) * 0x9E37_79B9));
                for _ in 0..warmup_per_task {
                    let id = rng.next_usize(ENTITY_COUNT);
                    let _ = ents[id].ask(Balance).send().await.unwrap();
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
                            .ask(HeavyWork((tid as u64) << 32 | step as u64))
                            .send()
                            .await
                            .unwrap()
                    } else {
                        ents[id].ask(Balance).send().await.unwrap()
                    };
                    let elapsed_ns = (t0.elapsed().as_nanos() as u64).max(1);
                    if !is_heavy {
                        let _ = hist.record(elapsed_ns);
                    }
                    local_sum = local_sum.wrapping_add(v);
                }
                cs.fetch_add(local_sum, Ordering::Relaxed);
                hs.lock().unwrap().push(hist);
            }));
        }

        warm_rx.await.unwrap();
        let wall_start = Instant::now();
        for tx in go_txs {
            let _ = tx.send(());
        }
        for h in handles {
            h.await.unwrap();
        }
        let wall_elapsed = wall_start.elapsed();

        let mut merged =
            Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("merged histogram");
        for h in all_hists.lock().unwrap().iter() {
            merged.add(h).expect("merge histogram");
        }
        (wall_elapsed, merged)
    });

    rt.block_on(async {
        for a in entities.iter() {
            let _ = a.stop_gracefully().await;
        }
        for a in entities.iter() {
            a.wait_for_shutdown().await;
        }
    });

    let note = if mixed_interference {
        Some(String::from("Tokio multi_thread(4), fast-entity p50..p99.9 under 1% heavy"))
    } else {
        Some(String::from("Tokio multi_thread(4), 64 concurrent asks across 1k entities"))
    };

    let final_checksum = checksum.load(Ordering::Relaxed);
    if !mixed_interference {
        assert_eq!(
            final_checksum, total_measured,
            "kameo {bench_name} checksum mismatch"
        );
    }

    summarize_histogram(
        GroupId::TailLatency,
        bench_name,
        "kameo",
        &mb_label,
        MULTICORE_WORKERS,
        total_measured,
        wall_elapsed,
        &merged,
        final_checksum,
        note,
    )
}
