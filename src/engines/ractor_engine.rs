//! `ractor 0.16` benchmark engine (Tokio `current_thread` for Group A,
//! Tokio `multi_thread` pinned to 4 worker threads for Groups B, C, and E).

use std::{
    hint::black_box,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use hdrhistogram::Histogram;
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort};
use tokio::{
    runtime::Builder,
    sync::{mpsc, oneshot},
};

use crate::{
    BURST_MSGS, BenchRecord, DeterministicRng, ENTITY_COUNT, ENTITY_OPS_PER_WORKER, EntityOp,
    FANIN_MSGS_PER_PRODUCER, GroupId, MULTICORE_WORKERS, MeasureConfig, RING_ACTORS, RING_HOPS,
    RING_MULTI_HOPS_PER_TOKEN, RING_MULTI_TOKENS, SPAWN_TEARDOWN_ACTORS, TAIL_CONCURRENCY,
    TAIL_HEAVY_WORK_ITERS, TAIL_MEASURED_ASKS, TAIL_WARMUP_ASKS, burst_expected_sum, cpu_work_unit,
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

struct CounterActor;

enum CounterMsg {
    Add(u64),
    Read(RpcReplyPort<u64>),
}

impl Actor for CounterActor {
    type Msg = CounterMsg;
    type State = u64;
    type Arguments = u64;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        init: Self::Arguments,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(init)
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            CounterMsg::Add(v) => *state = state.wrapping_add(v),
            CounterMsg::Read(reply) => {
                let _ = reply.send(*state);
            }
        }
        Ok(())
    }
}

struct RingActor;

enum RingMsg {
    SetNext(ActorRef<RingMsg>),
    Token {
        remaining: u64,
        done: oneshot::Sender<u64>,
    },
}

impl Actor for RingActor {
    type Msg = RingMsg;
    type State = Option<ActorRef<RingMsg>>;
    type Arguments = ();

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        _: (),
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(None)
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        next: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            RingMsg::SetNext(n) => *next = Some(n),
            RingMsg::Token { remaining, done } => {
                if remaining == 0 {
                    let _ = done.send(1);
                } else if let Some(n) = next.as_ref() {
                    n.cast(RingMsg::Token {
                        remaining: remaining - 1,
                        done,
                    })
                    .unwrap();
                }
            }
        }
        Ok(())
    }
}

struct AccountActor;

enum AccountMsg {
    Deposit(u64),
    Balance(RpcReplyPort<u64>),
    HeavyWork(u64, RpcReplyPort<u64>),
}

impl Actor for AccountActor {
    type Msg = AccountMsg;
    type State = u64;
    type Arguments = u64;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        init: u64,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(init)
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        balance: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            AccountMsg::Deposit(v) => *balance = balance.wrapping_add(v),
            AccountMsg::Balance(reply) => {
                let _ = reply.send(*balance);
            }
            AccountMsg::HeavyWork(seed, reply) => {
                let v = cpu_work_unit(seed, TAIL_HEAVY_WORK_ITERS);
                *balance = balance.wrapping_add(v & 1);
                let _ = reply.send(*balance ^ v);
            }
        }
        Ok(())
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
        GroupId::Backpressure => vec![BenchRecord::not_applicable(
            GroupId::Backpressure,
            "backpressure_cap64_slow_consumer_20k",
            "ractor",
            "unbounded",
            MULTICORE_WORKERS,
            "ractor uses unbounded Tokio mpsc channels natively",
        )],
        GroupId::TailLatency => bench_tail_latency(),
        GroupId::Wal => Vec::new(),
    }
}

// ============================================================================
// Group A: Single-Core Local (Tokio current_thread)
// ============================================================================

fn bench_local() -> Vec<BenchRecord> {
    let mut records = Vec::new();

    // 1. local_tell_burst_10k
    {
        let rt = current_thread_rt();
        records.push(rt.block_on(async {
            let (addr, handle) = Actor::spawn(None, CounterActor, 0).await.unwrap();
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            let rec = measure_async(
                GroupId::Local,
                "local_tell_burst_10k",
                "ractor",
                "unbounded",
                1,
                BURST_MSGS + 1,
                "msg/s",
                MeasureConfig::STANDARD,
                Some(String::from("Tokio current_thread, unbounded cast")),
                || {
                    cumulative = cumulative.wrapping_add(expected_step);
                    let expected = cumulative;
                    let a = addr.clone();
                    async move {
                        for i in 0..BURST_MSGS {
                            a.cast(CounterMsg::Add(black_box(i))).unwrap();
                        }
                        let sum = a.call(CounterMsg::Read, None).await.unwrap().unwrap();
                        assert_eq!(sum, expected);
                        sum
                    }
                },
            )
            .await;
            addr.stop(None);
            handle.await.unwrap();
            rec
        }));
    }

    // 2. local_ask_ping_pong
    {
        const ASKS: u64 = 1_000;
        let rt = current_thread_rt();
        records.push(rt.block_on(async {
            let (addr, handle) = Actor::spawn(None, CounterActor, 1).await.unwrap();
            let rec = measure_async(
                GroupId::Local,
                "local_ask_ping_pong",
                "ractor",
                "unbounded",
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
                            acc += a.call(CounterMsg::Read, None).await.unwrap().unwrap();
                        }
                        assert_eq!(acc, ASKS);
                        acc
                    }
                },
            )
            .await;
            addr.stop(None);
            handle.await.unwrap();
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
                "ractor",
                "unbounded",
                1,
                SPAWN_TEARDOWN_ACTORS as u64,
                "actors/s",
                MeasureConfig::HEAVY,
                Some(String::from("Actor::spawn + stop + JoinHandle await")),
                || async {
                    let mut refs = Vec::with_capacity(SPAWN_TEARDOWN_ACTORS);
                    let mut handles = Vec::with_capacity(SPAWN_TEARDOWN_ACTORS);
                    for _ in 0..SPAWN_TEARDOWN_ACTORS {
                        let (r, h) = Actor::spawn(None, CounterActor, 1).await.unwrap();
                        refs.push(r);
                        handles.push(h);
                    }
                    let v = refs
                        .last()
                        .unwrap()
                        .call(CounterMsg::Read, None)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(v, 1);
                    for r in &refs {
                        r.stop(None);
                    }
                    for h in handles {
                        h.await.unwrap();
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
    let rt = multi_thread_rt();

    rt.block_on(async {
        let mut records = Vec::new();

        // 1. xcore_ask_rtt
        {
            const ASKS: u64 = 500;
            let (target, handle) = Actor::spawn(None, CounterActor, 1).await.unwrap();
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "xcore_ask_rtt",
                    "ractor",
                    "unbounded",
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
                                acc += t.call(CounterMsg::Read, None).await.unwrap().unwrap();
                            }
                            assert_eq!(acc, ASKS);
                            acc
                        }
                    },
                )
                .await,
            );
            target.stop(None);
            handle.await.unwrap();
        }

        // 2. xcore_burst_10k
        {
            let (target, handle) = Actor::spawn(None, CounterActor, 0).await.unwrap();
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "xcore_burst_10k",
                    "ractor",
                    "unbounded",
                    MULTICORE_WORKERS,
                    BURST_MSGS + 1,
                    "msg/s",
                    MeasureConfig::STANDARD,
                    Some(String::from("unbounded cast")),
                    || {
                        cumulative = cumulative.wrapping_add(expected_step);
                        let expected = cumulative;
                        let t = target.clone();
                        async move {
                            for i in 0..BURST_MSGS {
                                t.cast(CounterMsg::Add(black_box(i))).unwrap();
                            }
                            let sum = t.call(CounterMsg::Read, None).await.unwrap().unwrap();
                            assert_eq!(sum, expected);
                            sum
                        }
                    },
                )
                .await,
            );
            target.stop(None);
            handle.await.unwrap();
        }

        // 3. fanin_4to1_40k (4 pre-spawned persistent producer tasks)
        {
            let (target, handle) = Actor::spawn(None, CounterActor, 0).await.unwrap();
            let mut driver_txs = Vec::with_capacity(MULTICORE_WORKERS);
            let mut driver_handles = Vec::with_capacity(MULTICORE_WORKERS);
            for _ in 0..MULTICORE_WORKERS {
                let (cmd_tx, mut cmd_rx) = mpsc::channel::<oneshot::Sender<()>>(1);
                let t = target.clone();
                driver_handles.push(tokio::spawn(async move {
                    while let Some(done) = cmd_rx.recv().await {
                        for _ in 0..FANIN_MSGS_PER_PRODUCER {
                            t.cast(CounterMsg::Add(1)).unwrap();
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
                    "ractor",
                    "unbounded",
                    MULTICORE_WORKERS,
                    per_round,
                    "msg/s",
                    MeasureConfig::HEAVY,
                    Some(String::from("unbounded cast")),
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
                            let sum = t.call(CounterMsg::Read, None).await.unwrap().unwrap();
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
            target.stop(None);
            handle.await.unwrap();
        }

        // 4-6. ring_100_actors_10k_hops, contiguous N/A, ring_100_actors_64_tokens
        {
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            let mut handles = Vec::with_capacity(RING_ACTORS);
            for _ in 0..RING_ACTORS {
                let (r, h) = Actor::spawn(None, RingActor, ()).await.unwrap();
                nodes.push(r);
                handles.push(h);
            }
            for i in 0..RING_ACTORS {
                nodes[i]
                    .cast(RingMsg::SetNext(nodes[(i + 1) % RING_ACTORS].clone()))
                    .unwrap();
            }
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_10k_hops",
                    "ractor",
                    "unbounded",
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
                                .cast(RingMsg::Token {
                                    remaining: RING_HOPS,
                                    done: tx,
                                })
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
                "ractor",
                "unbounded",
                MULTICORE_WORKERS,
                "Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker)",
            ));
            let total_hops = (RING_MULTI_TOKENS as u64) * RING_MULTI_HOPS_PER_TOKEN;
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_64_tokens",
                    "ractor",
                    "unbounded",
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
                                    .cast(RingMsg::Token {
                                        remaining: RING_MULTI_HOPS_PER_TOKEN,
                                        done: tx,
                                    })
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
                n.stop(None);
            }
            for h in handles {
                h.await.unwrap();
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
    let (schedules, expected_deposits) =
        generate_entity_schedule(MULTICORE_WORKERS, ENTITY_OPS_PER_WORKER, skewed);
    let total_ops = (MULTICORE_WORKERS * ENTITY_OPS_PER_WORKER) as u64;
    let schedules = Arc::new(schedules);

    let rt = multi_thread_rt();
    rt.block_on(async {
        let mut refs = Vec::with_capacity(ENTITY_COUNT);
        let mut handles = Vec::with_capacity(ENTITY_COUNT);
        for _ in 0..ENTITY_COUNT {
            let (r, h) = Actor::spawn(None, AccountActor, 0).await.unwrap();
            refs.push(r);
            handles.push(h);
        }
        let entities = Arc::new(refs);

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
                                ents[entity_id].cast(AccountMsg::Deposit(amount)).unwrap();
                            }
                            EntityOp::Balance { entity_id } => {
                                let b = ents[entity_id]
                                    .call(AccountMsg::Balance, None)
                                    .await
                                    .unwrap()
                                    .unwrap();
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
            "ractor",
            "unbounded",
            MULTICORE_WORKERS,
            total_ops,
            "ops/s",
            MeasureConfig::HEAVY,
            Some(String::from("static Arc<Vec<ActorRef>> + unbounded cast")),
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
            actual_total = actual_total
                .wrapping_add(a.call(AccountMsg::Balance, None).await.unwrap().unwrap());
        }
        assert_eq!(actual_total, expected_total, "ractor {bench_name} lost deposits");

        for a in entities.iter() {
            a.stop(None);
        }
        for h in handles {
            h.await.unwrap();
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
    let rt = multi_thread_rt();
    let (entities, handles) = rt.block_on(async {
        let mut refs = Vec::with_capacity(ENTITY_COUNT);
        let mut hs = Vec::with_capacity(ENTITY_COUNT);
        for _ in 0..ENTITY_COUNT {
            let (r, h) = Actor::spawn(None, AccountActor, 1).await.unwrap();
            refs.push(r);
            hs.push(h);
        }
        (Arc::new(refs), hs)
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
        let mut tasks = Vec::with_capacity(TAIL_CONCURRENCY);
        for tid in 0..TAIL_CONCURRENCY {
            let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
            go_txs.push(go_tx);
            let ents = Arc::clone(&entities);
            let wd = Arc::clone(&warmup_done);
            let wt = Arc::clone(&warm_tx);
            let hs = Arc::clone(&all_hists);
            let cs = Arc::clone(&checksum);
            tasks.push(tokio::spawn(async move {
                let mut rng =
                    DeterministicRng::new(0x7A11_0000 ^ ((tid as u64 + 1) * 0x9E37_79B9));
                for _ in 0..warmup_per_task {
                    let id = rng.next_usize(ENTITY_COUNT);
                    let _ = ents[id].call(AccountMsg::Balance, None).await.unwrap().unwrap();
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
                        let seed = (tid as u64) << 32 | step as u64;
                        ents[id]
                            .call(|r| AccountMsg::HeavyWork(seed, r), None)
                            .await
                            .unwrap()
                            .unwrap()
                    } else {
                        ents[id].call(AccountMsg::Balance, None).await.unwrap().unwrap()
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
        for t in tasks {
            t.await.unwrap();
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
            a.stop(None);
        }
        for h in handles {
            h.await.unwrap();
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
            "ractor {bench_name} checksum mismatch"
        );
    }

    summarize_histogram(
        GroupId::TailLatency,
        bench_name,
        "ractor",
        "unbounded",
        MULTICORE_WORKERS,
        total_measured,
        wall_elapsed,
        &merged,
        final_checksum,
        note,
    )
}
