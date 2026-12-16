//! Raw `tokio::sync::mpsc` + `oneshot` task-loop baseline (reference floor).

use std::{
    hint::black_box,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use hdrhistogram::Histogram;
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

enum CounterMsg {
    Add(u64),
    Read(oneshot::Sender<u64>),
}

fn spawn_counter(cap: usize, init: u64) -> (mpsc::Sender<CounterMsg>, tokio::task::JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<CounterMsg>(cap);
    let handle = tokio::spawn(async move {
        let mut sum = init;
        while let Some(msg) = rx.recv().await {
            match msg {
                CounterMsg::Add(v) => sum = sum.wrapping_add(v),
                CounterMsg::Read(r) => {
                    let _ = r.send(sum);
                }
            }
        }
    });
    (tx, handle)
}

enum RingMsg {
    SetNext(mpsc::Sender<RingMsg>),
    Token {
        remaining: u64,
        done: oneshot::Sender<u64>,
    },
}

enum AccountMsg {
    Deposit(u64),
    Balance(oneshot::Sender<u64>),
    HeavyWork(u64, oneshot::Sender<u64>),
}

enum WorkMsg {
    Item(u64),
    Read(oneshot::Sender<u64>),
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
            let (tx, handle) = spawn_counter(LOCAL_MAILBOX_CAP, 0);
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            let rec = measure_async(
                GroupId::Local,
                "local_tell_burst_10k",
                "raw-tokio",
                &mb_label,
                1,
                BURST_MSGS + 1,
                "msg/s",
                MeasureConfig::STANDARD,
                Some(String::from("bare mpsc::channel reference floor")),
                || {
                    cumulative = cumulative.wrapping_add(expected_step);
                    let expected = cumulative;
                    let t = tx.clone();
                    async move {
                        for i in 0..BURST_MSGS {
                            t.send(CounterMsg::Add(black_box(i))).await.unwrap();
                        }
                        let (rtx, rrx) = oneshot::channel();
                        t.send(CounterMsg::Read(rtx)).await.unwrap();
                        let sum = rrx.await.unwrap();
                        assert_eq!(sum, expected);
                        sum
                    }
                },
            )
            .await;
            drop(tx);
            handle.await.unwrap();
            rec
        }));
    }

    // 2. local_ask_ping_pong
    {
        const ASKS: u64 = 1_000;
        let rt = current_thread_rt();
        records.push(rt.block_on(async {
            let (tx, handle) = spawn_counter(LOCAL_MAILBOX_CAP, 1);
            let rec = measure_async(
                GroupId::Local,
                "local_ask_ping_pong",
                "raw-tokio",
                &mb_label,
                1,
                ASKS,
                "asks/s",
                MeasureConfig::STANDARD,
                Some(String::from("bare mpsc + oneshot reference floor")),
                || {
                    let t = tx.clone();
                    async move {
                        let mut acc = 0u64;
                        for _ in 0..ASKS {
                            let (rtx, rrx) = oneshot::channel();
                            t.send(CounterMsg::Read(rtx)).await.unwrap();
                            acc += rrx.await.unwrap();
                        }
                        assert_eq!(acc, ASKS);
                        acc
                    }
                },
            )
            .await;
            drop(tx);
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
                "raw-tokio",
                &mb_label,
                1,
                SPAWN_TEARDOWN_ACTORS as u64,
                "actors/s",
                MeasureConfig::HEAVY,
                Some(String::from("drop senders + JoinHandle await")),
                || async {
                    let mut txs = Vec::with_capacity(SPAWN_TEARDOWN_ACTORS);
                    let mut handles = Vec::with_capacity(SPAWN_TEARDOWN_ACTORS);
                    for _ in 0..SPAWN_TEARDOWN_ACTORS {
                        let (tx, h) = spawn_counter(LOCAL_MAILBOX_CAP, 1);
                        txs.push(tx);
                        handles.push(h);
                    }
                    let (rtx, rrx) = oneshot::channel();
                    txs.last().unwrap().send(CounterMsg::Read(rtx)).await.unwrap();
                    assert_eq!(rrx.await.unwrap(), 1);
                    drop(txs);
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
    let mb_label = format!("bounded({MULTICORE_MAILBOX_CAP})");
    let rt = multi_thread_rt();

    rt.block_on(async {
        let mut records = Vec::new();

        // 1. xcore_ask_rtt
        {
            const ASKS: u64 = 500;
            let (tx, handle) = spawn_counter(MULTICORE_MAILBOX_CAP, 1);
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "xcore_ask_rtt",
                    "raw-tokio",
                    &mb_label,
                    MULTICORE_WORKERS,
                    ASKS,
                    "asks/s",
                    MeasureConfig::STANDARD,
                    Some(String::from("Tokio multi_thread(4), main -> worker")),
                    || {
                        let t = tx.clone();
                        async move {
                            let mut acc = 0u64;
                            for _ in 0..ASKS {
                                let (rtx, rrx) = oneshot::channel();
                                t.send(CounterMsg::Read(rtx)).await.unwrap();
                                acc += rrx.await.unwrap();
                            }
                            assert_eq!(acc, ASKS);
                            acc
                        }
                    },
                )
                .await,
            );
            drop(tx);
            handle.await.unwrap();
        }

        // 2. xcore_burst_10k
        {
            let (tx, handle) = spawn_counter(MULTICORE_MAILBOX_CAP, 0);
            let expected_step = burst_expected_sum(BURST_MSGS);
            let mut cumulative = 0u64;
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "xcore_burst_10k",
                    "raw-tokio",
                    &mb_label,
                    MULTICORE_WORKERS,
                    BURST_MSGS + 1,
                    "msg/s",
                    MeasureConfig::STANDARD,
                    None,
                    || {
                        cumulative = cumulative.wrapping_add(expected_step);
                        let expected = cumulative;
                        let t = tx.clone();
                        async move {
                            for i in 0..BURST_MSGS {
                                t.send(CounterMsg::Add(black_box(i))).await.unwrap();
                            }
                            let (rtx, rrx) = oneshot::channel();
                            t.send(CounterMsg::Read(rtx)).await.unwrap();
                            let sum = rrx.await.unwrap();
                            assert_eq!(sum, expected);
                            sum
                        }
                    },
                )
                .await,
            );
            drop(tx);
            handle.await.unwrap();
        }

        // 3. fanin_4to1_40k (4 pre-spawned persistent producer tasks)
        {
            let (tx, handle) = spawn_counter(MULTICORE_MAILBOX_CAP, 0);
            let mut driver_txs = Vec::with_capacity(MULTICORE_WORKERS);
            let mut driver_handles = Vec::with_capacity(MULTICORE_WORKERS);
            for _ in 0..MULTICORE_WORKERS {
                let (cmd_tx, mut cmd_rx) = mpsc::channel::<oneshot::Sender<()>>(1);
                let t = tx.clone();
                driver_handles.push(tokio::spawn(async move {
                    while let Some(done) = cmd_rx.recv().await {
                        for _ in 0..FANIN_MSGS_PER_PRODUCER {
                            t.send(CounterMsg::Add(1)).await.unwrap();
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
                    "raw-tokio",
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
                        let t = tx.clone();
                        async move {
                            let mut rxs = Vec::with_capacity(dtxs.len());
                            for dtx in dtxs {
                                let (done_tx, done_rx) = oneshot::channel();
                                dtx.send(done_tx).await.unwrap();
                                rxs.push(done_rx);
                            }
                            for rx in rxs {
                                rx.await.unwrap();
                            }
                            let (rtx, rrx) = oneshot::channel();
                            t.send(CounterMsg::Read(rtx)).await.unwrap();
                            let sum = rrx.await.unwrap();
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
            drop(tx);
            handle.await.unwrap();
        }

        // 4-5. ring_100_actors_10k_hops + contiguous N/A
        {
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            let mut handles = Vec::with_capacity(RING_ACTORS);
            for _ in 0..RING_ACTORS {
                let (tx, mut rx) = mpsc::channel::<RingMsg>(64);
                let h = tokio::spawn(async move {
                    let mut next: Option<mpsc::Sender<RingMsg>> = None;
                    while let Some(msg) = rx.recv().await {
                        match msg {
                            RingMsg::SetNext(n) => next = Some(n),
                            RingMsg::Token { remaining, done } => {
                                if remaining == 0 {
                                    let _ = done.send(1);
                                } else if let Some(n) = &next {
                                    n.send(RingMsg::Token {
                                        remaining: remaining - 1,
                                        done,
                                    })
                                    .await
                                    .unwrap();
                                }
                            }
                        }
                    }
                });
                nodes.push(tx);
                handles.push(h);
            }
            for i in 0..RING_ACTORS {
                nodes[i]
                    .send(RingMsg::SetNext(nodes[(i + 1) % RING_ACTORS].clone()))
                    .await
                    .unwrap();
            }
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_10k_hops",
                    "raw-tokio",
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
                                .send(RingMsg::Token {
                                    remaining: RING_HOPS,
                                    done: tx,
                                })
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
                "raw-tokio",
                "bounded(64)",
                MULTICORE_WORKERS,
                "Tokio multi_thread(4) has no shard pinning, see ring_100_actors_10k_hops (LIFO single-worker)",
            ));
            drop(nodes);
            for h in &handles {
                h.abort();
            }
            for h in handles {
                let _ = h.await;
            }
        }

        // 6. ring_100_actors_64_tokens (64 concurrent tokens x 1k hops)
        {
            let total_hops = (RING_MULTI_TOKENS as u64) * RING_MULTI_HOPS_PER_TOKEN;
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            let mut handles = Vec::with_capacity(RING_ACTORS);
            for _ in 0..RING_ACTORS {
                let (tx, mut rx) = mpsc::channel::<RingMsg>(RING_MULTI_MAILBOX_CAP);
                let h = tokio::spawn(async move {
                    let mut next: Option<mpsc::Sender<RingMsg>> = None;
                    while let Some(msg) = rx.recv().await {
                        match msg {
                            RingMsg::SetNext(n) => next = Some(n),
                            RingMsg::Token { remaining, done } => {
                                if remaining == 0 {
                                    let _ = done.send(1);
                                } else if let Some(n) = &next {
                                    n.send(RingMsg::Token {
                                        remaining: remaining - 1,
                                        done,
                                    })
                                    .await
                                    .unwrap();
                                }
                            }
                        }
                    }
                });
                nodes.push(tx);
                handles.push(h);
            }
            for i in 0..RING_ACTORS {
                nodes[i]
                    .send(RingMsg::SetNext(nodes[(i + 1) % RING_ACTORS].clone()))
                    .await
                    .unwrap();
            }
            records.push(
                measure_async(
                    GroupId::Multicore,
                    "ring_100_actors_64_tokens",
                    "raw-tokio",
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
                                    .send(RingMsg::Token {
                                        remaining: RING_MULTI_HOPS_PER_TOKEN,
                                        done: tx,
                                    })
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
            drop(nodes);
            for h in &handles {
                h.abort();
            }
            for h in handles {
                let _ = h.await;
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

fn spawn_accounts_in_rt(
    init: u64,
) -> (Arc<Vec<mpsc::Sender<AccountMsg>>>, Vec<tokio::task::JoinHandle<()>>) {
    let mut txs = Vec::with_capacity(ENTITY_COUNT);
    let mut hs = Vec::with_capacity(ENTITY_COUNT);
    for _ in 0..ENTITY_COUNT {
        let (tx, mut rx) = mpsc::channel::<AccountMsg>(MULTICORE_MAILBOX_CAP);
        let h = tokio::spawn(async move {
            let mut balance = init;
            while let Some(msg) = rx.recv().await {
                match msg {
                    AccountMsg::Deposit(v) => balance = balance.wrapping_add(v),
                    AccountMsg::Balance(r) => {
                        let _ = r.send(balance);
                    }
                    AccountMsg::HeavyWork(seed, r) => {
                        let v = cpu_work_unit(seed, TAIL_HEAVY_WORK_ITERS);
                        balance = balance.wrapping_add(v & 1);
                        let _ = r.send(balance ^ v);
                    }
                }
            }
        });
        txs.push(tx);
        hs.push(h);
    }
    (Arc::new(txs), hs)
}

fn run_entity_workload(bench_name: &str, skewed: bool) -> BenchRecord {
    let mb_label = format!("bounded({MULTICORE_MAILBOX_CAP})");
    let (schedules, expected_deposits) =
        generate_entity_schedule(MULTICORE_WORKERS, ENTITY_OPS_PER_WORKER, skewed);
    let total_ops = (MULTICORE_WORKERS * ENTITY_OPS_PER_WORKER) as u64;
    let schedules = Arc::new(schedules);

    let rt = multi_thread_rt();
    rt.block_on(async {
        let (entities, handles) = spawn_accounts_in_rt(0);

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
                                ents[entity_id].send(AccountMsg::Deposit(amount)).await.unwrap();
                            }
                            EntityOp::Balance { entity_id } => {
                                let (rtx, rrx) = oneshot::channel();
                                ents[entity_id].send(AccountMsg::Balance(rtx)).await.unwrap();
                                acc = acc.wrapping_add(rrx.await.unwrap());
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
            "raw-tokio",
            &mb_label,
            MULTICORE_WORKERS,
            total_ops,
            "ops/s",
            MeasureConfig::HEAVY,
            Some(String::from("static Arc<Vec<mpsc::Sender>> floor")),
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
            let (rtx, rrx) = oneshot::channel();
            a.send(AccountMsg::Balance(rtx)).await.unwrap();
            actual_total = actual_total.wrapping_add(rrx.await.unwrap());
        }
        assert_eq!(actual_total, expected_total, "raw-tokio {bench_name} lost deposits");

        drop(entities);
        for h in handles {
            h.await.unwrap();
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
        let (tx, mut rx) = mpsc::channel::<WorkMsg>(BACKPRESSURE_MAILBOX_CAP);
        let handle = tokio::spawn(async move {
            let mut acc = 0u64;
            while let Some(msg) = rx.recv().await {
                match msg {
                    WorkMsg::Item(v) => acc ^= cpu_work_unit(v, BACKPRESSURE_WORK_ITERS),
                    WorkMsg::Read(r) => {
                        let _ = r.send(acc);
                    }
                }
            }
        });

        let mut expected_step = 0u64;
        for i in 0..BACKPRESSURE_MSGS {
            expected_step ^= cpu_work_unit(i, BACKPRESSURE_WORK_ITERS);
        }
        let mut cumulative = 0u64;

        let rec = measure_async(
            GroupId::Backpressure,
            "backpressure_cap64_slow_consumer_20k",
            "raw-tokio",
            &mb_label,
            MULTICORE_WORKERS,
            BACKPRESSURE_MSGS,
            "msg/s",
            MeasureConfig::HEAVY,
            Some(String::from("bare mpsc::Sender::send().await floor")),
            || {
                cumulative ^= expected_step;
                let expected = cumulative;
                let t = tx.clone();
                async move {
                    for i in 0..BACKPRESSURE_MSGS {
                        t.send(WorkMsg::Item(black_box(i))).await.unwrap();
                    }
                    let (rtx, rrx) = oneshot::channel();
                    t.send(WorkMsg::Read(rtx)).await.unwrap();
                    let got = rrx.await.unwrap();
                    assert_eq!(got, expected);
                    got
                }
            },
        )
        .await;

        drop(tx);
        handle.await.unwrap();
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
    let (entities, handles) = rt.block_on(async { spawn_accounts_in_rt(1) });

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

    let (wall_elapsed, merged) = rt.block_on(async {
        let mut tasks = Vec::with_capacity(TAIL_CONCURRENCY);
        for tid in 0..TAIL_CONCURRENCY {
            let (go_tx, go_rx) = oneshot::channel::<()>();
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
                    let (rtx, rrx) = oneshot::channel();
                    ents[id].send(AccountMsg::Balance(rtx)).await.unwrap();
                    let _ = rrx.await.unwrap();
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
                        let (rtx, rrx) = oneshot::channel();
                        ents[id]
                            .send(AccountMsg::HeavyWork((tid as u64) << 32 | step as u64, rtx))
                            .await
                            .unwrap();
                        rrx.await.unwrap()
                    } else {
                        let (rtx, rrx) = oneshot::channel();
                        ents[id].send(AccountMsg::Balance(rtx)).await.unwrap();
                        rrx.await.unwrap()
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

    drop(entities);
    rt.block_on(async {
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
            "raw-tokio {bench_name} checksum mismatch"
        );
    }

    summarize_histogram(
        GroupId::TailLatency,
        bench_name,
        "raw-tokio",
        &mb_label,
        MULTICORE_WORKERS,
        total_measured,
        wall_elapsed,
        &merged,
        final_checksum,
        note,
    )
}
