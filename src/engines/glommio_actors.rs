//! `glommio-actors` benchmark engine (Glommio `io_uring` thread-per-core).

use std::{
    cell::RefCell,
    convert::Infallible,
    fs,
    hint::black_box,
    path::Path,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant,
};

use glommio::{LocalExecutorBuilder, Placement, PoolPlacement};
use glommio_actors::prelude::*;
use hdrhistogram::Histogram;

use crate::{
    BACKPRESSURE_MAILBOX_CAP, BACKPRESSURE_MSGS, BACKPRESSURE_WORK_ITERS, BURST_MSGS,
    BenchRecord, DeterministicRng, ENTITY_COUNT, ENTITY_OPS_PER_WORKER, EntityOp,
    FANIN_MSGS_PER_PRODUCER, GroupId, LOCAL_MAILBOX_CAP, MULTICORE_MAILBOX_CAP, MULTICORE_WORKERS,
    MeasureConfig, RING_ACTORS, RING_HOPS, RING_MULTI_HOPS_PER_TOKEN, RING_MULTI_MAILBOX_CAP,
    RING_MULTI_TOKENS, SPAWN_TEARDOWN_ACTORS, TAIL_CONCURRENCY,
    TAIL_HEAVY_WORK_ITERS, TAIL_MEASURED_ASKS, TAIL_WARMUP_ASKS, WAL_ENTITIES_32, WAL_ENTITIES_64,
    WAL_RECOVERY_FRAMES, burst_expected_sum, cpu_work_unit, generate_entity_schedule,
    measure_sync, summarize_histogram,
};

fn new_ex() -> glommio::LocalExecutor {
    LocalExecutorBuilder::new(Placement::Unbound)
        .make()
        .expect("create glommio executor")
}

// ============================================================================
// Benchmark Actors
// ============================================================================

enum LocalCounterMsg {
    Add(u64),
    Read(LocalReplyTo<u64>),
}

struct LocalCounter {
    sum: u64,
}

impl Actor for LocalCounter {
    type Msg = LocalCounterMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            LocalCounterMsg::Add(v) => self.sum = self.sum.wrapping_add(v),
            LocalCounterMsg::Read(r) => {
                let _ = r.send(self.sum);
            }
        }
        Ok(())
    }
}

enum SharedCounterMsg {
    Add(u64),
    Read(ReplyTo<u64>),
}

struct SharedCounter {
    sum: u64,
}

impl Actor for SharedCounter {
    type Msg = SharedCounterMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            SharedCounterMsg::Add(v) => self.sum = self.sum.wrapping_add(v),
            SharedCounterMsg::Read(r) => {
                let _ = r.send(self.sum);
            }
        }
        Ok(())
    }
}

struct FanInProducer {
    target: ActorRef<SharedCounterMsg>,
}

struct FanInStart {
    count: u64,
    done: ReplyTo<()>,
}

impl Actor for FanInProducer {
    type Msg = FanInStart;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        for _ in 0..msg.count {
            self.target.tell(SharedCounterMsg::Add(1)).await.unwrap();
        }
        let _ = msg.done.send(());
        Ok(())
    }
}

enum RingMsg {
    SetNext(ActorRef<RingMsg>),
    Token { remaining: u64, done: ReplyTo<u64> },
}

struct RingNode {
    next: Option<ActorRef<RingMsg>>,
}

impl Actor for RingNode {
    type Msg = RingMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            RingMsg::SetNext(n) => self.next = Some(n),
            RingMsg::Token { remaining, done } => {
                if remaining == 0 {
                    let _ = done.send(1);
                } else if let Some(next) = &self.next {
                    next.tell(RingMsg::Token {
                        remaining: remaining - 1,
                        done,
                    })
                    .await
                    .unwrap();
                }
            }
        }
        Ok(())
    }
}

enum AccountMsg {
    Deposit(u64),
    Balance(ReplyTo<u64>),
    HeavyWork(u64, ReplyTo<u64>),
}

struct AccountEntity {
    balance: u64,
}

impl Actor for AccountEntity {
    type Msg = AccountMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            AccountMsg::Deposit(v) => self.balance = self.balance.wrapping_add(v),
            AccountMsg::Balance(r) => {
                let _ = r.send(self.balance);
            }
            AccountMsg::HeavyWork(seed, r) => {
                let v = cpu_work_unit(seed, TAIL_HEAVY_WORK_ITERS);
                self.balance = self.balance.wrapping_add(v & 1);
                let _ = r.send(self.balance ^ v);
            }
        }
        Ok(())
    }
}

enum WorkMsg {
    Item(u64),
    Read(ReplyTo<u64>),
}

struct SlowConsumer {
    acc: u64,
}

impl Actor for SlowConsumer {
    type Msg = WorkMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            WorkMsg::Item(v) => {
                self.acc ^= cpu_work_unit(v, BACKPRESSURE_WORK_ITERS);
            }
            WorkMsg::Read(r) => {
                let _ = r.send(self.acc);
            }
        }
        Ok(())
    }
}

// ============================================================================
// Group Entrypoint
// ============================================================================

pub fn run_group(group: GroupId, nvme_dir: &Path) -> Vec<BenchRecord> {
    match group {
        GroupId::Local => bench_local(),
        GroupId::Multicore => bench_multicore(),
        GroupId::Entities => bench_entities(),
        GroupId::Backpressure => bench_backpressure(),
        GroupId::TailLatency => bench_tail_latency(),
        GroupId::Wal => bench_wal(nvme_dir),
    }
}

// ============================================================================
// Group A: Single-Core Local
// ============================================================================

fn bench_local() -> Vec<BenchRecord> {
    let mut records = Vec::new();
    let mb_label = format!("bounded({LOCAL_MAILBOX_CAP})");

    // 1a. local_tell_burst_10k (LocalRef)
    {
        let ex = new_ex();
        let (sys, addr) = ex.run(async {
            let sys = LocalActorSystem::new();
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(LOCAL_MAILBOX_CAP).with_batch_size(64));
            let addr = sys.spawn_local_with(cfg, None, || LocalCounter { sum: 0 });
            (sys, addr)
        });
        let expected_step = burst_expected_sum(BURST_MSGS);
        let mut cumulative = 0u64;
        records.push(measure_sync(
            GroupId::Local,
            "local_tell_burst_10k",
            "glommio-actors (local)",
            &mb_label,
            1,
            BURST_MSGS + 1,
            "msg/s",
            MeasureConfig::STANDARD,
            Some(String::from("!Send LocalRef")),
            || {
                cumulative = cumulative.wrapping_add(expected_step);
                ex.run(async {
                    for i in 0..BURST_MSGS {
                        addr.tell(LocalCounterMsg::Add(black_box(i))).await.unwrap();
                    }
                    let sum = addr.ask(LocalCounterMsg::Read).await.unwrap();
                    assert_eq!(sum, cumulative);
                    sum
                })
            },
        ));
        ex.run(sys.shutdown());
    }

    // 1b. local_tell_burst_10k (Shared ActorRef)
    {
        let ex = new_ex();
        let (sys, addr) = ex.run(async {
            let sys = LocalActorSystem::new();
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(LOCAL_MAILBOX_CAP).with_batch_size(64));
            let addr = sys.spawn_with(cfg, None, || SharedCounter { sum: 0 });
            (sys, addr)
        });
        let expected_step = burst_expected_sum(BURST_MSGS);
        let mut cumulative = 0u64;
        records.push(measure_sync(
            GroupId::Local,
            "local_tell_burst_10k",
            "glommio-actors (shared)",
            &mb_label,
            1,
            BURST_MSGS + 1,
            "msg/s",
            MeasureConfig::STANDARD,
            Some(String::from("Send ActorRef same-shard")),
            || {
                cumulative = cumulative.wrapping_add(expected_step);
                ex.run(async {
                    for i in 0..BURST_MSGS {
                        addr.tell(SharedCounterMsg::Add(black_box(i))).await.unwrap();
                    }
                    let sum = addr.ask(SharedCounterMsg::Read).await.unwrap();
                    assert_eq!(sum, cumulative);
                    sum
                })
            },
        ));
        ex.run(sys.shutdown());
    }

    // 2a. local_ask_ping_pong (LocalRef, 1000 sequential asks per round)
    {
        const ASKS: u64 = 1_000;
        let ex = new_ex();
        let (sys, addr) = ex.run(async {
            let sys = LocalActorSystem::new();
            let addr = sys.spawn_local(|| LocalCounter { sum: 1 });
            (sys, addr)
        });
        records.push(measure_sync(
            GroupId::Local,
            "local_ask_ping_pong",
            "glommio-actors (local)",
            &mb_label,
            1,
            ASKS,
            "asks/s",
            MeasureConfig::STANDARD,
            Some(String::from("!Send LocalRef")),
            || {
                ex.run(async {
                    let mut acc = 0u64;
                    for _ in 0..ASKS {
                        acc += addr.ask(LocalCounterMsg::Read).await.unwrap();
                    }
                    assert_eq!(acc, ASKS);
                    acc
                })
            },
        ));
        ex.run(sys.shutdown());
    }

    // 2b. local_ask_ping_pong (Shared ActorRef)
    {
        const ASKS: u64 = 1_000;
        let ex = new_ex();
        let (sys, addr) = ex.run(async {
            let sys = LocalActorSystem::new();
            let addr = sys.spawn(|| SharedCounter { sum: 1 });
            (sys, addr)
        });
        records.push(measure_sync(
            GroupId::Local,
            "local_ask_ping_pong",
            "glommio-actors (shared)",
            &mb_label,
            1,
            ASKS,
            "asks/s",
            MeasureConfig::STANDARD,
            Some(String::from("Send ActorRef same-shard")),
            || {
                ex.run(async {
                    let mut acc = 0u64;
                    for _ in 0..ASKS {
                        acc += addr.ask(SharedCounterMsg::Read).await.unwrap();
                    }
                    assert_eq!(acc, ASKS);
                    acc
                })
            },
        ));
        ex.run(sys.shutdown());
    }

    // 3. local_spawn_teardown_1k (LocalRef)
    {
        let ex = new_ex();
        records.push(measure_sync(
            GroupId::Local,
            "local_spawn_teardown_1k",
            "glommio-actors (local)",
            &mb_label,
            1,
            SPAWN_TEARDOWN_ACTORS as u64,
            "actors/s",
            MeasureConfig::HEAVY,
            Some(String::from("LocalActorSystem::shutdown gate wait")),
            || {
                ex.run(async {
                    let sys = LocalActorSystem::new();
                    let mut last = None;
                    for _ in 0..SPAWN_TEARDOWN_ACTORS {
                        last = Some(sys.spawn_local(|| LocalCounter { sum: 1 }));
                    }
                    let v = last.unwrap().ask(LocalCounterMsg::Read).await.unwrap();
                    assert_eq!(v, 1);
                    sys.shutdown().await;
                    SPAWN_TEARDOWN_ACTORS as u64
                })
            },
        ));
    }

    records
}

// ============================================================================
// Group B: Multi-Core (4 shards)
// ============================================================================

fn bench_multicore() -> Vec<BenchRecord> {
    let mut records = Vec::new();
    let mb_label = format!("bounded({MULTICORE_MAILBOX_CAP})");
    let driver = new_ex();
    let sharded = ShardedSystem::builder(PoolPlacement::Unbound(MULTICORE_WORKERS))
        .name("bench-mc")
        .start()
        .expect("start 4-shard glommio system");

    // 1. xcore_ask_rtt (500 sequential asks from driver executor to Shard 1)
    {
        const ASKS: u64 = 500;
        let target = driver.run(async {
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(MULTICORE_MAILBOX_CAP).with_batch_size(64));
            sharded
                .spawn_on_shard(ShardId(1), cfg, || SharedCounter { sum: 1 })
                .await
                .unwrap()
        });
        records.push(measure_sync(
            GroupId::Multicore,
            "xcore_ask_rtt",
            "glommio-actors",
            &mb_label,
            MULTICORE_WORKERS,
            ASKS,
            "asks/s",
            MeasureConfig::STANDARD,
            Some(String::from("Unbound(4), driver -> shard 1")),
            || {
                driver.run(async {
                    let mut acc = 0u64;
                    for _ in 0..ASKS {
                        acc += target.ask(SharedCounterMsg::Read).await.unwrap();
                    }
                    assert_eq!(acc, ASKS);
                    acc
                })
            },
        ));
        let _ = target.stop();
    }

    // 2. xcore_burst_10k
    {
        let target = driver.run(async {
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(MULTICORE_MAILBOX_CAP).with_batch_size(64));
            sharded
                .spawn_on_shard(ShardId(1), cfg, || SharedCounter { sum: 0 })
                .await
                .unwrap()
        });
        let expected_step = burst_expected_sum(BURST_MSGS);
        let mut cumulative = 0u64;
        records.push(measure_sync(
            GroupId::Multicore,
            "xcore_burst_10k",
            "glommio-actors",
            &mb_label,
            MULTICORE_WORKERS,
            BURST_MSGS + 1,
            "msg/s",
            MeasureConfig::STANDARD,
            None,
            || {
                cumulative = cumulative.wrapping_add(expected_step);
                driver.run(async {
                    for i in 0..BURST_MSGS {
                        target
                            .tell(SharedCounterMsg::Add(black_box(i)))
                            .await
                            .unwrap();
                    }
                    let sum = target.ask(SharedCounterMsg::Read).await.unwrap();
                    assert_eq!(sum, cumulative);
                    sum
                })
            },
        ));
        let _ = target.stop();
    }

    // 3. fanin_4to1_40k
    {
        let (target, producers) = driver.run(async {
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(MULTICORE_MAILBOX_CAP).with_batch_size(64));
            let target = sharded
                .spawn_on_shard(ShardId(0), cfg, || SharedCounter { sum: 0 })
                .await
                .unwrap();
            let mut producers = Vec::with_capacity(MULTICORE_WORKERS);
            for s in 0..MULTICORE_WORKERS {
                let t = target.clone();
                let p = sharded
                    .spawn_on_shard(ShardId(s as u16), ActorConfig::default(), move || {
                        FanInProducer { target: t.clone() }
                    })
                    .await
                    .unwrap();
                producers.push(p);
            }
            (target, producers)
        });
        let per_round = (MULTICORE_WORKERS as u64) * FANIN_MSGS_PER_PRODUCER;
        let mut cumulative = 0u64;
        records.push(measure_sync(
            GroupId::Multicore,
            "fanin_4to1_40k",
            "glommio-actors",
            &mb_label,
            MULTICORE_WORKERS,
            per_round,
            "msg/s",
            MeasureConfig::HEAVY,
            None,
            || {
                cumulative = cumulative.wrapping_add(per_round);
                driver.run(async {
                    let mut waits = Vec::with_capacity(producers.len());
                    for p in &producers {
                        let (tx, rx) = ReplyTo::channel();
                        p.tell(FanInStart {
                            count: FANIN_MSGS_PER_PRODUCER,
                            done: tx,
                        })
                        .await
                        .unwrap();
                        waits.push(rx);
                    }
                    for rx in waits {
                        rx.await.unwrap();
                    }
                    let sum = target.ask(SharedCounterMsg::Read).await.unwrap();
                    assert_eq!(sum, cumulative);
                    sum
                })
            },
        ));
        for p in producers {
            let _ = p.stop();
        }
        let _ = target.stop();
    }

    // 4. ring_100_actors_10k_hops (1 token, interleaved i % 4)
    {
        let nodes = driver.run(async {
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(64).with_batch_size(16));
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let shard = ShardId((i % MULTICORE_WORKERS) as u16);
                let node = sharded
                    .spawn_on_shard(shard, cfg, || RingNode { next: None })
                    .await
                    .unwrap();
                nodes.push(node);
            }
            for i in 0..RING_ACTORS {
                let next = nodes[(i + 1) % RING_ACTORS].clone();
                nodes[i].tell(RingMsg::SetNext(next)).await.unwrap();
            }
            nodes
        });
        records.push(measure_sync(
            GroupId::Multicore,
            "ring_100_actors_10k_hops",
            "glommio-actors",
            "bounded(64)",
            MULTICORE_WORKERS,
            RING_HOPS,
            "hops/s",
            MeasureConfig::HEAVY,
            Some(String::from("1 token, interleaved i%4 (100% cross-shard)")),
            || {
                driver.run(async {
                    let (tx, rx) = ReplyTo::channel();
                    nodes[0]
                        .tell(RingMsg::Token {
                            remaining: RING_HOPS,
                            done: tx,
                        })
                        .await
                        .unwrap();
                    assert_eq!(rx.await.unwrap(), 1);
                    RING_HOPS
                })
            },
        ));
        for n in nodes {
            let _ = n.stop();
        }
    }

    // 5. ring_100_actors_10k_hops_contiguous (1 token, contiguous 25/shard, 96% same-shard)
    {
        let nodes = driver.run(async {
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(64).with_batch_size(16));
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let shard = ShardId(((i * MULTICORE_WORKERS) / RING_ACTORS) as u16);
                let node = sharded
                    .spawn_on_shard(shard, cfg, || RingNode { next: None })
                    .await
                    .unwrap();
                nodes.push(node);
            }
            for i in 0..RING_ACTORS {
                let next = nodes[(i + 1) % RING_ACTORS].clone();
                nodes[i].tell(RingMsg::SetNext(next)).await.unwrap();
            }
            nodes
        });
        records.push(measure_sync(
            GroupId::Multicore,
            "ring_100_actors_10k_hops_contiguous",
            "glommio-actors",
            "bounded(64)",
            MULTICORE_WORKERS,
            RING_HOPS,
            "hops/s",
            MeasureConfig::HEAVY,
            Some(String::from("1 token, contiguous 25/shard (96% same-shard)")),
            || {
                driver.run(async {
                    let (tx, rx) = ReplyTo::channel();
                    nodes[0]
                        .tell(RingMsg::Token {
                            remaining: RING_HOPS,
                            done: tx,
                        })
                        .await
                        .unwrap();
                    assert_eq!(rx.await.unwrap(), 1);
                    RING_HOPS
                })
            },
        ));
        for n in nodes {
            let _ = n.stop();
        }
    }

    // 6. ring_100_actors_64_tokens (64 concurrent tokens x 1k hops, interleaved i % 4)
    {
        let total_hops = (RING_MULTI_TOKENS as u64) * RING_MULTI_HOPS_PER_TOKEN;
        let nodes = driver.run(async {
            let cfg = ActorConfig::default()
                .with_mailbox(MailboxConfig::bounded(RING_MULTI_MAILBOX_CAP).with_batch_size(32));
            let mut nodes = Vec::with_capacity(RING_ACTORS);
            for i in 0..RING_ACTORS {
                let shard = ShardId((i % MULTICORE_WORKERS) as u16);
                let node = sharded
                    .spawn_on_shard(shard, cfg, || RingNode { next: None })
                    .await
                    .unwrap();
                nodes.push(node);
            }
            for i in 0..RING_ACTORS {
                let next = nodes[(i + 1) % RING_ACTORS].clone();
                nodes[i].tell(RingMsg::SetNext(next)).await.unwrap();
            }
            nodes
        });
        records.push(measure_sync(
            GroupId::Multicore,
            "ring_100_actors_64_tokens",
            "glommio-actors",
            &format!("bounded({RING_MULTI_MAILBOX_CAP})"),
            MULTICORE_WORKERS,
            total_hops,
            "hops/s",
            MeasureConfig::HEAVY,
            Some(String::from("64 concurrent tokens x 1k hops, interleaved i%4")),
            || {
                driver.run(async {
                    let mut rxs = Vec::with_capacity(RING_MULTI_TOKENS);
                    for t in 0..RING_MULTI_TOKENS {
                        let start = (t * RING_ACTORS) / RING_MULTI_TOKENS;
                        let (tx, rx) = ReplyTo::channel();
                        nodes[start]
                            .tell(RingMsg::Token {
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
                })
            },
        ));
        for n in nodes {
            let _ = n.stop();
        }
    }

    driver.run(sharded.shutdown());
    records
}

// ============================================================================
// Group C: 1,000 Sharded Stateful Entities (Uniform + 80/20 Skewed)
// ============================================================================

struct EntityDriverActor {
    region: ShardRegion<usize, AccountMsg>,
    ops: Vec<EntityOp>,
}

impl Actor for EntityDriverActor {
    type Msg = ReplyTo<u64>;
    type Error = Infallible;

    async fn handle(
        &mut self,
        reply: ReplyTo<u64>,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        let mut ask_acc = 0u64;
        for &op in &self.ops {
            match op {
                EntityOp::Deposit { entity_id, amount } => {
                    self.region
                        .tell(entity_id, AccountMsg::Deposit(amount))
                        .await
                        .unwrap();
                }
                EntityOp::Balance { entity_id } => {
                    let b = self
                        .region
                        .ask(entity_id, AccountMsg::Balance)
                        .await
                        .unwrap();
                    ask_acc = ask_acc.wrapping_add(b);
                }
            }
        }
        let _ = reply.send(ask_acc);
        Ok(())
    }
}

fn bench_entities() -> Vec<BenchRecord> {
    let mut records = Vec::new();
    for (bench_name, skewed) in [
        ("entities_1k_uniform_40k", false),
        ("entities_1k_skewed_40k", true),
    ] {
        records.push(run_entity_workload(bench_name, skewed));
    }
    records
}

fn run_entity_workload(bench_name: &str, skewed: bool) -> BenchRecord {
    let mb_label = format!("bounded({MULTICORE_MAILBOX_CAP})");
    let (schedules, expected_deposits) =
        generate_entity_schedule(MULTICORE_WORKERS, ENTITY_OPS_PER_WORKER, skewed);
    let total_ops = (MULTICORE_WORKERS * ENTITY_OPS_PER_WORKER) as u64;

    let driver = new_ex();
    let sharded = ShardedSystem::builder(PoolPlacement::Unbound(MULTICORE_WORKERS))
        .name("bench-ent")
        .start()
        .expect("start 4-shard glommio system");

    let (region, workers) = driver.run(async {
        let cfg = EntityConfig {
            mailbox: MailboxConfig::bounded(MULTICORE_MAILBOX_CAP).with_batch_size(64),
            ..EntityConfig::default()
        };
        let region = sharded
            .start_region(cfg, |_id: &usize| AccountEntity { balance: 0 })
            .await
            .unwrap();
        // Warm activate all 1,000 entities before measurement.
        for id in 0..ENTITY_COUNT {
            let _ = region.ask(id, AccountMsg::Balance).await.unwrap();
        }
        let mut workers = Vec::with_capacity(MULTICORE_WORKERS);
        for (idx, ops) in schedules.into_iter().enumerate() {
            let r = region.clone();
            let w = sharded
                .spawn_on_shard(ShardId(idx as u16), ActorConfig::default(), move || {
                    EntityDriverActor {
                        region: r.clone(),
                        ops: ops.clone(),
                    }
                })
                .await
                .unwrap();
            workers.push(w);
        }
        (region, workers)
    });

    let rounds_executed = AtomicU64::new(0);
    let rec = measure_sync(
        GroupId::Entities,
        bench_name,
        "glommio-actors",
        &mb_label,
        MULTICORE_WORKERS,
        total_ops,
        "ops/s",
        MeasureConfig::HEAVY,
        Some(String::from("built-in ShardRegion (DirectShardTransport)")),
        || {
            rounds_executed.fetch_add(1, Ordering::Relaxed);
            driver.run(async {
                let mut waits = Vec::with_capacity(workers.len());
                for w in &workers {
                    let (tx, rx) = ReplyTo::channel();
                    w.tell(tx).await.unwrap();
                    waits.push(rx);
                }
                let mut acc = 0u64;
                for rx in waits {
                    acc = acc.wrapping_add(rx.await.unwrap());
                }
                acc
            })
        },
    );

    // Exact lossless verification across all 1,000 entities.
    let expected_total = rounds_executed.load(Ordering::Relaxed).wrapping_mul(expected_deposits);
    let actual_total: u64 = driver.run(async {
        let mut sum = 0u64;
        for id in 0..ENTITY_COUNT {
            sum = sum.wrapping_add(region.ask(id, AccountMsg::Balance).await.unwrap());
        }
        sum
    });
    assert_eq!(
        actual_total, expected_total,
        "glommio-actors {bench_name} lost deposits"
    );

    driver.run(async {
        region.shutdown().await;
        sharded.shutdown().await;
    });
    rec
}

// ============================================================================
// Group D: Bounded Backpressure (cap=64, Slow Consumer)
// ============================================================================

fn bench_backpressure() -> Vec<BenchRecord> {
    let mb_label = format!("bounded({BACKPRESSURE_MAILBOX_CAP})");
    let driver = new_ex();
    let sharded = ShardedSystem::builder(PoolPlacement::Unbound(MULTICORE_WORKERS))
        .name("bench-bp")
        .start()
        .expect("start 4-shard glommio system");

    let target = driver.run(async {
        let cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(BACKPRESSURE_MAILBOX_CAP).with_batch_size(32));
        sharded
            .spawn_on_shard(ShardId(1), cfg, || SlowConsumer { acc: 0 })
            .await
            .unwrap()
    });

    let mut expected_step = 0u64;
    for i in 0..BACKPRESSURE_MSGS {
        expected_step ^= cpu_work_unit(i, BACKPRESSURE_WORK_ITERS);
    }
    let mut cumulative = 0u64;

    let rec = measure_sync(
        GroupId::Backpressure,
        "backpressure_cap64_slow_consumer_20k",
        "glommio-actors",
        &mb_label,
        MULTICORE_WORKERS,
        BACKPRESSURE_MSGS,
        "msg/s",
        MeasureConfig::HEAVY,
        Some(String::from("async bounded tell().await")),
        || {
            cumulative ^= expected_step;
            driver.run(async {
                for i in 0..BACKPRESSURE_MSGS {
                    target.tell(WorkMsg::Item(black_box(i))).await.unwrap();
                }
                let got = target.ask(WorkMsg::Read).await.unwrap();
                assert_eq!(got, cumulative);
                got
            })
        },
    );

    driver.run(sharded.shutdown());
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
    let driver = new_ex();
    let sharded = ShardedSystem::builder(PoolPlacement::Unbound(MULTICORE_WORKERS))
        .name("bench-tail")
        .start()
        .expect("start 4-shard glommio system");

    let region = driver.run(async {
        let cfg = EntityConfig {
            mailbox: MailboxConfig::bounded(MULTICORE_MAILBOX_CAP).with_batch_size(64),
            ..EntityConfig::default()
        };
        let region = sharded
            .start_region(cfg, |_id: &usize| AccountEntity { balance: 1 })
            .await
            .unwrap();
        for id in 0..ENTITY_COUNT {
            let _ = region.ask(id, AccountMsg::Balance).await.unwrap();
        }
        region
    });

    let tasks_per_shard = TAIL_CONCURRENCY / MULTICORE_WORKERS;
    let warmup_per_task = TAIL_WARMUP_ASKS / TAIL_CONCURRENCY;
    let measured_per_task = TAIL_MEASURED_ASKS / TAIL_CONCURRENCY;
    let total_measured = (measured_per_task * TAIL_CONCURRENCY) as u64;

    let warmup_done = Arc::new(AtomicUsize::new(0));
    let (warm_tx, warm_rx) = ReplyTo::<()>::channel();
    let warm_tx = Arc::new(std::sync::Mutex::new(Some(warm_tx)));
    let mut go_txs = Vec::with_capacity(TAIL_CONCURRENCY);
    let mut go_rxs_by_shard: Vec<Vec<actor_core::ReplyFuture<()>>> =
        (0..MULTICORE_WORKERS)
            .map(|_| Vec::with_capacity(tasks_per_shard))
            .collect();
    for shard_rxs in &mut go_rxs_by_shard {
        for _ in 0..tasks_per_shard {
            let (tx, rx) = ReplyTo::<()>::channel();
            go_txs.push(tx);
            shard_rxs.push(rx);
        }
    }
    let all_hists: Arc<std::sync::Mutex<Vec<Histogram<u64>>>> =
        Arc::new(std::sync::Mutex::new(Vec::with_capacity(TAIL_CONCURRENCY)));
    let checksum = Arc::new(AtomicU64::new(0));

    let mut done_rxs = Vec::with_capacity(MULTICORE_WORKERS);
    for (shard_idx, shard_go_rxs) in go_rxs_by_shard.into_iter().enumerate() {
        let (done_tx, done_rx) = ReplyTo::<()>::channel();
        done_rxs.push(done_rx);
        let region_s = region.clone();
        let wdone = Arc::clone(&warmup_done);
        let wtx = Arc::clone(&warm_tx);
        let hists = Arc::clone(&all_hists);
        let csum = Arc::clone(&checksum);
        let shard_go_rxs = std::sync::Mutex::new(Some(shard_go_rxs));

        driver.run(async {
            let launcher = sharded
                .spawn_on_shard(ShardId(shard_idx as u16), ActorConfig::default(), move || {
                    let region_c = region_s.clone();
                    let wd_c = Arc::clone(&wdone);
                    let wtx_c = Arc::clone(&wtx);
                    let hs_c = Arc::clone(&hists);
                    let cs_c = Arc::clone(&csum);
                    let rxs_c = shard_go_rxs.lock().unwrap().take().unwrap_or_default();
                    let mut rxs_opt = Some(rxs_c);
                    FnActor::new(move |done: ReplyTo<()>, _ctx| -> Result<(), Infallible> {
                        let reg_outer = region_c.clone();
                        let wd_outer = Arc::clone(&wd_c);
                        let wtx_outer = Arc::clone(&wtx_c);
                        let hs_outer = Arc::clone(&hs_c);
                        let cs_outer = Arc::clone(&cs_c);
                        let go_rxs = rxs_opt.take().unwrap_or_default();
                        glommio::spawn_local(async move {
                            let mut handles = Vec::with_capacity(tasks_per_shard);
                            for (local_t, go_rx) in go_rxs.into_iter().enumerate() {
                                let tid = shard_idx * tasks_per_shard + local_t;
                                let reg = reg_outer.clone();
                                let wd = Arc::clone(&wd_outer);
                                let wt = Arc::clone(&wtx_outer);
                                let hs = Arc::clone(&hs_outer);
                                let cs = Arc::clone(&cs_outer);
                                handles.push(glommio::spawn_local(async move {
                                    let mut rng = DeterministicRng::new(
                                        0x7A11_0000 ^ ((tid as u64 + 1) * 0x9E37_79B9),
                                    );
                                    for _ in 0..warmup_per_task {
                                        let id = rng.next_usize(ENTITY_COUNT);
                                        let _ = reg.ask(id, AccountMsg::Balance).await.unwrap();
                                    }
                                    if wd.fetch_add(1, Ordering::AcqRel) + 1 == TAIL_CONCURRENCY
                                        && let Some(tx) = wt.lock().unwrap().take()
                                    {
                                        let _ = tx.send(());
                                    }
                                    let _ = go_rx.await;

                                    let mut hist =
                                        Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
                                            .expect("create hdrhistogram");
                                    let mut local_sum = 0u64;
                                    for step in 0..measured_per_task {
                                        let id = rng.next_usize(ENTITY_COUNT);
                                        let is_heavy = mixed_interference && id.is_multiple_of(100);
                                        let t0 = Instant::now();
                                        let v = if is_heavy {
                                            reg.ask(id, |r| {
                                                AccountMsg::HeavyWork(
                                                    (tid as u64) << 32 | step as u64,
                                                    r,
                                                )
                                            })
                                            .await
                                            .unwrap()
                                        } else {
                                            reg.ask(id, AccountMsg::Balance).await.unwrap()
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
                            for h in handles {
                                h.await;
                            }
                            let _ = done.send(());
                        })
                        .detach();
                        Ok(())
                    })
                })
                .await
                .unwrap();
            launcher.tell(done_tx).await.unwrap();
        });
    }

    // Wait for all 64 clients to complete warmup, then release the barrier simultaneously.
    let wall_elapsed = driver.run(async {
        warm_rx.await.unwrap();
        let wall_start = Instant::now();
        for tx in go_txs {
            let _ = tx.send(());
        }
        for rx in done_rxs {
            rx.await.unwrap();
        }
        wall_start.elapsed()
    });

    let mut merged =
        Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("merged histogram");
    for h in all_hists.lock().unwrap().iter() {
        merged.add(h).expect("merge histogram");
    }

    let note = if mixed_interference {
        Some(String::from("fast-entity p50..p99.9 under 1% 20us heavy neighbors"))
    } else {
        Some(String::from("64 concurrent asks across 1k ShardRegion entities"))
    };

    let rec = summarize_histogram(
        GroupId::TailLatency,
        bench_name,
        "glommio-actors",
        &mb_label,
        MULTICORE_WORKERS,
        total_measured,
        wall_elapsed,
        &merged,
        checksum.load(Ordering::Relaxed),
        note,
    );

    driver.run(async {
        region.shutdown().await;
        sharded.shutdown().await;
    });
    rec
}

// ============================================================================
// Group F: Per-Shard WAL Persistence (tmpfs + real NVMe)
// ============================================================================

fn bench_wal(nvme_dir: &Path) -> Vec<BenchRecord> {
    let mut records = Vec::new();
    let pid = std::process::id();
    let tmp_root = std::env::temp_dir().join(format!("actor-bench-glommio-wal-tmp-{pid}"));
    let nvme_root = nvme_dir.join(format!("glommio-wal-{pid}"));
    let _ = fs::remove_dir_all(&tmp_root);
    let _ = fs::remove_dir_all(&nvme_root);

    records.push(run_wal_group_commit(
        "wal_32_entities_64b_every_batch_tmpfs",
        &tmp_root.join("g32_sync"),
        WAL_ENTITIES_32,
        64,
        SyncPolicy::EveryBatch,
        "GlommioWal io_uring on /tmp",
    ));
    records.push(run_wal_group_commit(
        "wal_32_entities_64b_every_batch_nvme",
        &nvme_root.join("g32_sync"),
        WAL_ENTITIES_32,
        64,
        SyncPolicy::EveryBatch,
        "GlommioWal io_uring real fdatasync",
    ));
    records.push(run_wal_group_commit(
        "wal_64_entities_1k_nosync_nvme",
        &nvme_root.join("g64_1k"),
        WAL_ENTITIES_64,
        1024,
        SyncPolicy::None,
        "GlommioWal io_uring 1 KiB NoSync",
    ));
    records.push(run_wal_recovery(
        "wal_recovery_1000_frames_nvme",
        &nvme_root.join("recover_1k"),
    ));

    let _ = fs::remove_dir_all(&tmp_root);
    let _ = fs::remove_dir_all(&nvme_root);
    records
}

fn run_wal_group_commit(
    bench_name: &str,
    dir: &Path,
    num_entities: usize,
    payload_bytes: usize,
    sync_policy: SyncPolicy,
    note: &str,
) -> BenchRecord {
    let ex = new_ex();
    let wal = ex.run(async {
        let cfg = WalConfig::default()
            .with_segment_size_bytes(256 * 1024 * 1024)
            .with_sync_policy(sync_policy)
            .with_max_batch_ops(num_entities.max(64));
        GlommioWal::open(dir, cfg).await.expect("open GlommioWal")
    });
    let ids: Vec<PersistenceId> = (0..num_entities)
        .map(|i| PersistenceId::new(format!("ent-{i:04}")))
        .collect();
    let seqs = Rc::new(RefCell::new(vec![0u64; num_entities]));
    let payload = vec![0x5Au8; payload_bytes];

    let rec = measure_sync(
        GroupId::Wal,
        bench_name,
        "glommio-actors",
        "group-commit",
        1,
        num_entities as u64,
        "events/s",
        MeasureConfig::HEAVY,
        Some(note.to_owned()),
        || {
            ex.run(async {
                let mut handles = Vec::with_capacity(num_entities);
                for (i, id) in ids.iter().enumerate() {
                    let expected = seqs.borrow()[i];
                    let w = wal.clone();
                    let id_c = id.clone();
                    let p = payload.clone();
                    handles.push(glommio::spawn_local(async move {
                        w.append_raw(&id_c, expected, vec![p]).await.unwrap()
                    }));
                }
                let mut sum_seq = 0u64;
                for (i, h) in handles.into_iter().enumerate() {
                    let new_seq = h.await;
                    seqs.borrow_mut()[i] = new_seq;
                    sum_seq = sum_seq.wrapping_add(new_seq);
                }
                sum_seq
            })
        },
    );

    ex.run(async {
        wal.close().await.unwrap();
    });
    rec
}

fn run_wal_recovery(bench_name: &str, dir: &Path) -> BenchRecord {
    let ex = new_ex();
    let cfg = WalConfig::default()
        .with_segment_size_bytes(64 * 1024 * 1024)
        .with_sync_policy(SyncPolicy::None);

    ex.run(async {
        let wal = GlommioWal::open(dir, cfg).await.unwrap();
        let mut seqs = [0u64; 32];
        let payload = vec![0xCDu8; 64];
        for i in 0..WAL_RECOVERY_FRAMES {
            let slot = i % 32;
            let id = PersistenceId::new(format!("rec-{slot:02}"));
            let next = wal
                .append_raw(&id, seqs[slot], vec![payload.clone()])
                .await
                .unwrap();
            seqs[slot] = next;
        }
        wal.close().await.unwrap();
    });

    measure_sync(
        GroupId::Wal,
        bench_name,
        "glommio-actors",
        "recovery-scan",
        1,
        WAL_RECOVERY_FRAMES as u64,
        "frames/s",
        MeasureConfig::HEAVY,
        Some(String::from("GlommioWal::open CRC32C + index rebuild")),
        || {
            ex.run(async {
                let wal = GlommioWal::open(dir, cfg).await.unwrap();
                let frames = wal.recovery_stats().frames_recovered as u64;
                assert_eq!(frames, WAL_RECOVERY_FRAMES as u64);
                wal.close().await.unwrap();
                frames
            })
        },
    )
}
