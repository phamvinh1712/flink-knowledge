//! Deterministic in-memory reproducers proving 5 cross-engine data-loss and
//! silent-corruption exposures still live in SlateDB v0.18.1-SNAPSHOT
//! (HEAD 5918e6f1), modeled on regression tests from Cobble, RisingWave
//! Hummock, and Apache Flink RocksDB / ForStDB.

use std::collections::HashMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{BufMut, Bytes};
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use slatedb::admin::AdminBuilder;
use slatedb::compactor::{CompactionSpec, CompactionStatus, SourceId};
use slatedb::config::{
    CheckpointOptions, CheckpointScope, CloseOptions, CompactionWorkerOptions, CompactorOptions,
    FlushOptions, FlushType, GarbageCollectorDirectoryOptions, GarbageCollectorOptions,
    MergeOptions, PutOptions as DbPutOptions, Settings, SstBlockSize, Ttl, WriteOptions,
};
use slatedb::db_cache::foyer::FoyerCache;
use slatedb::db_cache::CacheTarget;
use slatedb::{
    BlockCachePolicy, BloomFilterPolicy, CloneSourceSpec, CompactionFilter,
    CompactionFilterDecision, CompactionFilterError, CompactionFilterSupplier,
    CompactionJobContext, CompactionWorkerBuilder, CompactorBuilder, Db, DbCacheManagerOps,
    DbReader, DbReaderMode, Filter, FilterBuilder, FilterPolicy, FilterQuery,
    GarbageCollectorBuilder, MergeOperator, MergeOperatorError, RowEntry,
};
use slatedb_common::clock::MockSystemClock;
use slatedb_common::SystemClock;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// ObjectStore wrapper (modeled on SlateDB's GatedObjectStore & Cobble's
/// dedicated_compaction_it.rs fault injector) that pauses right AFTER a
/// standalone CompactionWorker finishes writing an output SST to `/compacted/`
/// so GC can run inside the exact pre-manifest-commit window.
#[derive(Debug)]
struct HookState {
    arm_hook: AtomicBool,
    sst_written: Notify,
    release_worker: Notify,
}

#[derive(Debug)]
struct HookOnCompactedWriteStore {
    inner: Arc<dyn ObjectStore>,
    state: Arc<HookState>,
}

impl HookOnCompactedWriteStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            state: Arc::new(HookState {
                arm_hook: AtomicBool::new(false),
                sst_written: Notify::new(),
                release_worker: Notify::new(),
            }),
        }
    }

    fn arm(&self) {
        self.state.arm_hook.store(true, Ordering::SeqCst);
    }

    async fn wait_for_sst_write(&self) {
        self.state.sst_written.notified().await;
    }

    fn release(&self) {
        self.state.release_worker.notify_one();
    }
}

impl std::fmt::Display for HookOnCompactedWriteStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HookOnCompactedWriteStore({})", self.inner)
    }
}

struct HookedMultipartUpload {
    inner: Box<dyn MultipartUpload>,
    state: Arc<HookState>,
    is_compacted_sst: bool,
}

impl std::fmt::Debug for HookedMultipartUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HookedMultipartUpload")
    }
}

#[async_trait]
impl MultipartUpload for HookedMultipartUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let res = self.inner.complete().await?;
        if self.is_compacted_sst && self.state.arm_hook.swap(false, Ordering::SeqCst) {
            self.state.sst_written.notify_one();
            self.state.release_worker.notified().await;
        }
        Ok(res)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for HookOnCompactedWriteStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let res = self.inner.put_opts(location, payload, opts).await?;
        if location.as_ref().contains("/compacted/")
            && location.as_ref().ends_with(".sst")
            && self.state.arm_hook.swap(false, Ordering::SeqCst)
        {
            self.state.sst_written.notify_one();
            self.state.release_worker.notified().await;
        }
        Ok(res)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        let is_compacted_sst =
            location.as_ref().contains("/compacted/") && location.as_ref().ends_with(".sst");
        Ok(Box::new(HookedMultipartUpload {
            inner,
            state: self.state.clone(),
            is_compacted_sst,
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

async fn list_compacted_sst_paths(store: &Arc<dyn ObjectStore>, db_path: &str) -> Vec<Path> {
    let prefix = Path::from(format!("{db_path}/compacted"));
    store
        .list(Some(&prefix))
        .filter_map(|res| async { res.ok().map(|m| m.location) })
        .collect()
        .await
}

fn minimal_settings() -> Settings {
    Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    }
}

/// REPRO 1 (Precedent: Cobble `f17d0eec`, Hummock `#1071`, SlateDB `#984` / RFC-0029):
/// Cross-node NTP clock skew (-20s) on a standalone RFC-0025 CompactionWorker:
///   1. `CompactedGcTask` STILL deletes the worker's freshly uploaded in-flight
///      output SST before manifest commit (4 -> 3 SSTs in `/compacted/`).
///   2. On `v0.18.1-SNAPSHOT`, RFC-0029 (`compactions_store/invariants.rs::sorted_run_ulid_cutoff`)
///      prevents silent manifest corruption (`k1` remains readable from L0) — proving
///      that `v0.18.1` closed the silent-data-loss vector that older releases like
///      `slatedb-uniffi:0.14.1` (used in `flink-slatedb-poc`) remain exposed to.
///   3. HOWEVER, a minor 20s NTP lag STILL fatally crashes the standalone
///      `CompactionWorker` event loop (`InvalidClockTick`) instead of clamping the
///      output SST ULID timestamp to `max(local_clock, compaction.id().datetime())`.
#[tokio::test]
async fn repro_1_clock_skew_gc_deletes_inflight_sst_and_crashes_worker() {
    let raw_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let hooked_store = Arc::new(HookOnCompactedWriteStore::new(raw_store.clone()));
    let db_path = "/repro-clock-skew";

    // Coordinator / Writer / GC clock sits at T = 1_000_000s.
    let base_ms: i64 = 1_000_000 * 1_000;
    let main_clock = Arc::new(MockSystemClock::with_time(base_ms));
    // Standalone CompactionWorker lags by ONLY -20s relative to T + 120s (i.e. T + 100s),
    // which stays UNDER SlateDB's default 30s `worker_heartbeat_timeout` so the coordinator
    // accepts its claim & Compacted result!
    let skewed_worker_clock = Arc::new(MockSystemClock::with_time(base_ms + 100 * 1_000));

    let db = Db::builder(db_path, raw_store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(main_clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .expect("open db");

    // Flush 2 L0 SSTs at T = 1_000_000s so newest_l0_dt = T.
    db.put(b"k1", b"v1_must_not_be_lost").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    db.put(b"k2", b"v2_must_not_be_lost").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Advance main clock +120s and flush a 3rd L0 so newest_l0_dt = T + 120s.
    main_clock.set(base_ms + 120 * 1_000);
    db.put(b"k3", b"v3_must_not_be_lost").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Start standalone Coordinator (worker = None) with main_clock (T + 120s).
    let mut compactor_opts = CompactorOptions {
        poll_interval: Duration::from_millis(50),
        commit_compacted_interval: Duration::from_millis(50),
        worker: None,
        ..Default::default()
    };
    compactor_opts
        .scheduler_options
        .insert("min_compaction_sources".to_string(), "3".to_string());
    let compactor = CompactorBuilder::new(db_path, raw_store.clone())
        .with_options(compactor_opts)
        .with_system_clock(main_clock.clone())
        .build();
    let compactor_handle = {
        let c = compactor.clone();
        tokio::spawn(async move { c.run().await })
    };

    // Wait until the coordinator schedules the L0 compaction (job id ULID timestamp = T + 120s).
    let admin = AdminBuilder::new(db_path, raw_store.clone())
        .with_system_clock(main_clock.clone())
        .build();
    let mut scheduled = false;
    for _ in 0..100 {
        if let Ok(compactions) = admin.list_compactions(..).await {
            if let Some(latest) = compactions.last() {
                if latest
                    .recent_compactions()
                    .any(|c| c.status() == CompactionStatus::Scheduled)
                {
                    scheduled = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(scheduled, "expected coordinator to schedule L0 compaction");

    let ssts_before_worker = list_compacted_sst_paths(&raw_store, db_path).await;
    assert_eq!(ssts_before_worker.len(), 3, "expected 3 flushed L0 SSTs");

    // Arm the hook right before starting the clock-skewed standalone CompactionWorker.
    hooked_store.arm();
    let worker = Arc::new(
        CompactionWorkerBuilder::new(db_path, hooked_store.clone() as Arc<dyn ObjectStore>)
            .with_options(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                heartbeat_interval: Duration::from_millis(100),
                ..Default::default()
            })
            .with_system_clock(skewed_worker_clock.clone())
            .build()
            .await
            .expect("build worker"),
    );
    let worker_handle = {
        let w = Arc::clone(&worker);
        tokio::spawn(async move { w.run().await })
    };

    // Pause right after the skewed worker uploads its output SST (ULID ts = T - 600s),
    // BEFORE it reports `Compacted` and BEFORE the coordinator commits the manifest!
    tokio::time::timeout(Duration::from_secs(10), hooked_store.wait_for_sst_write())
        .await
        .expect("worker did not write compacted SST in time");

    let ssts_with_inflight = list_compacted_sst_paths(&raw_store, db_path).await;
    assert_eq!(
        ssts_with_inflight.len(),
        4,
        "expected 3 L0 SSTs + 1 in-flight worker output SST"
    );

    // Run GC ONCE on main_clock (T + 120s, min_age = 10s):
    //   configured_min_age_dt       = T + 110s
    //   compaction_low_watermark_dt = T + 120s
    //   newest_l0_dt                = T + 120s
    //   => cutoff_dt = T + 110s.
    // The freshly uploaded worker output SST has ULID ts = T + 100s < T + 110s!
    let gc = GarbageCollectorBuilder::new(db_path, raw_store.clone())
        .with_system_clock(main_clock.clone())
        .with_options(GarbageCollectorOptions {
            manifest_options: None,
            wal_options: None,
            wal_fence_options: None,
            compactions_options: None,
            detach_options: None,
            compacted_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::from_secs(10),
                dry_run: false,
            }),
            ..Default::default()
        })
        .build();
    gc.run_gc_once().await;

    let ssts_after_gc = list_compacted_sst_paths(&raw_store, db_path).await;
    assert_eq!(
        ssts_after_gc.len(),
        3,
        "REPRO PROVED: CompactedGcTask deleted the in-flight worker output SST!"
    );

    // Release the worker: its output SST ULID was minted at T + 100s < job.id (T + 120s).
    // Even if the worker's wall clock catches up to T + 125s before reporting `Compacted`,
    // RFC-0029 (`compactions_store/invariants.rs::sorted_run_ulid_cutoff`) rejects the
    // `.compactions` CAS write with `InvalidClockTick`, which prevents manifest corruption
    // on v0.18.1-SNAPSHOT — BUT fatally terminates the standalone `CompactionWorker`!
    skewed_worker_clock.set(base_ms + 125 * 1_000);
    main_clock.set(base_ms + 125 * 1_000);
    hooked_store.release();

    let worker_res = tokio::time::timeout(Duration::from_secs(10), worker_handle)
        .await
        .expect("worker did not exit in time")
        .expect("worker task panicked");
    let worker_err = worker_res.expect_err(
        "REPRO PROVED: 20s NTP lag fatally crashes standalone CompactionWorker via InvalidClockTick",
    );
    let err_msg = format!("{worker_err:?}");
    assert!(
        err_msg.contains("invalid clock tick")
            && err_msg.contains("1000120000")
            && err_msg.contains("1000100000"),
        "expected RFC-0029 InvalidClockTick(last=1000120000, next=1000100000), got: {err_msg}"
    );

    let _ = compactor.stop().await;
    let _ = compactor_handle.await;
    db.close().await.unwrap();

    // Verify RFC-0029 invariant held: the deleted SST was NOT committed to the manifest,
    // so L0 data stays intact on v0.18.1-SNAPSHOT (unlike pre-RFC-0029 v0.14.1!).
    let manifest = admin
        .read_manifest(None)
        .await
        .unwrap()
        .expect("manifest exists");
    assert!(
        manifest.compacted().is_empty(),
        "RFC-0029 prevented committing the GC-deleted SST to the manifest"
    );

    let reader = DbReader::builder(db_path, raw_store.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .expect("open reader");
    assert_eq!(
        reader.get(b"k1").await.unwrap(),
        Some(Bytes::from_static(b"v1_must_not_be_lost")),
        "data remains intact on v0.18.1 because RFC-0029 rejected the skewed commit"
    );
    let _ = reader.close().await;
}

/// REPRO 2 (Precedent: RocksDB `FLINK-25395`/`FLINK-38574`, Cobble `dcfc3c6c`/`5ee705d3`):
/// SlateDB's `GarbageCollector` unconditionally runs `remove_expired_checkpoints()`
/// before every GC task (no opt-out flag). If Flink JobManager still holds a checkpoint
/// pointer externally while a TM pause or delayed refresh lets `lifetime` elapse,
/// SlateDB GC deletes the checkpoint and its SSTs behind JM's back.
#[tokio::test]
async fn repro_2_autonomous_gc_expires_checkpoint_and_breaks_restore() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-gc-checkpoint-splitbrain";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let db = Db::builder(db_path, store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(clock.clone())
        .build()
        .await
        .unwrap();

    db.put(b"state_key", b"cp1_value").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Flink pins a detached checkpoint with a finite 60s lifetime (refreshed by TM).
    let admin = AdminBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let cp1 = admin
        .create_detached_checkpoint(&CheckpointOptions {
            lifetime: Some(Duration::from_secs(60)),
            source: None,
            name: Some("flink-cp-1".to_string()),
        })
        .await
        .unwrap();

    // Simulate a brief TM pause / delayed refresh (65s) while JM still holds `cp1.id`!
    clock.set(base_ms + 65 * 1_000);

    // Run GC (even with ONLY manifest GC enabled — `remove_expired_checkpoints` runs first!).
    let gc = GarbageCollectorBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .with_options(GarbageCollectorOptions {
            manifest_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::ZERO,
                dry_run: false,
            }),
            wal_options: None,
            wal_fence_options: None,
            compacted_options: None,
            compactions_options: None,
            detach_options: None,
            ..Default::default()
        })
        .build();
    gc.run_gc_once().await;

    // Checkpoint is gone from manifest behind Flink JM's back!
    let remaining = admin.list_checkpoints(None).await.unwrap();
    assert!(
        remaining.iter().all(|c| c.id != cp1.id),
        "REPRO PROVED: autonomous GC removed Flink's retained checkpoint"
    );

    // Flink JM attempting to restore a reader / clone from `cp1.id` now FAILS!
    let restore_res = DbReader::builder(db_path, store.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(cp1.id))
        .build()
        .await;
    assert!(
        restore_res.is_err(),
        "REPRO PROVED: restoring from JM's retained checkpoint fails permanently"
    );

    db.close().await.unwrap();
}

/// REPRO 3 (Precedent: Cobble `d9d609c4`, SlateDB `#1087`/`#1350`/`#1654`):
/// `DbBuilder::with_db_cache(cache, db_cache_id)` requires a manual caller-supplied
/// `u64` scope ID (and SlateDB's own docs pass `0`). Two distinct Flink operator DBs
/// sharing one TM-wide `FoyerCache` with `db_cache_id = 0` silently serve each other's
/// cached blocks when SST IDs match (e.g., deterministic seed / same timestamp).
#[tokio::test]
async fn repro_3_shared_foyer_cache_duplicate_scope_id_serves_wrong_db_data() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let shared_cache = Arc::new(FoyerCache::new());
    let clock = Arc::new(MockSystemClock::with_time(1_000_000 * 1_000));

    // Two completely separate DB paths on the same TM sharing one FoyerCache
    // and passing `db_cache_id = 0` (the literal example in foyer.rs / foyer_hybrid.rs).
    let db_a = Db::builder("/job/op-a/subtask-0", store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(clock.clone())
        .with_seed(42)
        .with_db_cache(shared_cache.clone(), 0)
        .build()
        .await
        .unwrap();

    let db_b = Db::builder("/job/op-b/subtask-0", store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(clock.clone())
        .with_seed(42)
        // Disable flush-time cache overwrite on db_b so db_b's read hits db_a's cached entry.
        .with_block_cache_policy(BlockCachePolicy::default().with_flush_targets(&[]))
        .with_db_cache(shared_cache.clone(), 0)
        .build()
        .await
        .unwrap();

    db_a.put(b"shared_key", b"SECRET_FROM_DB_A").await.unwrap();
    db_a.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    assert_eq!(
        db_a.get(b"shared_key").await.unwrap(),
        Some(Bytes::from_static(b"SECRET_FROM_DB_A"))
    );

    db_b.put(b"shared_key", b"VALUE_FROM_DB_B").await.unwrap();
    db_b.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // SILENT CORRUPTION: reading `db_b` returns `db_a`'s cached value!
    let got_from_b = db_b.get(b"shared_key").await.unwrap();
    assert_eq!(
        got_from_b,
        Some(Bytes::from_static(b"SECRET_FROM_DB_A")),
        "REPRO PROVED: db_b silently returned db_a's block via colliding db_cache_id=0!"
    );

    db_a.close().await.unwrap();
    db_b.close().await.unwrap();
}

struct DropKeyFilter {
    target_key: Vec<u8>,
}

#[async_trait]
impl CompactionFilter for DropKeyFilter {
    async fn filter(
        &mut self,
        entry: &RowEntry,
    ) -> Result<CompactionFilterDecision, CompactionFilterError> {
        if entry.key.as_ref() == self.target_key.as_slice() {
            Ok(CompactionFilterDecision::Drop)
        } else {
            Ok(CompactionFilterDecision::Keep)
        }
    }

    async fn on_compaction_end(&mut self) -> Result<(), CompactionFilterError> {
        Ok(())
    }
}

struct DropKeyFilterSupplier {
    target_key: Vec<u8>,
}

#[async_trait]
impl CompactionFilterSupplier for DropKeyFilterSupplier {
    async fn create_compaction_filter(
        &self,
        _context: &CompactionJobContext,
    ) -> Result<Box<dyn CompactionFilter>, CompactionFilterError> {
        Ok(Box::new(DropKeyFilter {
            target_key: self.target_key.clone(),
        }))
    }
}

/// REPRO 4 (Precedent: Hummock `#7747`/`#14751`, Cobble `44dec307`/`c4407a0e`):
/// `CompactionFilterIterator` neither protects `entry.seq >= retention_min_seq`
/// nor converts `Drop` to `Tombstone` when `!is_dest_last_run`:
///   (A) A live `DbSnapshot` silently loses its value after compaction runs.
///   (B) Dropping a newer version during a non-bottommost compaction silently
///       resurrects an older shadowed value from a deeper SortedRun!
#[tokio::test]
async fn repro_4_compaction_filter_corrupts_snapshot_and_resurrects_shadowed_key() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-compaction-filter";

    // Step 1: Write OLD_VALUE and compact it into bottommost SR 0 (without filter).
    let mut settings = minimal_settings();
    settings.manifest_poll_interval = Duration::from_millis(20);
    let db = Db::builder(db_path, store.clone())
        .with_settings(settings)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    db.put(b"k", b"OLD_SHADOWED_VALUE").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    let admin = AdminBuilder::new(db_path, store.clone()).build();
    let m0 = admin.read_manifest(None).await.unwrap().unwrap();
    let l0_0: Vec<SourceId> = m0.l0().iter().map(|v| SourceId::SstView(v.id)).collect();

    // Run a single compactor (no filter) to move OLD_SHADOWED_VALUE into SR 0.
    let compactor_no_filter = CompactorBuilder::new(db_path, store.clone())
        .with_options(CompactorOptions {
            poll_interval: Duration::from_millis(50),
            commit_compacted_interval: Duration::from_millis(50),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                ..Default::default()
            }),
            scheduler_options: HashMap::from([(
                "min_compaction_sources".to_string(),
                "99".to_string(),
            )]),
            ..Default::default()
        })
        .build();
    let c0_handle = {
        let c = compactor_no_filter.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };
    // Wait for compactor to initialize `.compactions` store.
    for _ in 0..50 {
        if admin
            .list_compactions(..)
            .await
            .map(|v| !v.is_empty())
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    admin
        .submit_compaction(CompactionSpec::new(l0_0, 0))
        .await
        .unwrap();
    for _ in 0..100 {
        let m = admin.read_manifest(None).await.unwrap().unwrap();
        if m.compacted().iter().any(|sr| sr.id == 0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = compactor_no_filter.stop().await;
    let _ = c0_handle.await;

    // Step 2: Overwrite `k` with NEW_VALUE in L0 and pin an active `DbSnapshot`!
    db.put(b"k", b"NEW_VALUE").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Pin a live snapshot reading `k = NEW_VALUE`.
    let snap = db.snapshot().unwrap();
    assert_eq!(
        snap.get(b"k").await.unwrap(),
        Some(Bytes::from_static(b"NEW_VALUE"))
    );

    // Step 3: Compact ONLY the new L0 into SR 1 (NOT bottommost, since SR 0 sits below!)
    // using a CompactionFilter that returns `Drop` on key `k`.
    let m1 = admin.read_manifest(None).await.unwrap().unwrap();
    let l0_1: Vec<SourceId> = m1.l0().iter().map(|v| SourceId::SstView(v.id)).collect();
    assert_eq!(l0_1.len(), 1);

    let compactor_with_filter = CompactorBuilder::new(db_path, store.clone())
        .with_options(CompactorOptions {
            poll_interval: Duration::from_millis(50),
            commit_compacted_interval: Duration::from_millis(50),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                ..Default::default()
            }),
            scheduler_options: HashMap::from([(
                "min_compaction_sources".to_string(),
                "99".to_string(),
            )]),
            ..Default::default()
        })
        .with_compaction_filter_supplier(Arc::new(DropKeyFilterSupplier {
            target_key: b"k".to_vec(),
        }))
        .build();
    let c1_handle = {
        let c = compactor_with_filter.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    admin
        .submit_compaction(CompactionSpec::new(l0_1, 1))
        .await
        .unwrap();

    // Wait for L0 to be absorbed by SR 1 (manifest now has only SR 0, since SR 1 is empty!).
    for _ in 0..100 {
        let m = admin.read_manifest(None).await.unwrap().unwrap();
        if m.l0().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = compactor_with_filter.stop().await;
    let _ = c1_handle.await;

    // REPRO PROVED (A — Snapshot Corruption!):
    // Wait for `db` to poll the committed manifest, then re-read the STILL-OPEN `DbSnapshot`!
    // Before compaction `snap.get(b"k")` returned `NEW_VALUE`; after compaction it silently
    // mutates to `OLD_SHADOWED_VALUE` because CompactionFilterIterator ignores retention_min_seq!
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        snap.get(b"k").await.unwrap(),
        Some(Bytes::from_static(b"OLD_SHADOWED_VALUE")),
        "REPRO PROVED (A): live DbSnapshot silently mutated from NEW_VALUE to OLD_SHADOWED_VALUE!"
    );

    // REPRO PROVED (B — Key Resurrection on Fresh Reader!):
    let reader = DbReader::builder(db_path, store.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    assert_eq!(
        reader.get(b"k").await.unwrap(),
        Some(Bytes::from_static(b"OLD_SHADOWED_VALUE")),
        "REPRO PROVED (B): non-bottommost Drop silently resurrected OLD_SHADOWED_VALUE!"
    );
    let _ = reader.close().await;
    drop(snap);
    db.close().await.unwrap();
}

/// REPRO 5 (Precedent: RocksDB `FLINK-12296`, Hummock `#9642`, SlateDB `compacted_gc.rs:99-108`):
///   (A) No exclusive `cluster_id` / `job_id` prefix fence: a second unrelated job
///       opening the same S3 path silently fences Job 1 and overwrites its state.
///   (B) Empty `.compactions` store returns `UNIX_EPOCH` in `compaction_low_watermark_dt()`,
///       silently disabling ALL compacted SST GC forever on idle/uncompacted DBs!
#[tokio::test]
async fn repro_5_shared_prefix_overwrite_and_empty_compactions_disables_gc() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let shared_path = "/flink-state/accidental-shared-prefix";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    // --- Part A: Unfenced second job silently fences & overwrites Job 1's state ---
    let job1_db = Db::builder(shared_path, store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(clock.clone())
        .build()
        .await
        .unwrap();
    job1_db.put(b"prod_key", b"job1_prod_value").await.unwrap();
    job1_db
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();

    // Job 2 accidentally opens the exact same S3 path — zero cluster_id/job_id guard!
    let job2_db = Db::builder(shared_path, store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(clock.clone())
        .build()
        .await
        .unwrap();
    job2_db
        .put(b"prod_key", b"job2_overwrote_prod")
        .await
        .unwrap();
    job2_db
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();

    // Job 1 is now fenced on its next write+flush, and Job 2 overwrote prod_key without error!
    let _ = job1_db.put(b"job1_after_fence", b"lost_write").await;
    let job1_flush_err = job1_db
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await;
    assert!(
        job1_flush_err.is_err(),
        "REPRO PROVED: Job 2 silently fenced Job 1 on the same prefix"
    );
    assert_eq!(
        job2_db.get(b"prod_key").await.unwrap(),
        Some(Bytes::from_static(b"job2_overwrote_prod"))
    );

    // --- Part B: Uncompacted DB (`compactions` file absent) permanently disables compacted SST GC ---
    // Simulate an orphaned unreferenced SST in `/compacted/` (e.g., from a crashed L0 upload)
    // whose ULID timestamp is 1 hour OLDER than `now`.
    let orphan_ulid = ulid::Ulid::from_parts((base_ms - 3_600 * 1_000) as u64, 0);
    let orphan_path = Path::from(format!("{shared_path}/compacted/{orphan_ulid}.sst"));
    store
        .put(&orphan_path, PutPayload::from_static(b"orphaned-sst-bytes"))
        .await
        .unwrap();

    // Advance clock by +2 hours so `orphan_path` is 3 hours old (>> min_age = 5 min).
    clock.set(base_ms + 7_200 * 1_000);

    let gc = GarbageCollectorBuilder::new(shared_path, store.clone())
        .with_system_clock(clock.clone())
        .with_options(GarbageCollectorOptions {
            manifest_options: None,
            wal_options: None,
            wal_fence_options: None,
            compactions_options: None,
            detach_options: None,
            compacted_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::from_secs(300),
                dry_run: false,
            }),
            ..Default::default()
        })
        .build();
    gc.run_gc_once().await;

    // Because no compaction has ever run, `compaction_low_watermark_dt()` returned `UNIX_EPOCH`,
    // silently disabling ALL compacted SST GC — the 3-hour-old orphan is STILL there!
    let still_exists = store.get(&orphan_path).await.is_ok();
    assert!(
        still_exists,
        "REPRO PROVED: empty .compactions returned UNIX_EPOCH and permanently disabled compacted SST GC!"
    );

    job2_db.close().await.unwrap();
    let _ = job1_db.close().await;
}

struct ConcatMergeOperator;

impl MergeOperator for ConcatMergeOperator {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        value: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        let mut out = existing_value.unwrap_or_default().to_vec();
        out.extend_from_slice(&value);
        Ok(Bytes::from(out))
    }
}

/// REPRO 6 (Precedent: RocksDB / Hummock TTL read-vs-compaction consistency;
/// violates SlateDB's own docstrings at `reader.rs:212` & `reader.rs:314`):
///   (A) Neither `Reader::get_key_value_with_options` nor `DbIterator` checks
///       `entry.expire_ts` against the clock (`Reader.mono_clock` is dead code).
///       Expired keys are returned by `Db::get` and `Db::scan` indefinitely until
///       flush/compaction happens to run `RetentionIterator`.
///   (B) With a `MergeOperator`, writing a live `NoExpiry` merge onto an already-
///       expired base value returns `"EXPIRED_BASE+LIVE"` (with poisoned expired
///       `expire_ts`) before compaction, then silently mutates to `"+LIVE"` after
///       compaction rewrites the expired base into a Tombstone.
#[tokio::test]
async fn repro_6_read_path_ignores_ttl_and_merge_resurrects_expired_base() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-ttl-read-and-merge";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let db = Db::builder(db_path, store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(clock.clone())
        .with_merge_operator(Arc::new(ConcatMergeOperator))
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // --- Part A: Expired Put is still returned by BOTH `get()` and `scan()` 10 hours later ---
    db.put_with_options(
        b"ttl_key",
        b"EXPIRED_VAL",
        &DbPutOptions {
            ttl: Ttl::ExpireAfterMillis(1_000),
        },
        &Default::default(),
    )
    .await
    .unwrap();
    db.put_with_options(
        b"mkey",
        b"EXPIRED_BASE",
        &DbPutOptions {
            ttl: Ttl::ExpireAfterMillis(1_000),
        },
        &Default::default(),
    )
    .await
    .unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Advance wall clock by +10 HOURS (36,000x past the 1-second TTL!).
    clock.set(base_ms + 36_000 * 1_000);

    // `Db::get` STILL returns the 10-hour-expired value!
    assert_eq!(
        db.get(b"ttl_key").await.unwrap(),
        Some(Bytes::from_static(b"EXPIRED_VAL")),
        "REPRO 6A PROVED: Db::get() returns TTL-expired key 10 hours past expire_ts!"
    );

    // `Db::scan` ALSO returns the 10-hour-expired value!
    let mut iter = db.scan(b"ttl_key"..=b"ttl_key").await.unwrap();
    let scanned = iter.next().await.unwrap().expect("scan returned expired kv");
    assert_eq!(scanned.value, Bytes::from_static(b"EXPIRED_VAL"));
    assert_eq!(scanned.expire_ts, Some(base_ms + 1_000));

    // --- Part B: MergeOperator resurrects expired base before compaction, then mutates after ---
    db.merge_with_options(
        b"mkey",
        b"+LIVE",
        &MergeOptions { ttl: Ttl::NoExpiry },
        &Default::default(),
    )
    .await
    .unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    let before_compaction = db
        .get_key_value(b"mkey")
        .await
        .unwrap()
        .expect("mkey exists");
    assert_eq!(
        before_compaction.value,
        Bytes::from_static(b"EXPIRED_BASE+LIVE"),
        "REPRO 6B PROVED (before compaction): MergeOperator merged already-expired base into live write!"
    );
    assert_eq!(
        before_compaction.expire_ts,
        Some(base_ms + 1_000),
        "REPRO 6B PROVED: live NoExpiry merge inherited poisoned expired expire_ts from old base!"
    );

    // Trigger compaction of the 2 L0 SSTs so RetentionIterator purges the expired base.
    let admin = AdminBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let mut compactor_opts = CompactorOptions {
        poll_interval: Duration::from_millis(50),
        commit_compacted_interval: Duration::from_millis(50),
        worker: Some(CompactionWorkerOptions {
            compactions_poll_interval: Duration::from_millis(20),
            heartbeat_interval: Duration::from_millis(50),
            ..Default::default()
        }),
        ..Default::default()
    };
    compactor_opts
        .scheduler_options
        .insert("min_compaction_sources".to_string(), "2".to_string());
    let compactor = CompactorBuilder::new(db_path, store.clone())
        .with_options(compactor_opts)
        .with_system_clock(clock.clone())
        .with_merge_operator(Arc::new(ConcatMergeOperator))
        .build();
    let ch = {
        let c = compactor.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };

    let mut compacted = false;
    for _ in 0..100 {
        clock.advance(Duration::from_millis(50)).await;
        if let Ok(Some(m)) = admin.read_manifest(None).await {
            if !m.compacted().is_empty() {
                compacted = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(compacted, "expected compaction to commit SR");
    let _ = compactor.stop().await;
    let _ = ch.await;

    db.refresh_manifest().await.unwrap();
    let after_compaction = db
        .get_key_value(b"mkey")
        .await
        .unwrap()
        .expect("mkey still exists");
    assert_eq!(
        after_compaction.value,
        Bytes::from_static(b"+LIVE"),
        "REPRO 6B PROVED (after compaction): read result silently mutated from EXPIRED_BASE+LIVE -> +LIVE!"
    );
    assert_eq!(after_compaction.expire_ts, None);

    db.close().await.unwrap();
}

/// REPRO 7 (Precedent: Hummock `#15232` / Cobble snapshot isolation vs. TTL purge):
/// `RetentionIterator::apply_expiry` runs unconditionally BEFORE checking
/// `retention_min_seq`. When a live `DbSnapshot` is pinned while a TTL key is
/// still valid, a later compaction rewrites/purges the key even though
/// `entry.seq <= retention_min_seq` — silently mutating the pinned snapshot.
#[tokio::test]
async fn repro_7_ttl_compaction_mutates_live_pinned_snapshot() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-ttl-mutates-snapshot";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let db = Db::builder(db_path, store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // Write `k` at T with 5s TTL (expire_ts = T + 5s) and flush L0 #1.
    db.put_with_options(
        b"k",
        b"ALIVE_AT_SNAPSHOT",
        &DbPutOptions {
            ttl: Ttl::ExpireAfterMillis(5_000),
        },
        &Default::default(),
    )
    .await
    .unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Open a pinned `DbSnapshot` at T + 1s (BEFORE expiry!).
    clock.set(base_ms + 1_000);
    let snap = db.snapshot().unwrap();
    assert_eq!(
        snap.get(b"k").await.unwrap(),
        Some(Bytes::from_static(b"ALIVE_AT_SNAPSHOT")),
        "snapshot sees live value before compaction"
    );

    // Advance clock to T + 20s and flush 2 unrelated L0s (advancing last_l0_clock_tick = T + 20s).
    clock.set(base_ms + 20_000);
    db.put(b"other1", b"1").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db.put(b"other2", b"2").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Run compaction while `snap` is still alive and pinning `recent_snapshot_min_seq`.
    let admin = AdminBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let mut compactor_opts = CompactorOptions {
        poll_interval: Duration::from_millis(50),
        commit_compacted_interval: Duration::from_millis(50),
        worker: Some(CompactionWorkerOptions {
            compactions_poll_interval: Duration::from_millis(20),
            heartbeat_interval: Duration::from_millis(50),
            ..Default::default()
        }),
        ..Default::default()
    };
    compactor_opts
        .scheduler_options
        .insert("min_compaction_sources".to_string(), "3".to_string());
    let compactor = CompactorBuilder::new(db_path, store.clone())
        .with_options(compactor_opts)
        .with_system_clock(clock.clone())
        .build();
    let ch = {
        let c = compactor.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };

    let mut compacted = false;
    for _ in 0..100 {
        clock.advance(Duration::from_millis(50)).await;
        if let Ok(Some(m)) = admin.read_manifest(None).await {
            if !m.compacted().is_empty() {
                compacted = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if !compacted {
        let cs = admin.list_compactions(..).await;
        let m = admin.read_manifest(None).await;
        panic!("expected compaction to commit SR; compactions={cs:?}, manifest={m:?}");
    }
    let _ = compactor.stop().await;
    let _ = ch.await;

    db.refresh_manifest().await.unwrap();

    // The SAME pinned `DbSnapshot` now returns `None` — silently mutated by compaction!
    assert_eq!(
        snap.get(b"k").await.unwrap(),
        None,
        "REPRO 7 PROVED: RetentionIterator::apply_expiry mutated live pinned DbSnapshot from Some -> None!"
    );

    drop(snap);
    db.close().await.unwrap();
}

/// REPRO 8 (Failover clock-skew crash — `clock.rs:45-64` & `batch_write.rs:235`):
/// When a Flink TaskManager fails over to a node whose wall clock lags the previous
/// TM's `last_l0_clock_tick`:
///   1. `Db::open()` succeeds with zero clock-skew validation.
///   2. The first `db.put()` fails with `InvalidClockTick`, fatally terminating
///      the `writer` task and permanently closing the entire `Db` (breaking even
///      subsequent `db.get()` calls).
///   3. `MonotonicClock::now` also sleeps via raw `tokio::time::sleep` instead of
///      `SystemClock::sleep`, stalling the single-threaded batch writer up to 10s.
#[tokio::test]
async fn repro_8_failover_clock_lag_opens_db_then_fatally_kills_writer() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-failover-clock-lag";
    let base_ms: i64 = 1_000_000 * 1_000;

    // TM 1 writes & flushes at T = 1_000_000_000 ms.
    let tm1_clock = Arc::new(MockSystemClock::with_time(base_ms));
    let tm1_db = Db::builder(db_path, store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(tm1_clock)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    tm1_db.put(b"k1", b"v1").await.unwrap();
    tm1_db
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    tm1_db.close().await.unwrap();

    // TM 2 takes over with wall clock lagging by just -5ms (small so raw tokio::time::sleep(10ms)
    // finishes fast; in production a >10s NTP lag stalls the writer 10 full seconds before crashing!).
    let tm2_clock = Arc::new(MockSystemClock::with_time(base_ms - 5));
    let tm2_db = Db::builder(db_path, store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(tm2_clock)
        .with_db_cache_disabled()
        .build()
        .await
        .expect("REPRO 8 PROVED (part 1): Db::open succeeds despite clock lagging last_l0_clock_tick!");

    // Reads work fine right after open...
    assert_eq!(
        tm2_db.get(b"k1").await.unwrap(),
        Some(Bytes::from_static(b"v1"))
    );

    // ...until the VERY FIRST write kills the writer task and permanently closes the DB!
    let put_err = tm2_db
        .put(b"k2", b"v2")
        .await
        .expect_err("expected InvalidClockTick on first write");
    assert!(
        format!("{put_err:?}").contains("invalid clock tick"),
        "expected InvalidClockTick, got: {put_err:?}"
    );

    // Even read-only `get()` now fails permanently because the DB transitioned to closed/errored!
    let get_after_err = tm2_db
        .get(b"k1")
        .await
        .expect_err("REPRO 8 PROVED (part 2): entire Db is permanently closed after writer clock error!");
    assert!(
        format!("{get_after_err:?}").contains("invalid clock tick")
            || format!("{get_after_err:?}").contains("closed"),
        "expected closed/InvalidClockTick error, got: {get_after_err:?}"
    );
}

/// REPRO 9 (`garbage_collector.rs:412` & `manifest_gc.rs:126` & `compactions_gc.rs:133`):
/// Configuring EVERY GC directory option with `dry_run: true` STILL performs
/// irreversible mutations in object storage:
///   (A) `GarbageCollector::run_gc_task` unconditionally runs `remove_expired_checkpoints()`,
///       permanently deleting expired checkpoints from the manifest!
///   (B) `ManifestGcTask::collect` unconditionally advances `/gc/manifest.boundary`
///       BEFORE `maybe_delete_manifests` checks `dry_run`!
#[tokio::test]
async fn repro_9_gc_dry_run_still_deletes_checkpoints_and_advances_boundary() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-gc-dry-run-mutates";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let db = Db::builder(db_path, store.clone())
        .with_settings(minimal_settings())
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // Create 3 manifest versions + a checkpoint with 60s lifetime.
    db.put(b"k1", b"v1").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    let admin = AdminBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let cp1 = admin
        .create_detached_checkpoint(&CheckpointOptions {
            lifetime: Some(Duration::from_secs(60)),
            source: None,
            name: Some("cp-to-audit-only".to_string()),
        })
        .await
        .unwrap();

    db.put(b"k2", b"v2").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db.close().await.unwrap();

    // Advance clock +2 hours (past both checkpoint lifetime & manifest min_age).
    // Note: InMemory object_store uses real Utc::now() for `last_modified`, so set
    // clock far ahead of Utc::now() AND `min_age = 0` so manifest age check triggers cleanly.
    let far_future_ms = chrono::Utc::now().timestamp_millis() + 7_200 * 1_000;
    clock.set(far_future_ms);

    let boundary_path = Path::from(format!("{db_path}/gc/manifest.boundary"));
    assert!(
        store.get(&boundary_path).await.is_err(),
        "boundary file does not exist before dry-run GC"
    );

    // Run GC with `dry_run: true` on EVERY enabled task!
    let gc = GarbageCollectorBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .with_options(GarbageCollectorOptions {
            manifest_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::ZERO,
                dry_run: true,
            }),
            compacted_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::ZERO,
                dry_run: true,
            }),
            wal_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::ZERO,
                dry_run: true,
            }),
            wal_fence_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::ZERO,
                dry_run: true,
            }),
            compactions_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::ZERO,
                dry_run: true,
            }),
            detach_options: None,
            boundary_files_enabled: true,
            ..Default::default()
        })
        .build();
    gc.run_gc_once().await;

    // Proof A: `cp1` was PERMANENTLY DELETED from the manifest despite `dry_run: true`!
    let latest = admin.read_manifest(None).await.unwrap().unwrap();
    assert!(
        !latest.checkpoints().iter().any(|c| c.id == cp1.id),
        "REPRO 9A PROVED: dry_run=true GC still permanently deleted expired checkpoint from manifest!"
    );

    // Proof B: `/gc/manifest.boundary` was PERMANENTLY WRITTEN despite `dry_run: true`!
    let boundary_bytes = store
        .get(&boundary_path)
        .await
        .expect("REPRO 9B PROVED: dry_run=true ManifestGcTask still created/advanced manifest.boundary!")
        .bytes()
        .await
        .unwrap();
    let boundary_id: u64 = std::str::from_utf8(&boundary_bytes)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        boundary_id >= 1,
        "expected boundary >= 1 written during dry_run, got {boundary_id}"
    );
}

/// REPRO 10 (`manifest/store.rs:206` & `db_reader.rs:88` & `garbage_collector/wal_gc.rs:58`):
/// On a WAL-enabled DB (SlateDB's default), `Admin::create_detached_checkpoint()`
/// copies the latest manifest's stale `next_wal_sst_id` without advancing it past
/// already-durable WAL files. Restoring via `DbReaderMode::Checkpoint(cp.id)` then
/// silently omits writes that were ALREADY durably flushed to WAL in object storage!
#[tokio::test]
async fn repro_10_detached_checkpoint_silently_omits_durable_wal_writes() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-detached-cp-omits-wal";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    // Default WAL-enabled DB (no automatic L0 flush yet).
    let settings = Settings {
        flush_interval: None,
        wal_enabled: true,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };
    let db = Db::builder(db_path, store.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // Write `k_durable` and flush WAL to object storage — 100% durable in S3 WAL!
    db.put(b"k_durable", b"already_in_s3_wal").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::Wal,
    })
    .await
    .unwrap();

    // Confirm a fresh `FollowLatest` reader sees `k_durable` from S3 WAL!
    let live_reader = DbReader::builder(db_path, store.clone())
        .with_reader_mode(DbReaderMode::FollowLatest)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    assert_eq!(
        live_reader.get(b"k_durable").await.unwrap(),
        Some(Bytes::from_static(b"already_in_s3_wal")),
        "k_durable is durably persisted in S3 WAL and visible to FollowLatest reader"
    );
    live_reader.close().await.unwrap();

    // External orchestrator creates a detached checkpoint via `Admin::create_detached_checkpoint`.
    let admin = AdminBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let cp = admin
        .create_detached_checkpoint(&CheckpointOptions::default())
        .await
        .unwrap();

    // Restoring from `cp` SILENTLY OMITS `k_durable` because `create_detached_checkpoint`
    // pinned stale `next_wal_sst_id = 1` instead of including WAL #1!
    let cp_reader = DbReader::builder(db_path, store.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(cp.id))
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    assert_eq!(
        cp_reader.get(b"k_durable").await.unwrap(),
        None,
        "REPRO 10 PROVED: detached checkpoint silently omitted durable WAL write!"
    );

    cp_reader.close().await.unwrap();
    db.close().await.unwrap();
}

// =============================================================================
// REPROS 11–20: Additional Verified SlateDB v0.18.1-SNAPSHOT Bugs
// Prioritized by (Data Loss / Silent Correctness Impact) x (Ease of Fix)
// =============================================================================

/// REPRO 11 (`filter_policy.rs:254` & `filter.rs:214`):
/// `BloomFilterPolicy::new(0)` accepts `bits_per_key == 0` with zero validation at
/// construction or `Db::builder().build()`. Writes succeed into the memtable, then on
/// the first L0 flush `filter_size_bytes(..., 0) == 0` → `probes_for_key` hits
/// `% filter_bits` (divide-by-zero!) at `filter.rs:214`, panicking `l0_sst_close` and
/// permanently killing the entire `Db` (`Closed(Panic)`) — losing all unflushed data!
#[tokio::test]
async fn repro_11_zero_bits_per_key_bloom_filter_panics_flush_and_kills_db() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-zero-bits-per-key-bloom";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        min_filter_keys: 0,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    // Unvalidated `bits_per_key = 0` succeeds at Db::builder().build().
    let db = Db::builder(db_path, store.clone())
        .with_settings(settings)
        .with_filter_policies(vec![Arc::new(BloomFilterPolicy::new(0))])
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // Writes succeed while buffered in memtable.
    for i in 0..10u32 {
        let k = format!("key_{i:02}");
        let v = format!("val_{i:02}");
        db.put(k.as_bytes(), v.as_bytes()).await.unwrap();
    }

    // First L0 flush hits divide-by-zero at `filter.rs:214` inside `l0_sst_close`,
    // panicking the background flusher and permanently killing the entire Db!
    let flush_err = db
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .expect_err("BUG REPRODUCED: BloomFilterPolicy::new(0) panicked l0_sst_close on flush");
    let flush_msg = format!("{flush_err:?}");
    assert!(
        flush_msg.contains("divisor of zero") || flush_msg.contains("Panic"),
        "expected divide-by-zero panic from l0_sst_close, got: {flush_msg}"
    );

    // Every subsequent read fails permanently (`Closed(Panic)`) and all 10 keys are lost!
    let get_err = db
        .get(b"key_00")
        .await
        .expect_err("Db must be permanently dead after l0_sst_close divide-by-zero panic");
    let get_msg = format!("{get_err:?}");
    assert!(
        get_msg.contains("Panic") || get_msg.contains("Closed"),
        "expected Closed(Panic) on subsequent get, got: {get_msg}"
    );
}

/// REPRO 12 (`admin.rs:646-710`):
/// `Admin::delete_db(true)` strips checkpoints this DB pinned on its parents
/// (`external_dbs`), but NEVER checks `!manifest.checkpoints().is_empty()` before
/// deleting all objects under `/parent`. Deleting a parent DB while shallow clones
/// still reference its SSTs succeeds and permanently destroys every live clone!
#[tokio::test]
async fn repro_12_delete_db_wipes_parent_ssts_and_destroys_live_clones() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let parent_path = "/repro-delete-parent";
    let clone_path = "/repro-delete-clone";

    let settings = Settings {
        flush_interval: None,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let parent = Db::builder(parent_path, store.clone())
        .with_settings(settings.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    parent
        .put(b"k_shared", b"critical_flink_state")
        .await
        .unwrap();
    parent
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    parent.close().await.unwrap();

    // Create a shallow clone of `/parent` (pins a checkpoint in `/parent`'s manifest).
    let clone_admin = AdminBuilder::new(clone_path, store.clone()).build();
    clone_admin
        .create_clone_builder_from_source(CloneSourceSpec::new(parent_path))
        .build()
        .await
        .unwrap();

    let parent_admin = AdminBuilder::new(parent_path, store.clone()).build();
    let pinned = parent_admin.list_checkpoints(None).await.unwrap();
    assert!(
        !pinned.is_empty(),
        "parent manifest actively pins a checkpoint for the live clone"
    );

    // Clone reads fine before parent deletion.
    let clone_before = Db::builder(clone_path, store.clone())
        .with_settings(settings.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    assert_eq!(
        clone_before.get(b"k_shared").await.unwrap(),
        Some(Bytes::from_static(b"critical_flink_state"))
    );
    clone_before.close().await.unwrap();

    // BUG: `parent_admin.delete_db(true)` ignores active checkpoints and deletes parent SSTs!
    let deleted = parent_admin.delete_db(true).await.unwrap();
    assert!(
        deleted.iter().any(|p| p.contains("compacted/")),
        "delete_db(true) wiped parent compacted SSTs despite active clone checkpoint: {deleted:?}"
    );

    // Opening the live clone and reading `k_shared` now permanently fails with NotFound!
    let clone_after = Db::builder(clone_path, store.clone())
        .with_settings(settings)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    let err = clone_after
        .get(b"k_shared")
        .await
        .expect_err("BUG REPRODUCED: live clone fails permanently after parent delete_db(true)");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("NotFound") || msg.contains("not found") || msg.contains("Object"),
        "expected object-store NotFound on destroyed clone, got: {msg}"
    );
    let _ = clone_after.close().await;
}

/// Counting CompactionFilter that drops every key starting with `pii_`.
struct DropPiiFilter {
    filter_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl CompactionFilter for DropPiiFilter {
    async fn filter(
        &mut self,
        entry: &RowEntry,
    ) -> Result<CompactionFilterDecision, CompactionFilterError> {
        self.filter_calls.fetch_add(1, Ordering::SeqCst);
        if entry.key.starts_with(b"pii_") {
            Ok(CompactionFilterDecision::Drop)
        } else {
            Ok(CompactionFilterDecision::Keep)
        }
    }

    async fn on_compaction_end(&mut self) -> Result<(), CompactionFilterError> {
        Ok(())
    }
}

struct DropPiiFilterSupplier {
    filter_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl CompactionFilterSupplier for DropPiiFilterSupplier {
    async fn create_compaction_filter(
        &self,
        _context: &CompactionJobContext,
    ) -> Result<Box<dyn CompactionFilter>, CompactionFilterError> {
        Ok(Box::new(DropPiiFilter {
            filter_calls: self.filter_calls.clone(),
        }))
    }
}

/// REPRO 13 (`compactor.rs:1512-1525`):
/// `enable_trivial_move: true` (SlateDB's default!) checks ONLY disjoint key ranges
/// (`trivial_move_output`), never whether a `CompactionFilterSupplier` is configured
/// or whether entries have expired TTLs. Moving an L0 SST directly into bottommost
/// SR 0 silently bypasses BOTH `CompactionFilter` drop rules AND `RetentionIterator`
/// TTL purging.
#[tokio::test]
async fn repro_13_trivial_move_bypasses_compaction_filter_and_ttl_expiry() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-trivial-move-bypass";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let settings = Settings {
        flush_interval: None,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db = Db::builder(db_path, store.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // Write a key that CompactionFilter MUST drop (`pii_ssn`) and a key with 10s TTL.
    db.put(b"pii_ssn", b"123-45-6789").await.unwrap();
    db.put_with_options(
        b"ttl_expired",
        b"must_be_purged",
        &DbPutOptions {
            ttl: Ttl::ExpireAfterMillis(10_000),
        },
        &WriteOptions::default(),
    )
    .await
    .unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Advance clock 1 hour past TTL expiry.
    clock.advance(Duration::from_secs(3_600)).await;

    let filter_calls = Arc::new(AtomicUsize::new(0));
    let compactor_opts = CompactorOptions {
        poll_interval: Duration::from_millis(20),
        commit_compacted_interval: Duration::from_millis(20),
        enable_trivial_move: true, // Default in SlateDB!
        worker: Some(CompactionWorkerOptions {
            compactions_poll_interval: Duration::from_millis(20),
            heartbeat_interval: Duration::from_millis(50),
            ..Default::default()
        }),
        scheduler_options: HashMap::from([("min_compaction_sources".to_string(), "99".to_string())]),
        ..Default::default()
    };
    let compactor = CompactorBuilder::new(db_path, store.clone())
        .with_options(compactor_opts)
        .with_system_clock(clock.clone())
        .with_compaction_filter_supplier(Arc::new(DropPiiFilterSupplier {
            filter_calls: filter_calls.clone(),
        }))
        .build();
    let compactor_task = {
        let c = compactor.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Submit compaction of the single L0 SST into bottommost SR 0.
    let admin = AdminBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let manifest_before = admin.read_manifest(None).await.unwrap().unwrap();
    let l0_view_id = manifest_before.l0()[0].id;
    admin
        .submit_compaction(CompactionSpec::new(vec![SourceId::SstView(l0_view_id)], 0))
        .await
        .unwrap();

    // Wait for trivial move to finish (L0 becomes empty and SR 0 appears).
    let mut compacted = false;
    for _ in 0..100 {
        clock.advance(Duration::from_millis(50)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let m = admin.read_manifest(None).await.unwrap().unwrap();
        if m.l0().is_empty() && m.compacted().len() == 1 {
            compacted = true;
            break;
        }
    }
    assert!(compacted, "compaction should complete via trivial move");
    let _ = compactor.stop().await;
    let _ = compactor_task.await;

    // BUG: CompactionFilter was NEVER invoked, and both PII & expired-TTL keys survived in SR 0!
    assert_eq!(
        filter_calls.load(Ordering::SeqCst),
        0,
        "BUG REPRODUCED: trivial move skipped CompactionFilter completely (0 calls)"
    );

    let reader = DbReader::builder(db_path, store.clone())
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    assert_eq!(
        reader.get(b"pii_ssn").await.unwrap(),
        Some(Bytes::from_static(b"123-45-6789")),
        "BUG REPRODUCED: PII key that CompactionFilter drops survived bottommost compaction into SR 0"
    );
    assert_eq!(
        reader.get(b"ttl_expired").await.unwrap(),
        Some(Bytes::from_static(b"must_be_purged")),
        "BUG REPRODUCED: 1-hour-expired TTL key survived bottommost compaction into SR 0"
    );

    reader.close().await.unwrap();
    db.close().await.unwrap();
}

/// REPRO 14 (`admin.rs:646-710`):
/// `Admin::delete_db(true)` never fences an active writer (`writer_epoch`) before
/// deleting manifests and SSTs. A still-open `Db` continues accepting `put()` calls
/// and writes orphaned SSTs back into the deleted prefix after `delete_db(true)` returned!
#[tokio::test]
async fn repro_14_delete_db_does_not_fence_active_writer() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-delete-unfenced-writer";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db = Db::builder(db_path, store.clone())
        .with_settings(settings)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    db.put(b"k1", b"v1").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Admin deletes the entire DB while `db` is still live and active!
    let admin = AdminBuilder::new(db_path, store.clone()).build();
    let deleted = admin.delete_db(true).await.unwrap();
    assert!(!deleted.is_empty());

    // Prefix is completely empty right after delete_db(true).
    let prefix = Path::from(db_path);
    let objects_after_delete: Vec<_> = store
        .list(Some(&prefix))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        objects_after_delete.is_empty(),
        "prefix should be empty immediately after delete_db(true)"
    );

    // BUG: The active writer was NEVER fenced — it accepts a new write and resurrects
    // orphaned SST + manifest objects inside the supposedly deleted prefix!
    db.put(b"k_zombie", b"written_after_delete_db")
        .await
        .expect("BUG REPRODUCED: active writer was not fenced by delete_db(true)");
    let _ = db
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await;

    let zombie_objects: Vec<_> = store
        .list(Some(&prefix))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        !zombie_objects.is_empty(),
        "BUG REPRODUCED: unfenced writer resurrected {} orphaned object(s) under deleted prefix!",
        zombie_objects.len()
    );

    let _ = db.close().await;
}

/// REPRO 15 (`bytes_range.rs:146-149`):
/// `BytesRange::new` asserts `inner.non_empty()`. Public scan APIs (`Db::scan`,
/// `DbSnapshot::scan`) panic the entire process (`"Range must be non-empty"`)
/// instead of returning an empty iterator or `Err(Invalid)`.
#[tokio::test]
async fn repro_15_empty_range_scan_panics_process() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-empty-range-panic";

    let settings = Settings {
        flush_interval: None,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db = Arc::new(
        Db::builder(db_path, store.clone())
            .with_settings(settings)
            .with_db_cache_disabled()
            .build()
            .await
            .unwrap(),
    );
    db.put(b"k", b"v").await.unwrap();

    // Case 1: equal exclusive end `b"k"..b"k"` panics!
    let db1 = db.clone();
    let j1 = tokio::spawn(async move {
        let _ = db1.scan(b"k"..b"k").await;
    })
    .await
    .expect_err("BUG REPRODUCED: db.scan(b\"k\"..b\"k\") panicked");
    assert!(j1.is_panic(), "expected panic on empty range");

    // Case 2: inverted range `b"z"..b"a"` panics!
    let db2 = db.clone();
    let j2 = tokio::spawn(async move {
        let _ = db2.scan(b"z"..b"a").await;
    })
    .await
    .expect_err("BUG REPRODUCED: db.scan(b\"z\"..b\"a\") panicked");
    assert!(j2.is_panic(), "expected panic on inverted range");

    // Case 3: snapshot scan on empty range panics!
    let snap = db.snapshot().unwrap();
    let j3 = tokio::spawn(async move {
        let _ = snap.scan(b"k"..b"k").await;
    })
    .await
    .expect_err("BUG REPRODUCED: snapshot.scan(b\"k\"..b\"k\") panicked");
    assert!(j3.is_panic(), "expected panic on snapshot empty range");

    db.close().await.unwrap();
}

/// REPRO 16 (`config.rs:597-609`):
/// `PutOptions::checked_expire_ts` comments `// for overflow, we will just assume no TTL`
/// and checks `if expire_ts < now_millis`, but computes `now_millis + (ttl_millis as i64)`
/// using raw `+` instead of `checked_add`. Passing `Ttl::ExpireAfterMillis(i64::MAX as u64)`
/// triggers an integer-overflow panic inside the single-threaded `writer` background task,
/// permanently killing the entire `Db` instance (even subsequent reads fail!).
#[tokio::test]
async fn repro_16_ttl_overflow_panics_writer_and_kills_db() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-ttl-overflow-kills-db";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let settings = Settings {
        flush_interval: None,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db = Db::builder(db_path, store.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    db.put(b"k_healthy", b"alive").await.unwrap();
    assert_eq!(
        db.get(b"k_healthy").await.unwrap(),
        Some(Bytes::from_static(b"alive"))
    );

    // Trigger `now_millis + (i64::MAX as i64)` overflow inside `checked_expire_ts` on the writer task!
    let put_err = db
        .put_with_options(
            b"k_overflow",
            b"boom",
            &DbPutOptions {
                ttl: Ttl::ExpireAfterMillis(i64::MAX as u64),
            },
            &WriteOptions::default(),
        )
        .await
        .expect_err("BUG REPRODUCED: Ttl::ExpireAfterMillis(i64::MAX) panicked the writer task!");
    let err_msg = format!("{put_err:?}");
    assert!(
        err_msg.contains("read channel error")
            || err_msg.contains("RecvError")
            || err_msg.contains("panic")
            || err_msg.contains("Panic")
            || err_msg.contains("Closed"),
        "expected writer panic / dropped channel error, got: {err_msg}"
    );

    // Give the runtime a tick for the writer panic to propagate into Db closed_result.
    tokio::time::sleep(Duration::from_millis(20)).await;

    // The entire Db is now permanently dead — even reading the earlier healthy key fails!
    let get_err = db
        .get(b"k_healthy")
        .await
        .expect_err("BUG REPRODUCED: entire Db is permanently dead after single TTL overflow put");
    let get_msg = format!("{get_err:?}");
    assert!(
        get_msg.contains("Closed") || get_msg.contains("panic") || get_msg.contains("Panic"),
        "expected Closed(Panic) error on subsequent get, got: {get_msg}"
    );
}

/// ObjectStore wrapper that deletes a target `.compactions` object the moment
/// `list()` observes it, simulating concurrent `CompactionsGcTask` deletion between
/// `CompactionsStore::list_compactions` and `CompactionsStore::read_compactions`.
#[derive(Debug)]
struct DeleteCompactionOnListStore {
    inner: Arc<dyn ObjectStore>,
    delete_once: AtomicBool,
    target_suffix: String,
}

impl std::fmt::Display for DeleteCompactionOnListStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DeleteCompactionOnListStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for DeleteCompactionOnListStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let items_stream = self.inner.list(prefix);
        let inner = self.inner.clone();
        let should_delete = self.delete_once.swap(false, Ordering::SeqCst);
        let target_suffix = self.target_suffix.clone();
        Box::pin(
            futures::stream::once(async move {
                let items: Vec<_> = items_stream.collect().await;
                if should_delete {
                    for item in &items {
                        if let Ok(meta) = item {
                            if meta.location.as_ref().ends_with(&target_suffix) {
                                let _ = inner.delete(&meta.location).await;
                            }
                        }
                    }
                }
                futures::stream::iter(items)
            })
            .flatten(),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// REPRO 17 (`admin.rs:254-272`):
/// `Admin::list_compactions` calls `read_compactions(metadata.id)` instead of
/// `try_read_compactions` (missing the concurrent-GC tolerance fix applied to
/// `Admin::list_manifests` at `admin.rs:124-142`). When GC removes an older
/// `.compactions` file between `list_compactions` and `read_compactions`, the entire
/// listing crashes with unhandled `NotFound`.
#[tokio::test]
async fn repro_17_admin_list_compactions_crashes_on_concurrent_gc() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-list-compactions-gc-race";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let settings = Settings {
        flush_interval: None,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };
    let db = Db::builder(db_path, inner.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    db.put(b"k1", b"v1").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db.close().await.unwrap();

    // Start a compactor briefly so `00000000000000000001.compactions` is initialized.
    let compactor = CompactorBuilder::new(db_path, inner.clone())
        .with_options(CompactorOptions {
            poll_interval: Duration::from_millis(20),
            commit_compacted_interval: Duration::from_millis(20),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                heartbeat_interval: Duration::from_millis(50),
                ..Default::default()
            }),
            scheduler_options: HashMap::from([(
                "min_compaction_sources".to_string(),
                "99".to_string(),
            )]),
            ..Default::default()
        })
        .with_system_clock(clock.clone())
        .build();
    let compactor_task = {
        let c = compactor.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;

    let admin_direct = AdminBuilder::new(db_path, inner.clone())
        .with_system_clock(clock.clone())
        .build();
    let m = admin_direct.read_manifest(None).await.unwrap().unwrap();
    let l0_view_id = m.l0()[0].id;
    admin_direct
        .submit_compaction(CompactionSpec::new(vec![SourceId::SstView(l0_view_id)], 0))
        .await
        .unwrap();
    let _ = compactor.stop().await;
    let _ = compactor_task.await;

    let listed = admin_direct.list_compactions(..).await.unwrap();
    assert!(
        !listed.is_empty(),
        "expected at least one .compactions file before GC race"
    );
    let target_id = listed[0].id();
    let target_suffix = format!("{target_id:020}.compactions");

    // Wrap object store so `list()` deletes that exact .compactions file immediately
    // before `Admin::list_compactions` issues `read_compactions(metadata.id)`.
    let racing_store: Arc<dyn ObjectStore> = Arc::new(DeleteCompactionOnListStore {
        inner: inner.clone(),
        delete_once: AtomicBool::new(true),
        target_suffix,
    });
    let racing_admin = AdminBuilder::new(db_path, racing_store)
        .with_system_clock(clock)
        .build();

    let err = racing_admin
        .list_compactions(..)
        .await
        .expect_err("BUG REPRODUCED: Admin::list_compactions crashed on concurrently GC'd file");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("NotFound")
            || msg.contains("not found")
            || msg.contains("Missing")
            || msg.contains("Data"),
        "expected missing/not-found error from read_compactions, got: {msg}"
    );
}

/// Custom FilterPolicy that records how many times its filter was decoded & probed.
#[derive(Clone)]
struct CountingCustomFilterPolicy {
    decode_count: Arc<AtomicUsize>,
    probe_count: Arc<AtomicUsize>,
}

struct CountingCustomFilterBuilder;

impl FilterBuilder for CountingCustomFilterBuilder {
    fn add_entry(&mut self, _entry: &RowEntry) {}
    fn build(&mut self) -> Arc<dyn Filter> {
        Arc::new(CountingCustomFilter {
            probe_count: Arc::new(AtomicUsize::new(0)),
        })
    }
}

struct CountingCustomFilter {
    probe_count: Arc<AtomicUsize>,
}

impl Filter for CountingCustomFilter {
    fn might_match(&self, _query: &FilterQuery) -> bool {
        self.probe_count.fetch_add(1, Ordering::SeqCst);
        true
    }

    fn encode(&self, writer: &mut dyn BufMut) {
        writer.put_u8(0xAB);
    }

    fn size(&self) -> usize {
        1
    }

    fn clamp_allocated_size(&self) -> Arc<dyn Filter> {
        Arc::new(CountingCustomFilter {
            probe_count: self.probe_count.clone(),
        })
    }
}

impl FilterPolicy for CountingCustomFilterPolicy {
    fn name(&self) -> &str {
        "custom_flink_prefix_filter"
    }

    fn builder(&self) -> Box<dyn FilterBuilder> {
        Box::new(CountingCustomFilterBuilder)
    }

    fn decode(&self, _data: &[u8]) -> Arc<dyn Filter> {
        self.decode_count.fetch_add(1, Ordering::SeqCst);
        Arc::new(CountingCustomFilter {
            probe_count: self.probe_count.clone(),
        })
    }

    fn estimate_size(&self, _num_keys: usize) -> usize {
        1
    }
}

/// REPRO 18 (`admin.rs:433-495` & `db/builder.rs:1381-1391`):
/// `AdminBuilder` exposes `with_merge_operator`, `with_compaction_filter_supplier`,
/// and `with_block_transformer`, but omits `with_filter_policies` (and SST block
/// size/alignment). Running a standalone compactor via `Admin::run_compactor_with_options`
/// silently strips all custom & prefix filter sub-blocks when rewriting SSTs!
#[tokio::test]
async fn repro_18_admin_compactor_silently_strips_custom_and_prefix_filters() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-admin-compactor-strips-filters";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let decode_count = Arc::new(AtomicUsize::new(0));
    let probe_count = Arc::new(AtomicUsize::new(0));
    let custom_policy = Arc::new(CountingCustomFilterPolicy {
        decode_count: decode_count.clone(),
        probe_count: probe_count.clone(),
    });

    let settings = Settings {
        flush_interval: None,
        min_filter_keys: 0,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    // Write 2 overlapping L0 SSTs with `custom_flink_prefix_filter` enabled so compaction
    // MUST rewrite them (cannot trivial-move overlapping SSTs).
    let db = Db::builder(db_path, store.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_filter_policies(vec![custom_policy.clone()])
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    db.put(b"k1", b"v1").await.unwrap();
    db.put(b"k3", b"v3").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    db.put(b"k2", b"v2").await.unwrap();
    db.put(b"k3", b"v3_updated").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db.close().await.unwrap();

    // Before compaction: reader decodes and probes our custom filter on L0 SSTs.
    // Use `k2_missing` which lies strictly within `[k1, k3]` so range pruning does not skip the SST.
    let reader_before = DbReader::builder(db_path, store.clone())
        .with_system_clock(clock.clone())
        .with_filter_policies(vec![custom_policy.clone()])
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    assert_eq!(reader_before.get(b"k2_missing").await.unwrap(), None);
    assert!(
        decode_count.load(Ordering::SeqCst) >= 1 && probe_count.load(Ordering::SeqCst) >= 1,
        "custom filter must be present and probed on L0 SSTs before compaction"
    );
    reader_before.close().await.unwrap();

    // Run standalone compactor via `Admin` — note `AdminBuilder` has NO `with_filter_policies`!
    let admin = AdminBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let m_before = admin.read_manifest(None).await.unwrap().unwrap();
    let l0_sources: Vec<SourceId> = m_before
        .l0()
        .iter()
        .map(|v| SourceId::SstView(v.id))
        .collect();
    assert_eq!(l0_sources.len(), 2);

    let cancel = CancellationToken::new();
    let cancel_bg = cancel.clone();
    let admin_bg = AdminBuilder::new(db_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let compactor_task = tokio::spawn(async move {
        let opts = CompactorOptions {
            poll_interval: Duration::from_millis(20),
            commit_compacted_interval: Duration::from_millis(20),
            enable_trivial_move: false,
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                heartbeat_interval: Duration::from_millis(50),
                ..Default::default()
            }),
            scheduler_options: HashMap::from([(
                "min_compaction_sources".to_string(),
                "99".to_string(),
            )]),
            ..Default::default()
        };
        admin_bg.run_compactor_with_options(cancel_bg, opts).await
    });

    // Give compactor a moment to start, then submit L0 -> SR 0 compaction.
    tokio::time::sleep(Duration::from_millis(30)).await;
    admin
        .submit_compaction(CompactionSpec::new(l0_sources, 0))
        .await
        .unwrap();

    let mut compacted = false;
    for _ in 0..100 {
        clock.advance(Duration::from_millis(50)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let m = admin.read_manifest(None).await.unwrap().unwrap();
        if m.l0().is_empty() && m.compacted().len() == 1 {
            compacted = true;
            break;
        }
    }
    cancel.cancel();
    let _ = compactor_task.await;
    assert!(compacted, "standalone Admin compactor should finish L0 -> SR 0");

    // Reset counters and read the compacted SR 0 SST with the exact same FilterPolicy.
    decode_count.store(0, Ordering::SeqCst);
    probe_count.store(0, Ordering::SeqCst);
    let reader_after = DbReader::builder(db_path, store.clone())
        .with_system_clock(clock.clone())
        .with_filter_policies(vec![custom_policy.clone()])
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    assert_eq!(reader_after.get(b"k2_missing").await.unwrap(), None);

    // BUG: `Admin::run_compactor` silently stripped `custom_flink_prefix_filter`!
    assert_eq!(
        decode_count.load(Ordering::SeqCst),
        0,
        "BUG REPRODUCED: Admin compactor stripped custom FilterPolicy (0 decodes on compacted SR 0)"
    );
    assert_eq!(
        probe_count.load(Ordering::SeqCst),
        0,
        "BUG REPRODUCED: Admin compactor stripped custom FilterPolicy (0 probes on compacted SR 0)"
    );

    reader_after.close().await.unwrap();
}

/// ObjectStore wrapper that counts `get_range` / `get_opts` calls on compacted SSTs
/// to verify whether `Db::warm_sst` actually cached all views of a split/projected SST.
#[derive(Debug)]
struct CountingReadStore {
    inner: Arc<dyn ObjectStore>,
    sst_reads: Arc<AtomicUsize>,
}

impl std::fmt::Display for CountingReadStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingReadStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingReadStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if location.as_ref().contains("/compacted/") {
            self.sst_reads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// REPRO 19 (`db_cache_manager.rs:19-62`):
/// `warm_sst_impl` uses `.find(|v| v.sst.id == *sst_id)` assuming each physical SST ID
/// appears in at most one view. After Flink scale-up (1→2 projected clones) and scale-down
/// (2→1 union), ONE physical parent SST appears in TWO manifest views with disjoint
/// `visible_range`s (`[a..b)` and `[m..n)`). `Db::warm_sst(sst_id, &[CacheTarget::data(..)])`
/// warms ONLY the first view and silently skips the second view, causing cold S3 cache misses!
#[tokio::test]
async fn repro_19_warm_sst_skips_additional_views_of_split_sst() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let parent_path = "/repro-warm-parent";
    let branch_a = "/repro-warm-branch-a";
    let branch_b = "/repro-warm-branch-b";
    let union_path = "/repro-warm-union";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    // Build 1 parent SST with 1 KiB blocks so `a_*` keys and `m_*` keys live in distinct data blocks.
    let parent = Db::builder(parent_path, inner.clone())
        .with_settings(settings.clone())
        .with_sst_block_size(SstBlockSize::Block1Kib)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    let payload = vec![b'X'; 300];
    for i in 0..10u32 {
        parent
            .put(format!("a_{i:02}").as_bytes(), &payload)
            .await
            .unwrap();
    }
    for i in 0..10u32 {
        parent
            .put(format!("m_{i:02}").as_bytes(), &payload)
            .await
            .unwrap();
    }
    parent
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    let parent_sst_id = parent.manifest().l0()[0].sst.id;
    parent.close().await.unwrap();

    // Scale-up: create two disjoint projected clones referencing the SAME parent SST.
    AdminBuilder::new(branch_a, inner.clone())
        .build()
        .create_clone_builder_from_source(CloneSourceSpec::new(parent_path).with_projection_range(
            (
                Bound::Included(Bytes::from_static(b"a")),
                Bound::Excluded(Bytes::from_static(b"b")),
            ),
        ))
        .build()
        .await
        .unwrap();

    AdminBuilder::new(branch_b, inner.clone())
        .build()
        .create_clone_builder_from_source(CloneSourceSpec::new(parent_path).with_projection_range(
            (
                Bound::Included(Bytes::from_static(b"m")),
                Bound::Excluded(Bytes::from_static(b"n")),
            ),
        ))
        .build()
        .await
        .unwrap();

    // Scale-down: union branch_a + branch_b into one DB. Its manifest now holds TWO views of `parent_sst_id`!
    AdminBuilder::new(union_path, inner.clone())
        .build()
        .create_clone_builder_from_source(CloneSourceSpec::new(branch_a).with_projection_range((
            Bound::Included(Bytes::from_static(b"a")),
            Bound::Excluded(Bytes::from_static(b"b")),
        )))
        .with_source(CloneSourceSpec::new(branch_b).with_projection_range((
            Bound::Included(Bytes::from_static(b"m")),
            Bound::Excluded(Bytes::from_static(b"n")),
        )))
        .build()
        .await
        .unwrap();

    let sst_reads = Arc::new(AtomicUsize::new(0));
    let counting_store: Arc<dyn ObjectStore> = Arc::new(CountingReadStore {
        inner: inner.clone(),
        sst_reads: sst_reads.clone(),
    });
    let cache = Arc::new(FoyerCache::new());

    let union_db = Db::builder(union_path, counting_store)
        .with_settings(settings)
        .with_db_cache(cache, 1)
        .build()
        .await
        .unwrap();

    // Verify the union manifest indeed has 2 views pointing at the exact same physical `parent_sst_id`.
    let matching_views = union_db
        .manifest()
        .l0()
        .iter()
        .filter(|v| v.sst.id == parent_sst_id)
        .count();
    assert_eq!(
        matching_views, 2,
        "union manifest should have 2 disjoint views referencing the same physical SST"
    );

    // Warm ALL data blocks, index, and filters of `parent_sst_id`.
    union_db
        .warm_sst(
            parent_sst_id,
            &[
                CacheTarget::data::<&[u8], _>(..),
                CacheTarget::Index,
                CacheTarget::Filters,
            ],
        )
        .await
        .unwrap();

    // Reset S3 read counter after warming.
    sst_reads.store(0, Ordering::SeqCst);

    // Reading from the FIRST view (`a_00`) hits the warmed cache (0 object-store reads!).
    assert_eq!(
        union_db.get(b"a_00").await.unwrap(),
        Some(Bytes::from(payload.clone()))
    );
    let reads_first_view = sst_reads.load(Ordering::SeqCst);

    // Reading from the tail of the SECOND view (`m_09`, guaranteed in a separate data block
    // that does not overlap `[a..b)`) misses the cache and hits S3!
    sst_reads.store(0, Ordering::SeqCst);
    assert_eq!(
        union_db.get(b"m_09").await.unwrap(),
        Some(Bytes::from(payload))
    );
    let reads_second_view = sst_reads.load(Ordering::SeqCst);

    // Exactly ONE of the two views is warmed (0 S3 reads) and the OTHER view misses (>0 S3 reads)!
    assert!(
        (reads_first_view == 0 && reads_second_view > 0)
            || (reads_first_view > 0 && reads_second_view == 0),
        "BUG REPRODUCED: warm_sst only warmed one of two views of parent_sst_id (first_view_reads={reads_first_view}, second_view_reads={reads_second_view})"
    );

    union_db.close().await.unwrap();
}

/// REPRO 20 (`manifest/mod.rs:1532-1565` & `admin.rs:607-625`):
/// Two compact metadata/admin bugs:
/// (A) `Manifest::cloned_from_union` constructs an empty `ManifestCore::new()`, wiping all
///     `SequenceTracker` history so `get_timestamp_for_sequence` returns `None` after union.
/// (B) `Admin::delete_checkpoint(nonexistent_id)` unconditionally returns `Ok(Some(dirty))`,
///     writing a brand-new manifest version on every no-op call (unlike `StoredManifest::delete_checkpoint`).
#[tokio::test]
async fn repro_20_union_wipes_sequence_tracker_and_delete_checkpoint_churns_manifests() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let src_a = "/repro-union-seq-a";
    let src_b = "/repro-union-seq-b";
    let union_path = "/repro-union-seq-merged";
    let base_ms: i64 = 1_700_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    // Populate `src_a` across two 120s-apart ticks so SequenceTracker records entries.
    let db_a = Db::builder(src_a, store.clone())
        .with_settings(settings.clone())
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    db_a.put(b"a1", b"v1").await.unwrap();
    clock.advance(Duration::from_secs(120)).await;
    db_a.put(b"a2", b"v2").await.unwrap();
    db_a.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db_a.close().await.unwrap();

    // Populate `src_b` with disjoint keys.
    let db_b = Db::builder(src_b, store.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    db_b.put(b"m1", b"v1").await.unwrap();
    db_b.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db_b.close().await.unwrap();

    let admin_a = AdminBuilder::new(src_a, store.clone())
        .with_system_clock(clock.clone())
        .build();
    let admin_b = AdminBuilder::new(src_b, store.clone())
        .with_system_clock(clock.clone())
        .build();

    // Confirm `src_a` HAS populated SequenceTracker timestamps before union.
    assert!(
        admin_a
            .get_timestamp_for_sequence(1, false)
            .await
            .unwrap()
            .is_some(),
        "src_a should have SequenceTracker history before union"
    );

    // Part A: Create union DB from `src_a` + `src_b`.
    let admin_union = AdminBuilder::new(union_path, store.clone())
        .with_system_clock(clock.clone())
        .build();
    admin_union
        .create_clone_builder_from_source(CloneSourceSpec::new(src_a).with_projection_range((
            Bound::Included(Bytes::from_static(b"a")),
            Bound::Excluded(Bytes::from_static(b"g")),
        )))
        .with_source(CloneSourceSpec::new(src_b).with_projection_range((
            Bound::Included(Bytes::from_static(b"m")),
            Bound::Excluded(Bytes::from_static(b"z")),
        )))
        .with_system_clock(clock.clone())
        .build()
        .await
        .unwrap();

    // BUG A: Union wiped all SequenceTracker history!
    assert_eq!(
        admin_union
            .get_timestamp_for_sequence(1, false)
            .await
            .unwrap(),
        None,
        "BUG REPRODUCED (A): Manifest::cloned_from_union wiped all SequenceTracker history"
    );

    // Part B: Calling `admin_a.delete_checkpoint(nonexistent_uuid)` 3 times writes 3 new manifests!
    let other_cp = admin_b
        .create_detached_checkpoint(&CheckpointOptions::default())
        .await
        .unwrap();
    let manifest_id_before = admin_a.read_manifest(None).await.unwrap().unwrap().id();
    for _ in 0..3 {
        admin_a.delete_checkpoint(other_cp.id).await.unwrap();
    }
    let manifest_id_after = admin_a.read_manifest(None).await.unwrap().unwrap().id();
    assert_eq!(
        manifest_id_after,
        manifest_id_before + 3,
        "BUG REPRODUCED (B): delete_checkpoint on nonexistent ID wrote 3 redundant manifests ({manifest_id_before} -> {manifest_id_after})"
    );
}

// =============================================================================
// REPROS 21–31: Deep Subsystem Audit — 11 Additional Critical/High Engine Bugs
// (Strict zero-fake-bug bar: every bug violates SlateDB invariants/contracts)
// =============================================================================

/// REPRO 21 (`merge_operator.rs:387-390`):
/// `MergeOperatorIterator::seek()` unconditionally clears `self.buffered_entry = None`
/// even when the buffered entry's key is `>= next_key` (and `self.delegate` has already
/// advanced past it!). Calling `iter.seek(b"k2")` right after reading a merge-only key
/// `k1` silently causes:
///   (A) Silent key loss: `k2` vanishes completely (`iter.next()` jumps to `k3`!).
///   (B) Silent ListState value corruption: `k2`'s newest merge operand (`"delta"`) is
///       dropped from `buffered_entry`, returning stale `"base"` instead of `"base+delta"`!
#[tokio::test]
async fn repro_21_merge_operator_seek_drops_buffered_key_and_corrupts_value() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let settings = Settings {
        flush_interval: None,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    // Case A: Silent key loss (`k2` vanishes completely on `seek(b"k2")`).
    {
        let db = Db::builder("/repro-merge-seek-loss", store.clone())
            .with_settings(settings.clone())
            .with_merge_operator(Arc::new(ConcatMergeOperator))
            .with_db_cache_disabled()
            .build()
            .await
            .unwrap();
        db.merge(b"k1", b"m1").await.unwrap();
        db.put(b"k2", b"v2").await.unwrap();
        db.put(b"k3", b"v3").await.unwrap();

        let mut iter = db.scan(..).await.unwrap();
        let first = iter.next().await.unwrap().unwrap();
        assert_eq!(first.key.as_ref(), b"k1");
        assert_eq!(first.value.as_ref(), b"m1");

        // Seeking to `k2` drops `buffered_entry` (which held `k2`); delegate is already at `k3`!
        iter.seek(b"k2").await.unwrap();
        let second = iter.next().await.unwrap().unwrap();
        assert_eq!(
            second.key.as_ref(),
            b"k3",
            "BUG REPRODUCED (A): MergeOperatorIterator::seek(b\"k2\") silently dropped key `k2`!"
        );
        db.close().await.unwrap();
    }

    // Case B: Silent ListState value corruption (newest merge operand dropped!).
    {
        let db = Db::builder("/repro-merge-seek-corrupt", store.clone())
            .with_settings(settings)
            .with_merge_operator(Arc::new(ConcatMergeOperator))
            .with_db_cache_disabled()
            .build()
            .await
            .unwrap();
        db.merge(b"k1", b"m1").await.unwrap();
        db.put(b"k2", b"base").await.unwrap();
        db.merge(b"k2", b"delta").await.unwrap();

        // Sanity check: direct get returns full merged value `"basedelta"`.
        assert_eq!(
            db.get(b"k2").await.unwrap(),
            Some(Bytes::from_static(b"basedelta"))
        );

        let mut iter = db.scan(..).await.unwrap();
        let first = iter.next().await.unwrap().unwrap();
        assert_eq!(first.key.as_ref(), b"k1");

        // `seek(b"k2")` drops `("k2", Merge("delta"))` from `buffered_entry`, leaving only `("k2", Value("base"))`!
        iter.seek(b"k2").await.unwrap();
        let second = iter.next().await.unwrap().unwrap();
        assert_eq!(second.key.as_ref(), b"k2");
        assert_eq!(
            second.value.as_ref(),
            b"base",
            "BUG REPRODUCED (B): MergeOperatorIterator::seek(b\"k2\") silently dropped merge operand `delta`!"
        );
        db.close().await.unwrap();
    }
}

/// REPRO 22 (`clone.rs:319-335` & `manifest/mod.rs:163-167`):
/// When both `CloneSourceSpec::with_projection_range` and `CloneBuilder::with_projection_range`
/// are specified and their intersection is empty, `BytesRange::intersect` returns `None`,
/// which `build_source` passes as `ProjectionConfig { global_range: None }`. `is_noop()` then
/// returns `true` and skips projection entirely — silently cloning 100% of the source DB
/// (including keys outside BOTH ranges)!
#[tokio::test]
async fn repro_22_disjoint_projection_range_silently_clones_entire_source_db() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let parent_path = "/repro-disjoint-proj-parent";
    let clone_path = "/repro-disjoint-proj-clone";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let parent = Db::builder(parent_path, store.clone())
        .with_settings(settings.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    parent.put(b"a1", b"in_source_range_only").await.unwrap();
    parent.put(b"p1", b"in_global_range_only").await.unwrap();
    parent.put(b"z9", b"outside_BOTH_ranges").await.unwrap();
    parent
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    parent.close().await.unwrap();

    // Source range `[a..m)` intersected with global range `[n..z)` is EMPTY!
    AdminBuilder::new(clone_path, store.clone())
        .build()
        .create_clone_builder_from_source(
            CloneSourceSpec::new(parent_path).with_projection_range((
                Bound::Included(Bytes::from_static(b"a")),
                Bound::Excluded(Bytes::from_static(b"m")),
            )),
        )
        .with_projection_range(Some((
            Bound::Included(Bytes::from_static(b"n")),
            Bound::Excluded(Bytes::from_static(b"z")),
        )))
        .build()
        .await
        .unwrap();

    let clone = Db::builder(clone_path, store.clone())
        .with_settings(settings)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // BUG: Every single key — including `z9` which is outside BOTH `[a..m)` and `[n..z)` — leaked into the clone!
    assert_eq!(
        clone.get(b"a1").await.unwrap(),
        Some(Bytes::from_static(b"in_source_range_only")),
        "BUG REPRODUCED: disjoint projection silently cloned unprojected key `a1`"
    );
    assert_eq!(
        clone.get(b"z9").await.unwrap(),
        Some(Bytes::from_static(b"outside_BOTH_ranges")),
        "BUG REPRODUCED: disjoint projection silently leaked key `z9` outside BOTH ranges!"
    );

    clone.close().await.unwrap();
}

/// REPRO 23 (`compactor.rs:1326-1340` & `size_tiered_compaction.rs:274-328`):
/// `validate_compaction` checks only destination claims (`has_destination_claim`), never
/// source overlap across in-flight compactions. Two concurrent jobs:
///   - `J1`: `[SR(3), SR(2)] -> SR(2)`
///   - `J2`: `[SR(2), SR(1)] -> SR(1)`
/// both pass validation because destinations `2 != 1`. When `J1` commits first (reusing
/// ID `2` for `SR(2)_new`), `J2` STILL passes final validation against `[SR(2)_new, SR(1)]`
/// and replaces both with `SR(1)_new` — silently ERASING all of `SR(3)`'s keys and rolling
/// back `k` from `"v3"` to `"v2"`!
#[tokio::test]
async fn repro_23_concurrent_overlapping_compactions_erase_sr_and_rollback_state() {
    let raw_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-concurrent-sr-overlap-loss";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db = Db::builder(db_path, raw_store.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    let admin = AdminBuilder::new(db_path, raw_store.clone())
        .with_system_clock(clock.clone())
        .build();

    // Start a coordinator with an embedded worker just to seed SR(1), SR(2), SR(3) cleanly.
    let setup_compactor = CompactorBuilder::new(db_path, raw_store.clone())
        .with_options(CompactorOptions {
            poll_interval: Duration::from_millis(20),
            commit_compacted_interval: Duration::from_millis(20),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                heartbeat_interval: Duration::from_millis(50),
                ..Default::default()
            }),
            scheduler_options: HashMap::from([(
                "min_compaction_sources".to_string(),
                "99".to_string(),
            )]),
            ..Default::default()
        })
        .with_system_clock(clock.clone())
        .build();
    let setup_task = {
        let c = setup_compactor.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Seed SR(1) = {k: "v1"}, SR(2) = {k: "v2"}, SR(3) = {k: "v3", only_in_sr3: "alive"}.
    for (dst, entries) in [
        (1u32, vec![(b"k".as_slice(), b"v1".as_slice())]),
        (2u32, vec![(b"k".as_slice(), b"v2".as_slice())]),
        (
            3u32,
            vec![
                (b"k".as_slice(), b"v3".as_slice()),
                (b"only_in_sr3".as_slice(), b"alive".as_slice()),
            ],
        ),
    ] {
        for (k, v) in entries {
            db.put(k, v).await.unwrap();
        }
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
        let m = admin.read_manifest(None).await.unwrap().unwrap();
        let l0_id = m.l0()[0].id;
        admin
            .submit_compaction(CompactionSpec::new(vec![SourceId::SstView(l0_id)], dst))
            .await
            .unwrap();
        let mut done = false;
        for _ in 0..100 {
            clock.advance(Duration::from_millis(50)).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            let cur = admin.read_manifest(None).await.unwrap().unwrap();
            if cur.l0().is_empty() && cur.compacted().iter().any(|sr| sr.id == dst) {
                done = true;
                break;
            }
        }
        assert!(done, "failed to seed SR({dst})");
    }
    let _ = setup_compactor.stop().await;
    let _ = setup_task.await;
    db.close().await.unwrap();

    // Confirm initial manifest has [SR(3), SR(2), SR(1)] and both keys are latest.
    let m_init = admin.read_manifest(None).await.unwrap().unwrap();
    let sr_ids: Vec<u32> = m_init.compacted().iter().map(|sr| sr.id).collect();
    assert_eq!(sr_ids, vec![3, 2, 1]);

    // Start coordinator (worker: None, max_concurrent_compactions: 4).
    let coord = CompactorBuilder::new(db_path, raw_store.clone())
        .with_options(CompactorOptions {
            poll_interval: Duration::from_millis(20),
            commit_compacted_interval: Duration::from_millis(20),
            max_concurrent_compactions: 4,
            worker: None,
            scheduler_options: HashMap::from([(
                "min_compaction_sources".to_string(),
                "99".to_string(),
            )]),
            ..Default::default()
        })
        .with_system_clock(clock.clone())
        .build();
    let coord_task = {
        let c = coord.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Submit J2 = [SR(2), SR(1)] -> SR(1) FIRST and let hooked W2 claim & upload SR(1)_new,
    // pausing right before W2 commits Compacted!
    let hooked_store = Arc::new(HookOnCompactedWriteStore::new(raw_store.clone()));
    hooked_store.arm();
    let w2 = Arc::new(
        CompactionWorkerBuilder::new(db_path, hooked_store.clone() as Arc<dyn ObjectStore>)
            .with_options(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                heartbeat_interval: Duration::from_millis(50),
                ..Default::default()
            })
            .with_system_clock(clock.clone())
            .build()
            .await
            .unwrap(),
    );
    let w2_task = {
        let w = w2.clone();
        tokio::spawn(async move {
            let _ = w.run().await;
        })
    };

    admin
        .submit_compaction(CompactionSpec::new(
            vec![SourceId::SortedRun(2), SourceId::SortedRun(1)],
            1,
        ))
        .await
        .unwrap();

    // Advance clock until W2 has read initial [SR(3), SR(2), SR(1)] and uploaded SR(1)_new (paused!).
    let w2_wait = hooked_store.wait_for_sst_write();
    tokio::pin!(w2_wait);
    let mut w2_paused = false;
    for _ in 0..100 {
        clock.advance(Duration::from_millis(50)).await;
        tokio::select! {
            _ = &mut w2_wait => {
                w2_paused = true;
                break;
            }
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
    }
    assert!(w2_paused, "W2 should pause right after writing SR(1)_new");

    // Now submit OVERLAPPING J1 = [SR(3), SR(2)] -> SR(2) while J2 is still Running!
    // BUG: Coordinator validates and promotes J1 despite overlapping source SR(2)!
    admin
        .submit_compaction(CompactionSpec::new(
            vec![SourceId::SortedRun(3), SourceId::SortedRun(2)],
            2,
        ))
        .await
        .unwrap();

    let w1 = Arc::new(
        CompactionWorkerBuilder::new(db_path, raw_store.clone())
            .with_options(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                heartbeat_interval: Duration::from_millis(50),
                ..Default::default()
            })
            .with_system_clock(clock.clone())
            .build()
            .await
            .unwrap(),
    );
    let w1_task = {
        let w = w1.clone();
        tokio::spawn(async move {
            let _ = w.run().await;
        })
    };

    // Wait for W1 + coordinator to commit J1 -> manifest is now [SR(2)_new, SR(1)].
    let mut j1_committed = false;
    for _ in 0..100 {
        clock.advance(Duration::from_millis(50)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let cur = admin.read_manifest(None).await.unwrap().unwrap();
        let ids: Vec<u32> = cur.compacted().iter().map(|sr| sr.id).collect();
        if ids == vec![2, 1] {
            j1_committed = true;
            break;
        }
    }
    assert!(
        j1_committed,
        "J1 should commit [SR(2)_new, SR(1)] while J2 is paused"
    );

    // Release W2 -> J2 commits [SR(1)_new] because destination ID `2` was reused, bypassing validation!
    hooked_store.release();
    let mut j2_committed = false;
    for _ in 0..100 {
        clock.advance(Duration::from_millis(50)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let cur = admin.read_manifest(None).await.unwrap().unwrap();
        let ids: Vec<u32> = cur.compacted().iter().map(|sr| sr.id).collect();
        if ids == vec![1] {
            j2_committed = true;
            break;
        }
    }
    let _ = w1.stop().await;
    let _ = w2.stop().await;
    let _ = coord.stop().await;
    let _ = w1_task.await;
    let _ = w2_task.await;
    let _ = coord_task.await;
    assert!(j2_committed, "J2 erroneously committed over J1's SR(2)_new");

    // Verify catastrophic silent data loss & state rollback!
    let reader = DbReader::builder(db_path, raw_store.clone())
        .with_system_clock(clock)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    assert_eq!(
        reader.get(b"only_in_sr3").await.unwrap(),
        None,
        "BUG REPRODUCED: concurrent overlapping compaction silently ERASED `only_in_sr3`!"
    );
    assert_eq!(
        reader.get(b"k").await.unwrap(),
        Some(Bytes::from_static(b"v2")),
        "BUG REPRODUCED: concurrent overlapping compaction silently ROLLED BACK `k` from `v3` to `v2`!"
    );
    reader.close().await.unwrap();
}

/// ObjectStore wrapper that fails PUTs matching a path substring while armed.
#[derive(Debug)]
struct FailPutOnSubstringStore {
    inner: Arc<dyn ObjectStore>,
    fail_substring: String,
    armed: Arc<AtomicBool>,
    non_retryable: bool,
    attempts: Arc<AtomicUsize>,
}

impl std::fmt::Display for FailPutOnSubstringStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailPutOnSubstringStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for FailPutOnSubstringStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if self.armed.load(Ordering::SeqCst) && location.as_ref().contains(&self.fail_substring) {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            if self.non_retryable {
                return Err(object_store::Error::NotSupported {
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::Unsupported,
                        "injected non-retryable S3 error",
                    )),
                });
            }
            return Err(object_store::Error::Generic {
                store: "FailPutOnSubstringStore",
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "injected transient S3 error",
                )),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        if self.armed.load(Ordering::SeqCst) && location.as_ref().contains(&self.fail_substring) {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            if self.non_retryable {
                return Err(object_store::Error::NotSupported {
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::Unsupported,
                        "injected non-retryable S3 multipart error",
                    )),
                });
            }
            return Err(object_store::Error::Generic {
                store: "FailPutOnSubstringStore",
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "injected transient S3 multipart error",
                )),
            });
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// REPRO 25 (`db/builder.rs:585-675`):
/// `DbBuilder::build` (`Db::open`) never checks `manifest.core.initialized` (unlike
/// `DbReader::open_internal` and `make_new_checkpoint`). When a `create_clone` crashes
/// after writing uninitialized manifest #1 (before pinning parent's final checkpoint or
/// copying WAL), `Db::open` silently opens the half-initialized clone, omits parent WAL
/// writes, leaves parent SSTs unpinned, and permanently breaks `db.create_checkpoint()`!
#[tokio::test]
async fn repro_25_db_open_silently_opens_uninitialized_clone_and_breaks_checkpoints() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let parent_path = "/repro-uninit-parent";
    let clone_path = "/repro-uninit-clone";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: true,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    // Parent has a durable WAL write (`k_wal`) not yet flushed to L0.
    let parent = Db::builder(parent_path, inner.clone())
        .with_settings(settings.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    parent.put(b"k_wal", b"must_survive_clone").await.unwrap();
    parent
        .flush_with_options(FlushOptions {
            flush_type: FlushType::Wal,
        })
        .await
        .unwrap();

    // Create an explicit checkpoint on parent so `create_clone` skips writing the source checkpoint
    // and instead fails when trying to write `final_checkpoint_id` back to parent AFTER writing
    // `clone/manifest/00000000000000000001.manifest` with `initialized = false`!
    let parent_cp = parent
        .create_checkpoint(CheckpointScope::Durable, &CheckpointOptions::default())
        .await
        .unwrap();

    let armed = Arc::new(AtomicBool::new(true));
    let attempts = Arc::new(AtomicUsize::new(0));
    let failing_store: Arc<dyn ObjectStore> = Arc::new(FailPutOnSubstringStore {
        inner: inner.clone(),
        fail_substring: "repro-uninit-parent/manifest".to_string(),
        armed: armed.clone(),
        non_retryable: true,
        attempts: attempts.clone(),
    });

    // `create_clone` writes clone manifest #1 (`initialized = false`), then fails pinning parent!
    let clone_err = tokio::time::timeout(
        Duration::from_secs(3),
        AdminBuilder::new(clone_path, failing_store)
            .build()
            .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint(
                parent_path,
                parent_cp.id,
            ))
            .build(),
    )
    .await
    .expect("create_clone timed out instead of failing fast!");
    assert!(
        clone_err.is_err(),
        "clone should fail while pinning parent final_checkpoint_id"
    );
    armed.store(false, Ordering::SeqCst);

    // Sanity check: DbReader properly REJECTS opening the uninitialized clone!
    let reader_err = DbReader::builder(clone_path, inner.clone())
        .with_db_cache_disabled()
        .build()
        .await;
    assert!(
        reader_err.is_err(),
        "DbReader correctly rejects uninitialized clone with InvalidDBState"
    );

    // BUG: `Db::builder().build()` SILENTLY OPENS the uninitialized clone!
    let broken_clone = Db::builder(clone_path, inner.clone())
        .with_settings(settings)
        .with_db_cache_disabled()
        .build()
        .await
        .expect("BUG REPRODUCED: Db::open silently opened half-initialized clone!");

    // Silent data loss: parent WAL was never copied!
    assert_eq!(
        broken_clone.get(b"k_wal").await.unwrap(),
        None,
        "BUG REPRODUCED: half-initialized clone silently lost parent WAL write `k_wal`"
    );

    // Permanent checkpoint failure: `initialized` stays `false` forever!
    let cp_err = broken_clone
        .create_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
        .await
        .expect_err("BUG REPRODUCED: every create_checkpoint permanently fails on half-initialized clone");
    assert!(
        format!("{cp_err:?}").contains("invalid DB state")
            || format!("{cp_err:?}").contains("InvalidDBState")
            || format!("{cp_err:?}").contains("Data"),
        "expected InvalidDBState on create_checkpoint, got: {cp_err:?}"
    );

    let _ = broken_clone.close().await;
    parent.close().await.unwrap();
}

/// REPRO 26 (`memtable_flusher/uploader.rs:212-235` & `config.rs:861-868`):
/// When `wal_enabled: false` (Flink's mode), `UploadHandler::upload_with_retry` skips
/// `check_closed()` behind `if self.db.wal_enabled` AND ignores `object_store_max_retries`.
/// If an L0 upload hits a transient S3 error and the DB is fenced by failover (or closed
/// with `CloseOptions { flush_type: None }`), `Db::close()` deadlocks FOREVER!
#[tokio::test]
async fn repro_26_wal_disabled_upload_retry_deadlocks_close_after_fencing_and_ignores_max_retries() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-uploader-close-deadlock";
    let armed = Arc::new(AtomicBool::new(true));
    let attempts = Arc::new(AtomicUsize::new(0));
    let clock = Arc::new(MockSystemClock::with_time(1_000_000 * 1_000));
    let failing_store: Arc<dyn ObjectStore> = Arc::new(FailPutOnSubstringStore {
        inner: inner.clone(),
        fail_substring: "/compacted/".to_string(),
        armed: armed.clone(),
        non_retryable: false,
        attempts: attempts.clone(),
    });

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        l0_sst_size_bytes: 1024,
        max_unflushed_bytes: 8192,
        object_store_max_retries: Some(1),
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db1 = Db::builder(db_path, failing_store)
        .with_settings(settings.clone())
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // Exceed `l0_sst_size_bytes` (1 KiB) so memtable freezes and UploadHandler enters upload_with_retry.
    db1.put(b"big_key", &vec![b'A'; 1500]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Failover: db2 opens the same path and fences db1!
    let db2 = Db::builder(db_path, inner.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    db2.put(b"k2", b"v2").await.unwrap();
    db2.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();

    // Advance mock clock while attempting to close db1 so upload_with_retry loops repeatedly.
    let stop_advancing = Arc::new(AtomicBool::new(false));
    let stop_flag = stop_advancing.clone();
    let clock_bg = clock.clone();
    let ticker = tokio::spawn(async move {
        while !stop_flag.load(Ordering::SeqCst) {
            clock_bg.advance(Duration::from_secs(2)).await;
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    });

    // BUG: Closing db1 (even with `flush_type: None`!) DEADLOCKS inside UploadHandler::upload_with_retry!
    let close_res = tokio::time::timeout(
        Duration::from_millis(300),
        db1.close_with_options(CloseOptions { flush_type: None }),
    )
    .await;
    let total_attempts = attempts.load(Ordering::SeqCst);

    // Unblock background uploader before asserting so test runtime exits cleanly.
    armed.store(false, Ordering::SeqCst);
    stop_advancing.store(true, Ordering::SeqCst);
    let _ = ticker.await;
    db2.close().await.unwrap();

    assert!(
        close_res.is_err(),
        "BUG REPRODUCED: db1.close_with_options(flush_type: None) deadlocked despite fencing & object_store_max_retries=Some(1)!"
    );
    assert!(
        total_attempts > 2,
        "BUG REPRODUCED: upload_with_retry bypassed object_store_max_retries=Some(1) ({total_attempts} PUT attempts)"
    );
}

/// REPRO 27 (`db.rs:288-395` & `config.rs:943-949`):
/// `Settings::validate()` allows `l0_sst_size_bytes < max_unflushed_bytes <= 2 * l0_sst_size_bytes`
/// with `flush_interval: None`. Because `maybe_apply_backpressure()` sums memtable + WAL bytes
/// (double-counting every write), normal writes hit `max_unflushed_bytes` before either memtable
/// or WAL reaches `l0_sst_size_bytes`, causing a permanent `db.put()` deadlock!
#[tokio::test]
async fn repro_27_valid_settings_with_manual_flush_deadlocks_put_on_backpressure() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-backpressure-deadlock";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: true,
        l0_sst_size_bytes: 64 * 1024,   // 64 KiB
        max_unflushed_bytes: 96 * 1024, // 96 KiB = 1.5x l0_sst_size_bytes (passes Settings::validate()!)
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db = Db::builder(db_path, store)
        .with_settings(settings)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    let val = vec![b'V'; 4 * 1024]; // 4 KiB per put
    let mut deadlocked_at = None;
    for i in 0..32u32 {
        let key = format!("k_{i:04}");
        let res = tokio::time::timeout(
            Duration::from_millis(300),
            db.put(key.as_bytes(), &val),
        )
        .await;
        if res.is_err() {
            deadlocked_at = Some(i);
            break;
        }
        res.unwrap().unwrap();
    }

    assert!(
        deadlocked_at.is_some(),
        "BUG REPRODUCED: valid Settings with flush_interval=None deadlocked db.put() permanently!"
    );
}

/// REPRO 28 (`manifest/invariants.rs:58-87`, `memtable_flusher/tracker.rs:429`, `db/builder.rs`):
/// Real-clock L0 flush crash under mild 2 s NTP skew — even when `clock_b >= last_l0_clock_tick`
/// (so `MonotonicClock` does NOT sleep at all!). Node A writes at `t=100s` and flushes L0 at
/// `t=105s` (`L0 ULID ts = 105s`). Node B opens at `t=103s` (only 2 s behind Node A, well within
/// `MonotonicClock`'s 10 s tolerance!): `Db::open()` succeeds, `db.put()` succeeds, then
/// `flush(MemTable)` mints a raw `system_clock` ULID `< 105s` and fatally kills `Db`!
#[tokio::test]
async fn repro_28_l0_ulid_cutoff_fatally_kills_db_on_mild_2s_ntp_skew() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-l0-ulid-cutoff-2s-skew";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    // Node A writes at t=100s (`last_l0_clock_tick = 100s`), flushes L0 at t=105s (`L0 ULID = 105s`).
    let clock_a = Arc::new(MockSystemClock::with_time(100_000));
    let db_a = Db::builder(db_path, store.clone())
        .with_settings(settings.clone())
        .with_system_clock(clock_a.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    db_a.put(b"k1", b"v1").await.unwrap();
    clock_a.set(105_000);
    db_a.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db_a.close().await.unwrap();

    // Node B opens at t=103s: strictly AHEAD of `last_l0_clock_tick` (100s) and only 2s behind Node A!
    let clock_b = Arc::new(MockSystemClock::with_time(103_000));
    let db_b = Db::builder(db_path, store)
        .with_settings(settings)
        .with_system_clock(clock_b)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // `db.put()` succeeds immediately without hitting MonotonicClock skew (`103_000 >= 100_000`).
    db_b.put(b"k2", b"v2").await.unwrap();

    // BUG: First L0 flush hits `l0_ulid_cutoff` (`InvalidClockTick`) and fatally kills `db_b`!
    let flush_err = db_b
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .expect_err("BUG REPRODUCED: 2s NTP skew killed Db on first L0 flush via l0_ulid_cutoff");
    let msg = format!("{flush_err:?}");
    assert!(
        msg.contains("clock") || msg.contains("Clock") || msg.contains("Closed"),
        "expected InvalidClockTick on L0 flush, got: {msg}"
    );
    assert!(
        db_b.get(b"k1").await.is_err(),
        "Db is permanently closed after l0_ulid_cutoff failure"
    );
}

/// REPRO 29 (`manifest/mod.rs:1419-1429`, `clone.rs:117-143`, `db_state.rs:124-127`):
/// Two critical rescale/clone bugs:
/// (A) Multi-hop union `parent -> (child-0, child-1) -> union`: because `child-0`/`child-1` have
///     no locally-owned SSTs, `build_external_dbs` omits them from `external_dbs`. Any retry or
///     idempotent second `create_clone` call permanently fails with `CloneExternalDbMissing`!
/// (B) Passing a valid open-start projection range `(Bound::Excluded(b"b"), Bound::Excluded(b"z"))`
///     to `CloneBuilder::with_projection_range` hard-panics inside `SsTableView::new_projected`!
#[tokio::test]
async fn repro_29_union_clone_retry_bricks_and_excluded_start_bound_panics() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let parent_path = "/repro-union-brick-parent";
    let child_0 = "/repro-union-brick-c0";
    let child_1 = "/repro-union-brick-c1";
    let union_path = "/repro-union-brick-u";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let parent = Db::builder(parent_path, store.clone())
        .with_settings(settings)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    parent.put(b"a1", b"v1").await.unwrap();
    parent.put(b"n1", b"v2").await.unwrap();
    parent
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    parent.close().await.unwrap();

    // Scale-up: parent -> (child_0 [a..m), child_1 [m..z)). Neither child owns local SSTs.
    AdminBuilder::new(child_0, store.clone())
        .build()
        .create_clone_builder_from_source(CloneSourceSpec::new(parent_path).with_projection_range(
            (
                Bound::Included(Bytes::from_static(b"a")),
                Bound::Excluded(Bytes::from_static(b"m")),
            ),
        ))
        .build()
        .await
        .unwrap();
    AdminBuilder::new(child_1, store.clone())
        .build()
        .create_clone_builder_from_source(CloneSourceSpec::new(parent_path).with_projection_range(
            (
                Bound::Included(Bytes::from_static(b"m")),
                Bound::Excluded(Bytes::from_static(b"z")),
            ),
        ))
        .build()
        .await
        .unwrap();

    // Part A: First union call succeeds; second idempotent/retry call PERMANENTLY FAILS!
    let run_union = || {
        AdminBuilder::new(union_path, store.clone())
            .build()
            .create_clone_builder_from_source(CloneSourceSpec::new(child_0).with_projection_range(
                (
                    Bound::Included(Bytes::from_static(b"a")),
                    Bound::Excluded(Bytes::from_static(b"m")),
                ),
            ))
            .with_source(CloneSourceSpec::new(child_1).with_projection_range((
                Bound::Included(Bytes::from_static(b"m")),
                Bound::Excluded(Bytes::from_static(b"z")),
            )))
            .build()
    };
    run_union().await.unwrap();
    let retry_err = run_union()
        .await
        .expect_err("BUG REPRODUCED (A): union clone retry/idempotency permanently fails!");
    let retry_msg = format!("{retry_err:?}");
    assert!(
        retry_msg.contains("external db")
            || retry_msg.contains("ExternalDb")
            || retry_msg.contains("checkpoint")
            || retry_msg.contains("Invalid"),
        "expected CloneExternalDbMissing / CloneIncorrectExternalDbCheckpoint, got: {retry_msg}"
    );

    // Part B: Valid `Bound::Excluded` start bound hard-panics inside `SsTableView::new_projected`!
    let store_b = store.clone();
    let panic_err = tokio::spawn(async move {
        let _ = AdminBuilder::new("/repro-excluded-start-panic", store_b)
            .build()
            .create_clone_builder_from_source(CloneSourceSpec::new(parent_path))
            .with_projection_range(Some((
                Bound::Excluded(Bytes::from_static(b"b")),
                Bound::Excluded(Bytes::from_static(b"z")),
            )))
            .build()
            .await;
    })
    .await
    .expect_err("BUG REPRODUCED (B): Bound::Excluded start bound panicked SsTableView::new_projected!");
    assert!(panic_err.is_panic(), "expected hard panic on Bound::Excluded start bound");
}

/// REPRO 30 (`memtable_flusher/manifest_writer.rs:769-828` & `db_iter.rs:407-436`):
/// Two high-impact read/checkpoint bugs:
/// (A) Immediately after `db.create_checkpoint(CheckpointScope::All, ...)` returns `Ok(cp)`,
///     `db.manifest()` is still stale (`id == cp.manifest_id - 1` and `checkpoints` is missing `cp.id`).
/// (B) `DbIterator::seek(b"d")` followed by backward `iter.seek(b"b")` returns `Ok(())` (violating
///     `db_iter.rs:405`) and silently skips `"b"` and `"c"`.
#[tokio::test]
async fn repro_30_stale_manifest_after_checkpoint_and_backward_seek_skips_keys() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-stale-manifest-and-seek";

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        manifest_poll_interval: Duration::from_secs(3600),
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db = Db::builder(db_path, store)
        .with_settings(settings)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    db.put(b"a", b"1").await.unwrap();
    db.put(b"b", b"2").await.unwrap();
    db.put(b"c", b"3").await.unwrap();
    db.put(b"d", b"4").await.unwrap();

    // Part A: `db.manifest()` is stale right after `create_checkpoint` returns Ok!
    let cp = db
        .create_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
        .await
        .unwrap();
    let local_manifest = db.manifest();
    assert!(
        local_manifest.id() < cp.manifest_id,
        "BUG REPRODUCED (A): db.manifest().id() ({}) lags cp.manifest_id ({})",
        local_manifest.id(),
        cp.manifest_id
    );
    assert!(
        !local_manifest.checkpoints().iter().any(|c| c.id == cp.id),
        "BUG REPRODUCED (A): db.manifest().checkpoints() is missing just-created checkpoint {}",
        cp.id
    );

    // Part B: Backward re-seek returns Ok(()) and silently skips keys `b` and `c`!
    let mut iter = db.scan(..).await.unwrap();
    iter.seek(b"d").await.unwrap();
    iter.seek(b"b")
        .await
        .expect("BUG REPRODUCED (B): backward seek(b\"b\") after seek(b\"d\") returned Ok(())!");
    let kv = iter.next().await.unwrap().unwrap();
    assert_eq!(
        kv.key.as_ref(),
        b"d",
        "BUG REPRODUCED (B): backward seek silently skipped `b` and `c`, returning `d`"
    );

    db.close().await.unwrap();
}

/// REPRO 24 (`sorted_run_iterator.rs:382-399`):
/// `SortedRunIterator::seek()` calls `advance_table()` -> `iter.init()` inside its skip loop,
/// eagerly reading the index & block 0 of EVERY skipped SST from object storage instead of
/// skipping them via in-memory `SsTableView` metadata.
#[tokio::test]
async fn repro_24_sorted_run_seek_reads_every_skipped_sst_from_object_store() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db_path = "/repro-sr-seek-io-storm";
    let base_ms: i64 = 1_000_000 * 1_000;
    let clock = Arc::new(MockSystemClock::with_time(base_ms));

    let settings = Settings {
        flush_interval: None,
        wal_enabled: false,
        compactor_options: None,
        garbage_collector_options: None,
        ..Default::default()
    };

    let db = Db::builder(db_path, inner.clone())
        .with_settings(settings)
        .with_system_clock(clock.clone())
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    // Write 160 keys (~64 KiB total) and compact into SR(0) with small `max_sst_size = 4 KiB`
    // so SR(0) contains >= 8 separate SSTs.
    let val = vec![b'P'; 400];
    for i in 0..160u32 {
        db.put(format!("k_{i:04}").as_bytes(), &val).await.unwrap();
    }
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    db.close().await.unwrap();

    let compactor = CompactorBuilder::new(db_path, inner.clone())
        .with_options(CompactorOptions {
            poll_interval: Duration::from_millis(20),
            commit_compacted_interval: Duration::from_millis(20),
            worker: Some(CompactionWorkerOptions {
                compactions_poll_interval: Duration::from_millis(20),
                heartbeat_interval: Duration::from_millis(50),
                max_sst_size: 4 * 1024,
                max_subcompactions: 1,
                ..Default::default()
            }),
            scheduler_options: HashMap::from([(
                "min_compaction_sources".to_string(),
                "99".to_string(),
            )]),
            ..Default::default()
        })
        .with_system_clock(clock.clone())
        .build();
    let compactor_task = {
        let c = compactor.clone();
        tokio::spawn(async move {
            let _ = c.run().await;
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;

    let admin = AdminBuilder::new(db_path, inner.clone())
        .with_system_clock(clock.clone())
        .build();
    let m0 = admin.read_manifest(None).await.unwrap().unwrap();
    let l0_id = m0.l0()[0].id;
    admin
        .submit_compaction(CompactionSpec::new(vec![SourceId::SstView(l0_id)], 0))
        .await
        .unwrap();

    let mut num_ssts = 0usize;
    for _ in 0..100 {
        clock.advance(Duration::from_millis(50)).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let m = admin.read_manifest(None).await.unwrap().unwrap();
        if m.l0().is_empty() && m.compacted().len() == 1 {
            num_ssts = m.compacted()[0].sst_views().len();
            break;
        }
    }
    let _ = compactor.stop().await;
    let _ = compactor_task.await;
    assert!(
        num_ssts >= 8,
        "expected SR(0) to have >= 8 SSTs, got {num_ssts}"
    );

    // Open reader over CountingReadStore with cache disabled, scan from start (SST 0), then seek to the last key!
    let sst_reads = Arc::new(AtomicUsize::new(0));
    let counting_store: Arc<dyn ObjectStore> = Arc::new(CountingReadStore {
        inner,
        sst_reads: sst_reads.clone(),
    });
    let reader = DbReader::builder(db_path, counting_store)
        .with_system_clock(clock)
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();

    let mut iter = reader.scan(..).await.unwrap();
    sst_reads.store(0, Ordering::SeqCst);

    // Seek all the way to the very last SST (`k_0159`).
    iter.seek(b"k_0159").await.unwrap();
    let reads_during_seek = sst_reads.load(Ordering::SeqCst);

    // BUG: An O(1) seek should read only the target SST (~2 GETs: index + target block),
    // yet SortedRunIterator::seek eagerly read index + block 0 of EVERY skipped intermediate SST!
    assert!(
        reads_during_seek >= num_ssts,
        "BUG REPRODUCED: SortedRunIterator::seek across {num_ssts} SSTs issued {reads_during_seek} S3 GETs instead of O(1)!"
    );

    reader.close().await.unwrap();
}
