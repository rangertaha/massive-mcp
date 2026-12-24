//! A lake in object storage (an in-memory bucket standing in for GCS/S3):
//! sync, query, concurrent writers, replacement, verify and prune.

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use chrono::NaiveDate;
use flate2::write::GzEncoder;
use massive_core::catalog;
use massive_core::datafusion;
use massive_core::flatfiles::FlatFiles;
use massive_core::lake::Lake;
use massive_core::prune::{self, PruneRequest};
use massive_core::remote::Remote;
use massive_core::sync::NoProgress;
use massive_core::{verify, Engine, SyncRequest, Syncer};
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

fn gz(body: &str) -> Vec<u8> {
    let mut e = GzEncoder::new(Vec::new(), flate2::Compression::fast());
    e.write_all(body.as_bytes()).unwrap();
    e.finish().unwrap()
}

fn d(day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2025, 1, day).unwrap()
}

/// Massive's flat files: `days` daily files with one row per ticker.
async fn source(days: &[u32], close: f64) -> Arc<InMemory> {
    let mem = Arc::new(InMemory::new());
    for day in days {
        let body = format!(
            "ticker,volume,open,close,high,low,window_start,transactions\n\
             AAPL,1,1,{close},1,1,1735828800000000000,1\nMSFT,1,1,{close},1,1,1735828800000000000,1\n"
        );
        let key = format!("us_stocks_sip/day_aggs_v1/2025/01/{}.csv.gz", d(*day));
        mem.put(&ObjPath::from(key), PutPayload::from(gz(&body))).await.unwrap();
    }
    mem
}

/// One "machine": its own work dir, sharing `bucket`.
fn machine(bucket: &Arc<dyn ObjectStore>) -> (tempfile::TempDir, Lake) {
    let dir = tempfile::tempdir().unwrap();
    let remote = Remote::from_store(bucket.clone(), "gs://bucket", "team/massive").unwrap();
    let lake = Lake::new(dir.path()).with_remote(remote);
    (dir, lake)
}

async fn sync(src: &Arc<InMemory>, lake: &Lake, force: bool) -> massive_core::sync::SyncReport {
    let s = Syncer::with_parts(FlatFiles::from_store(src.clone()), lake.clone(), 4, 2);
    let req = SyncRequest {
        dataset: catalog::resolve("stocks_day").unwrap(),
        from: d(1),
        to: d(31),
        force,
    };
    let plan = s.plan(&req).await.unwrap();
    s.run(&req.dataset, &plan, Arc::new(NoProgress)).await.unwrap()
}

async fn count(e: &Engine) -> (i64, f64) {
    let r = e.query("SELECT count(*) AS n, max(close) AS c FROM stocks_day", 10).await.unwrap();
    let b = &r.batches[0];
    let n = b.column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().value(0);
    let c = b.column(1).as_any().downcast_ref::<arrow_array::Float64Array>().unwrap().value(0);
    (n, c)
}

mod arrow_array {
    pub use massive_core::datafusion::arrow::array::{Float64Array, Int64Array};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_query_replace_verify_prune() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let src = source(&[2, 3, 6], 10.0).await;
    let (_a, lake) = machine(&bucket);

    let r = sync(&src, &lake, false).await;
    assert_eq!((r.files_ok, r.files_failed), (3, 0), "{:?}", r.errors);
    // nothing written to the local data dir's lake
    assert!(!lake.lake_dir().exists());
    let m = lake.load_manifest().unwrap();
    assert_eq!(m.coverage("stocks_day").files, 3);
    assert!(lake.read_table_meta("stocks_day").unwrap().is_some());

    let mut engine = Engine::open(lake.clone(), 0, Duration::from_secs(30)).await.unwrap();
    assert_eq!(engine.table_names(), ["stocks_day"]);
    assert_eq!(count(&engine).await, (6, 10.0));

    // up to date: nothing to fetch
    assert_eq!(sync(&src, &lake, false).await.files_ok, 0);

    // an upload nobody committed (a crashed or in-flight sync) is invisible
    let committed = &m.tables["stocks_day"][&d(2)].files[0];
    let dir = format!("team/massive/{}", Lake::partition_rel("stocks_day", d(2)));
    let data = bucket.get(&ObjPath::from(format!("{dir}/{committed}"))).await.unwrap();
    let data = data.bytes().await.unwrap();
    bucket
        .put(&ObjPath::from(format!("{dir}/stray-part-00000.parquet")), data.into())
        .await
        .unwrap();
    assert_eq!(count(&engine).await, (6, 10.0));

    // the source changes: a forced re-sync replaces the days; a running
    // engine sees the new version after a refresh, never both
    let src2 = source(&[2, 3, 6], 20.0).await;
    let r = sync(&src2, &lake, true).await;
    assert_eq!(r.files_ok, 3, "{:?}", r.errors);
    assert!(engine.needs_refresh());
    engine.refresh_if_changed().await.unwrap();
    assert_eq!(count(&engine).await, (6, 20.0));
    let m = lake.load_manifest().unwrap();
    assert_eq!(m.garbage.len(), 3, "replaced files wait out the grace period");

    // verify: data fine; the stray upload is recent, so it may be a running
    // sync and is not a problem
    let v = verify::verify(&lake, true).unwrap();
    assert_eq!((v.days, v.rows), (3, 6));
    let kinds: Vec<_> = v.issues.iter().map(|i| (i.kind, i.date)).collect();
    assert_eq!(kinds, vec![(verify::IssueKind::Uploading, Some(d(2)))]);
    assert!(v.ok() && v.problems() == 0 && v.repairable().is_empty());

    // so is one of another size than the manifest says (queries rely on it)
    let cut = ObjPath::from(format!(
        "team/massive/{}/{}",
        Lake::partition_rel("stocks_day", d(6)),
        m.tables["stocks_day"][&d(6)].files[0]
    ));
    let whole = bucket.get(&cut).await.unwrap().bytes().await.unwrap();
    bucket.put(&cut, whole.slice(..whole.len() - 1).into()).await.unwrap();
    let v = verify::verify(&lake, false).unwrap();
    assert!(v
        .issues
        .iter()
        .any(|i| i.kind == verify::IssueKind::Unreadable && i.date == Some(d(6))));
    bucket.put(&cut, whole.into()).await.unwrap();

    // a missing object is reported
    let gone = &m.tables["stocks_day"][&d(3)].files[0];
    let dir3 = format!("team/massive/{}", Lake::partition_rel("stocks_day", d(3)));
    bucket.delete(&ObjPath::from(format!("{dir3}/{gone}"))).await.unwrap();
    let v = verify::verify(&lake, false).unwrap();
    assert!(v.issues.iter().any(|i| i.kind == verify::IssueKind::Missing && i.date == Some(d(3))));

    // prune days before the 6th: gone from the manifest (and queries) at once,
    // objects deleted after the grace period
    let req = PruneRequest { before: Some(d(6)), ..Default::default() };
    let plan = prune::plan(&lake, &req).unwrap();
    assert_eq!(plan.items.len(), 2);
    let r = prune::apply(&lake, &plan).unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(r.pending, 3 + 2);
    engine.refresh_if_changed().await.unwrap();
    assert_eq!(count(&engine).await, (2, 20.0));

    // dropping the table removes it from the engine
    let req = PruneRequest { drop_tables: vec!["stocks_day".into()], ..Default::default() };
    prune::apply(&lake, &prune::plan(&lake, &req).unwrap()).unwrap();
    engine.refresh_if_changed().await.unwrap();
    assert!(engine.table_names().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn machines_syncing_the_same_bucket_lose_nothing() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let days: Vec<u32> = (1..=31).collect();
    let src = source(&days, 10.0).await;
    let (_a, a) = machine(&bucket);
    let (_b, b) = machine(&bucket);
    // both download the whole month at once (forced, so they overlap fully)
    let (ra, rb) = tokio::join!(sync(&src, &a, true), sync(&src, &b, true));
    assert_eq!((ra.files_failed, rb.files_failed), (0, 0), "{:?} {:?}", ra.errors, rb.errors);
    assert_eq!(ra.files_ok + rb.files_ok, 62);

    let m = a.load_manifest().unwrap();
    assert_eq!(m.coverage("stocks_day").files, 31);
    // every day was committed twice: one version is live, the other garbage
    assert_eq!(m.garbage.len(), 31);
    let engine = Engine::open(b.clone(), 0, Duration::from_secs(30)).await.unwrap();
    assert_eq!(count(&engine).await, (62, 10.0), "no day counted twice");
    let v = verify::verify(&a, true).unwrap();
    assert!(v.ok(), "{:?}", v.issues);
}

#[tokio::test]
async fn push_copies_a_local_lake() {
    let src = source(&[2, 3], 10.0).await;
    let dir = tempfile::tempdir().unwrap();
    let local = Lake::new(dir.path());
    let s = Syncer::with_parts(FlatFiles::from_store(src.clone()), local.clone(), 2, 2);
    let req = SyncRequest {
        dataset: catalog::resolve("stocks_day").unwrap(),
        from: d(1),
        to: d(31),
        force: false,
    };
    let plan = s.plan(&req).await.unwrap();
    s.run(&req.dataset, &plan, Arc::new(NoProgress)).await.unwrap();

    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_w, remote) = machine(&bucket);
    let (l2, r2) = (local.clone(), remote.clone());
    let r = tokio::task::spawn_blocking(move || massive_core::remote::push(&l2, &r2, 4, &|_| {}))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((r.days, r.skipped, r.missing), (2, 0, 0));
    // resumable: a second push uploads nothing
    let (l2, r2) = (local.clone(), remote.clone());
    let again =
        tokio::task::spawn_blocking(move || massive_core::remote::push(&l2, &r2, 4, &|_| {}))
            .await
            .unwrap()
            .unwrap();
    assert_eq!((again.days, again.skipped), (0, 2));

    let engine = Engine::open(remote.clone(), 0, Duration::from_secs(30)).await.unwrap();
    assert_eq!(count(&engine).await, (4, 10.0));
    // later syncs into the bucket see the pushed days as present
    assert_eq!(sync(&src, &remote, false).await.files_ok, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_file_manifest_is_split_per_table() {
    // a bucket written before the manifest was sharded
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let src = source(&[2, 3], 10.0).await;
    let (_a, lake) = machine(&bucket);
    sync(&src, &lake, false).await;
    let m = lake.load_manifest().unwrap();
    let remote = lake.remote().unwrap();
    remote.put_json("state/manifest.json", &m).unwrap();
    for o in remote.list("state/manifest").unwrap() {
        bucket.delete(&o.location).await.unwrap();
    }
    // a fresh handle (new process) migrates on first use
    let (_b, fresh) = machine(&bucket);
    let back = fresh.load_manifest().unwrap();
    assert_eq!(back.coverage("stocks_day").files, 2);
    assert!(remote.get_json::<serde_json::Value>("state/manifest.json").unwrap().is_none());
    assert_eq!(remote.list("state/manifest").unwrap().len(), 1);
    let engine = Engine::open(fresh.clone(), 0, Duration::from_secs(30)).await.unwrap();
    assert_eq!(count(&engine).await, (4, 10.0));
    // and keeps committing into the table file
    assert_eq!(sync(&src, &fresh, true).await.files_ok, 2);
    assert_eq!(fresh.load_manifest().unwrap().garbage.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn export_from_the_bucket_to_a_folder() {
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let src = source(&[2, 3, 6], 10.0).await;
    let (_a, lake) = machine(&bucket);
    sync(&src, &lake, false).await;
    let out = tempfile::tempdir().unwrap();
    let req = massive_core::export::ExportRequest {
        dir: out.path().into(),
        tables: vec![],
        from: Some(d(3)),
        to: None,
    };
    let (l2, r2) = (lake.clone(), req.clone());
    let r = tokio::task::spawn_blocking(move || {
        let p = massive_core::export::plan(&l2, &r2)?;
        let no = std::sync::atomic::AtomicBool::new(false);
        massive_core::export::export(&l2, &r2, &p, 4, &|_| {}, &no)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!((r.days, r.failed), (2, 0), "{:?}", r.errors);
    // the folder is a lake of its own
    let local = Lake::new(out.path());
    let engine = Engine::open(local, 0, Duration::from_secs(30)).await.unwrap();
    assert_eq!(count(&engine).await, (4, 10.0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tickers_refresh_replaces_the_snapshot() {
    use massive_core::tickers::{self, Ticker};
    let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (dir, lake) = machine(&bucket);
    let commit = |day: u32, names: &[&str]| {
        let rows = names.iter().map(|t| Ticker { ticker: t.to_string(), ..Default::default() });
        let (lake, rows, stage) =
            (lake.clone(), rows.collect(), dir.path().join(format!("s{day}")));
        tokio::task::spawn_blocking(move || {
            let ds = catalog::resolve("tickers").unwrap();
            tickers::commit(&lake, &ds, d(day), rows, 1, &stage).unwrap()
        })
    };
    commit(1, &["AAPL", "GONE"]).await.unwrap();
    let mut e = Engine::open(lake.clone(), 0, Duration::from_secs(30)).await.unwrap();
    assert_eq!(e.query("SELECT ticker FROM tickers", 10).await.unwrap().rows, 2);

    // an open engine follows the switch to the next day's snapshot
    commit(2, &["AAPL", "MSFT", "NVDA"]).await.unwrap();
    e.refresh_if_changed().await.unwrap();
    let r = e.query("SELECT DISTINCT date, ticker FROM tickers", 10).await.unwrap();
    assert_eq!(r.rows, 3);
    let m = lake.load_manifest().unwrap();
    assert_eq!(m.tables["tickers"].keys().copied().collect::<Vec<_>>(), [d(2)]);
    assert_eq!(m.garbage.len(), 1, "the old file is deleted after its grace period");
}

/// The first crypto trades file is empty, which used to fix prices as text
/// for the whole table. Such tables are read as numbers.
#[tokio::test(flavor = "multi_thread")]
async fn prices_stored_as_text_are_read_as_numbers() {
    let mem = Arc::new(InMemory::new());
    let header = "ticker,conditions,exchange,id,participant_timestamp,price,size\n";
    for (day, rows) in [(1, ""), (2, "X:BTC-USD,2,1,7,1735828800000000000,9.5000000000,0.25\n")] {
        let key = format!("global_crypto/trades_v1/2025/01/{}.csv.gz", d(day));
        let body = gz(&format!("{header}{rows}"));
        mem.put(&ObjPath::from(key), PutPayload::from(body)).await.unwrap();
    }
    for old in [false, true] {
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (_dir, lake) = machine(&bucket);
        let ds = catalog::resolve("crypto_trades").unwrap();
        if old {
            // as an older version left it
            let columns = ["price", "size"].map(|c| (c.to_string(), "utf8".to_string()));
            let meta = massive_core::lake::TableMeta {
                prefix: ds.prefix.clone(),
                sorted_by: vec![],
                columns: columns.into_iter().collect(),
                sort_known: false,
            };
            let l = lake.clone();
            tokio::task::spawn_blocking(move || {
                l.update_table_meta("crypto_trades", |_| Ok(Some(meta.clone()))).unwrap()
            })
            .await
            .unwrap();
        }
        let s = Syncer::with_parts(FlatFiles::from_store(mem.clone()), lake.clone(), 2, 1);
        let req = SyncRequest { dataset: ds, from: d(1), to: d(2), force: false };
        let plan = s.plan(&req).await.unwrap();
        let r = s.run(&req.dataset, &plan, Arc::new(NoProgress)).await.unwrap();
        assert_eq!(r.files_failed, 0, "{:?}", r.errors);
        let e = Engine::open(lake, 0, Duration::from_secs(30)).await.unwrap();
        let sql = "SELECT count(*) FROM crypto_trades WHERE price * size > 2 AND price > 9";
        let out = e.query(sql, 1).await.unwrap();
        let n = out.batches[0].column(0).as_ref();
        let n = n.as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap();
        assert_eq!(n.value(0), 1, "old: {old}");
    }
}
