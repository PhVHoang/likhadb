//! Reproduce the article's 300k Hacker News workload with LikhaDB's available indexes.
//! Usage: cargo run --release -p likhadb-bench --bin hackernews -- <extract.bin>

use std::collections::HashSet;
use std::fs::File;
use std::io::{BufReader, Read};
use std::time::Instant;

use likhadb_core::{Metric, VecId};
use likhadb_index::{FlatIndex, HnswIndex, IvfIndex, VectorIndex};

const DIM: usize = 384;
const ROW_BYTES: usize = 4 + 4 + 1 + DIM * 4;

struct Row {
    id: VecId,
    score: i32,
    story: bool,
    vector: Vec<f32>,
}

fn load(path: &str) -> Vec<Row> {
    let mut reader = BufReader::new(File::open(path).unwrap());
    let mut header = [0; 8];
    reader.read_exact(&mut header).unwrap();
    assert_eq!(&header[..4], b"HNB1");
    let count = u32::from_le_bytes(header[4..].try_into().unwrap()) as usize;
    let mut rows = Vec::with_capacity(count);
    let mut record = [0; ROW_BYTES];
    for _ in 0..count {
        reader.read_exact(&mut record).unwrap();
        let id = u32::from_le_bytes(record[..4].try_into().unwrap()) as VecId;
        let score = i32::from_le_bytes(record[4..8].try_into().unwrap());
        let story = record[8] != 0;
        let vector = record[9..]
            .chunks_exact(4)
            .map(|v| f32::from_le_bytes(v.try_into().unwrap()))
            .collect();
        rows.push(Row {
            id,
            score,
            story,
            vector,
        });
    }
    assert!(reader.read(&mut [0]).unwrap() == 0, "trailing data");
    assert_eq!(
        rows.iter().map(|r| r.id).collect::<HashSet<_>>().len(),
        count
    );
    rows
}

fn insert_batch(index: &mut dyn VectorIndex, rows: &[Row]) {
    for chunk in rows.chunks(1_000) {
        let batch: Vec<_> = chunk.iter().map(|r| (r.id, r.vector.clone())).collect();
        index.insert_batch(&batch).unwrap();
    }
}

fn quantile(values: &mut [f64], q: f64) -> f64 {
    values.sort_by(f64::total_cmp);
    values[((values.len() as f64 * q).ceil() as usize).saturating_sub(1)]
}

fn measure(
    suite: &str,
    name: &str,
    index: &dyn VectorIndex,
    rows: &[Row],
    references: &[usize],
    k: usize,
    filtered: bool,
    truth: &[Vec<VecId>],
    repeats: usize,
) {
    let filter = |id: VecId| {
        let row = &rows[*ID_TO_POS.get().unwrap().get(&id).unwrap()];
        row.story && row.score >= 50
    };
    let predicate = filtered.then_some(&filter as &(dyn Fn(VecId) -> bool + Send + Sync));
    let mut times = Vec::with_capacity(references.len() * repeats);
    let mut recalls = Vec::with_capacity(references.len());
    let mut missing = 0;
    for (i, &reference) in references.iter().enumerate() {
        let query = &rows[reference].vector;
        index.search(query, k, predicate).unwrap();
        for run in 0..repeats {
            let start = Instant::now();
            let found = index.search(query, k, predicate).unwrap();
            times.push(start.elapsed().as_secs_f64() * 1_000.0);
            if run == 0 {
                let ids: HashSet<_> = found.iter().map(|r| r.id).collect();
                recalls
                    .push(truth[i].iter().filter(|id| ids.contains(id)).count() as f64 / k as f64);
                missing += k.saturating_sub(found.len());
            }
        }
    }
    let mean_recall = recalls.iter().sum::<f64>() / recalls.len() as f64;
    let median = quantile(&mut times.clone(), 0.5);
    let p95 = quantile(&mut times, 0.95);
    println!("{suite},{name},k={k},filtered={filtered},median_ms={median:.3},p95_ms={p95:.3},recall={mean_recall:.4},missing_results={missing}");
}

use std::collections::HashMap;
use std::sync::OnceLock;
static ID_TO_POS: OnceLock<HashMap<VecId, usize>> = OnceLock::new();

fn main() {
    let path = std::env::args()
        .nth(1)
        .expect("expected extracted dataset path");
    let rows = load(&path);
    assert_eq!(rows.len(), 300_000);
    ID_TO_POS
        .set(rows.iter().enumerate().map(|(i, r)| (r.id, i)).collect())
        .unwrap();
    let eligible = rows.iter().filter(|r| r.story && r.score >= 50).count();
    println!("rows={},dim={DIM},eligible={eligible}", rows.len());

    let mut flat = FlatIndex::new(DIM, Metric::Cosine);
    let start = Instant::now();
    insert_batch(&mut flat, &rows[..299_000]);
    let flat_initial = start.elapsed();
    let start = Instant::now();
    insert_batch(&mut flat, &rows[299_000..]);
    let flat_delta = start.elapsed();
    println!(
        "flat,insert_299k_s={:.3},insert_1k_ms={:.3}",
        flat_initial.as_secs_f64(),
        flat_delta.as_secs_f64() * 1_000.0
    );

    let mut hnsw = HnswIndex::new(DIM, Metric::Cosine, 16, 200, 512).unwrap();
    let start = Instant::now();
    insert_batch(&mut hnsw, &rows[..299_000]);
    let hnsw_initial = start.elapsed();
    let start = Instant::now();
    insert_batch(&mut hnsw, &rows[299_000..]);
    let hnsw_delta = start.elapsed();
    println!(
        "hnsw,insert_299k_s={:.3},insert_1k_ms={:.3}",
        hnsw_initial.as_secs_f64(),
        hnsw_delta.as_secs_f64() * 1_000.0
    );

    let mut sq8 = IvfIndex::new_sq8(DIM, Metric::Cosine, 256, 64).unwrap();
    let start = Instant::now();
    insert_batch(&mut sq8, &rows[..299_000]);
    let sq8_initial = start.elapsed();
    let start = Instant::now();
    insert_batch(&mut sq8, &rows[299_000..]);
    let sq8_delta = start.elapsed();
    println!(
        "ivf_sq8,insert_299k_s={:.3},insert_1k_ms={:.3}",
        sq8_initial.as_secs_f64(),
        sq8_delta.as_secs_f64() * 1_000.0
    );

    let mut references: Vec<usize> = (0..30).map(|i| i * 10_000 + 5_000).collect();
    references[0] = *ID_TO_POS
        .get()
        .unwrap()
        .get(&14_598_136)
        .expect("article reference absent");
    println!("references={},opus_id=14598136", references.len());
    for &k in &[10, 100] {
        for &filtered in &[false, true] {
            let filter = |id: VecId| {
                let row = &rows[*ID_TO_POS.get().unwrap().get(&id).unwrap()];
                row.story && row.score >= 50
            };
            let predicate = filtered.then_some(&filter as &(dyn Fn(VecId) -> bool + Send + Sync));
            let truth: Vec<Vec<VecId>> = references
                .iter()
                .map(|&r| {
                    flat.search(&rows[r].vector, k, predicate)
                        .unwrap()
                        .iter()
                        .map(|x| x.id)
                        .collect()
                })
                .collect();
            if k == 10 {
                measure(
                    "opus25",
                    "flat",
                    &flat,
                    &rows,
                    &references[..1],
                    k,
                    filtered,
                    &truth[..1],
                    25,
                );
                measure(
                    "opus25",
                    "hnsw",
                    &hnsw,
                    &rows,
                    &references[..1],
                    k,
                    filtered,
                    &truth[..1],
                    25,
                );
                measure(
                    "opus25",
                    "ivf_sq8",
                    &sq8,
                    &rows,
                    &references[..1],
                    k,
                    filtered,
                    &truth[..1],
                    25,
                );
            }
            measure(
                "sample30",
                "flat",
                &flat,
                &rows,
                &references,
                k,
                filtered,
                &truth,
                3,
            );
            measure(
                "sample30",
                "hnsw",
                &hnsw,
                &rows,
                &references,
                k,
                filtered,
                &truth,
                3,
            );
            measure(
                "sample30",
                "ivf_sq8",
                &sq8,
                &rows,
                &references,
                k,
                filtered,
                &truth,
                3,
            );
        }
    }
    let opus = &rows[references[0]].vector;
    let exact = flat.search(opus, 10, None).unwrap();
    let approximate = hnsw.search(opus, 10, None).unwrap();
    let exact_ids: HashSet<_> = exact.iter().map(|r| r.id).collect();
    println!(
        "opus,hnsw_recall_at_10={}/10",
        approximate
            .iter()
            .filter(|r| exact_ids.contains(&r.id))
            .count()
    );
}
