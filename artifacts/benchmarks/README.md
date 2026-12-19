# Hacker News vector benchmark — Apple M4 Mac mini

Run on 2026-12-18 at repository revision `c1fbebc` plus the benchmark files in this working tree. Machine: Apple M4 Mac mini, 10 CPU cores, 16 GB RAM. Source: [ClickHouse's public Hacker News Parquet](https://clickhouse-datasets.s3.amazonaws.com/hackernews-miniLM/hackernews_part_1_of_1.parquet) and [benchmark article](https://clickhouse.com/blog/vector-search-without-a-vector-index-quantized-codecs-in-clickhouse).

The extractor took the first 300,000 rows with 384-element vectors, preserving Parquet file order. It read only `id`, `metadata`, `post_score`, and `vector` from the first two row groups. The resulting 463,500,008-byte file has SHA-256 `75317d9eb2dd01204045160782703fc65d9a61d62d8d5b9efd876771a3f2d09f`. The `story AND post_score >= 50` filter retains 2,531 rows, matching the article.

## Results

All queries use cosine distance. Times are warm in-process search calls, in milliseconds. Recall is the mean overlap with the exact Flat top-k results; `missing` counts unfilled result slots across the 30 references. The single Opus query was warmed once and timed 25 times. The broader sample uses 30 deterministic dataset rows, each warmed once and timed three times. Median and p95 use nearest-rank quantiles. HNSW: `m=16`, `ef_construction=200`, `ef_search=512`. IVF-SQ8: `nlist=256`, `nprobe=64`.

| Suite | Filter | k | Index | Median ms | p95 ms | Recall | Missing |
|---|---|---:|---|---:|---:|---:|---:|
| Opus ×25 | no | 10 | Flat | 4.335 | 4.833 | 100% | 0 |
| Opus ×25 | no | 10 | HNSW | 0.673 | 0.850 | 50% | 0 |
| Opus ×25 | no | 10 | IVF-SQ8 | 5.802 | 6.149 | 100% | 0 |
| Opus ×25 | yes | 10 | Flat | 1.026 | 1.305 | 100% | 0 |
| Opus ×25 | yes | 10 | HNSW | 0.676 | 0.852 | 60% | 0 |
| Opus ×25 | yes | 10 | IVF-SQ8 | 0.542 | 0.630 | 100% | 0 |
| 30 references | no | 10 | Flat | 4.222 | 4.654 | 100% | 0 |
| 30 references | no | 10 | HNSW | 0.954 | 1.513 | 83.00% | 0 |
| 30 references | no | 10 | IVF-SQ8 | 5.465 | 6.377 | 97.33% | 0 |
| 30 references | yes | 10 | Flat | 1.026 | 1.189 | 100% | 0 |
| 30 references | yes | 10 | HNSW | 1.000 | 1.580 | 43.00% | 162 |
| 30 references | yes | 10 | IVF-SQ8 | 0.471 | 0.619 | 87.67% | 0 |
| 30 references | no | 100 | Flat | 4.874 | 5.377 | 100% | 0 |
| 30 references | no | 100 | HNSW | 0.960 | 1.479 | 81.27% | 0 |
| 30 references | no | 100 | IVF-SQ8 | 5.605 | 6.834 | 94.10% | 0 |
| 30 references | yes | 100 | Flat | 1.043 | 1.210 | 100% | 0 |
| 30 references | yes | 100 | HNSW | 0.995 | 1.579 | 6.43% | 2,807 |
| 30 references | yes | 100 | IVF-SQ8 | 0.473 | 0.596 | 76.30% | 0 |

| Index | Build/insert 299k | Insert final 1k |
|---|---:|---:|
| Flat | 11.610 s | 76.965 ms |
| HNSW | 81.941 s | 301.066 ms |
| IVF-SQ8 | 11.108 s | 37.166 ms |

## Interpretation and limits

- HNSW wins unfiltered latency, but its search applies the predicate after graph candidate collection. With only 2,531 eligible rows, it often returns fewer than `k` results. Its graph uses random level assignment; earlier builds of the same data returned 9/10 and 10/10 for Opus, while this saved run returned 5/10. Treat one build's recall as variable.
- IVF-SQ8 is an indexed, trained-cluster search over 384-byte codes. It is **not** ClickHouse's 52-byte RaBitQ full-code scan and does not do exact rescoring from retained Float32 vectors. Its unfiltered top-100 search was slower than Flat in this run.
- These timings exclude REST, WAL, Iceberg/Parquet I/O, title materialization, cold-cache behavior, and merge or compaction work. The insert timings include in-memory index construction and input cloning, not durable writes. They must not be compared numerically with ClickHouse's EC2 server measurements.
- The source file is 59 GB; the extracted benchmark slice is stored locally and ignored by Git. The 10M-row LAION test was not run on this 16 GB machine.

## Reproduce

```sh
python3 -m venv /private/tmp/likhadb-bench-venv
/private/tmp/likhadb-bench-venv/bin/pip install pyarrow
mkdir -p artifacts/benchmarks
/private/tmp/likhadb-bench-venv/bin/python crates/likhadb-bench/extract_hackernews.py artifacts/benchmarks/hackernews_300k.bin
cargo run --release -p likhadb-bench --bin hackernews -- artifacts/benchmarks/hackernews_300k.bin
```

Raw measured output: [results.txt](results.txt).
