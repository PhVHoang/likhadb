"""Extract the first 300,000 valid rows used by the ClickHouse article.

Requires pyarrow. Reads only needed columns and row groups using anonymous S3
range requests. Output records are little-endian: id u32, score i32,
story flag u8, then 384 Float32 coordinates.
"""

import json
import struct
import sys

import pyarrow.fs as fs
import pyarrow.parquet as pq


SOURCE = "clickhouse-datasets/hackernews-miniLM/hackernews_part_1_of_1.parquet"
TARGET = 300_000


def main(path):
    s3 = fs.S3FileSystem(anonymous=True, region="us-east-1")
    parquet = pq.ParquetFile(s3.open_input_file(SOURCE))
    count = 0
    with open(path, "wb") as out:
        out.write(b"HNB1")
        out.write(struct.pack("<I", TARGET))
        for group in range(parquet.num_row_groups):
            table = parquet.read_row_group(
                group, columns=["id", "metadata", "post_score", "vector"]
            )
            ids = table["id"].to_pylist()
            metadata = table["metadata"].to_pylist()
            scores = table["post_score"].to_pylist()
            vectors = table["vector"].to_pylist()
            for row_id, meta, score, vector in zip(ids, metadata, scores, vectors):
                if len(vector) != 384:
                    continue
                story = json.loads(meta).get("type") == "story"
                out.write(struct.pack("<IiB384f", row_id, score, story, *vector))
                count += 1
                if count == TARGET:
                    print(f"wrote {count} rows from {group + 1} row groups to {path}")
                    return
    raise RuntimeError(f"source ended after {count} valid rows")


if __name__ == "__main__":
    main(sys.argv[1])
