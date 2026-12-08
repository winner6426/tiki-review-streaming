"""Tạo dữ liệu benchmark latency model sentiment từ review thô đã cào.

    python -m src.bench.build_dataset --frac 0.3

Chỉ lấy review có nội dung (>= 10 ký tự), vì model chỉ chạy trên content.
Nhãn suy từ số sao (4-5 sao = tích cực). Model DL không train; model ML train trên train.parquet
(--train), lấy từ các sản phẩm khác hẳn tập test/stream.

Ghi ra data/bench/:
    test.parquet    đo tốc độ offline của từng model (--test-n dòng)
    stream.parquet  phát lại vào Kafka để đo latency streaming (--stream-n dòng)
"""
import argparse
import glob
import gzip
import json
import logging
import os
import random
import re

import pandas as pd

from src.common import config

log = logging.getLogger(__name__)
TAG = re.compile(r"<[^>]+>")
SPACE = re.compile(r"\s+")


def clean(text: str | None) -> str:
    if not text:
        return ""
    return SPACE.sub(" ", TAG.sub(" ", text)).strip()


def read_rows(files, min_len):
    log.info("Đọc %d file review", len(files))
    rows = []
    for i, path in enumerate(files):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                d = json.loads(line)
                content = clean(d.get("content"))
                if len(content) >= min_len and d.get("rating") in (1, 2, 3, 4, 5):
                    rows.append((d["id"], d["product_id"], d["rating"], content, d.get("created_at")))
        if (i + 1) % 2000 == 0:
            log.info("  %d/%d file, %d review có nội dung", i + 1, len(files), len(rows))
    df = (pd.DataFrame(rows, columns=["review_id", "product_id", "rating", "content", "created_at"])
          .drop_duplicates("review_id")
          .sample(frac=1, random_state=1))
    df["is_positive"] = df["rating"] >= 4
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default=config.SOURCE_RAW)
    ap.add_argument("--out", default="data/bench")
    ap.add_argument("--frac", type=float, default=0.3, help="tỉ lệ file sản phẩm được đọc")
    ap.add_argument("--min-len", type=int, default=10)
    ap.add_argument("--test-n", type=int, default=2_000)
    ap.add_argument("--stream-n", type=int, default=30_000)
    ap.add_argument("--train", action="store_true",
                    help="chỉ tạo train.parquet cho model ML, từ các sản phẩm KHÔNG nằm trong tập test/stream")
    ap.add_argument("--train-frac", type=float, default=0.25)
    ap.add_argument("--train-max", type=int, default=100_000)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    all_files = sorted(glob.glob(os.path.join(args.raw, "reviews", "*.jsonl.gz")))
    files = random.Random(42).sample(all_files, int(len(all_files) * args.frac))
    if args.train:
        # mỗi file là một sản phẩm, nên lấy file ngoài tập test/stream là tách được theo sản phẩm
        rest = sorted(set(all_files) - set(files))
        train_files = random.Random(7).sample(rest, int(len(all_files) * args.train_frac))
        df = read_rows(train_files, args.min_len).head(args.train_max)
        df.to_parquet(os.path.join(args.out, "train.parquet"), index=False)
        log.info("train %d dòng, tích cực %.1f%%", len(df), 100 * df["is_positive"].mean())
        return

    df = read_rows(files, args.min_len)
    test, stream = df.head(args.test_n), df.iloc[args.test_n:args.test_n + args.stream_n]

    os.makedirs(args.out, exist_ok=True)
    for name, part in [("test", test), ("stream", stream)]:
        part.to_parquet(os.path.join(args.out, f"{name}.parquet"), index=False)
        log.info("%-6s %7d dòng, tích cực %.1f%%, độ dài trung vị %d ký tự", name, len(part),
                 100 * part["is_positive"].mean(), part["content"].str.len().median())


if __name__ == "__main__":
    main()
