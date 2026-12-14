from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import os
import statistics
import tempfile
import time
from pathlib import Path

from benchmarks.harness import ProcessCluster

MIB = 1024 * 1024
RESULTS = Path(__file__).parent / "results"


def percentiles(samples_ms: list[float]) -> dict[str, float]:
    q = statistics.quantiles(samples_ms, n=100, method="inclusive")
    return {
        "p50_ms": q[49],
        "p95_ms": q[94],
        "p99_ms": q[98],
        "max_ms": max(samples_ms),
    }


async def run(runs: int, warmup: int, rf: int) -> list[dict]:
    rows = []
    cluster = await ProcessCluster(n_nodes=4, rf=rf).start()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "one_chunk.bin"
            src.write_bytes(os.urandom(MIB))
            out = Path(tmp) / "out.bin"
            client = cluster.client(concurrency=1, timeout=30)
            up_ms: list[float] = []
            down_ms: list[float] = []
            for i in range(warmup + runs):
                name = f"lat-{i}"  # fresh name per run: no overwrites
                t = time.perf_counter()
                await client.upload(src, name, chunk_size=MIB)
                up = (time.perf_counter() - t) * 1000
                t = time.perf_counter()
                await client.download(name, out)  # verifies SHA-256 inside
                down = (time.perf_counter() - t) * 1000
                await client.delete(name)
                if i >= warmup:  # drop warm-up samples
                    up_ms.append(up)
                    down_ms.append(down)
            for op, samples in (("upload", up_ms), ("download", down_ms)):
                rows.append(
                    {
                        "rf": rf,
                        "op": op,
                        "runs": runs,
                        **{k: round(v, 2) for k, v in percentiles(samples).items()},
                    }
                )
    finally:
        await cluster.stop()
    return rows


async def main() -> None:
    logging.getLogger("vektorfs").setLevel(logging.CRITICAL)
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=300)
    ap.add_argument("--warmup", type=int, default=20)
    args = ap.parse_args()
    rows: list[dict] = []
    for rf in (1, 3):
        rows += await run(args.runs, args.warmup, rf)
    for r in rows:
        print(r)
    RESULTS.mkdir(exist_ok=True)
    with (RESULTS / "latency.csv").open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print("  -> benchmarks/results/latency.csv")


if __name__ == "__main__":
    asyncio.run(main())
