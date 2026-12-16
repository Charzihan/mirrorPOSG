# Scripted benchmark

Run from the repository root after syncing the workspace.

```bash
uv run python -m benchmarks.scripted --agents 100 1000 10000 --rounds 3 --max-peers 5 --seed 42
```

The [recorded run](../benchmarks/results.json) used CPython 3.13.15, Linux on WSL2, an AMD Ryzen 9 7950X3D with 32 logical CPUs, a maximum of 32 asyncio workers, in-memory persistence and a one-record window per agent. Each size ran in a fresh process. The native ring fixture supplies the next five IDs in a circular index. Each script checks its visible peer count and submits one tick per phase. The harness fails on an incorrect count, job failure, extra candidate visit, wrong snapshot count or incomplete commit.

| Agents | Jobs | Visits | Elapsed s | Decisions/s | Peak MiB | SHA-256 prefix |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100 | 300 | 1,500 | 0.033 | 9,098 | 26.1 | 028ef282dd4f |
| 1,000 | 3,000 | 15,000 | 0.297 | 10,093 | 39.5 | ae19e9cbd4e2 |
| 10,000 | 30,000 | 150,000 | 3.185 | 9,418 | 168.3 | 762e14f64f9f |

Each run used three shared snapshots, one per phase. A second full run reproduced all three logical digests. Timings are single-run measurements and will vary.

| Agents | Observation s | Policy s | Validation s | Resolution s | Persistence s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 0.0048 | 0.0004 | 0.0041 | 0.0006 | 0.0090 |
| 1,000 | 0.0383 | 0.0033 | 0.0387 | 0.0055 | 0.0864 |
| 10,000 | 0.4428 | 0.0354 | 0.4189 | 0.0874 | 0.8579 |

Elapsed time uses perf_counter from setup through final digest and close, excluding process launch and imports. RSS is the Linux process high-water mark from getrusage(RUSAGE_SELF), reported in KiB in JSON and divided by 1,024 here. It includes interpreter, worlds, journal and serialization buffers.

Observation includes seed derivation. Policy sums per-call latency, which can overlap for waiting coroutines. These scripts do no waiting. Validation includes proposal freezing. Resolution measures native submit. Persistence includes canonical JSON serialization, hashing the record chain and saving the checkpoint. These columns omit other work such as initialization, frame construction, snapshot freezing, schema checks, cognition updates and the final digest.

The measured peer work stayed at five visits per decision across all sizes. Persistence took the most time of the five measured stages at 10,000 agents. Retaining full journal records contributes to RSS even with bounded cognition. Results describe this CPU-only workload and do not estimate inference or service throughput.
