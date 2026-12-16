"""Each size runs in a fresh process so Linux max RSS is attributable to that size."""

import argparse
import asyncio
import json
import os
import platform
import resource
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path
from time import perf_counter

from mirrorposg_core.access import Access, Grant, Settings
from mirrorposg_core.controller import Controller
from mirrorposg_core.messages import (
    Action,
    ActionSpace,
    AgentDecisionContext,
    DecisionBatch,
    DecisionContext,
    Disposition,
    EnvironmentSnapshot,
    Identity,
    Job,
    Option,
    Participant,
    Receipt,
    Result,
    Status,
)
from mirrorposg_core.policies import Scripted
from mirrorposg_core.replay import Configuration
from mirrorposg_environment.native import Native
from mirrorposg_persistence import MemoryStore


class Ring(Native):
    name = "ring-v1"
    roles = ("node",)

    def build(self) -> DecisionContext:
        n: int = self.fixture["size"]
        ids = [str(i) for i in range(n)]
        count = min(n - 1, self.fixture["peers"])
        index = {a: tuple(ids[(i + k + 1) % n] for k in range(count)) for i, a in enumerate(ids)}
        jobs = tuple(Job(a, f"{self.turn}-{a}") for a in ids)
        snapshot = EnvironmentSnapshot(
            {},
            {},
            {a: {"value": (i + self.seed + self.turn) % 97} for i, a in enumerate(ids)},
            {a: Participant(("node",), {}) for a in ids},
            (),
            {},
            {"agent.value": "int"},
            index,
        )
        menu = ActionSpace((Option("tick"),))
        return DecisionContext(
            self.key("tick", self.turn + 1), snapshot, jobs, {j.decision: menu for j in jobs}
        )

    def resolve(self, batch: DecisionBatch) -> tuple[tuple[Receipt, ...], str | None]:
        if any(e.status != Disposition.APPROVED for e in batch.entries):
            raise ValueError("benchmark job failed")
        receipts = tuple(Receipt(e.job, Result.EXECUTED, Action("tick")) for e in batch.entries)
        return receipts, "complete" if self.turn + 1 == self.fixture["rounds"] else None


async def measure(n: int, rounds: int, peers: int, seed: int, workers: int) -> dict[str, object]:
    start = perf_counter()
    env = Ring({"size": n, "peers": peers, "rounds": rounds}, seed)
    role = Access({"node": (Grant("peer.value"), Grant("action.tick"))})
    cfg = Settings(max_peers=peers, memory="window", limit=1)
    config = Configuration("ring-v1", seed, {str(i): cfg for i in range(n)}, role)

    def choose(context: AgentDecisionContext) -> Action:
        if len(context.observation.peers) != min(peers, n - 1):
            raise ValueError("incorrect peer count")
        return Action("tick")

    policy = Scripted(choose)
    c = Controller(
        Identity(f"ring-{n}", "main"),
        env,
        MemoryStore(),
        config,
        {a: policy for a in config.settings},
        workers=workers,
    )
    await c.start()
    await c.run()
    m = c.metrics
    if (
        c.state.status != Status.FINISHED
        or m.jobs != n * rounds
        or m.snapshots != rounds
        or m.visits != n * rounds * min(peers, n - 1)
        or c.state.cursor != rounds
    ):
        raise ValueError("invalid benchmark")
    checksum = c.logical_digest()
    await c.close()
    elapsed = perf_counter() - start
    return dict(
        agents=n,
        rounds=rounds,
        seed=seed,
        workers=workers,
        max_peers=peers,
        storage="memory",
        elapsed_s=elapsed,
        decisions_per_s=m.jobs / elapsed,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        digest=checksum,
        **asdict(m),
    )


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--agents", nargs="+", type=int, default=[100, 1000, 10000])
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--max-peers", type=int, default=5)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--workers", type=int, default=32)
    p.add_argument("--output", type=Path, default=Path(__file__).with_name("results.json"))
    p.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    args = p.parse_args()
    if min(*args.agents, args.rounds, args.workers) < 1 or args.max_peers < 0:
        p.error("sizes, rounds and workers must be positive, peers nonnegative")
    if args.child:
        print(
            json.dumps(
                asyncio.run(
                    measure(args.agents[0], args.rounds, args.max_peers, args.seed, args.workers)
                )
            )
        )
        return
    cpu = next(
        line.split(":", 1)[1].strip()
        for line in Path("/proc/cpuinfo").read_text().splitlines()
        if line.startswith("model name")
    )
    runs: list[dict[str, object]] = []
    for n in args.agents:
        data = subprocess.check_output(
            [
                sys.executable,
                "-m",
                "benchmarks.scripted",
                "--child",
                "--agents",
                str(n),
                "--rounds",
                str(args.rounds),
                "--workers",
                str(args.workers),
                "--max-peers",
                str(args.max_peers),
                "--seed",
                str(args.seed),
            ],
            text=True,
        )
        runs.append(json.loads(data))
        print(data.strip(), flush=True)
    result = {
        "cpu": cpu,
        "logical_cpus": os.cpu_count(),
        "python": platform.python_version(),
        "os": platform.platform(),
        "peak_method": "Linux getrusage(RUSAGE_SELF).ru_maxrss in a fresh process per size, KiB",
        "timings": "Seconds. Observation and validation are sequential. Policy sums per-call latency, which can overlap for async policies. Persistence includes serialization.",
        "runs": runs,
    }
    args.output.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
