import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from time import monotonic, perf_counter
from typing import Protocol

from .access import Access, Projection, Settings
from .codec import freeze
from .messages import (
    AgentCognitiveState,
    AgentDecision,
    AgentDecisionContext,
    DecisionBatch,
    DecisionContext,
    DecisionPolicy,
    Disposition,
    Job,
    Submission,
)


class Clock(Protocol):
    def now(self) -> float: ...
    async def until(self, deadline: float) -> None: ...


class SystemClock:
    def now(self) -> float:
        return monotonic()

    async def until(self, deadline: float) -> None:
        await asyncio.sleep(max(0, deadline - self.now()))


@dataclass
class Metrics:
    observation: float = 0.0
    policy: float = 0.0
    validation: float = 0.0
    resolution: float = 0.0
    persistence: float = 0.0
    visits: int = 0
    snapshots: int = 0
    jobs: int = 0


type Contexts = dict[str, AgentDecisionContext]


def observe(
    frame: DecisionContext,
    access: Access,
    settings: Mapping[str, Settings],
    memories: Mapping[str, AgentCognitiveState],
    seed: int,
    metrics: Metrics,
) -> Contexts:
    start = perf_counter()
    contexts: Contexts = {}
    for j in frame.jobs:
        p = Projection(frame, j, access, settings[j.actor])
        contexts[j.decision] = p.context(memories[j.actor], seed)
        metrics.visits += p.visits
    metrics.observation += perf_counter() - start
    return contexts


async def dispatch(
    frame: DecisionContext,
    access: Access,
    settings: Mapping[str, Settings],
    contexts: Contexts,
    policies: Mapping[str, DecisionPolicy],
    workers: int,
    clock: Clock,
    margin: float,
    metrics: Metrics,
) -> DecisionBatch:
    cutoff = None if frame.deadline is None else frame.deadline - margin
    queue = iter(frame.jobs)
    entries: dict[str, Submission] = {}
    metrics.jobs += len(frame.jobs)

    def expired() -> bool:
        return cutoff is not None and clock.now() >= cutoff

    async def ask(j: Job) -> Submission:
        ctx = contexts[j.decision]
        start = perf_counter()
        try:
            decision = await policies[j.actor].decide(ctx)
        except Exception:  # noqa: BLE001 - isolate third-party policy failures
            return Submission(j, Disposition.MISSING, None, "policy_error")
        finally:
            metrics.policy += perf_counter() - start
        start = perf_counter()
        try:
            if type(decision) is not AgentDecision:
                raise ValueError("malformed")
            return Projection(frame, j, access, settings[j.actor]).validate(
                freeze(decision), ctx.observation
            )
        except (ValueError, TypeError, RecursionError):
            return Submission(j, Disposition.DENIED, None, "malformed")
        finally:
            metrics.validation += perf_counter() - start

    async def worker() -> None:
        for j in queue:
            if expired():
                return
            sent = await ask(j)
            if expired():
                return
            entries[j.decision] = sent

    tasks = [asyncio.create_task(worker()) for _ in range(min(workers, len(frame.jobs)))]
    timer = asyncio.create_task(clock.until(cutoff)) if cutoff is not None else None
    try:
        if timer:
            waiting = set(tasks)
            while waiting:
                done, _ = await asyncio.wait(waiting | {timer}, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
                if timer in done:
                    break
                waiting -= done
        else:
            await asyncio.gather(*tasks)
    finally:
        if timer:
            tasks.append(timer)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    return DecisionBatch(
        frame.key,
        tuple(
            entries.get(j.decision) or Submission(j, Disposition.MISSING, None, "deadline")
            for j in frame.jobs
        ),
        frame.deadline,
    )
