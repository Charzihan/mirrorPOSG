"""Provider-owned worlds. The base implements the native barrier protocol."""

import json
from abc import ABC, abstractmethod
from typing import Any

from mirrorposg_core.codec import digest, dump
from mirrorposg_core.messages import (
    Action,
    DecisionBatch,
    DecisionContext,
    Disposition,
    EnvironmentCapabilities,
    ExecutionOutcome,
    FrameKey,
    Identity,
    PhaseFailure,
    Plan,
    Receipt,
    Result,
    Terminal,
)


def check_batch(frame: DecisionContext, batch: DecisionBatch) -> None:
    if (
        batch.contract != 1
        or batch.key != frame.key
        or batch.deadline != frame.deadline
        or tuple(e.job for e in batch.entries) != frame.jobs
    ):
        raise ValueError("stale or incomplete batch")
    for e in batch.entries:
        if e.status == Disposition.APPROVED and (
            not e.proposal or e.proposal.job != e.job or e.proposal.key != frame.key
        ):
            raise ValueError("unbound proposal")


class Native(ABC):
    name: str
    restricted = False
    roles: tuple[str, ...] = ()

    def __init__(self, fixture: dict[str, Any], seed: int):
        self.fixture = fixture
        self.seed = seed
        self.turn = 0
        self.world: dict[str, Any] = {}
        self.identity: Identity
        self.frame: DecisionContext | None = None
        self.closed = True
        self.cache: dict[str, tuple[DecisionBatch, ExecutionOutcome]] = {}
        self.terminal: str | None = None

    async def open(self, identity: Identity, checkpoint: str | None) -> EnvironmentCapabilities:
        if not self.closed:
            raise RuntimeError("already open")
        self.identity = identity
        self.cache.clear()
        self.frame = None
        self.world = json.loads(dump(self.fixture))
        self.turn = 0
        self.terminal = None
        if checkpoint is not None:
            info = json.loads(checkpoint)
            self.world = info["world"]
            self.turn = info["version"]
            self.terminal = info["terminal"]
            if checkpoint != self.checkpoint():
                raise ValueError("incompatible native checkpoint")
        self.closed = False
        return EnvironmentCapabilities(
            self.name, Plan.NATIVE, "core", True, self.restricted, roles=self.roles
        )

    def checkpoint(self) -> str:
        return dump(
            {
                "format": 1,
                "identity": self.identity,
                "provider": self.name,
                "fixture": digest(self.fixture),
                "seed": self.seed,
                "version": self.turn,
                "world": self.world,
                "terminal": self.terminal,
            }
        ).decode()

    def version(self) -> int:
        return self.turn

    def key(self, phase: str, round_number: int) -> FrameKey:
        return FrameKey(self.identity, self.turn, round_number, phase, f"b{self.turn}")

    @abstractmethod
    def build(self) -> DecisionContext: ...

    @abstractmethod
    def resolve(self, batch: DecisionBatch) -> tuple[tuple[Receipt, ...], str | None]: ...

    async def next_frame(self) -> DecisionContext | Terminal:
        if self.closed:
            raise RuntimeError("closed")
        if self.terminal:
            return Terminal(self.identity, self.turn, self.terminal)
        if self.frame is None:
            self.frame = self.build()
        return self.frame

    def fallback(self, batch: DecisionBatch) -> None:
        if self.frame is None:
            raise ValueError("no frame")
        for e in batch.entries:
            if e.status != Disposition.APPROVED and not any(
                o.operation == self.world.get("fallback")
                and o.group == e.job.membership
                and o.target is None
                and not o.parameters
                for o in self.frame.spaces[e.job.decision].options
            ):
                raise PhaseFailure("no legal fallback")

    async def submit(self, batch: DecisionBatch) -> ExecutionOutcome:
        if self.closed:
            raise RuntimeError("closed")
        previous = self.cache.get(batch.key.batch)
        if previous:
            if previous[0] != batch:
                raise ValueError("conflicting retry")
            return previous[1]
        if self.frame is None:
            raise ValueError("unsolicited batch")
        check_batch(self.frame, batch)
        self.fallback(batch)
        receipts, self.terminal = self.resolve(batch)
        self.turn += 1
        out = ExecutionOutcome(batch.key, receipts, self.turn, self.terminal)
        self.cache[batch.key.batch] = (batch, out)
        self.frame = None
        return out

    async def reconcile(self, key: FrameKey) -> ExecutionOutcome | None:
        previous = self.cache.get(key.batch)
        return previous[1] if previous and previous[0].key == key else None

    async def close(self) -> None:
        self.closed = True


class Economy(Native):
    name = "economy-v1"
    roles = ("buyer",)

    def build(self) -> DecisionContext:
        from mirrorposg_core.messages import (
            ActionSpace,
            EnvironmentSnapshot,
            Job,
            Option,
            Parameter,
            Participant,
        )

        accounts = self.world["accounts"]
        jobs = tuple(Job(a, f"{self.turn}-{a}") for a in sorted(accounts))
        options = [Option("buy", parameters={"units": Parameter("int", 1, 1)})]
        if self.world.get("fallback") == "wait":
            options.append(Option("wait"))
        snapshot = EnvironmentSnapshot(
            {"stock": self.world["stock"]},
            {},
            {a: {"balance": v} for a, v in accounts.items()},
            {a: Participant(("buyer",), {}) for a in accounts},
            (),
            {"price": self.world["price"]},
            {
                "effect.units": "int",
                "agent.balance": "int",
                "world.stock": "int",
                "rule.price": "int",
            },
            {},
        )
        return DecisionContext(
            self.key("market", self.turn + 1),
            snapshot,
            jobs,
            {j.decision: ActionSpace(tuple(options)) for j in jobs},
        )

    def resolve(self, batch: DecisionBatch) -> tuple[tuple[Receipt, ...], str | None]:
        import random

        price = self.world["price"]
        accounts = self.world["accounts"]
        remaining = self.world["stock"]
        order = list(batch.entries)
        random.Random(self.seed + self.turn).shuffle(order)
        results: dict[str, Receipt] = {}
        if self.world.get("fallback") not in (None, "wait"):
            raise ValueError("invalid fallback")
        for e in order:
            a = e.job.actor
            if e.status != Disposition.APPROVED or not e.proposal:
                receipt = Receipt(e.job, Result.FALLBACK, Action("wait"))
            elif e.proposal.action == Action("wait"):
                receipt = Receipt(e.job, Result.EXECUTED, e.proposal.action)
            elif (
                e.proposal.action != Action("buy", arguments={"units": 1})
                or remaining < 1
                or accounts[a] < price
            ):
                receipt = Receipt(e.job, Result.REJECTED, diagnosis="infeasible")
            else:
                remaining -= 1
                accounts[a] -= price
                receipt = Receipt(e.job, Result.EXECUTED, e.proposal.action, {"units": 1}, 1.0)
            results[a] = receipt
        self.world["stock"] = remaining
        return tuple(results[e.job.actor] for e in batch.entries), "market_closed"
