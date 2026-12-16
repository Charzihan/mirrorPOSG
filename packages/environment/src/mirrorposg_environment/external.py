"""An independently advanced, one-tick game plus a translator to the V1 port."""

import asyncio

from mirrorposg_core.codec import digest
from mirrorposg_core.messages import (
    Action,
    ActionSpace,
    DecisionBatch,
    DecisionContext,
    Disposition,
    EnvironmentCapabilities,
    EnvironmentSnapshot,
    ExecutionOutcome,
    FrameKey,
    Identity,
    Job,
    Option,
    Participant,
    Plan,
    Receipt,
    Result,
    Terminal,
)

from .game import FakeGame, Report, Turn
from .native import check_batch


class VirtualClock:
    """Advance a simulated timer after ready callbacks, without sleeping in real time."""

    def __init__(self) -> None:
        self.time = 0.0

    def now(self) -> float:
        return self.time

    async def until(self, deadline: float) -> None:
        await asyncio.sleep(0)
        self.time = max(self.time, deadline)


class GameAdapter:
    def __init__(self, game: FakeGame, *, drop_ack: bool = True, available: bool = True):
        self.game = game
        self.drop_ack = drop_ack
        self.available = available
        self.reconciliations = 0
        self.frame: DecisionContext | None = None
        self.closed = True
        self.identity: Identity

    async def open(self, identity: Identity, checkpoint: str | None) -> EnvironmentCapabilities:
        binding = (identity.session, identity.timeline)
        if self.game.binding not in (None, binding) or not self.closed:
            raise ValueError("wrong game identity")
        self.identity = identity
        if checkpoint is not None and checkpoint != self.checkpoint():
            raise ValueError("wrong game")
        self.game.binding = binding
        self.closed = False
        return EnvironmentCapabilities(
            "game-v1", Plan.EXTERNAL, "game", False, True, roles=("player",)
        )

    def checkpoint(self) -> str:
        # Stable attachment token. Only the game holds mutable state and dedup receipts.
        return digest((self.identity, self.game.instance, self.game.fixture))

    def version(self) -> int:
        return self.game.version

    def _jobs(self) -> tuple[Job, ...]:
        if not self.game.tick:
            raise ValueError("no tick")
        return tuple(Job(a, "move-" + a) for a in self.game.tick.players)

    def _key(self, version: int) -> FrameKey:
        return FrameKey(self.identity, version, 1, "move", "tick-0")

    async def next_frame(self) -> DecisionContext | Terminal:
        if self.closed:
            raise RuntimeError("closed")
        g = self.game
        if g.executions:
            return Terminal(self.identity, g.version, "tick_complete")
        if self.frame is None:
            tick = g.tick if g.tick and g.inbox.empty() else await g.inbox.get()
            key = self._key(tick.version)
            jobs = self._jobs()
            spaces = {
                j.decision: ActionSpace((Option("advance"), Option("hold"), Option("admin")))
                for j in jobs
            }
            snapshot = EnvironmentSnapshot(
                {"data": {"map": ("open", "open"), "hidden": g.fixture["hidden"]}},
                {},
                {a: {"position": v} for a, v in g.positions.items()},
                {a: Participant(("player",), {}) for a in tick.players},
                (),
                {},
                {
                    "effect.position": "int",
                    "world.data.map": "str[]",
                    "world.data.hidden": "str",
                    "agent.position": "int",
                },
                {},
            )
            views = {
                a: ("world.data.map", "self.position", "action.advance", "action.hold")
                for a in tick.players
            }
            deadline = g.clock.now() + (tick.expires - g.now())
            self.frame = DecisionContext(key, snapshot, jobs, spaces, views, deadline)
        return self.frame

    def _translate(self, key: FrameKey, report: Report) -> ExecutionOutcome:
        receipts: list[Receipt] = []
        for j in self._jobs():
            move, reason, position = report.results[j.actor]
            receipts.append(
                Receipt(
                    j,
                    Result.EXECUTED if reason == "ok" else Result.FALLBACK,
                    Action(move),
                    {"position": position},
                    diagnosis=reason,
                )
            )
        return ExecutionOutcome(key, tuple(receipts), report.version, "tick_complete")

    async def submit(self, batch: DecisionBatch) -> ExecutionOutcome:
        if self.closed or self.frame is None:
            raise ValueError("no tick")
        check_batch(self.frame, batch)
        moves = {
            e.job.actor: e.proposal.action.operation
            for e in batch.entries
            if e.status == Disposition.APPROVED and e.proposal
        }
        turn = Turn(batch.key.batch, batch.key.version, digest(batch), moves)
        result = self.game.deliver(turn)
        self.game.deliver(turn)  # duplicate delivery
        if self.drop_ack:
            self.drop_ack = False
            raise ConnectionError("ack dropped")
        return self._translate(batch.key, result)

    async def reconcile(self, key: FrameKey) -> ExecutionOutcome | None:
        self.reconciliations += 1
        stored = self.game.results.get(key.batch)
        if (
            self.available
            and stored
            and self.game.tick
            and key == self._key(self.game.tick.version)
        ):
            return self._translate(key, stored[1])
        return None

    async def close(self) -> None:
        self.closed = True
