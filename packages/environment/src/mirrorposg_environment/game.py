"""Small game with its own wire values, inbox, time base, world and receipt ledger."""

import asyncio
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import uuid4


class TimeSource(Protocol):
    def now(self) -> float: ...
    async def until(self, deadline: float) -> None: ...


@dataclass(frozen=True)
class Tick:
    version: int
    expires: float
    players: tuple[str, ...]


@dataclass(frozen=True)
class Turn:
    tag: str
    version: int
    fingerprint: str
    moves: dict[str, str]


@dataclass(frozen=True)
class Report:
    version: int
    results: dict[str, tuple[str, str, int]]


class FakeGame:
    offset = 1000.0

    def __init__(self, fixture: dict[str, Any], clock: TimeSource):
        self.fixture = fixture
        self.clock = clock
        self.version = 0
        self.executions = 0
        self.deliveries = 0
        self.blocked: set[str] = set()
        self.inbox: asyncio.Queue[Tick] = asyncio.Queue()
        self.results: dict[str, tuple[Turn, Report]] = {}
        self.tick: Tick | None = None
        self.binding: tuple[str, str] | None = None
        self.instance = uuid4().hex  # only for attachment, never enters gameplay or replay
        self.positions = {a: 0 for a in fixture["actors"]}

    def now(self) -> float:
        return self.offset + self.clock.now()

    def publish(self) -> None:
        if self.tick is not None:
            raise RuntimeError("tick already published")
        self.tick = Tick(self.version, self.now() + self.fixture["seconds"], tuple(self.positions))
        self.inbox.put_nowait(self.tick)

    def change_world(self) -> None:
        self.blocked.add(self.fixture["blocked"])
        self.version += 1

    def deliver(self, turn: Turn) -> Report:
        self.deliveries += 1
        if turn.tag in self.results:
            old, report = self.results[turn.tag]
            if turn != old:
                raise ValueError("conflicting retry")
            return report
        tick = self.tick
        if not tick or self.executions or tick.version != turn.version:
            raise ValueError("stale tick")
        arrived = self.now()
        self.change_world()
        results: dict[str, tuple[str, str, int]] = {}
        for actor in tick.players:
            move = turn.moves.get(actor)
            if arrived >= tick.expires or move is None:
                actual, reason = self.fixture["fallback"], "absent"
            elif move == "hold":
                actual, reason = move, "ok"
            elif actor in self.blocked or move != "advance":
                actual, reason = self.fixture["fallback"], "stale"
            else:
                actual, reason = move, "ok"
                self.positions[actor] += 1
            results[actor] = (actual, reason, self.positions[actor])
        self.executions += 1
        self.version += 1
        report = Report(self.version, results)
        self.results[turn.tag] = (turn, report)
        return report
