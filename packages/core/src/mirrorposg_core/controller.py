"""One writer per timeline, one phase in flight."""

import asyncio
import inspect
import math
from collections.abc import Mapping
from dataclasses import dataclass, replace
from time import perf_counter
from types import MappingProxyType

from .access import check_frame, initial
from .codec import digest, dump, freeze, load
from .dispatch import Clock, Contexts, Metrics, SystemClock, dispatch, observe
from .messages import (
    VERSION,
    AgentCognitiveState,
    DecisionContext,
    DecisionPolicy,
    EnvironmentCapabilities,
    EnvironmentPort,
    ExecutionOutcome,
    ExecutionState,
    Identity,
    Pending,
    PersistencePort,
    PhaseFailure,
    Plan,
    Status,
    Terminal,
)
from .replay import (
    Checkpoint,
    Configuration,
    Record,
    advance,
    chain_next,
    checkpoint,
    correlate,
    record_for,
    replay,
)


@dataclass(frozen=True, slots=True)
class Strategy:
    external: bool
    views: bool
    margin: float

    @classmethod
    def bind(cls, c: EnvironmentCapabilities, margin: float) -> "Strategy":
        if c.contract != VERSION or not c.provider:
            raise ValueError("unsupported contract")
        match (c.plan, c.clock, c.pausable):
            case (Plan.NATIVE, "core", True):
                return cls(False, c.restricted_views, 0.0)
            case (Plan.EXTERNAL, "game", False):
                return cls(True, c.restricted_views, margin)
            case _:
                raise ValueError("unsupported plan")

    def check(self, f: DecisionContext) -> None:
        if (
            f.contract != VERSION
            or self.external != (f.deadline is not None)
            or f.views is not None
            and not self.views
        ):
            raise ValueError("unsupported frame")


class Controller:
    def __init__(
        self,
        identity: Identity,
        provider: EnvironmentPort,
        store: PersistencePort,
        config: Configuration,
        policies: Mapping[str, DecisionPolicy],
        *,
        workers: int = 32,
        clock: Clock | None = None,
        margin: float = 0.01,
    ):
        self.env = provider
        self.store = store
        self.config = freeze(config)
        self.policies = dict(policies)
        self.state: ExecutionState = ExecutionState(freeze(identity))
        self.workers = workers
        self.clock = clock or SystemClock()
        self.margin = margin
        self.metrics = Metrics()
        self._pause = False
        self._chain = ""
        self._provider = ""
        self._minds: Mapping[str, AgentCognitiveState] = {}
        self._plan: Strategy
        self._batches: set[str] = set()
        self._task: asyncio.Task[object] | None = None
        self._in_phase = False

    @property
    def cognition(self) -> Mapping[str, AgentCognitiveState]:
        return MappingProxyType(self._minds)

    def inspect(self) -> ExecutionState:
        return self.state

    def _require(self, *allowed: Status) -> None:
        if self.state.status not in allowed:
            raise RuntimeError(f"invalid transition from {self.state.status}")

    def _save(
        self, state: ExecutionState, minds: Mapping[str, AgentCognitiveState], record: bytes | None
    ) -> None:
        start = perf_counter()
        i = state.identity
        chain = chain_next(self._chain, record) if record else self._chain
        cp = Checkpoint(self.config, self._provider, self.env.checkpoint(), state, minds, chain)
        self.store.save(
            i.session, i.timeline, self.state.cursor, dump(cp), [record] if record else []
        )
        self._chain = chain
        self._minds = minds
        self.state = state
        self.metrics.persistence += perf_counter() - start

    def logical_digest(self) -> str:
        return digest((self._chain, self.state.version, self.state.reason, self._minds))

    async def start(self, *, restore: bool = False) -> Status:
        self._require(Status.NEW)
        i = self.state.identity
        cfg = self.config
        if (
            not i.session
            or not i.timeline
            or not cfg.scenario
            or not self.workers > 0
            or not math.isfinite(self.margin)
            or self.margin < 0
            or cfg.settings.keys() != self.policies.keys()
        ):
            raise ValueError("invalid setup")
        cfg.access.check()
        for a, s in cfg.settings.items():
            s.check()
            if not a or not inspect.iscoroutinefunction(getattr(self.policies[a], "decide", None)):
                raise ValueError("invalid policy")
            try:
                inspect.signature(self.policies[a].decide).bind(object())
            except TypeError as exc:
                raise ValueError("invalid policy signature") from exc
        cp = checkpoint(self.store, i) if restore else None
        if cp:
            replay(self.store, i)
        if cp and cp.config != cfg:
            raise ValueError("configuration mismatch")
        if not cp and self.store.load(i.session, i.timeline) is not None:
            raise ValueError("timeline exists")
        self.state = replace(self.state, status=Status.BUSY)
        try:
            self._task = asyncio.current_task()
            caps = freeze(await self.env.open(i, cp.environment if cp else None))
            self._plan = Strategy.bind(caps, self.margin)
            if any(role not in cfg.access.roles for role in caps.roles):
                raise ValueError("unknown role")
            self._provider = caps.provider
            if cp:
                if cp.provider != self._provider or (
                    not cp.state.pending
                    and (
                        cp.state.version != self.env.version()
                        or cp.environment != self.env.checkpoint()
                    )
                ):
                    raise ValueError("environment mismatch")
                for raw in self.store.read(i.session, i.timeline):
                    pending = load(Record, raw).pending
                    if pending:
                        self._batches.add(pending.frame.key.batch)
                self.state = cp.state
                self._chain = cp.chain
                self._minds = cp.minds
                if self.state.pending:
                    return await self.recover()
            else:
                if self.env.version() != 0:
                    raise ValueError("attach requires corresponding checkpoint")
                self._chain = digest((i, cfg, caps.provider))
                self._save(
                    replace(self.state, status=Status.READY),
                    {a: initial(s) for a, s in cfg.settings.items()},
                    None,
                )
            return self.state.status
        except BaseException:
            self.state = replace(self.state, status=Status.FAILED)
            await self.env.close()
            raise
        finally:
            self._task = None

    def pause(self) -> str:
        self._require(Status.BUSY, Status.READY)
        if self.state.status == Status.BUSY and not self._in_phase:
            return "unavailable"
        if self._plan.external:
            return "unsupported"
        if self.state.status == Status.READY:
            self.state = replace(self.state, status=Status.PAUSED)
            return "paused"
        self._pause = True
        return "requested"

    def resume(self) -> Status:
        self._require(Status.PAUSED)
        self.state = replace(self.state, status=Status.READY)
        return self.state.status

    def _observe(self, f: DecisionContext) -> Contexts:
        cfg = self.config
        return observe(f, cfg.access, cfg.settings, self._minds, cfg.seed, self.metrics)

    def _commit(self, p: Pending, result: ExecutionOutcome, contexts: Contexts) -> Status:
        out = freeze(result)
        correlate(p.frame, p.batch, out)
        if self.env.version() != out.version:
            raise ValueError("outcome version mismatch")
        minds = advance(self._minds, self.config, p.frame, contexts, p.batch, out)
        status = Status.FINISHED if out.terminal else Status.PAUSED if self._pause else Status.READY
        state = ExecutionState(
            self.state.identity,
            status,
            out.version,
            self.state.cursor + 1,
            out,
            current=p.frame.key,
            reason=out.terminal or "",
        )
        start = perf_counter()
        raw = record_for(p, out)
        self.metrics.persistence += perf_counter() - start
        self._save(state, minds, raw)
        self._pause = False
        self._batches.add(p.frame.key.batch)
        return status

    async def _reconcile(self, p: Pending, contexts: Contexts | None = None) -> Status:
        try:
            result = await self.env.reconcile(p.frame.key)
        except (ConnectionError, TimeoutError):
            result = None
        if result is None:
            self.state = replace(self.state, status=Status.RECOVERABLE)
            return self.state.status
        return self._commit(p, result, contexts or self._observe(p.frame))

    async def recover(self) -> Status:
        self._require(Status.RECOVERABLE)
        pending = self.state.pending
        if pending is None:
            raise RuntimeError("missing pending batch")
        self.state = replace(self.state, status=Status.BUSY)
        try:
            self._task = asyncio.current_task()
            return await self._reconcile(pending)
        except BaseException:
            self.state = replace(self.state, status=Status.RECOVERABLE)
            raise
        finally:
            self._task = None

    async def step(self) -> Status:
        self._require(Status.READY)
        self._in_phase = True
        before = self.state
        self.state = replace(before, status=Status.BUSY)
        self._task = asyncio.current_task()
        try:
            f = freeze(await self.env.next_frame())
            if isinstance(f, Terminal):
                if f.identity != before.identity or f.version != before.version or not f.reason:
                    raise ValueError("stale terminal")
                self._save(
                    replace(
                        before, status=Status.FINISHED, reason=f.reason, cursor=before.cursor + 1
                    ),
                    self._minds,
                    dump(Record(None, None, f)),
                )
                return Status.FINISHED
            if (
                f.key.identity != before.identity
                or f.key.version != before.version
                or f.key.batch in self._batches
                or before.current
                and f.key.round < before.current.round
                or any(j.actor not in self.policies for j in f.jobs)
            ):
                raise ValueError("stale frame or unregistered actor")
            self._plan.check(f)
            check_frame(f, self.config.access)
            self.metrics.snapshots += 1
            self.state = replace(self.state, current=f.key, expected=f.jobs)
            contexts = self._observe(f)
            batch = await dispatch(
                f,
                self.config.access,
                self.config.settings,
                contexts,
                self.policies,
                self.workers,
                self.clock,
                self._plan.margin,
                self.metrics,
            )
            p = Pending(f, batch)
            if self._plan.external:
                self._save(
                    replace(self.state, pending=p, status=Status.RECOVERABLE), self._minds, None
                )
            self.state = replace(self.state, pending=p, status=Status.BUSY)
            start = perf_counter()
            try:
                result = await self.env.submit(batch)
            except PhaseFailure as error:
                self.state = replace(before, status=Status.FAILED, reason=str(error))
                return Status.FAILED
            except (ConnectionError, TimeoutError):
                return await self._reconcile(p, contexts)
            finally:
                self.metrics.resolution += perf_counter() - start
            return self._commit(p, result, contexts)
        except asyncio.CancelledError:
            self.state = (
                replace(self.state, status=Status.RECOVERABLE) if self.state.pending else before
            )
            raise
        except BaseException:
            self.state = replace(
                self.state, status=Status.RECOVERABLE if self.state.pending else Status.FAILED
            )
            raise
        finally:
            self._in_phase = False
            self._task = None

    async def run(self) -> Status:
        self._require(Status.READY)
        while self.state.status == Status.READY:
            await self.step()
        return self.state.status

    async def close(self) -> None:
        if self.state.status == Status.CLOSED:
            return
        if self._task and self._task is not asyncio.current_task():
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        await self.env.close()
        self.state = replace(self.state, status=Status.CLOSED)
