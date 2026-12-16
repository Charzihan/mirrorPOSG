"""Event sourcing at decision boundaries. Deadlines are excluded from logical records."""

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass, replace

from .access import Access, Projection, Settings, check_frame, initial, remember
from .codec import digest, dump, load
from .dispatch import Contexts, Metrics, observe
from .messages import (
    VERSION,
    AgentCognitiveState,
    DecisionBatch,
    DecisionContext,
    Disposition,
    EnvironmentPort,
    ExecutionOutcome,
    ExecutionState,
    Identity,
    Pending,
    PersistencePort,
    Result,
    Status,
    Terminal,
)


@dataclass(frozen=True, slots=True)
class Configuration:
    scenario: str
    seed: int
    settings: Mapping[str, Settings]
    access: Access


@dataclass(frozen=True, slots=True)
class Checkpoint:
    config: Configuration
    provider: str
    environment: str
    state: ExecutionState
    minds: Mapping[str, AgentCognitiveState]
    chain: str
    format: int = 1

    def logical_digest(self) -> str:
        return digest((self.chain, self.state.version, self.state.reason, self.minds))


@dataclass(frozen=True, slots=True)
class Record:
    pending: Pending | None
    outcome: ExecutionOutcome | None
    terminal: Terminal | None = None
    format: int = 1


def chain_next(previous: str, record: bytes) -> str:
    return hashlib.sha256(previous.encode() + record).hexdigest()


def record_for(pending: Pending, out: ExecutionOutcome) -> bytes:
    return dump(
        Record(
            Pending(replace(pending.frame, deadline=None), replace(pending.batch, deadline=None)),
            out,
        )
    )


def correlate(f: DecisionContext, batch: DecisionBatch, out: ExecutionOutcome) -> None:
    if (
        out.contract != VERSION
        or batch.contract != VERSION
        or out.key != f.key
        or batch.key != f.key
        or out.version <= f.key.version
        or out.terminal == ""
        or tuple(e.job for e in batch.entries) != f.jobs
        or tuple(r.job for r in out.receipts) != f.jobs
    ):
        raise ValueError("uncorrelated outcome")
    for e, r in zip(batch.entries, out.receipts, strict=True):
        if (
            r.result == Result.EXECUTED
            and (
                e.status != Disposition.APPROVED or not e.proposal or r.actual != e.proposal.action
            )
            or (r.result in (Result.EXECUTED, Result.FALLBACK)) != (r.actual is not None)
        ):
            raise ValueError("inconsistent execution")


def advance(
    minds: Mapping[str, AgentCognitiveState],
    cfg: Configuration,
    frame: DecisionContext,
    contexts: Contexts,
    batch: DecisionBatch,
    out: ExecutionOutcome,
) -> dict[str, AgentCognitiveState]:
    updated = dict(minds)
    for sent, receipt in zip(batch.entries, out.receipts, strict=True):
        actor = sent.job.actor
        updated[actor] = remember(
            updated[actor],
            cfg.settings[actor],
            contexts[sent.job.decision],
            sent,
            receipt,
            Projection(frame, sent.job, cfg.access, cfg.settings[actor]),
        )
    return updated


def checkpoint(store: PersistencePort, identity: Identity) -> Checkpoint:
    raw = store.load(identity.session, identity.timeline)
    if raw is None:
        raise ValueError("no checkpoint")
    cp = load(Checkpoint, raw)
    if (
        cp.format != 1
        or cp.state.identity != identity
        or cp.state.cursor != store.cursor(identity.session, identity.timeline)
    ):
        raise ValueError("checkpoint mismatch")
    pending = cp.state.pending
    if (pending is not None) != (cp.state.status == Status.RECOVERABLE):
        raise ValueError("pending status mismatch")
    if pending:
        f = pending.frame
        if (
            f.key.identity != identity
            or f.key.version != cp.state.version
            or f.key != pending.batch.key
            or f.deadline != pending.batch.deadline
            or f.jobs != tuple(e.job for e in pending.batch.entries)
            or f.contract != VERSION
            or pending.batch.contract != VERSION
        ):
            raise ValueError("pending binding mismatch")
        check_frame(f, cp.config.access)
    return cp


def replay(store: PersistencePort, identity: Identity) -> str:
    """Independently project recorded facts and compare both log and cognitive state."""
    cp = checkpoint(store, identity)
    cfg = cp.config
    minds = {a: initial(s) for a, s in cfg.settings.items()}
    chain = digest((identity, cfg, cp.provider))
    version = 0
    reason = ""
    for raw in store.read(identity.session, identity.timeline):
        event = load(Record, raw)
        if reason or event.format != 1 or dump(event) != raw:
            raise ValueError("invalid log")
        chain = chain_next(chain, raw)
        if event.terminal:
            t = event.terminal
            if t.version != version or t.identity != identity:
                raise ValueError("terminal mismatch")
            reason = t.reason
            continue
        p, out = event.pending, event.outcome
        if not p or not out or p.frame.key.version != version or p.frame.key.identity != identity:
            raise ValueError("broken frame chain")
        check_frame(p.frame, cfg.access)
        correlate(p.frame, p.batch, out)
        contexts = observe(p.frame, cfg.access, cfg.settings, minds, cfg.seed, Metrics())
        minds = advance(minds, cfg, p.frame, contexts, p.batch, out)
        version = out.version
        reason = out.terminal or ""
    value = digest((chain, version, reason, minds))
    if value != cp.logical_digest():
        raise ValueError("logical digest mismatch")
    return value


async def verify_native(
    provider: EnvironmentPort, store: PersistencePort, identity: Identity
) -> None:
    """Use a fresh provider configured from the same fixture and seed."""
    from .messages import Plan

    replay(store, identity)
    caps = await provider.open(identity, None)
    try:
        if caps.plan != Plan.NATIVE or caps.provider != checkpoint(store, identity).provider:
            raise ValueError("wrong resolver")
        for raw in store.read(identity.session, identity.timeline):
            event = load(Record, raw)
            frame = await provider.next_frame()
            if event.terminal:
                if frame != event.terminal:
                    raise ValueError("terminal mismatch")
            elif (
                not event.pending
                or frame != event.pending.frame
                or await provider.submit(event.pending.batch) != event.outcome
            ):
                raise ValueError("resolution mismatch")
        if provider.checkpoint() != checkpoint(store, identity).environment:
            raise ValueError("world mismatch")
    finally:
        await provider.close()
