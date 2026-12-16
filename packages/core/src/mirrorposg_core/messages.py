"""V1 domain values. The persistence encoding is deliberately separate."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol

VERSION = 1
type Fields = Mapping[str, object]
type Scalar = int | float | str | bool


class Plan(StrEnum):
    NATIVE = "native"
    EXTERNAL = "external"


class Status(StrEnum):
    NEW = "new"
    READY = "ready"
    BUSY = "busy"
    PAUSED = "paused"
    RECOVERABLE = "recoverable"
    FAILED = "failed"
    FINISHED = "finished"
    CLOSED = "closed"


class Disposition(StrEnum):
    APPROVED = "approved"
    MISSING = "missing"
    DENIED = "denied"


class Result(StrEnum):
    EXECUTED = "executed"
    REJECTED = "rejected"
    FAILED = "failed"
    FALLBACK = "fallback"


@dataclass(frozen=True, slots=True)
class Identity:
    session: str
    timeline: str


@dataclass(frozen=True, slots=True)
class EnvironmentCapabilities:
    provider: str
    plan: Plan
    clock: str
    pausable: bool
    restricted_views: bool = False
    contract: int = VERSION
    roles: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class FrameKey:
    identity: Identity
    version: int
    round: int
    phase: str
    batch: str


@dataclass(frozen=True, slots=True)
class Participant:
    roles: tuple[str, ...]
    memberships: Mapping[str, tuple[str, ...]]
    active: bool = True


@dataclass(frozen=True, slots=True)
class Event:
    id: str
    fields: Fields
    group: str | None = None
    recipient: str | None = None


@dataclass(frozen=True, slots=True)
class EnvironmentSnapshot:
    world: Fields
    groups: Mapping[str, Fields]
    agents: Mapping[str, Fields]
    people: Mapping[str, Participant]
    events: tuple[Event, ...]
    rules: Fields
    schema: Mapping[str, str]
    neighbors: Mapping[str, tuple[str, ...]]


@dataclass(frozen=True, slots=True)
class Parameter:
    kind: str
    low: int | None = None
    high: int | None = None


@dataclass(frozen=True, slots=True)
class Option:
    operation: str
    scope: str = "public"
    group: str | None = None
    target: str | None = None
    parameters: Mapping[str, Parameter] = field(default_factory=dict[str, Parameter])


@dataclass(frozen=True, slots=True)
class ActionSpace:
    options: tuple[Option, ...]


@dataclass(frozen=True, slots=True)
class Job:
    actor: str
    decision: str
    membership: str | None = None


@dataclass(frozen=True, slots=True)
class DecisionContext:
    key: FrameKey
    snapshot: EnvironmentSnapshot
    jobs: tuple[Job, ...]
    spaces: Mapping[str, ActionSpace]
    # Per actor allowlist of field paths and action.* names. Absent actor = no access.
    views: Mapping[str, tuple[str, ...]] | None = None
    deadline: float | None = None
    contract: int = VERSION


@dataclass(frozen=True, slots=True)
class Terminal:
    identity: Identity
    version: int
    reason: str


@dataclass(frozen=True, slots=True)
class Action:
    operation: str
    group: str | None = None
    target: str | None = None
    arguments: Mapping[str, Scalar] = field(default_factory=dict[str, Scalar])


@dataclass(frozen=True, slots=True)
class AgentDecision:
    key: FrameKey
    job: Job
    action: Action


@dataclass(frozen=True, slots=True)
class Submission:
    job: Job
    status: Disposition
    proposal: AgentDecision | None
    reason: str = ""


@dataclass(frozen=True, slots=True)
class DecisionBatch:
    key: FrameKey
    entries: tuple[Submission, ...]
    deadline: float | None = None
    contract: int = VERSION


@dataclass(frozen=True, slots=True)
class Receipt:
    job: Job
    result: Result
    actual: Action | None = None
    effects: Fields = field(default_factory=dict[str, object])
    reward: float = 0.0
    diagnosis: str = ""


@dataclass(frozen=True, slots=True)
class ExecutionOutcome:
    key: FrameKey
    receipts: tuple[Receipt, ...]
    version: int
    terminal: str | None = None
    contract: int = VERSION


@dataclass(frozen=True, slots=True)
class Observation:
    private: Fields
    world: Fields
    groups: Mapping[str, Fields]
    peers: Mapping[str, Fields]
    events: tuple[Event, ...]
    rules: Fields


@dataclass(frozen=True, slots=True)
class Experience:
    version: int
    observed: Observation | None
    attempted: str | None
    authorized: bool
    result: Result
    executed: str | None
    membership: str | None
    effects: Fields
    reward: float | None


@dataclass(frozen=True, slots=True)
class AgentCognitiveState:
    history: tuple[Experience, ...] = ()
    summary: Mapping[str, int] = field(default_factory=dict[str, int])
    seen: int = 0
    goals: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class AgentDecisionContext:
    key: FrameKey
    job: Job
    observation: Observation
    actions: ActionSpace
    memory: AgentCognitiveState
    seed: int


@dataclass(frozen=True, slots=True)
class Pending:
    frame: DecisionContext
    batch: DecisionBatch


@dataclass(frozen=True, slots=True)
class ExecutionState:
    identity: Identity
    status: Status = Status.NEW
    version: int = 0
    cursor: int = 0
    last: ExecutionOutcome | None = None
    pending: Pending | None = None
    current: FrameKey | None = None
    expected: tuple[Job, ...] = ()
    reason: str = ""


class PhaseFailure(Exception):
    """Provider rejected the phase before making any change."""


class EnvironmentPort(Protocol):
    async def open(self, identity: Identity, checkpoint: str | None) -> EnvironmentCapabilities: ...
    def checkpoint(self) -> str: ...
    def version(self) -> int: ...
    async def next_frame(self) -> DecisionContext | Terminal: ...
    async def submit(self, batch: DecisionBatch) -> ExecutionOutcome: ...
    async def reconcile(self, key: FrameKey) -> ExecutionOutcome | None: ...
    async def close(self) -> None: ...


class ControlPort(Protocol):
    async def start(self, *, restore: bool = False) -> Status: ...
    async def step(self) -> Status: ...
    async def run(self) -> Status: ...
    async def recover(self) -> Status: ...
    def pause(self) -> str: ...
    def resume(self) -> Status: ...
    def inspect(self) -> ExecutionState: ...
    async def close(self) -> None: ...


class PersistencePort(Protocol):
    def save(
        self,
        session: str,
        timeline: str,
        expected_cursor: int,
        checkpoint: bytes,
        records: list[bytes],
    ) -> None: ...
    def load(self, session: str, timeline: str) -> bytes | None: ...
    def read(self, session: str, timeline: str, after: int = 0) -> list[bytes]: ...
    def cursor(self, session: str, timeline: str) -> int: ...
    def close(self) -> None: ...


class DecisionPolicy(Protocol):
    async def decide(self, context: AgentDecisionContext) -> AgentDecision: ...


@dataclass(frozen=True, slots=True)
class InferenceInput:
    context: AgentDecisionContext


@dataclass(frozen=True, slots=True)
class InferenceOutput:
    decision: AgentDecision


class InferencePort(Protocol):
    async def infer(self, request: InferenceInput) -> InferenceOutput: ...
