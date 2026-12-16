"""Authorization is a projection, never a copy of a privileged record."""

from collections.abc import Mapping
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import cast

from .codec import digest, freeze
from .messages import (
    ActionSpace,
    AgentCognitiveState,
    AgentDecision,
    AgentDecisionContext,
    DecisionContext,
    Disposition,
    Event,
    Experience,
    Fields,
    Job,
    Observation,
    Option,
    Receipt,
    Submission,
)


@dataclass(frozen=True, slots=True)
class Grant:
    path: str
    scope: str = "public"
    deny: bool = False
    phase: str | None = None
    active: bool | None = None


@dataclass(frozen=True, slots=True)
class Access:
    roles: Mapping[str, tuple[Grant, ...]]

    def check(self) -> None:
        if not self.roles:
            raise ValueError("empty roles")
        for role, grants in self.roles.items():
            if not role:
                raise ValueError("invalid role")
            for g in grants:
                domain, _, field = g.path.partition(".")
                allowed = {
                    "world": {"public"},
                    "effect": {"self"},
                    "reward": {"self"},
                    "rule": {"public"},
                    "self": {"self"},
                    "peer": {"public"},
                    "group": {"group", "public"},
                    "event": {"public", "group", "self"},
                    "parameter": {"self", "group", "public"},
                    "action": {"self", "group", "public"},
                }
                if (
                    g.scope not in allowed.get(domain, set())
                    or domain == "reward"
                    and field != "value"
                    or not field
                    or not all(k.isidentifier() for k in field.split("."))
                    or g.phase == ""
                ):
                    raise ValueError("invalid grant")


@dataclass(frozen=True, slots=True)
class Settings:
    # None = all authorized leaves. Empty tuple = none.
    world: tuple[str, ...] | None = None
    groups: tuple[str, ...] | None = None
    peers: tuple[str, ...] | None = None
    max_peers: int | None = None
    memory: str = "accumulated"
    limit: int = 32
    goals: tuple[str, ...] = ()
    policy_version: str = "1"

    def check(self) -> None:
        if (
            self.memory not in ("fresh", "accumulated", "window", "summary")
            or not 1 <= self.limit <= 4096
            or (self.max_peers is not None and self.max_peers < 0)
            or any(
                not all(k.isidentifier() for k in field.split("."))
                for selection in (self.world, self.groups, self.peers)
                if selection
                for field in selection
            )
            or not self.policy_version
        ):
            raise ValueError("invalid agent settings")


KINDS = {"int": int, "float": float, "str": str, "bool": bool}


def _attributes(data: Fields, prefix: str, schema: Mapping[str, str]) -> None:
    for name, value in data.items():
        path = f"{prefix}.{name}"
        if not name.isidentifier():
            raise ValueError("bad attribute name")
        if isinstance(value, Mapping):
            _attributes(cast(Fields, value), path, schema)
        else:
            kind = schema.get(path, "")
            if kind.endswith("[]"):
                if not isinstance(value, tuple) or any(
                    type(v) is not KINDS.get(kind[:-2]) for v in cast(tuple[object, ...], value)
                ):
                    raise ValueError(path)
            elif type(value) is not KINDS.get(kind):
                raise ValueError(path)


def check_frame(f: DecisionContext, access: Access) -> None:
    s = f.snapshot
    if (
        s.agents.keys() != s.people.keys()
        or not f.key.phase
        or not f.key.batch
        or f.key.round < 1
        or not all(s.agents)
        or not all(s.groups)
        or not s.groups.keys().isdisjoint(s.agents)
    ):
        raise ValueError("bad frame")
    for path, kind in s.schema.items():
        if (
            kind.removesuffix("[]") not in KINDS
            or path.split(".")[0] not in {"agent", "event", "rule", "group", "world", "effect"}
            or "." not in path
            or not all(k.isidentifier() for k in path.split("."))
        ):
            raise ValueError("bad schema")
    _attributes(s.world, "world", s.schema)
    _attributes(s.rules, "rule", s.schema)
    for data in s.groups.values():
        _attributes(data, "group", s.schema)
    for actor, person in s.people.items():
        _attributes(s.agents[actor], "agent", s.schema)
        if not person.memberships.keys() <= s.groups.keys() or any(
            r not in access.roles
            for roles in (person.roles, *person.memberships.values())
            for r in roles
        ):
            raise ValueError("unknown membership or role")
    if f.views is not None and not f.views.keys() <= s.agents.keys():
        raise ValueError("unknown view owner")
    for actor, ids in s.neighbors.items():
        if (
            actor not in s.agents
            or len(ids) != len(set(ids))
            or any(i not in s.agents for i in ids)
        ):
            raise ValueError("invalid index")
    seen = 0
    for e in s.events:
        if (
            not e.id.isdecimal()
            or int(e.id) <= seen
            or e.group is not None
            and e.group not in s.groups
            or e.recipient is not None
            and e.recipient not in s.agents
        ):
            raise ValueError("invalid event")
        seen = int(e.id)
        _attributes(e.fields, "event", s.schema)
    if (
        not f.jobs
        or len(f.jobs) != len(f.spaces)
        or {j.decision for j in f.jobs} != set(f.spaces)
        or len({(j.actor, j.membership) for j in f.jobs}) != len(f.jobs)
    ):
        raise ValueError("duplicate or missing jobs")
    single = {j.actor for j in f.jobs if j.membership is None}
    for j in f.jobs:
        if (
            not j.decision
            or j.actor not in s.people
            or j.membership is not None
            and (j.actor in single or j.membership not in s.people[j.actor].memberships)
        ):
            raise ValueError("bad job binding")
        keys: set[tuple[str, str | None, str | None]] = set()
        for o in f.spaces[j.decision].options:
            key = (o.operation, o.group, o.target)
            if (
                key in keys
                or not o.operation.isidentifier()
                or o.scope not in ("self", "group", "public")
                or (o.scope == "group") != (o.group is not None)
                or o.group is not None
                and o.group not in s.groups
                or o.target is not None
                and o.target not in s.agents
                and o.target not in s.groups
                or o.scope == "self"
                and o.target not in (None, j.actor)
            ):
                raise ValueError("bad option")
            keys.add(key)
            for name, p in o.parameters.items():
                if (
                    not name.isidentifier()
                    or p.kind not in KINDS
                    or p.kind not in ("int", "float")
                    and (p.low is not None or p.high is not None)
                    or p.low is not None
                    and p.high is not None
                    and p.low > p.high
                ):
                    raise ValueError("bad parameter")


class Projection:
    def __init__(self, f: DecisionContext, job: Job, access: Access, settings: Settings):
        self.f = f
        self.job = job
        self.actor = job.actor
        self.person = f.snapshot.people[job.actor]
        self.access = access
        self.config = settings
        self.bound = None if f.views is None else frozenset(f.views.get(self.actor, ()))
        self.visits = 0

    def permits(self, path: str, scope: str, group: str | None = None) -> bool:
        if self.bound is not None and path not in self.bound:
            return False
        roles = self.person.roles
        scopes = {scope}
        if scope == "group":
            if group is None or group not in self.person.memberships:
                return False
            roles += self.person.memberships[group]
        elif path.startswith("group.") and group in self.person.memberships and group is not None:
            roles += self.person.memberships[group]
            scopes.add("group")
        granted = False
        for role in roles:
            for g in self.access.roles[role]:
                if (
                    g.path == path
                    and g.scope in scopes
                    and g.phase in (None, self.f.key.phase)
                    and g.active in (None, self.person.active)
                ):
                    if g.deny:
                        return False
                    granted = True
        return granted

    def fields(
        self,
        data: Fields,
        domain: str,
        scope: str = "public",
        group: str | None = None,
        selected: tuple[str, ...] | None = None,
        prefix: str = "",
    ) -> Fields:
        result: dict[str, object] = {}
        for key, val in data.items():
            leaf = prefix + key
            if isinstance(val, Mapping):
                sub = self.fields(cast(Fields, val), domain, scope, group, selected, leaf + ".")
                if sub:
                    result[key] = sub
            elif (selected is None or leaf in selected) and self.permits(
                f"{domain}.{leaf}", scope, group
            ):
                result[key] = val
        return MappingProxyType(result)

    def observation(self) -> Observation:
        s = self.f.snapshot
        cfg = self.config
        groups: dict[str, Fields] = {}
        if cfg.groups != ():
            for name, data in s.groups.items():
                if self.bound is not None and "group:" + name not in self.bound:
                    continue
                view = self.fields(data, "group", group=name, selected=cfg.groups)
                if view:
                    groups[name] = view
        peers: dict[str, Fields] = {}
        if cfg.peers != () and cfg.max_peers != 0:
            # The index defines candidates, never access. Rank authorized peers by ID.
            candidates = (
                s.neighbors.get(self.actor, ()) if cfg.max_peers is not None else s.agents.keys()
            )
            for other in candidates:
                self.visits += 1
                if (
                    other == self.actor
                    or self.bound is not None
                    and "peer:" + other not in self.bound
                ):
                    continue
                view = self.fields(s.agents[other], "peer", selected=cfg.peers)
                if view:
                    peers[other] = view
            peers = {k: peers[k] for k in sorted(peers)[: cfg.max_peers]}
        events: list[Event] = []
        for e in s.events:
            if (
                e.recipient not in (None, self.actor)
                or e.group is not None
                and e.group not in groups
            ):
                continue
            scope = "group" if e.group else "self" if e.recipient else "public"
            data = self.fields(e.fields, "event", scope, e.group)
            if data:
                events.append(replace(e, fields=data))
        return Observation(
            self.fields(s.agents[self.actor], "self", "self"),
            self.fields(s.world, "world", selected=cfg.world),
            MappingProxyType(groups),
            MappingProxyType(peers),
            tuple(events),
            self.fields(s.rules, "rule"),
        )

    def allowed(self, o: Option, obs: Observation) -> bool:
        return (
            self.job.membership in (None, o.group)
            and (o.group is None or o.group in obs.groups)
            and (o.target in (None, self.actor) or o.target in obs.peers or o.target in obs.groups)
            and self.permits("action." + o.operation, o.scope, o.group)
            and all(
                self.permits(f"parameter.{o.operation}.{name}", o.scope, o.group)
                for name in o.parameters
            )
        )

    def context(self, memory: AgentCognitiveState, seed: int) -> AgentDecisionContext:
        obs = self.observation()
        options = self.f.spaces[self.job.decision].options
        space = ActionSpace(tuple(o for o in options if self.allowed(o, obs)))
        stream = int(digest((seed, self.f.key, self.job))[:16], 16)
        return AgentDecisionContext(self.f.key, self.job, obs, space, memory, stream)

    def validate(self, proposal: AgentDecision, obs: Observation) -> Submission:
        def deny(reason: str) -> Submission:
            return Submission(self.job, Disposition.DENIED, proposal, reason)

        if proposal.job != self.job or proposal.key != self.f.key:
            return deny("binding")
        a = proposal.action
        for option in self.f.spaces[self.job.decision].options:
            if (a.operation, a.group, a.target) != (option.operation, option.group, option.target):
                continue
            if not self.allowed(option, obs):
                return deny("forbidden")
            if a.arguments.keys() != option.parameters.keys():
                return deny("parameters")
            for k, p in option.parameters.items():
                v = a.arguments[k]
                if (
                    type(v) is not KINDS[p.kind]
                    or isinstance(v, (int, float))
                    and (p.low is not None and v < p.low or p.high is not None and v > p.high)
                ):
                    return deny("parameters")
            return Submission(self.job, Disposition.APPROVED, proposal)
        return deny("unadvertised")


def remember(
    old: AgentCognitiveState,
    cfg: Settings,
    ctx: AgentDecisionContext,
    sent: Submission,
    receipt: Receipt,
    projection: Projection,
) -> AgentCognitiveState:
    _attributes(receipt.effects, "effect", projection.f.snapshot.schema)
    if cfg.memory == "fresh":
        return old
    obs = ctx.observation
    fresh = tuple(e for e in obs.events if int(e.id) > old.seen)
    seen = int(fresh[-1].id) if fresh else old.seen
    approved = sent.status == Disposition.APPROVED
    actual = receipt.actual
    executed = None
    if actual and any(
        (o.operation, o.group, o.target) == (actual.operation, actual.group, actual.target)
        for o in ctx.actions.options
    ):
        executed = actual.operation
    fact = Experience(
        ctx.key.version,
        None if cfg.memory == "summary" else replace(obs, events=fresh),
        sent.proposal.action.operation if sent.proposal else None,
        approved,
        receipt.result,
        executed,
        ctx.job.membership,
        projection.fields(receipt.effects, "effect", "self")
        if cfg.memory != "summary"
        else MappingProxyType({}),
        receipt.reward if projection.permits("reward.value", "self") else None,
    )
    summary = dict(old.summary)
    if cfg.memory == "summary":
        summary[receipt.result.value] = summary.get(receipt.result.value, 0) + 1
    history = (*old.history, fact)
    if cfg.memory == "accumulated" and len(history) > cfg.limit:
        # Preserve early observations plus the latest decision at saturation.
        history = (*history[: cfg.limit - 1], fact)
    return replace(
        old,
        history=history[-cfg.limit :],
        summary=MappingProxyType(summary),
        seen=seen,
    )


def initial(cfg: Settings) -> AgentCognitiveState:
    return freeze(AgentCognitiveState(goals=cfg.goals))
