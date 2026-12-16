from dataclasses import replace

import pytest
from hypothesis import given
from hypothesis import strategies as st
from mirrorposg_core.access import Access, Grant, Projection, Settings, check_frame, initial
from mirrorposg_core.codec import dump, freeze, load
from mirrorposg_core.messages import (
    Action,
    ActionSpace,
    AgentDecision,
    DecisionContext,
    Disposition,
    EnvironmentSnapshot,
    Event,
    FrameKey,
    Identity,
    Job,
    Option,
    Parameter,
    Participant,
    Result,
)
from mirrorposg_core.policies import Fixed
from mirrorposg_core.replay import Record

from examples.run import build

SECRET = "needle_7bf"
BASE = (
    Grant("world.stats.level"),
    Grant("event.news"),
    Grant("peer.name"),
    Grant("self.score", "self"),
    Grant("action.give"),
    Grant("action.share"),
)
PRIVATE = (Grant("world.stats.code"), Grant("event.code"), Grant("parameter.share." + SECRET))
ROLES = Access({"base": BASE, "privileged": PRIVATE})


def sample():
    people = {a: Participant(("base", "privileged") if a == "b" else ("base",), {}) for a in "abc"}
    snapshot = EnvironmentSnapshot(
        {"stats": {"level": [2, 3], "code": SECRET}},
        {},
        {a: {"score": 0, "name": a} for a in people},
        people,
        (Event("1", {"news": "hi", "code": SECRET}),),
        {},
        {
            "world.stats.level": "int[]",
            "world.stats.code": "str",
            "agent.score": "int",
            "agent.name": "str",
            "event.news": "str",
            "event.code": "str",
        },
        {"a": ("c", "b")},
    )
    jobs = tuple(Job(a, a) for a in people)
    options = (Option("give", target="c"), Option("share", parameters={SECRET: Parameter("str")}))
    return DecisionContext(
        FrameKey(Identity("s", "t"), 0, 1, "p", "b"),
        snapshot,
        jobs,
        {a: ActionSpace(options) for a in people},
    )


DEFAULTS = Settings()


def context(f, i=0, cfg=DEFAULTS, roles=ROLES):
    check_frame(f, roles)
    return Projection(f, f.jobs[i], roles, cfg).context(initial(cfg), 42)


def test_nested_freeze_and_policy_isolation():
    raw = sample()
    f = freeze(raw)
    raw.snapshot.world["stats"]["level"].append(20)
    raw.snapshot.events[0].fields["news"] = "mutated"
    a = context(f)
    b = context(f, 1)
    assert a.observation.world["stats"]["level"] == (2, 3)
    assert a.observation.events[0].fields["news"] == "hi"
    assert SECRET.encode() not in dump(a)
    assert dump(b).count(SECRET.encode()) == 3
    with pytest.raises(TypeError):
        b.observation.world["stats"]["level"][0] = 5
    with pytest.raises(TypeError):
        b.actions.options[1].parameters["new"] = Parameter("int")
    with pytest.raises(TypeError):
        b.observation.events[0].fields["news"] = "bad"
    assert a.observation.world["stats"]["level"] is b.observation.world["stats"]["level"]
    assert load(DecisionContext, dump(f)) == f


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_permission_intersection(grant, denied, visible, active):
    f = freeze(replace(sample(), views={"a": ("world.stats.code",) if visible else ()}))
    person = replace(f.snapshot.people["a"], active=active)
    f = replace(f, snapshot=replace(f.snapshot, people={**f.snapshot.people, "a": person}))
    grants = (Grant("world.stats.code", active=True),) if grant else ()
    if denied:
        grants += (Grant("world.stats.code", deny=True),)
    roles = Access({"base": grants, "privileged": PRIVATE})
    assert (SECRET.encode() in dump(context(f, roles=roles))) == (
        grant and active and visible and not denied
    )


def test_selectors_filter_before_ranking_and_target_validation():
    f = freeze(sample())
    a = context(f, cfg=Settings(world=(), peers=("name",), max_peers=1))
    assert not a.observation.world and list(a.observation.peers) == ["b"]
    assert not a.actions.options
    restricted = replace(f, views={"a": ("peer:c", "peer.name", "action.give")})
    a = context(restricted, cfg=Settings(max_peers=1))
    assert list(a.observation.peers) == ["c"] and len(a.actions.options) == 1
    assert not context(restricted, 1).observation.world
    p = Projection(f, f.jobs[0], ROLES, Settings())
    assert (
        p.validate(
            AgentDecision(f.key, f.jobs[0], Action("give", target="x")), a.observation
        ).reason
        == "unadvertised"
    )


@pytest.mark.parametrize(
    "data", [{"unlisted": 3}, {"stats": {"level": [True]}}, {"stats": {"code": None}}]
)
def test_bad_schema(data):
    raw = sample()
    with pytest.raises(ValueError):
        context(freeze(replace(raw, snapshot=replace(raw.snapshot, world=data))))


async def test_private_history_role_change_and_event_dedup():
    c = build("social")
    await c.start()
    await c.run()
    ada = c.cognition["ada"]
    ben = c.cognition["ben"]
    assert b"amber-1" in dump(ada) and b"amber-2" not in dump(ada)
    assert b"amber-2" in dump(ben) and b"amber-1" not in dump(ben)
    assert b"blue-1" not in dump(ada)
    assert [e.id for h in ada.history for e in h.observed.events] == ["1", "2", "3", "4"]
    assert ada.history[1].attempted == "issue" and not ada.history[1].authorized
    assert ada.history[1].executed == "wait" and ada.history[1].result == Result.FALLBACK
    assert ada.history[2].attempted == "obey"
    assert ada.history[2].observed.events[0].fields["order"] == "ada: assemble"
    assert ada.history[4].observed.groups["A"] == {"leader": "ben"}
    assert c.env.world["responses"][3][-1] == "decline"


async def test_injected_forgeries_and_wrong_phase():
    class Forged:
        async def decide(self, c):
            return AgentDecision(c.key, replace(c.job, actor="ben"), Action("wait"))

    c = build("economy")
    c.policies.update(ada=Forged(), ben=Fixed(Action("buy", arguments={"units": True})))
    await c.start()
    await c.run()
    entries = load(Record, c.store.read("economy-42", "main")[0]).pending.batch.entries
    assert [e.reason for e in entries] == ["binding", "parameters"]
    assert c.env.world["stock"] == 1
    c = build("social")
    await c.start()
    await c.step()
    c.policies["ada"] = Fixed(Action("issue", "A"))
    await c.step()
    entries = load(Record, c.store.read("social-42", "main")[1]).pending.batch.entries
    assert entries[0].status == Disposition.DENIED and entries[0].reason == "forbidden"


@pytest.mark.parametrize(
    "memory,versions",
    [("fresh", []), ("window", [2, 3]), ("summary", [2, 3]), ("accumulated", [0, 3])],
)
async def test_mixed_memory(memory, versions):
    c = build("social")
    c.config = freeze(
        replace(c.config, settings={**c.config.settings, "ben": Settings(memory=memory, limit=2)})
    )
    await c.start()
    await c.run()
    m = c.cognition["ben"]
    assert [h.version for h in m.history] == versions
    assert len(c.cognition["cy"].history) == 4
    if memory == "summary":
        assert m.summary == {"executed": 4} and all(h.observed is None for h in m.history)
