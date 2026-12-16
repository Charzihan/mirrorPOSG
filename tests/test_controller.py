import asyncio
from dataclasses import replace

import pytest
from mirrorposg_core.access import Access, Grant
from mirrorposg_core.codec import dump, load
from mirrorposg_core.messages import (
    Action,
    AgentDecision,
    DecisionBatch,
    Disposition,
    EnvironmentCapabilities,
    Identity,
    Plan,
    Result,
    Status,
    Submission,
    Terminal,
)
from mirrorposg_core.policies import Fixed, SeededRandom
from mirrorposg_core.replay import Record, replay, verify_native
from mirrorposg_environment.social import Social

from examples.run import SCENARIOS, build, fixture


@pytest.mark.parametrize("name", SCENARIOS)
async def test_port_conformance(name):
    c = build(name)
    env = c.env
    caps = await env.open(c.state.identity, None)
    assert caps.contract == 1 and caps.provider
    assert env.version() == 0
    external = caps.plan == Plan.EXTERNAL
    assert caps.pausable != external
    f = await env.next_frame()
    assert f == await env.next_frame() and f.contract == 1 and f.key.identity == c.state.identity
    assert (f.deadline is not None) == external
    entries = tuple(Submission(j, Disposition.MISSING, None, "test") for j in f.jobs)
    batch = DecisionBatch(f.key, entries, f.deadline)
    for invalid in [
        replace(batch, contract=0),
        replace(batch, entries=entries[1:]),
        replace(batch, key=replace(f.key, identity=Identity("wrong", "main"))),
    ]:
        with pytest.raises(ValueError):
            await env.submit(invalid)
    if external:
        with pytest.raises(ConnectionError):
            await env.submit(batch)
    result = await env.submit(batch)
    assert result.contract == 1 and result.key == f.key and result.version == env.version() > 0
    assert [r.job for r in result.receipts] == list(f.jobs)
    assert all(r.result == Result.FALLBACK for r in result.receipts)
    assert await env.submit(batch) == result == await env.reconcile(f.key)
    assert await env.reconcile(replace(f.key, version=8)) is None
    assert env.version() == result.version
    with pytest.raises(ValueError, match="conflicting"):
        await env.submit(
            replace(batch, entries=tuple(replace(e, reason="different") for e in entries))
        )
    nxt = await env.next_frame()
    if result.terminal:
        assert nxt == Terminal(c.state.identity, result.version, result.terminal)
    else:
        assert nxt.key.version == result.version
    await env.close()
    with pytest.raises(RuntimeError):
        await env.next_frame()


async def test_reversed_order_random_and_logical_replay():
    async def trial(first):
        arrived = asyncio.Event()
        order = []

        class Ordered:
            async def decide(self, c):
                if c.job.actor != first:
                    await arrived.wait()
                order.append(c.job.actor)
                arrived.set()
                return await SeededRandom().decide(c)

        c = build("economy")
        c.policies = {a: Ordered() for a in c.policies}
        await c.start()
        await asyncio.wait_for(c.run(), 1)
        assert order[0] == first
        assert c.state.status == Status.FINISHED
        return c.logical_digest(), c.store.read("economy-42", "main")

    assert await trial("ben") == await trial("ada")


@pytest.mark.parametrize("name", SCENARIOS)
async def test_offline_replay(name):
    c = build(name)
    await c.start()
    await c.run()
    await c.close()
    c.policies.clear()
    assert replay(c.store, c.state.identity) == c.logical_digest()
    if name == "social":
        await verify_native(Social(fixture(name), 42), c.store, c.state.identity)


@pytest.mark.parametrize("change", ["role", "grant", "policy", "clock", "version"])
async def test_setup_rejections(change):
    c = build("economy")
    if change == "role":
        c.config = replace(c.config, access=Access({"unrelated": ()}))
    elif change == "grant":
        c.config = replace(c.config, access=Access({"buyer": (Grant("bogus.name"),)}))
    elif change == "policy":
        c.policies["ada"] = object()
    else:

        async def broken(*_):
            return EnvironmentCapabilities(
                "test",
                Plan.NATIVE,
                "game" if change == "clock" else "core",
                True,
                contract=9 if change == "version" else 1,
            )

        c.env.open = broken
    with pytest.raises(ValueError):
        await c.start()


async def test_lifecycle_safe_pause():
    c = build("social")
    with pytest.raises(RuntimeError):
        await c.step()
    assert await c.start() == Status.READY
    assert c.pause() == "paused" and c.resume() == Status.READY
    ready = asyncio.Event()
    go = asyncio.Event()
    original = c.policies["ben"]

    class Delayed:
        async def decide(self, context):
            ready.set()
            await go.wait()
            return await original.decide(context)

    c.policies["ben"] = Delayed()
    task = asyncio.create_task(c.run())
    await ready.wait()
    assert c.inspect().status == Status.BUSY and len(c.inspect().expected) == 4
    assert c.pause() == "requested"
    with pytest.raises(RuntimeError):
        await c.step()
    go.set()
    assert await task == Status.PAUSED and c.state.cursor == 1
    c.resume()
    assert await c.run() == Status.FINISHED
    with pytest.raises(RuntimeError):
        c.resume()
    with pytest.raises(RuntimeError):
        await c.run()
    await c.close()
    await c.close()
    assert c.inspect().status == Status.CLOSED


async def test_cancellation_and_worker_bound():
    c = build("economy", workers=1)
    started = asyncio.Event()
    active = []

    class Block:
        async def decide(self, context):
            active.append(context.job)
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                active.remove(context.job)

    c.policies = {a: Block() for a in c.policies}
    await c.start()
    before = asyncio.all_tasks()
    task = asyncio.create_task(c.run())
    await started.wait()
    assert len(active) == 1
    await asyncio.wait_for(c.close(), 1)
    assert not active and task.cancelled()
    assert c.state.cursor == 0 and asyncio.all_tasks() == before


@pytest.mark.parametrize("fallback", [True, False])
async def test_policy_exception_and_illegal_range(fallback):
    c = build("economy")

    class Error:
        async def decide(self, context):
            raise ConnectionError("privileged exception text")

    c.policies.update(ben=Error(), ada=Fixed(Action("buy", arguments={"units": 2})))
    if not fallback:
        del c.env.fixture["fallback"]
    await c.start()
    await c.run()
    if fallback:
        event = load(Record, c.store.read("economy-42", "main")[0])
        assert [e.reason for e in event.pending.batch.entries] == ["parameters", "policy_error"]
        assert b"privileged" not in dump(c.cognition)
        assert all(r.result == Result.FALLBACK for r in c.state.last.receipts)
    else:
        assert c.state.status == Status.FAILED and c.state.reason == "no legal fallback"
        assert c.state.cursor == c.env.version() == 0


async def test_terminal_signal():
    c = build("economy")
    await c.start()
    c.env.terminal = "nothing_to_do"
    assert await c.step() == Status.FINISHED and c.metrics.jobs == 0
    assert replay(c.store, c.state.identity) == c.logical_digest()


async def test_stale_frame_and_forged_decision():
    c = build("social")
    await c.start()
    f = await c.env.next_frame()

    class Stale:
        async def decide(self, ctx):
            return AgentDecision(replace(ctx.key, batch="old"), ctx.job, Action("wait", "A"))

    c.policies["ada"] = Stale()
    await c.step()
    event = load(Record, c.store.read("social-42", "main")[0])
    assert event.pending.batch.entries[0].reason == "binding"
    c.env.frame = f
    with pytest.raises(ValueError, match="stale"):
        await c.step()
    assert c.state.cursor == 1
