import asyncio
import json
import subprocess
import sys
from dataclasses import replace

import pytest
from mirrorposg_core.codec import dump, load
from mirrorposg_core.messages import Action, AgentDecision, Disposition, Result, Status
from mirrorposg_core.replay import Record, checkpoint, replay
from mirrorposg_environment.external import VirtualClock
from mirrorposg_environment.game import FakeGame
from mirrorposg_persistence import SQLiteStore

from examples.run import build, fixture


def test_sqlite_new_process(tmp_path):
    def run(*args):
        return json.loads(
            subprocess.check_output(
                [sys.executable, "-m", "examples.run", "--scenario", "social", "--json", *args],
                text=True,
            )
        )

    db = tmp_path / "game.db"
    assert run("--db", db, "--steps", "1")["phases"] == ["1/leaders"]
    assert run("--db", db, "--restore") == run()


@pytest.mark.parametrize("mismatch", ["world", "seed", "policy", "cursor", "version"])
async def test_restore_rejects_mismatch(mismatch):
    c = build("social")
    await c.start()
    await c.step()
    await c.close()
    next_c = build("social", store=c.store)
    if mismatch == "world":
        next_c.env.fixture["leaders"]["B"] = "ada"
    elif mismatch == "seed":
        next_c.config = replace(c.config, seed=123)
    elif mismatch == "policy":
        settings = dict(c.config.settings)
        settings["ada"] = replace(settings["ada"], policy_version="new")
        next_c.config = replace(c.config, settings=settings)
    else:
        cp = checkpoint(c.store, c.state.identity)
        altered = replace(cp.state, **{mismatch: 99})
        c.store.save("social-42", "main", 1, dump(replace(cp, state=altered)), [])
    with pytest.raises(ValueError):
        await next_c.start(restore=True)
    assert not next_c.cognition


async def test_pending_sqlite_reconciliation(tmp_path):
    path = tmp_path / "pending.db"
    c = build("external", store=SQLiteStore(path))
    env = c.env
    env.available = False
    await c.start()
    assert c.pause() == "unsupported"
    original = env.submit

    async def submit(batch):
        with_sql = SQLiteStore(path)
        cp = checkpoint(with_sql, c.state.identity)
        with_sql.close()
        assert cp.state.pending.batch == batch and cp.state.cursor == 0
        return await original(batch)

    env.submit = submit
    assert await c.step() == Status.RECOVERABLE
    assert await c.recover() == Status.RECOVERABLE
    assert all(not m.history for m in c.cognition.values())
    with pytest.raises(RuntimeError):
        await c.step()
    await c.close()
    c.store.close()
    restored = build("external", store=SQLiteStore(path), game=env.game)
    assert await restored.start(restore=True) == Status.FINISHED
    assert restored.state.cursor == 1 and not restored.state.pending
    assert env.game.executions == 1 and env.game.deliveries == 2
    assert [r.diagnosis for r in restored.state.last.receipts] == ["ok", "absent", "stale"]
    assert all(len(m.history) == 1 for m in restored.cognition.values())
    assert b"game-only" not in dump(restored.cognition)
    assert b"admin" not in dump(restored.cognition)
    assert b"diagnosis" not in dump(restored.cognition)
    assert replay(restored.store, restored.state.identity) == restored.logical_digest()
    with pytest.raises(RuntimeError):
        await restored.recover()
    await restored.close()
    restored.store.close()


@pytest.mark.parametrize(
    "time,accepted", [(1.49, True), (1.5, False), (1.51, False), (2.0, False), (3.0, False)]
)
async def test_exclusive_cutoff_and_margin(time, accepted):
    class Manual(VirtualClock):
        async def until(self, deadline):
            await asyncio.Event().wait()

    clock = Manual()
    game = FakeGame(fixture("external"), clock)
    game.publish()

    class At:
        async def decide(self, ctx):
            clock.time = time
            return AgentDecision(ctx.key, ctx.job, Action("advance"))

    c = build("external", game=game, margin=0.5)
    c.policies = {a: At() for a in c.policies}
    await c.start()
    await asyncio.wait_for(c.step(), 1)
    record = load(Record, c.store.read("external-42", "main")[0])
    assert all((e.status == Disposition.APPROVED) == accepted for e in record.pending.batch.entries)
    assert (record.outcome.receipts[0].result == Result.EXECUTED) == accepted
    assert record.outcome.receipts[2].result == Result.FALLBACK
    assert game.executions == 1


async def test_cancelled_late_result_cannot_mutate_batch():
    c = build("external")
    stopped = asyncio.Event()

    class Slow:
        async def decide(self, ctx):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                stopped.set()
                return AgentDecision(ctx.key, ctx.job, Action("advance"))

    c.policies["late"] = Slow()
    await c.start()
    tasks = asyncio.all_tasks()
    await asyncio.wait_for(c.run(), 1)
    assert stopped.is_set() and asyncio.all_tasks() == tasks
    assert c.cognition["late"].history[0].attempted is None
    assert c.cognition["late"].history[0].executed == "hold"
    assert c.env.game.positions == {"fast": 1, "late": 0, "stale": 0}


@pytest.mark.parametrize("change", ["timeline", "duplicate", "version"])
async def test_bad_receipt_cannot_commit_then_recover(change):
    c = build("economy")
    await c.start()
    submit = c.env.submit

    async def corrupt(batch):
        result = await submit(batch)
        if change == "timeline":
            return replace(
                result, key=replace(batch.key, identity=replace(batch.key.identity, timeline="old"))
            )
        if change == "duplicate":
            return replace(result, receipts=result.receipts[:1] * 2)
        return replace(result, version=0)

    c.env.submit = corrupt
    with pytest.raises(ValueError, match="uncorrelated"):
        await c.run()
    assert c.state.status == Status.RECOVERABLE and c.state.cursor == 0
    assert await c.recover() == Status.FINISHED and c.state.cursor == 1
    assert c.env.version() == 1 and all(len(m.history) == 1 for m in c.cognition.values())


async def test_tampered_replay():
    c = build("economy")
    await c.start()
    await c.run()
    cp = checkpoint(c.store, c.state.identity)
    c.store.save("economy-42", "main", 1, dump(replace(cp, chain="corrupted")), [])
    with pytest.raises(ValueError, match="digest"):
        replay(c.store, c.state.identity)
