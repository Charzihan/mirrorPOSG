import asyncio
import json
from dataclasses import replace
from pathlib import Path

import pytest
from mirrorposg_core.codec import dump, load
from mirrorposg_core.messages import Action, AgentDecision, Result, Status
from mirrorposg_core.replay import Record
from mirrorposg_environment.external import VirtualClock
from mirrorposg_environment.game import FakeGame

from benchmarks.scripted import measure
from examples.run import build, fixture


async def test_documented_messages_and_projected_effects():
    c = build("economy")
    caps = await c.env.open(c.state.identity, None)
    await c.env.close()
    await c.start()
    await c.run()
    r = load(Record, c.store.read("economy-42", "main")[0])
    sample = json.loads(Path("docs/messages.json").read_text())
    for message in (caps, r.pending.frame, r.pending.batch, r.outcome):
        assert load(type(message), dump(sample[type(message).__name__])) == message
    assert c.cognition["ben"].history[0].reward == 1.0
    assert c.cognition["ben"].history[0].effects == {"units": 1}
    assert b"infeasible" not in dump(c.cognition["ada"])


async def test_game_publication_and_independent_cutoff():
    clock = VirtualClock()
    game = FakeGame(fixture("external"), clock)
    c = build("external", game=game)
    await c.start()
    step = asyncio.create_task(c.step())
    await asyncio.sleep(0)
    assert not step.done()
    game.publish()
    original = c.env.submit

    async def delayed(batch):
        assert batch.entries[0].proposal.action == Action("advance")
        clock.time = game.fixture["seconds"]
        return await original(batch)

    c.env.submit = delayed
    assert await asyncio.wait_for(step, 1) == Status.FINISHED
    assert all(r.result == Result.FALLBACK for r in c.state.last.receipts)
    assert not any(game.positions.values())


async def test_reject_different_game_with_same_fixture():
    first = build("external")
    await first.start()
    await first.close()
    other = build("external", store=first.store)
    with pytest.raises(ValueError, match="wrong game"):
        await other.start(restore=True)


async def test_upper_bound_applies_to_policy_validation_and_memory():
    c = build("external")
    observed = []

    class Player:
        async def decide(self, context):
            observed.append(context)
            return AgentDecision(context.key, context.job, Action("admin"))

    c.policies["fast"] = Player()
    await c.start()
    await c.run()
    assert b"admin" not in dump(observed)
    assert b"game-only" not in dump(observed)
    assert b"game-only" not in dump(c.cognition)
    fact = c.cognition["fast"].history[0]
    assert fact.attempted == "admin" and not fact.authorized
    assert not fact.effects and fact.reward is None and fact.executed == "hold"


async def test_reproducible_linear_peer_work():
    a = await measure(36, 2, 5, 42, 1)
    b = await measure(36, 2, 5, 42, 8)
    assert a["digest"] == b["digest"]
    assert a["snapshots"] == 2 and a["jobs"] == 72 and a["visits"] == 360


async def test_no_rewind_into_existing_minds():
    c = build("social")
    await c.start()
    await c.run()
    new = build("social", store=c.store)
    new.state = replace(new.state, identity=replace(new.state.identity, timeline="branch"))
    await new.start()
    assert all(not m.history for m in new.cognition.values())
    assert new.state.version == 0
    assert c.store.cursor("social-42", "main") == 4 and c.store.cursor("social-42", "branch") == 0
