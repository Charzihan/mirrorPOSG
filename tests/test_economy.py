from mirrorposg_core.access import Access, Grant, Settings
from mirrorposg_core.controller import Controller
from mirrorposg_core.messages import Action, Identity, Result, Status
from mirrorposg_core.policies import Scripted
from mirrorposg_core.replay import Configuration, replay, verify_native
from mirrorposg_environment.native import Economy
from mirrorposg_persistence import MemoryStore


async def test_scarcity():
    fixture = {"accounts": {"a": 7, "b": 7}, "price": 7, "stock": 1, "fallback": "wait"}
    access = Access(
        {
            "buyer": (
                Grant("self.balance", "self"),
                Grant("parameter.buy.units"),
                Grant("action.buy"),
            )
        }
    )
    cfg = Configuration("market", 42, {a: Settings() for a in ("a", "b")}, access)
    env = Economy(fixture, 42)
    store = MemoryStore()
    key = Identity("run", "main")
    controller = Controller(
        key,
        env,
        store,
        cfg,
        {a: Scripted(lambda _: Action("buy", arguments={"units": 1})) for a in cfg.settings},
    )
    await controller.start()
    assert await controller.run() == Status.FINISHED
    assert sum(env.world["accounts"].values()) == 7
    assert env.world["stock"] == 0
    memories = [m.history[0] for m in controller.cognition.values()]
    assert {m.result for m in memories} == {Result.REJECTED, Result.EXECUTED}
    assert all(m.attempted == "buy" and m.authorized for m in memories)
    assert replay(store, key) == controller.logical_digest()
    await verify_native(Economy(fixture, 42), store, key)
    await controller.close()
