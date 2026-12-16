"""Run with an isolated interpreter containing only the installed core wheel."""

import ast
import asyncio
import importlib.metadata
import sys
from pathlib import Path

import mirrorposg_core
from mirrorposg_core.access import Access, Grant, Settings
from mirrorposg_core.controller import Controller
from mirrorposg_core.messages import (
    Action,
    ActionSpace,
    DecisionContext,
    EnvironmentCapabilities,
    EnvironmentSnapshot,
    ExecutionOutcome,
    FrameKey,
    Identity,
    Job,
    Option,
    Participant,
    Plan,
    Receipt,
    Result,
    Status,
)
from mirrorposg_core.policies import Scripted
from mirrorposg_core.replay import Configuration


class Tiny:
    turn = 0

    async def open(self, identity, checkpoint):
        self.identity = identity
        return EnvironmentCapabilities("tiny", Plan.NATIVE, "core", True, roles=("test",))

    def version(self):
        return self.turn

    def checkpoint(self):
        return str(self.turn)

    async def next_frame(self):
        s = EnvironmentSnapshot(
            {}, {}, {"a": {}}, {"a": Participant(("test",), {})}, (), {}, {}, {}
        )
        return DecisionContext(
            FrameKey(self.identity, 0, 1, "turn", "b"),
            s,
            (Job("a", "j"),),
            {"j": ActionSpace((Option("go"),))},
        )

    async def submit(self, batch):
        (e,) = batch.entries
        assert e.proposal.action == Action("go")
        self.turn += 1
        return ExecutionOutcome(
            batch.key, (Receipt(e.job, Result.EXECUTED, Action("go")),), 1, "done"
        )

    async def reconcile(self, key):
        return None

    async def close(self):
        pass


class Sink:
    def __init__(self):
        self.data = None
        self.events = []

    def load(self, *args):
        return self.data

    def save(self, session, timeline, expected_cursor, checkpoint, records):
        assert expected_cursor == len(self.events)
        self.data = checkpoint
        self.events.extend(records)

    def cursor(self, *args):
        return len(self.events)

    def read(self, session, timeline, after=0):
        return self.events[after:]

    def close(self):
        pass


async def main():
    assert sys.version_info[:2] == (3, 13)
    assert {d.name for d in importlib.metadata.distributions()} == {"mirrorposg-core"}
    assert not importlib.metadata.requires("mirrorposg-core")
    for file in Path(mirrorposg_core.__file__).parent.rglob("*.py"):
        for node in ast.walk(ast.parse(file.read_text())):
            if isinstance(node, ast.Import):
                assert all(n.name.split(".")[0] in sys.stdlib_module_names for n in node.names)
            if isinstance(node, ast.ImportFrom) and not node.level:
                assert node.module.split(".")[0] in sys.stdlib_module_names | {"mirrorposg_core"}
                assert node.module != "sqlite3"
    config = Configuration("tiny", 42, {"a": Settings()}, Access({"test": (Grant("action.go"),)}))
    c = Controller(
        Identity("clean", "main"), Tiny(), Sink(), config, {"a": Scripted(lambda _: Action("go"))}
    )
    await c.start()
    assert await c.run() == Status.FINISHED
    assert c.state.cursor == 1
    await c.close()
    print("stdlib-only core cycle passed", sys.version.split()[0])


if __name__ == "__main__":
    asyncio.run(main())
