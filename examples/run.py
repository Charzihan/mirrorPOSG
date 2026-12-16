"""Local composition root. No services, credentials or platform-specific paths."""

import argparse
import asyncio
import json
from collections import Counter
from pathlib import Path
from typing import Any

from mirrorposg_core.access import Access, Grant, Settings
from mirrorposg_core.codec import digest, load
from mirrorposg_core.controller import Controller
from mirrorposg_core.messages import (
    Action,
    AgentDecision,
    AgentDecisionContext,
    DecisionPolicy,
    Disposition,
    EnvironmentPort,
    Identity,
    PersistencePort,
    Status,
)
from mirrorposg_core.policies import Scripted
from mirrorposg_core.replay import Configuration, Record, replay
from mirrorposg_environment.external import GameAdapter, VirtualClock
from mirrorposg_environment.game import FakeGame
from mirrorposg_environment.native import Economy
from mirrorposg_environment.social import Social
from mirrorposg_persistence import MemoryStore, SQLiteStore

ROOT = Path(__file__).resolve().parents[1]
SCENARIOS = ("economy", "social", "external")


def fixture(name: str) -> dict[str, Any]:
    if name not in SCENARIOS:
        raise ValueError(name)
    return json.loads((ROOT / "scenarios" / f"{name}.json").read_text())


def meeting(c: AgentDecisionContext) -> Action:
    group = c.job.membership
    if c.key.phase == "leaders":
        if c.job.actor == "ada" and c.key.round == 1 and group == "B":
            return Action("issue", group)  # deliberately attempt to use A's authority in B
        return Action(
            "issue" if any(o.operation == "issue" for o in c.actions.options) else "wait", group
        )
    orders = [e for e in c.observation.events if e.group == group]
    return Action("obey" if orders and c.job.actor != "cy" else "decline", group)


class Late:
    async def decide(self, context: AgentDecisionContext) -> AgentDecision:
        # Simulate a reply racing cancellation at the local cutoff.
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return AgentDecision(context.key, context.job, Action("advance"))
        raise AssertionError("unreachable")


def build(
    name: str,
    seed: int = 42,
    store: PersistencePort | None = None,
    *,
    game: FakeGame | None = None,
    workers: int = 32,
    margin: float = 0.01,
) -> Controller:
    data = fixture(name)
    policies: dict[str, DecisionPolicy]
    provider: EnvironmentPort
    clock = None
    if name == "economy":
        provider = Economy(data, seed)
        access = Access(
            {
                "buyer": (
                    Grant("world.stock"),
                    Grant("rule.price"),
                    Grant("reward.value", "self"),
                    Grant("effect.units", "self"),
                    Grant("self.balance", "self"),
                    Grant("parameter.buy.units"),
                    Grant("action.buy", active=True),
                    Grant("action.wait"),
                )
            }
        )
        policies = {
            a: Scripted(lambda _: Action("buy", arguments={"units": 1})) for a in data["accounts"]
        }
    elif name == "social":
        provider = Social(data, seed)
        access = Access(
            {
                "resident": (Grant("self.name", "self"), Grant("rule.binding")),
                "member": (
                    Grant("group.leader", "group"),
                    Grant("event.order", "group"),
                    Grant("action.wait", "group"),
                    Grant("action.obey", "group", phase="members"),
                    Grant("action.decline", "group", phase="members"),
                ),
                "leader": (
                    Grant("group.vault.code", "group"),
                    Grant("action.issue", "group", phase="leaders", active=True),
                ),
            }
        )
        policies = {a: Scripted(meeting) for a in data["members"]}
    else:
        if game is None:
            game = FakeGame(data, VirtualClock())
            game.publish()
        clock = game.clock
        provider = GameAdapter(game)
        access = Access(
            {
                "player": tuple(
                    Grant(p)
                    for p in (
                        "world.data.map",
                        "world.data.hidden",
                        "action.advance",
                        "action.admin",
                        "action.hold",
                    )
                )
                + (Grant("self.position", "self"),)
            }
        )
        policies = {
            a: Late() if a == data["slow"] else Scripted(lambda _: Action("advance"))
            for a in data["actors"]
        }
    config = Configuration(
        f"{name}:1:{digest(data)}", seed, {a: Settings() for a in policies}, access
    )
    return Controller(
        Identity(f"{name}-{seed}", "main"),
        provider,
        store or MemoryStore(),
        config,
        policies,
        workers=workers,
        clock=clock,
        margin=margin,
    )


def summary(c: Controller, verbose: bool) -> dict[str, Any]:
    i = c.state.identity
    counts: Counter[str] = Counter()
    phases: list[str] = []
    for raw in c.store.read(i.session, i.timeline):
        event = load(Record, raw)
        if not event.pending or not event.outcome:
            continue
        batch = event.pending.batch
        phase = f"{batch.key.round}/{batch.key.phase}"
        phases.append(phase)
        if verbose:
            print(phase)
        for sent, r in zip(batch.entries, event.outcome.receipts, strict=True):
            counts["submitted" if sent.status == Disposition.APPROVED else sent.status.value] += 1
            counts[r.result.value] += 1
            if verbose:
                a = sent.job.actor
                group = sent.job.membership
                label = a + (f"@{group}" if group else "")
                attempt = sent.proposal.action.operation if sent.proposal else "-"
                actual = r.actual.operation if r.actual else "-"
                detail = f" {r.diagnosis}" if r.diagnosis else ""
                print(
                    f"  {label}: {attempt} ({sent.reason or sent.status}) -> {actual} ({r.result}{detail})"
                )
        if verbose and batch.key.phase == "leaders":
            print("  A leader", event.pending.frame.snapshot.groups["A"]["leader"])
    if verbose and isinstance(c.env, GameAdapter):
        print(
            "  deliveries",
            c.env.game.deliveries,
            "executions",
            c.env.game.executions,
            "reconciliations",
            c.env.reconciliations,
        )
    if verbose and isinstance(c.env, Economy):
        print("  remembered", {a: m.history[-1].result.value for a, m in c.cognition.items()})
    return {
        "session": i.session,
        "timeline": i.timeline,
        "phases": phases,
        **{
            k: counts[k]
            for k in ("submitted", "executed", "denied", "missing", "fallback", "rejected")
        },
        "termination": c.state.reason,
        "digest": c.logical_digest(),
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=SCENARIOS, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--db", type=Path)
    parser.add_argument("--restore", action="store_true")
    parser.add_argument("--steps", type=int)
    args = parser.parse_args()
    store = SQLiteStore(args.db) if args.db else MemoryStore()
    c = build(args.scenario, args.seed, store)
    try:
        await c.start(restore=args.restore)
        if args.steps is None:
            if c.state.status == Status.READY:
                await c.run()
        else:
            for _ in range(args.steps):
                if c.state.status != Status.READY:
                    break
                await c.step()
        result = summary(c, not args.json)
        if replay(store, c.state.identity) != result["digest"]:
            raise ValueError("replay mismatch")
        print(json.dumps(result))
    finally:
        await c.close()
        store.close()


if __name__ == "__main__":
    asyncio.run(main())
