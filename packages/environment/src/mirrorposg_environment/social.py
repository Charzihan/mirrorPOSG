from mirrorposg_core.messages import (
    Action,
    ActionSpace,
    DecisionBatch,
    DecisionContext,
    Disposition,
    EnvironmentSnapshot,
    Event,
    Job,
    Option,
    Participant,
    Receipt,
    Result,
)

from .native import Native


class Social(Native):
    name = "social-v1"
    roles = ("resident", "member", "leader")

    def build(self) -> DecisionContext:
        w = self.world
        phase = "leaders" if self.turn % 2 == 0 else "members"
        people = {
            a: Participant(
                ("resident",),
                {g: ("member", "leader") if a == w["leaders"][g] else ("member",) for g in groups},
            )
            for a, groups in w["members"].items()
        }
        groups = {
            g: {"leader": leader, "vault": {"code": w["secrets"][g]}}
            for g, leader in w["leaders"].items()
        }
        jobs = tuple(
            Job(a, f"{self.turn}-{a}-{g}", g)
            for a, p in sorted(people.items())
            for g in sorted(p.memberships)
        )
        spaces = {
            j.decision: ActionSpace(
                tuple(
                    Option(op, "group", j.membership) for op in ("issue", "obey", "decline", "wait")
                )
            )
            for j in jobs
        }
        snapshot = EnvironmentSnapshot(
            {},
            groups,
            {a: {"name": a} for a in people},
            people,
            tuple(
                Event(str(n), {"order": o["message"]}, o["group"])
                for n, o in enumerate(w["orders"], w.get("offset", 0) + 1)
            ),
            {"binding": False},
            {
                "agent.name": "str",
                "group.leader": "str",
                "group.vault.code": "str",
                "event.order": "str",
                "rule.binding": "bool",
            },
            {},
        )
        return DecisionContext(self.key(phase, self.turn // 2 + 1), snapshot, jobs, spaces)

    def resolve(self, batch: DecisionBatch) -> tuple[tuple[Receipt, ...], str | None]:
        w = self.world
        receipts: list[Receipt] = []
        for e in batch.entries:
            g = e.job.membership
            a = e.job.actor
            action = e.proposal.action if e.status == Disposition.APPROVED and e.proposal else None
            if not action:
                receipts.append(Receipt(e.job, Result.FALLBACK, Action(w["fallback"], g)))
                continue
            if (
                action == Action("issue", g)
                and batch.key.phase == "leaders"
                and w["leaders"][g] == a
            ):
                w["orders"].append({"group": g, "message": f"{a}: assemble"})
            elif (
                action in (Action("obey", g), Action("decline", g)) and batch.key.phase == "members"
            ):
                w.setdefault("responses", []).append([a, g, action.operation])
            elif action != Action("wait", g):
                receipts.append(Receipt(e.job, Result.REJECTED))
                continue
            receipts.append(Receipt(e.job, Result.EXECUTED, action))
        if self.turn == 1:
            w["leaders"]["A"] = w["next_leader"]
            w["secrets"]["A"] = w["next_secret"]
            w["offset"] = len(w["orders"])
            w["orders"] = []
        terminal = "meeting_closed" if self.turn + 1 == 2 * w["rounds"] else None
        return tuple(receipts), terminal
