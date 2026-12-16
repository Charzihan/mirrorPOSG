import random
from collections.abc import Callable
from dataclasses import dataclass

from .messages import Action, AgentDecision, AgentDecisionContext, Option, Scalar


@dataclass(frozen=True, slots=True)
class Scripted:
    choose: Callable[[AgentDecisionContext], Action]

    def __post_init__(self) -> None:
        if not callable(self.choose):
            raise TypeError("invalid script")

    async def decide(self, context: AgentDecisionContext) -> AgentDecision:
        return AgentDecision(context.key, context.job, self.choose(context))


@dataclass(frozen=True, slots=True)
class Fixed:
    action: Action

    async def decide(self, context: AgentDecisionContext) -> AgentDecision:
        return AgentDecision(context.key, context.job, self.action)


def sample(option: Option, rng: random.Random) -> Action:
    args: dict[str, Scalar] = {}
    for name, p in sorted(option.parameters.items()):
        low = p.low if p.low is not None else min(0, p.high or 0)
        high = p.high if p.high is not None else max(low, 10)
        match p.kind:
            case "int":
                args[name] = rng.randint(low, high)
            case "float":
                args[name] = rng.uniform(low, high)
            case "bool":
                args[name] = bool(rng.getrandbits(1))
            case _:
                args[name] = ""
    return Action(option.operation, option.group, option.target, args)


class SeededRandom:
    async def decide(self, context: AgentDecisionContext) -> AgentDecision:
        rng = random.Random(context.seed)
        return AgentDecision(
            context.key, context.job, sample(rng.choice(context.actions.options), rng)
        )
