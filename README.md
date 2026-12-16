# MirrorPOSG Core · Level 1

MirrorPOSG coordinates decisions in partially observable stochastic games. One controller runs a scarce-resource market, a two-team meeting and a game that publishes its own timed turns. Providers own the world, rules and consequences. The controller projects authorized observations, asks policies, validates proposals, and only commits confirmed results.

## Run locally

Use uv and Python 3.13 on Linux or WSL2. The first sync needs the locked build and development packages. All three installed packages use only the standard library and each other. Gameplay is offline and needs no credentials.

```bash
uv sync --all-packages --python 3.13
uv run python -m examples.run --scenario economy --seed 42
uv run python -m examples.run --scenario social --seed 42
uv run python -m examples.run --scenario external --seed 42
```

Each command prints an operator trace and a JSON summary. Add `--json` for the summary alone. Submitted counts approved proposals. Executed counts original actions that ran. Fallback and rejected are separate receipt counts. Each invocation checks the logical digest against offline replay.

| Example | What to look for with seed 42 |
| --- | --- |
| Economy | Both buyers can afford one unit. Ben buys the only unit and Ada remembers a rejected purchase. |
| Social | Ada leads A and belongs to B. Her B order is denied. Members see the published orders, Cy declines, and Ben gains access to A's next private code after the leadership change. |
| External | The game publishes a tick, blocks a player and supplies two fallback moves. The adapter delivers the batch twice, loses the acknowledgment, and reconciles one execution. |

For a native restart, use a fresh database path on the first command.

```bash
uv run python -m examples.run --scenario social --db meeting.db --steps 1
uv run python -m examples.run --scenario social --db meeting.db --restore
```

The fake game keeps its authoritative state in memory. A restarted controller must reattach to that same game instance. Recorded external frames can always be replayed offline from the store.

## Verify

```bash
uv run ruff format --check .
uv run ruff check .
uv run pyright
uv run pytest -q
sh tests/isolation.sh
uv run python -m benchmarks.scripted --agents 100 1000 10000 --rounds 3 --max-peers 5 --seed 42
```

The smoke script builds and installs only the core in a temporary uv environment, checks the installed distributions and imports, runs a scripted cycle with isolated Python and removes the environment. Pyright checks all packages, the examples and benchmark in strict mode. Benchmark results go to [results.json](benchmarks/results.json). Use `--output` to preserve an earlier run.

## Plug in a fourth environment

The benchmark's [Ring](benchmarks/scripted.py) is a fourth provider. It implements `build` and `resolve` on the [native base](packages/environment/src/mirrorposg_environment/native.py). Try this from the workspace root.

```python
import asyncio
from benchmarks.scripted import Ring
from mirrorposg_core.access import Access, Grant, Settings
from mirrorposg_core.controller import Controller
from mirrorposg_core.messages import Action, Identity
from mirrorposg_core.policies import Fixed
from mirrorposg_core.replay import Configuration
from mirrorposg_persistence import MemoryStore


async def demo():
    env = Ring({"size": 3, "rounds": 2, "peers": 1}, seed=42)
    access = Access({"node": (Grant("peer.value"), Grant("action.tick"))})
    settings = {a: Settings(max_peers=1) for a in ("0", "1", "2")}
    config = Configuration("ring-v1", 42, settings, access)
    policies = {a: Fixed(Action("tick")) for a in settings}
    session = Controller(Identity("demo", "main"), env, MemoryStore(), config, policies)
    await session.start()
    await session.run()
    print(session.inspect().status, session.logical_digest())
    await session.close()


asyncio.run(demo())
```

For a new provider, implement the [V1 contracts](docs/contracts.md), declare the role vocabulary, assign grants, and inject a policy and memory settings for each eligible identity in your composition root. [Execution and recovery](docs/execution.md) describes the ordering and failure rules. [Benchmark notes](docs/benchmark.md) explain the measurements.
