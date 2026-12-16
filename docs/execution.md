# Execution and recovery

## Ownership and boundaries

The environment packages import core contracts. The standalone fake game has its own tick, turn and report types. Only its adapter translates them. The examples load JSON fixtures, register scripts, inject storage and own shutdown. The core imports no scenario, provider or storage implementation.

There are three separate domains. The provider owns mutable physical state. The controller holds a frozen copy of a single decision opportunity. A controller binds one session and timeline with cognition indexed by actor. ExecutionState separately records lifecycle, version, current phase key, expected jobs, pending frame and batch, last confirmed outcome, termination reason and committed cursor.

## One phase

1. Read a frame or terminal signal. Rebuild the typed frame once into frozen slotted records, mapping proxies and tuples. Validate identity, ordering, schema, roles, spaces and plan.
2. Bind eligible jobs to registered actors in provider order. A membership job gets its own decision ID.
3. Build all observations and menus from that same snapshot and the previous committed cognition. The controller never copies the full world per actor.
4. A bounded asyncio pool consumes an iterator of jobs. Results are indexed by decision ID. Derive a random stream from the first 64 bits of SHA-256 over canonical JSON of the session seed, frame key and job. The market provider has a separate seeded shuffle.
5. Check each proposal against its frozen job, permissions and option schema as it arrives. Record exceptions and denials without exposing exception text. Workers never write to cognition or the world.
6. Assemble a stable batch in original job order. Persist external pending state before dispatch. The environment adjudicates and advances the world.
7. Correlate every receipt. A missing acknowledgment triggers a lookup by the original frame key. An unavailable result stops progress in `recoverable`. Calling `recover()` repeats the lookup without resubmitting.
8. Project each confirmed outcome and build replacement cognition in job order. Save the checkpoint and one logical record in a single transaction, then publish the new state. Multi-membership jobs share pre-phase memory, even if one policy finishes early. The next phase sees newly committed facts.

## Two plans and controls

**Native barrier.** The controller requests each frame and waits for all jobs, with no gameplay timeout. An invalid proposal or policy error goes to the provider as an explicit status. The examples use the fixture's legal wait action. Without a legal fallback the provider raises PhaseFailure before any transition and the controller reports failed. In the social fixture, an order creates a message for the response phase. A recipient may decline it. The new leader's grants apply on the next frame.

**External deadline.** The fake game publishes independently. The adapter converts remaining game time to a local monotonic deadline D. Accept fully validated proposals only while local time is strictly less than D minus the submission margin (default 0.01 seconds). Equality is late. A timer cancels outstanding workers, drains them and fills gaps with missing statuses. The example's late script returns during cancellation, and its reply is discarded. The margin reserves time for assembly, storage and dispatch. It cannot guarantee timely delivery. The game independently checks arrival strictly before D, revalidates against its changed world and selects hold for a missing or stale move. The demo uses a virtual clock advancing after ready callbacks, with no real sleep. A real local provider can use SystemClock. Cooperative policies must yield and finish promptly on cancellation.

Start once, then step one phase or run until a boundary stops progress. Pausing a ready native session is immediate. During a phase it returns requested and pauses after a successful nonterminal commit. External pause returns unsupported. During startup or recovery pause is unavailable. Resume a paused session before proceeding. Invalid transitions raise RuntimeError. Cancellation before dispatch discards partial work. After dispatch, cancellation leaves the batch uncertain. Close drains active workers and detaches the provider. The composition root closes storage separately.

## Memory

Identity, current private fields and goals are separate from history. Each retained Experience records the frame version, acting membership, attempted operation, approval, actual result and authorized execution details. Events use positive increasing decimal IDs per timeline. Providers issue newly observable events above the previous high-water mark. Repeated events may appear in the current view but enter the actor's history only once. Facts already learned survive role changes within the retention limit. Demotion immediately prevents reading new private updates.

| Strategy | Retention |
| --- | --- |
| fresh | No history or counters. Configured goals remain. |
| accumulated | Keep observations up to the cap. At saturation retain the earliest limit minus one and the newest decision. |
| window | Keep the most recent limit decisions. |
| summary | Count receipts by the four result categories and keep the latest limit decision facts without observation or effect payloads. |

Limits are in records per actor, default 32, range 1 to 4,096. They do not cap bytes per observation. Select narrow fields and bounded peers for large worlds. The operator journal grows with the run.

## Persistence, identity and replay

Use one controller writer per timeline and one thread per store. The memory adapter is volatile. SQLite acquires a write transaction before comparing cursors. Each committed phase appends one record. The initial checkpoint and external pending save append zero. Store cursor zero means no records. The on-disk format version is independent of the V1 contracts and input world version.

A checkpoint includes the configuration (scenario version and fixture digest in examples, per-agent policy versions, grants, memory settings and seed), controller state, minds, provider identity, environment token and event hash chain. Update policy versions when changing policy behavior. A native token contains the provider's world, seed, fixture digest and timeline. An external token binds to the live game instance. Only the game retains its mutable state and receipt ledger. Use SQLite for durable pre-dispatch saves. The default examples and benchmark use MemoryStore for local runs.

Restore checks identity, format, configuration, cursor, replay digest, provider and world version before continuing. An external pending save may precede the current world version. In that case reconcile the exact pending key and check the receipt version before committing. A crash before delivery with no observable receipt remains recoverable. The controller never guesses success or blindly retries. Native restart resumes the last consistent provider-owned checkpoint. A new timeline starts with fresh minds. In-place rewind is unsupported.

Providers return the same result for identical batch retries within their live ledger and reject conflicting ID reuse. Restored native providers reject already committed submissions as stale. The controller never processes a committed frame twice. Duplicate jobs, wrong actor or membership, mismatched keys, repeated batches, unordered receipts and stale versions cannot advance the cursor. A malformed post-submit acknowledgment leaves pending state available for reconciliation.

`replay(store, identity)` runs without policy objects or a provider. It validates the journal, reprojects observations and results, rebuilds memory and compares the final digest with the checkpoint. The digest covers the chained canonical records, resulting version, terminal reason and cognition. Logical records retain the privileged frame, submitted proposals, outcome, actual actions and role facts. Absolute deadlines, attachment tokens, performance counters and wall time stay outside the logical comparison. `verify_native(fresh_provider, store, identity)` additionally re-resolves recorded batches from the same fixture and seed and checks frames, outcomes and the final provider checkpoint. Hashes detect divergence. The store must be trusted.
