# Raft State Machine — Design Notes

**Polymorphism à la carte, multimethod dispatch, and type-level transitions**

> Status: design discussion. Sketches below are illustrative, not final implementations.
> Grounded in: `crates/raft-core/src/state_machine.rs`, `state_machine/run.rs`, `state_machine/transitions.rs`, `states.rs`, `events.rs`.

## Contents

1. The conceptual frame
2. The current design, as built
3. Key insight: the handler is a multimethod
4. Representing the multimethod in Rust
5. Modeling legal transitions in the types
6. The macro vision
7. Proposed architecture
8. Trade-offs and decisions
9. Suggested phased plan
10. Latent issues the framing surfaced
11. Appendix: Clojure ↔ Rust glossary

---

## 1. The conceptual frame

### 1.1 Polymorphism à la carte (Hickey)

Hickey's argument: a class welds together encapsulation, identity, mutable state, inheritance, a namespace, a type, and polymorphism into one inseparable bundle — and the polymorphism you get is one rigid flavor (single dispatch on the hidden receiver). "À la carte" means: order *just* the polymorphism, choose *what* it dispatches on, and choose *where* the implementations live.

Two decouplings sit at the heart of it:

- **Behavior from data** — the function that varies by type need not live inside the type.
- **Dispatch from any one fixed strategy** — you pick what to dispatch on (a type, a value, several arguments).

### 1.2 Multimethods and the expression problem

Clojure offers a literal menu: **protocols** (fast single dispatch, open) and **multimethods** (dispatch on the result of *any* function of the arguments, including several arguments at once). Multimethods solve the **expression problem** — adding both new types and new operations without editing existing code:

- Classic OOP: easy to add types, painful to add operations.
- Classic FP (match): easy to add operations, painful to add types.
- À la carte dispatch: open in both directions.

Rust's traits give you the *protocol* half (single dispatch on `Self`, open via `impl`). Rust has **no native multimethod** — no dispatch on a runtime value, no multiple dispatch on several argument types. The usual workaround is an `enum` + a tuple `match (a, b)`, which is closed (every new variant edits the central match) but zero-cost and exhaustiveness-checked.

### 1.3 Why this matters for Raft

Raft's specification *is a table* — Figure 2, "Rules for Servers," is a State × Condition matrix. The closer our code reads like that table, the easier it is to verify against the spec. As we'll see, our event handler is already a multimethod over `(State, Event)` — we've just spread it across three files instead of expressing it as one table.

---

## 2. The current design, as built

A **typestate** machine: `Raft<T>` (`state_machine.rs`) is generic over a marker state, with `T ∈ { Follower, Candidate, Leader }` defined in `states.rs`.

| Concern | Where | Notes |
|---|---|---|
| Shared, state-independent ops | `impl<T> Raft<T>` | `current_term`, `stale_term`, `try_receive`, … |
| Per-state behavior | `impl Raft<Follower>` etc. | `grant_vote`, `request_votes`, `has_quorum`, … |
| Event loop per state | `state_machine/run.rs` | three `fn run(self) -> Transition` |
| State erasure / carrier | `RaftNode` (`transitions.rs`) | enum over the three `Raft<S>` |
| Loop result | `Transition` | `To(RaftNode)` or `Shutdown(String)` |
| Messages | `Event` (`events.rs`) | `AppendEntries`, `RequestVote`, `AppendResult`, `VoteResult`, `ClientRequest` |
| Legal moves | four `From` impls (`transitions.rs`) | the edge list, encoded once |

The four `From` impls already encode the legal transition graph — and deliberately omit the illegal ones (there is no `From<Raft<Follower>> for Raft<Leader>`):

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: election timeout
    Candidate --> Leader: quorum reached
    Candidate --> Follower: higher term seen
    Leader --> Follower: higher term seen
    Candidate --> Candidate: timeout, restart (in-loop, not a real edge)
```

---

## 3. Key insight: the handler is a multimethod

Every `run` in `run.rs` does the same thing: receive an `Event`, then `match` on it. The outer axis (which state?) is dispatched by the typestate plus `RaftNode::run`; the inner axis (which event?) by `match raft.try_receive()`. That is dispatch on **two** axes:

```
handle(State, Event) -> Transition
```

This is the `collide(a, b)` shape — a multimethod whose dispatch value is `[state, event]`. Rendered as the table it actually is (cells = effect; "demote?" = the `stale_term` → become-Follower check):

| State ↓ \ Event → | Tick (timeout) | AppendEntries | RequestVote | AppendResult | VoteResult | ClientRequest |
|---|---|---|---|---|---|---|
| **Follower** | → Candidate | reset timer | grant vote | — | — | — |
| **Candidate** | restart election | demote? → F | *(empty — bug)* | — | demote? / count → Leader | — |
| **Leader** | *(missing heartbeat)* | demote? → F | demote? → F + grant | demote? → F | — | `todo!()` |

This **is** Raft Figure 2. The fact that the code doesn't visibly look like this is the smell.

### What the framing exposes

- **The driver loop is copied three times.** The `loop { match try_receive() { Err(Disconnected) => Shutdown, Err(Empty) => noop, … } }` scaffolding repeats verbatim in all three `run`s (`run.rs` L17–49, L56–102, L109–153).
- **The universal "term > currentTerm ⇒ Follower" rule is scattered across ~6 cells.** It's a single "Rules for All Servers" entry in the spec, but it's re-typed in Candidate/AppendEntries, Candidate/VoteResult, Leader/AppendEntries, Leader/AppendResult, Leader/RequestVote. It belongs in the driver, applied *before* any cell.
- **"Start an election" is duplicated.** `From<Follower> for Candidate` (`transitions.rs` L24–39) and the Candidate-timeout branch (`run.rs` L57–63) repeat the same four calls.
- **Timeout is a hidden `Tick` event.** It's handled imperatively *before* the match instead of as a row. Model it as an event and the loop becomes uniformly `handle(state, event)`.
- **Empty cells = latent bugs, made visible.** Candidate/RequestVote falls through to `Ok(_) => noop`, so a candidate never steps down for a higher-term vote request. Leader has no Tick cell, so heartbeats have nowhere to live. In a table these gaps are loud; in nested matches they're invisible.

---

## 4. Representing the multimethod in Rust

The spectrum, from today's code to a true Clojure-style multimethod:

| Mechanism | State axis | Event axis | Open to add cases? | Compiler completeness check? | Runtime cost | Feel |
|---|---|---|---|---|---|---|
| **Today** (nested match) | typestate + `RaftNode` | `Event` match ×3 | semi | partial | zero | imperative, repeated |
| One tuple match `match (s, e)` | enum | enum | no | **yes** | zero | one closed table |
| **Trait `Handle<E> for Raft<S>`** | types | types | **yes (authoring)** | no (per pair) | zero (static) | à la carte impls |
| Macro: table → impls + glue | types | types | yes (authoring) | can generate | zero | Figure 2 in code |
| `TypeId` registry (`HashMap`) | `Box<dyn>` / `TypeId` | `Box<dyn>` / `TypeId` | **yes (runtime)** | no | hash + box | true multimethod |
| Visitor / double dispatch | trait obj | trait obj | one axis only | no | vtable | verbose |

### The à la carte encoding: trait-per-pair

```rust
// sketch
trait Handle<E> {
    fn handle(self, event: E) -> Transition; // return type refined in §5
}

impl Handle<AppendEntries> for Raft<Follower>  { /* one cell */ }
impl Handle<VoteResult>    for Raft<Candidate> { /* one cell */ }
impl Handle<AppendResult>  for Raft<Leader>    { /* one cell */ }
```

Each cell is an independent `impl`, defined away from the data, open for extension — Hickey's exact point. States stay distinct types; events stay distinct types; **no enum appears in the logic.**

### The "without an enum" caveat

We have two enums doing different jobs:

- `RaftNode` exists to **erase the typestate** so the loop can hold "some state."
- `Event` exists because a channel (`Sender<Event>`/`Receiver<Event>`) is **homogeneous**.

`try_receive()` hands back a runtime *value*, not a type. Something must turn "the message I got" into "call `Handle<ThatType>`." Two options:

- Keep `Event` as a **thin transport tag**, matched exactly *once* (ideally by generated code) to recover the typed event. The enum survives only as plumbing; your logic never matches on it again.
- Go fully enum-free with `Sender<Box<dyn Event>>` and recover the type via `Any` downcast or visitor double dispatch — at the cost of a heap allocation per event, lost exhaustiveness, and a vtable hop.

So "without an enum" is achievable for the part that matters (the handlers). The boundary dispatch shrinks from "a match written three times" to "a match written zero times" — it's *generated*, not *eliminated*.

### The true multimethod (and why not here)

A `HashMap<(TypeId, TypeId), handler>` populated at startup is the genuine Clojure multimethod — runtime-extensible, hierarchy-capable. But Raft is a **closed protocol**: you never add states or events at runtime, so runtime extensibility buys nothing while costing exhaustiveness and zero-cost dispatch. Stay on the static end of the menu.

---

## 5. Modeling legal transitions in the types

### The leak

`fn run(self) -> Transition` makes *every* state return the *widest* outcome (`To(RaftNode)`), so `Raft<Follower>::run` is permitted to name `RaftNode::Leader`. The legality constraint belongs on the `run` signature, but the signature is maximally permissive.

`RaftNode` conflates two jobs:

- **Loop carrier** — the driver must hold "whichever state we're in now." An existential over a closed state set is exactly an enum. This use is *correct*.
- **`run` return type** — here it's *too wide*. This is the bug.

### Fix: give each state its own outcome type

```rust
// sketch
enum FollowerNext  { Candidate(Raft<Candidate>), Shutdown(String) }
enum CandidateNext { Follower(Raft<Follower>), Leader(Raft<Leader>), Shutdown(String) }
enum LeaderNext    { Follower(Raft<Follower>), Shutdown(String) }
```

Because `run` loops internally and only returns when it *actually leaves* the state, no "stay" variant is needed — and the non-shutdown variants across these three types are **exactly the four legal edges**:

| Legal edge | Lives as |
|---|---|
| Follower → Candidate | `FollowerNext::Candidate` |
| Candidate → Follower | `CandidateNext::Follower` |
| Candidate → Leader | `CandidateNext::Leader` |
| Leader → Follower | `LeaderNext::Follower` |

There is no `FollowerNext::Leader`, no `LeaderNext::Candidate`. Illegal transitions become **unspellable**, checked at the definition, zero runtime cost.

### Funnel erasure to one spot

```rust
// sketch — widening happens ONLY here
impl From<FollowerNext> for Transition { /* Candidate -> To(RaftNode::Candidate), … */ }

impl RaftNode {
    fn run(self) -> Transition {
        match self {
            RaftNode::Follower(r)  => r.run().into(),
            RaftNode::Candidate(r) => r.run().into(),
            RaftNode::Leader(r)    => r.run().into(),
        }
    }
}
```

The model: **narrow, checked returns at every `run`; one wide carrier for the loop; one total mapping between them.**

### Generalize: legal successors as a per-state property

"The set of legal successors" varies by state — so declare it à la carte, as an associated type. This is the sibling of `Handle<E>`: each state declares, on its own, both what it does and where it may go.

```rust
// sketch
trait Run {
    type Next: Into<Transition>;
    fn run(self) -> Self::Next;
}
impl Run for Raft<Follower> { type Next = FollowerNext; /* … */ }
```

### Most rigorous (usually overkill): edges as impls

```rust
// sketch
trait TransitionsTo<To> {}
impl TransitionsTo<Candidate> for Follower {}
impl TransitionsTo<Follower>  for Candidate {}
impl TransitionsTo<Leader>    for Candidate {}
impl TransitionsTo<Follower>  for Leader {}
```

The graph itself becomes an open set of impls (mirroring the multimethod cells), and a transition constructor can require `From: TransitionsTo<To>`. You still need the per-state enum to enumerate outcomes for the loop, so this is additive ceremony — reach for it only if you guard transitions in many places and want one source of truth.

### Interaction with a driver-owned loop

If you also move the loop *out* of `run` into the driver (per-event `handle`), then "stay in the same state" becomes a real outcome, so each per-state type grows a `Stay` variant (or model it as `ControlFlow<Transition, Raft<S>>`). And because your typestate transitions **consume `self`** (the `From` impls move fields out), `handle` will want `self` by value rather than `&mut self`. Decide this before wiring it up.

---

## 6. The macro vision

Two macros keep both tables single-source and make the code read like Figure 2.

**Transitions** — generate the per-state `Next` enums *and* the widening `From`s from the edge list:

```rust
// sketch of input
transitions! {
    Follower  => Candidate;
    Candidate => Follower | Leader;
    Leader    => Follower;
}
```

**Handlers** — author the populated cells; generate the `Handle<E>`/`Run` impls plus the single dispatch:

```rust
// sketch of input
raft_handlers! {
    (Follower,  Tick)          => become_candidate,
    (Follower,  AppendEntries) => |r, e| { r.recv_heartbeat(e); Stay },
    (Candidate, VoteResult)    => count_vote,
    (Leader,    Tick)          => send_heartbeats,
    _                          => stay,   // every blank cell, once
}
```

Two possible expansions:

- **Static (recommended):** generates trait impls + one `match`. Zero cost; can *generate* the exhaustiveness check; closed at the binary level (you recompile to add states/events anyway, which is fine for a fixed protocol). You gain *authoring* openness and spec-shaped code while keeping all of Rust's safety.
- **Dynamic:** generates a `TypeId` registry. The genuine multimethod, runtime-extensible — but overkill here, and it forfeits compile-time completeness.

---

## 7. Proposed architecture

Separate the three concerns currently fused inside `run`:

```mermaid
flowchart TD
    A[Driver loop, written once, generic over state] --> B[Apply Rules for All Servers, e.g. stale-term demotion, disconnect to Shutdown]
    B --> C[Dispatch on State x Event]
    C --> D[Cell handler, one impl per populated cell]
    D --> E[Per-state Outcome, FollowerNext / CandidateNext / LeaderNext]
    E --> F[Widen to RaftNode carrier, single erasure point]
    F --> A
```

- **Driver** — receive, apply universal rules, dispatch, apply the resulting transition. Written once.
- **Dispatch** — route `(State, Event)` to a cell (generated).
- **Behavior** — each cell as an independent `impl`.
- **Outcome typing** — each state returns only its legal successors; erasure to `RaftNode` happens at exactly one widening boundary.

`Transition` / `RaftNode` already provide the uniform "join" (one return type across heterogeneous states). The change adds the open, per-cell "split" and tightens each state's return.

---

## 8. Trade-offs and decisions

**Keep the typestate.** Do not trade `Raft<Leader>` for `Box<dyn RaftState>`. The typestate does real work: `get_leader_state()` is callable only on a Leader, you can't count votes as a Follower, transitions are explicit. For a consensus algorithm, static safety + the compiler's exhaustiveness checking outweigh runtime extensibility you'll never use.

**Stay static.** Clojure's full dynamism solves the expression problem for *open-world* systems. Raft is closed and correctness-critical, so the static end of the menu is the right order.

What Clojure's multimethods give, and whether we need it:

| Clojure feature | Need it for Raft? | Why |
|---|---|---|
| Dispatch on multiple args | **Yes** | the core `(State, Event)` shape |
| Open at *authoring* time | **Yes** | cells/edges as independent items |
| Open at *runtime* | No | fixed protocol; never extended live |
| Hierarchies / `derive` | No | three flat states |
| `:default` cell | **Yes** | collapses the "noop/stay" majority |

---

## 9. Suggested phased plan

Incremental, each step independently valuable and reviewable:

1. **Introduce `Tick`** as an `Event`; move timeout handling out of the pre-match prologue into a normal cell. The loop becomes uniform.
2. **Lift universal rules** (stale-term ⇒ Follower, disconnect ⇒ Shutdown, empty ⇒ continue) into a single driver. Removes the triplicated scaffolding and closes the Candidate/RequestVote gap by construction.
3. **Per-state `Next` types** returned from `run`; add the widening `From`s; `RaftNode` stays as carrier. Legal transitions now enforced at every signature.
4. **Formalize with `Run { type Next }`** so the driver loop is generic.
5. **Optionally encode cells as `Handle<E>`**, then introduce the `transitions!` / `raft_handlers!` macros so source mirrors Figure 2.

Steps 1–3 deliver most of the value; 4–5 are ergonomics.

---

## 10. Latent issues the framing surfaced

- **Candidate ignores higher-term `RequestVote`** (falls into `Ok(_) => noop` in `run.rs`): no stale-term demotion. Step 2 fixes this.
- **Leader has no `Tick` cell**: heartbeats have nowhere to live (`run.rs` L106–155). Step 1 gives it a home.
- **`ClientRequest` is `todo!()`** for Leader (`run.rs` L116).
- **Election-start duplicated** between `From<Follower> for Candidate` and the Candidate-timeout branch.

(These are noted for tracking, not fixed by this doc.)

---

## 11. Appendix: Clojure ↔ Rust glossary

| Clojure | Rust analog here |
|---|---|
| `(defmulti handle (fn [s e] [(:type s) (:type e)]))` | the `(State, Event)` dispatch (generated match or `TypeId` registry) |
| `(defmethod handle [::follower ::append] …)` | `impl Handle<AppendEntries> for Raft<Follower>` |
| `:default` | the `_ => stay` cell / driver default |
| dispatch value | `(state, event)` types, or a thin transport tag |
| open extension | new `impl` (authoring-open), recompiled |
| `derive` / hierarchies | not modeled (flat states) |
