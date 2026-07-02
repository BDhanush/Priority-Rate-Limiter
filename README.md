# Priority-Aware Rate Limiter

A rate limiter that feeds a small, fixed budget of work to an expensive
downstream service (an LLM) from a firehose of prioritized alerts — **highest
priority first**.

- **Ingest:** 500M–1T alerts/day across priority levels `1..100`.
- **Egress:** a hard budget (e.g. **5,000 alerts/hour**) to the costly service.
- **Goal:** when you can only afford a tiny fraction, spend the budget on the
  most urgent alerts, and shed the rest without falling over.

Pure Go standard library, zero dependencies. Concurrent, allocation-free on the
hot path, race-clean, and tested with brute-force correctness validators.

```
producers (many)                 middleman scheduler                    downstream
────────────────        ┌──────────────────────────────────────┐        ──────────
  alert L=100 ──┐        │  queue[100]  ██████                   │
  alert L= 12 ──┼─────►  │  queue[ 99]  ███          active-level│  token   ┌─────┐
  alert L= 88 ──┤        │  queue[ ..]               MAX-HEAP    │  bucket  │ LLM │
  alert L=  7 ──┘        │  queue[  2]  █           ┌──────────┐ │ ───────► │ svc │
                         │  queue[  1]  ██          │   100    │ │ 5000/hr  └─────┘
                         │                          │  /    \  │ │
   step 2: on empty→     │                          │ 88     99│ │
   nonempty, add level ──┼────────────────────────► │ ...      │ │
   to the heap           │                          └──────────┘ │
                         │  step 4: peek top level, pop its front │
                         │  alert; if that queue empties, pop the │
                         │  heap top and continue with next level │
                         └──────────────────────────────────────┘
```

## Quick start

```bash
make demo          # 6-second illustrative run
make test          # unit + stress tests
make race          # same tests under the Go race detector
make bench         # hot-path microbenchmarks

# or directly:
go run ./cmd/sim -duration 12s -dist uniform -egress 5000
```

## How it works

**1. Per-level queues.** Each priority level `1..100` owns a **bounded FIFO ring
buffer**. An ingested alert goes to the queue for its level. Bounding is a hard
requirement, not a nicety: at 1T/day an unbounded queue OOMs in seconds, so a
full queue sheds load (drop-newest backpressure).

**2. Ingest notifies the middleman on transitions.** When an alert is pushed and
its level's queue *was empty beforehand*, the producer tells the middleman to add
that level to the active-level priority queue. That's the only time a level is
added.

**3. The active-level max-heap.** The middleman holds a binary max-heap of the
levels whose queues are non-empty (unique values `1..100`). The maintained
invariant is:

> a level is in the heap **iff** its queue is non-empty.

**4. Dispatch, top level first.** While the hourly budget isn't exhausted, the
dispatcher peeks the heap's top (highest) level, pops and dispatches the *front*
alert of that level's queue. If that pop empties the level, it pops the top of
the heap and continues with the next-highest level.

### Why the max-heap is the right fit here

The heap mutates **only on transitions** — a `Push` when a level goes
empty→non-empty, a `Pop` when it goes non-empty→empty — never once per alert.
Per-dispatch work is just an `O(1)` `Peek`; the `O(log k)` operations are
comparatively rare. With `k ≤ 100`, `log k ≤ 7`.

There's a second bit of elegance in this design: because dispatch always drains
the **current top** level, the level being removed when a queue empties is always
the heap's **maximum**. So the active set only ever needs `Push` and `Pop-max` —
a plain binary heap suffices, with **no arbitrary deletion or decrease-key**.

| Operation                      | Cost         | Frequency                |
| ------------------------------ | ------------ | ------------------------ |
| pick highest level (`Peek`)  | `O(1)`     | every dispatch           |
| add level (`Push`)           | `O(log k)` | only on empty→non-empty |
| remove drained level (`Pop`) | `O(log k)` | only on non-empty→empty |
| `Submit` (queue push)        | `O(1)`     | every ingest             |

Measured: heap `Push`+`Peek`+`Pop` is **4.2 ns/op, 0 allocs** (see benchmarks).

## Correctness: how it's tested

The scheduler is concurrent, so tests target **invariants**, not just examples:

- **Heap brute-force validator** (`activeset.TestHeapMatchesSortedReference`):
  500 trials push a random distinct set and assert `Pop`-until-empty yields the
  set sorted descending. Also covers uniqueness and out-of-range rejection.
- **Priority ordering end-to-end** (`TestStrictPriorityOrdering`): submit a
  shuffled multiset of 20k levels, `DrainAll`, assert the dispatch order equals
  the input **sorted descending** — the reference model.
- **Heap transitions** (`TestActiveHeapTransitions`): the active heap grows/shrinks
  exactly with empty↔non-empty transitions, and dispatch follows the max.
- **FIFO within a level** (`TestFIFOWithinLevel`): same-level alerts leave in
  submission order.
- **Conservation under load** (`TestConservationUnderConcurrency`): 8 producers ×
  50k submits against a live dispatcher, then assert — per level *and* overall —
  `submitted == dispatched + dropped + still_queued`. Nothing lost or
  double-counted. Runs under `-race` to prove the shared structure has no data
  races.
- Token bucket uses an **injectable clock**, so rate/refill/burst/cap are checked
  deterministically instead of by sleeping.

```
$ make race
ok  priority-ratelimiter/internal/activeset
ok  priority-ratelimiter/internal/queue
ok  priority-ratelimiter/internal/ratelimit
ok  priority-ratelimiter/internal/scheduler
```

## Benchmarks

```
activeset  BenchmarkPushPeekPop      4.18 ns/op   0 B/op  0 allocs/op   # heap add/peek/remove
scheduler  BenchmarkHotPath        111.2  ns/op   0 B/op  0 allocs/op   # submit + dispatch (forces a transition each iter)
scheduler  BenchmarkSubmitOverload  34.6  ns/op   0 B/op  0 allocs/op   # submit into a full queue (drop path)
```

Zero allocations throughout. `HotPath` forces an empty↔non-empty transition every
iteration (worst case for the heap); real workloads amortize far better since
most dispatches only `Peek`. The real ceiling is the downstream budget, not the
scheduler.

## Sample run

```
$ go run ./cmd/sim -duration 5s -dist uniform
  downstream budget : 5000 alerts/hour  (real target)
  time compression  : x3600  (=> effective 5000 admits/sec)
  offered load      : 6 producers x 40000/sec = 240,000 alerts/sec
  ...
  admitted  :         25,017 alerts  (2.09% of offered)
  dropped   :        977,744 alerts  (81.56% shed under backpressure)
  admit rate:        5003.40 /sec   (budget was 5000.00/sec)

  Priority worked: admitted alerts span levels 70..100.
   level │   offered │  admitted │   dropped │ served%
     100 │    11,891 │    11,891 │         0 │  100.0%
      99 │    11,835 │    11,796 │         0 │   99.7%
      98 │    12,214 │     1,279 │     8,935 │   10.5%
      97 │    11,962 │         9 │     9,953 │    0.1%
  Starvation: 74 of 100 active levels received alerts but got 0 admissions.
```

Two things to notice: the **admit rate tracks the budget** (5003 ≈ 5000/sec), and
the budget is spent **top-down** — levels 100/99 fully served, 98 partially,
everything below starved. That starvation is not a bug; it's what *strict*
priority means under overload.

## Layout

```
cmd/sim/                 load simulation, live metrics, final report
internal/queue/          bounded generic FIFO ring buffer               (+ tests)
internal/ratelimit/      token-bucket limiter, injectable clock         (+ tests)
internal/activeset/      max-heap of active alert levels                (+ tests)
internal/scheduler/      middleman: per-level queues + heap + dispatch  (+ tests)
```

The point: `O(1)` selection per dispatch, `O(log k)` heap work only at
transitions, and memory **bounded by construction** so 1T alerts/day can't OOM
the process — excess is shed as backpressure, top priority first.
