# Incremental provisioning demand

`DemandView.apply` accepts a batch mapping worker IDs to `(pool, units)` or `None` to withdraw. Workers can move pools. The view subtracts their previous contributions and adds the new ones. Source facts and net pool totals commit together in SQLite. `eligible(minimum)` returns the committed pools that a provisioning caller should consider, ordered by pool name. Zero totals are removed. Units and totals are positive signed 64-bit integers, and an out-of-range batch rolls back. Provisioning itself is the consumer's responsibility.

The store uses a fixed sum and the latest contribution per worker. The synthetic demo moves and withdraws workers, then reopens the database.

## Online pool renaming

Workers keep reporting their raw pool names while pools are merged and renamed. `begin_rules(rules)` starts one pending mapping of raw pool names to effective pool names (one hop only, at most 128 entries, unlisted pools keep their name, an empty mapping restores raw names). Until a rule set is published, `eligible` keeps serving the complete active view and every `apply` keeps updating it.

The pending view is built incrementally by `backfill(limit)` (`1 <= limit <= 128`) in raw-worker-ID order, behind a cursor persisted with the database. Each call returns `{"processed": n, "ready": bool}` where `processed` counts the raw facts folded in by that call and never exceeds `limit`. Keep calling `backfill` while `ready` is false; a call that is not ready always makes progress. `apply` calls may run between batches: workers already folded in are updated in the pending view in the same transaction, and workers not yet reached are read when the backfill gets to them. `begin_rules` and `publish_rules` never perform the backfill themselves.

`publish_rules()` returns:

- `not_ready` — the backfill still has workers left; keep calling `backfill`.
- `overflow` — some effective pool would exceed `2**63 - 1`. The old view stays active and writable. Fix the raw reports (a later `apply` updates the pending view) and call `publish_rules` again, also after reopening the database.
- `published` — atomically swap the pending view in. `eligible` now uses the complete new mapping. `apply` continues to interpret raw names through it.

Publication never releases or moves allocated units.

## Shared capacity and provisioning plans

`configure_capacity(limit)` fixes the shared allocation capacity (`0..2**63 - 1`). `allocation()` lists `(pool, units)` with non-zero allocation, sorted by pool. `plan(pool)` returns a retryable opaque token fixing the pool's current demand and allocation; the target is allocation == demand, so a pool that has demand but no allocation gets an expand plan and a pool that has allocation but no demand gets a shrink plan.

`commit_plan(token)` is a single transaction and returns:

- `applied` — the allocation changed once.
- `replayed` — this token already succeeded; nothing changed. Retrying is always safe.
- `stale` — the pool's demand or allocation changed since `plan` was called. Take a new plan. Publishing rules does not make a plan stale by itself.
- `capacity` — the plan is still applicable but the total allocation would exceed `capacity`. Keep the same token and retry after another pool releases units (for example with its shrink plan).

Unknown tokens raise `ValueError`.

## Minimal runnable example

```python
from view import DemandView

view = DemandView('demand.sqlite')
view.apply({'w1': ('back', 6), 'w2': ('old', 6), 'w3': ('stable', 2)})
view.configure_capacity(15)
view.commit_plan(view.plan('old'))           # allocate old: 6
view.commit_plan(view.plan('stable'))        # allocate stable: 2
view.apply({'w2': ('old', 7)})               # old demand is now 7

view.begin_rules({'back': 'live', 'old': 'live'})
while not view.backfill(64)['ready']:        # keep going until ready
    pass
assert view.publish_rules() == 'published'   # eligible is now live: 13, stable: 2
assert view.allocation() == (('old', 6), ('stable', 2))

plan = view.plan('live')
assert view.commit_plan(plan) == 'capacity'  # old's 6 still occupies the pool
view.commit_plan(view.plan('old'))           # shrink old to 0, releasing 6
assert view.commit_plan(plan) == 'applied'   # same token now fits
assert view.commit_plan(plan) == 'replayed'  # retries are idempotent
assert view.allocation() == (('live', 13), ('stable', 2))
```

Python 3.9+ using the standard library. Run locally with:

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

```text
Provision before: (('batch', 7),)
Provision after reopen: (('live', 6),)
Rejected batch leaves: (('live', 6),)
Backfill first batch: {'processed': 1, 'ready': False}
Publish early: not_ready
Publish: published
Provision after publish: (('live', 13), ('stable', 2))
Old plan after publish: stale
Stable plan after publish: applied
Live plan before release: capacity
Release old: applied
Live plan retried after reopen: applied
Live plan replayed: replayed
Allocation: (('live', 13), ('stable', 2))
```
