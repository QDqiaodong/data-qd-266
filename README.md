# Incremental provisioning demand

`DemandView.apply` accepts a batch mapping worker IDs to `(pool, units)` or `None` to withdraw. Workers can move pools. The view subtracts their previous contributions and adds the new ones. Source facts and net pool totals commit together in SQLite. `eligible(minimum)` returns the committed pools that a provisioning caller should consider, ordered by pool name. Zero totals are removed. Units and totals are positive signed 64-bit integers, and an out-of-range batch rolls back. Provisioning itself is the consumer's responsibility.

The store uses a fixed sum and the latest contribution per worker. The synthetic demo moves and withdraws workers, then reopens the database.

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
```
