# TLA+ models

Each folder models one part of the engine where several things move at
once, and TLC checks every ordering of a small instance against the
guarantees in `docs/design.md` section 1.

```sh
tla/run.sh frontier            # every runs/*.cfg
tla/run.sh frontier check      # one run
```

TLC 1.7.4 runs in Docker (`eclipse-temurin:21-jre`), its jar checked
against a pinned sha256 and cached in `tla/.tools/`. `TLC_WORKERS`,
`TLC_HEAP` and `TLC_TIMEOUT` (default 30m) tune a run; a run's full output
is `runs/<run>.out` (gitignored). Each config's first line says what TLC
must find, `pass` or `violation`, and the script fails when it does not.

**Controls.** A property is only as good as what could break it, so every
guard the property rests on has a control: the same model with that guard
removed, which must fail with a counterexample. A guard no control can
break is not doing what we think, and its run says so.

**A change** to a modelled mechanism starts from its folder: run the
configs, change the model with the code, and run them again. A
counterexample on the main run is a bug to reproduce in the harness or
smash; the model proves nothing about the code by itself.

## frontier

`Frontier.tla`: atomic frames from spliced queries (sections 5 and 6).

Postgres commits transactions in WAL order, each inserting one row into
the units it touches, and a commit record can be written before its
transaction leaves the ProcArray, so a snapshot can see a later commit and
not an earlier one. The engine routes the stream in order: a fast unit
applies its row at once, a query unit records a restriction and evaluates
its restrictions later in one spliced query, installed as a jump (a
resolution gap) once the stream has passed `lsnS`. One client holding
every unit is sent frames at the frontier.

| Property | Meaning |
| --- | --- |
| `Atomic` (invariant) | in every frame, every unit holds exactly the rows Postgres had at the frame's LSN |
| `Converges` (liveness) | the client reaches the head once writes stop |

Instance: 3 transactions, units `{a, b, c}` with `a` fast, every
assignment of transactions to units (512 initial states).

| Run | Removes | Expect | Result |
| --- | --- | --- | --- |
| `check` | nothing | pass | pass, 1.09M states, 30 s |
| `noRegular` | the regular-snapshot check in `Engine.boundary` | violation | a snapshot missing transaction 1 (still in the ProcArray) installed as "the database at 2" |
| `noFullRetry` | the whole-unit retry in `Engine.resolve` for a restriction routed after the query was issued | violation | the restricted result drops a row committed below its boundary |
| `noGaps` | gap-aware frontiers (`min(known)` instead) | violation | a frame inside another unit's resolution gap, torn |
| `noMaxLSN` | the retry of a result whose boundary is below its newest restriction | pass | atomicity holds without it (history bounded by `HistBound`): it saves a result that resolves none of its restrictions, it does not protect atomicity |

Left out, each a candidate for its own model: subscription changes (a
new hold joining behind the client's cursor), gates and broken holds,
snapshot rounds (several units sharing one boundary), fences (the model
waits for the stream instead), deletes and moves between units, fetches
of unsent TOAST values, TRUNCATE, and engine restarts with reconcile.
