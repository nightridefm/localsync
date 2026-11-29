------------------------------ MODULE Frontier ------------------------------
(***************************************************************************)
(* Atomic frames from spliced queries (docs/design.md sections 5 and 6).   *)
(*                                                                         *)
(* Postgres commits transactions in WAL order; each inserts one row into   *)
(* the units it touches (row t is transaction t's). A commit record can be *)
(* written before the transaction leaves the ProcArray, so a snapshot may  *)
(* see a later commit and not an earlier one. The engine routes the stream *)
(* in order: a fast unit applies its row at once, a query unit records a   *)
(* restriction (the row's key) and later evaluates the restrictions in one *)
(* spliced query. Its result is installed as a jump in the unit's history  *)
(* (a resolution gap), and one client holding every unit is sent frames at *)
(* the frontier.                                                           *)
(*                                                                         *)
(* Atomic: in every frame, every unit's rows are exactly those Postgres    *)
(* had at the frame's LSN (no torn transaction, no row early or late).     *)
(* Converges: once the writes stop, the client reaches the head.           *)
(*                                                                         *)
(* Control removes one guard, to show the property depends on it:          *)
(*   "noRegular"   install irregular snapshots (internal/engine boundary)  *)
(*   "noFullRetry" install a restricted result although a restriction     *)
(*                 below its boundary was routed after it was issued       *)
(*                 (internal/engine Engine.resolve)                        *)
(*   "noGaps"      frame at min(known), ignoring resolution gaps           *)
(*                 (internal/engine valid frontier)                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS N, Units, FastUnits, Control

ASSUME FastUnits \subseteq Units
ASSUME Control \in {"none", "noRegular", "noFullRetry", "noGaps", "noMaxLSN"}

VARIABLES
    touch,      \* touch[t]: the units transaction t inserts a row into
    committed,  \* transactions 1..committed have commit records in the WAL
    inProc,     \* committed transactions still in the ProcArray (invisible)
    head,       \* transactions 1..head have been routed
    pending,    \* pending[u]: routed restrictions not yet resolved
    q,          \* q[u]: the unit's query in flight, if q[u].on
    needFull,   \* needFull[u]: the next query re-evaluates the whole unit
    rows,       \* rows[u]: the unit's current rows (engine state)
    hist,       \* hist[u]: entries [lsn, from, rows]; states strictly
                \*   between from and lsn are undefined (a gap)
    cursor,     \* the client's frame LSN
    atomic      \* FALSE once a frame showed a state Postgres never had

vars == <<touch, committed, inProc, head, pending, q, needFull, rows, hist, cursor, atomic>>

Slow == Units \ FastUnits
Max(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
NoQuery == [on |-> FALSE, vis |-> {}, lsnS |-> 0, R |-> {}, full |-> FALSE]

\* What Postgres holds for u at L: the oracle.
Oracle(u, L) == {t \in 1..L : u \in touch[t]}

\* A unit is known through every routed transaction before its first
\* pending restriction.
Known(u) == IF pending[u] = {} THEN head ELSE Min(pending[u]) - 1

\* The unit's state at L as its history has it.
View(u, L) == hist[u][Max({i \in 1..Len(hist[u]) : hist[u][i].lsn <= L})].rows

InGap(u, L) == \E i \in 1..Len(hist[u]) : hist[u][i].from < L /\ L < hist[u][i].lsn

Init ==
    /\ touch \in [1..N -> SUBSET Units]
    /\ committed = 0
    /\ inProc = {}
    /\ head = 0
    /\ pending = [u \in Units |-> {}]
    /\ q = [u \in Units |-> NoQuery]
    /\ needFull = [u \in Units |-> FALSE]
    /\ rows = [u \in Units |-> {}]
    /\ hist = [u \in Units |-> << [lsn |-> 0, from |-> 0, rows |-> {}] >>]
    /\ cursor = 0
    /\ atomic = TRUE

\* Postgres writes the next commit record; the transaction stays in the
\* ProcArray until Leave.
Commit ==
    /\ committed < N
    /\ committed' = committed + 1
    /\ inProc' = inProc \cup {committed + 1}
    /\ UNCHANGED <<touch, head, pending, q, needFull, rows, hist, cursor, atomic>>

Leave ==
    /\ \E t \in inProc : inProc' = inProc \ {t}
    /\ UNCHANGED <<touch, committed, head, pending, q, needFull, rows, hist, cursor, atomic>>

\* The engine routes the next transaction of the stream (Engine.route).
Route ==
    /\ head < committed
    /\ LET t == head + 1 IN
        /\ head' = t
        /\ rows' = [u \in Units |-> IF u \in FastUnits /\ u \in touch[t] THEN rows[u] \cup {t} ELSE rows[u]]
        /\ hist' = [u \in Units |->
                IF u \in FastUnits /\ u \in touch[t]
                THEN Append(hist[u], [lsn |-> t, from |-> t, rows |-> rows[u] \cup {t}])
                ELSE hist[u]]
        /\ pending' = [u \in Units |-> IF u \in Slow /\ u \in touch[t] THEN pending[u] \cup {t} ELSE pending[u]]
    /\ UNCHANGED <<touch, committed, inProc, q, needFull, cursor, atomic>>

\* A query for u's routed restrictions, in a snapshot of what is visible
\* now; lsnS is read after it (pg_current_wal_insert_lsn).
Issue(u) ==
    /\ u \in Slow
    /\ ~q[u].on
    /\ pending[u] /= {}
    /\ q' = [q EXCEPT ![u] = [on |-> TRUE, vis |-> (1..committed) \ inProc,
                              lsnS |-> committed, R |-> pending[u], full |-> needFull[u]]]
    /\ UNCHANGED <<touch, committed, inProc, head, pending, needFull, rows, hist, cursor, atomic>>

\* The result, once the stream has passed lsnS (Engine.resolve, apply).
Resolve(u) ==
    /\ q[u].on
    /\ head >= q[u].lsnS
    /\ LET Q == q[u]
           B == Max(Q.vis)
           regular == \A t \in 1..B : t \in Q.vis
           \* Routed after the query was issued but committed below B: the
           \* restricted result does not cover its row.
           stale == \E r \in pending[u] : r \notin Q.R /\ r <= B
           new == IF Q.full THEN {t \in Q.vis : u \in touch[t]}
                  ELSE (rows[u] \ Q.R) \cup (Q.R \cap Q.vis)
       IN
        IF (~regular /\ Control /= "noRegular") \/ (B < Max(Q.R) /\ Control /= "noMaxLSN")
        THEN /\ q' = [q EXCEPT ![u] = NoQuery]
             /\ UNCHANGED <<pending, needFull, rows, hist>>
        ELSE IF ~Q.full /\ stale /\ Control /= "noFullRetry"
        THEN /\ q' = [q EXCEPT ![u] = NoQuery]
             /\ needFull' = [needFull EXCEPT ![u] = TRUE]
             /\ UNCHANGED <<pending, rows, hist>>
        ELSE /\ q' = [q EXCEPT ![u] = NoQuery]
             /\ needFull' = [needFull EXCEPT ![u] = FALSE]
             /\ rows' = [rows EXCEPT ![u] = new]
             /\ hist' = [hist EXCEPT ![u] = Append(@, [lsn |-> B, from |-> Min(pending[u]) - 1, rows |-> new])]
             /\ pending' = [pending EXCEPT ![u] = {r \in @ : r > B}]
    /\ UNCHANGED <<touch, committed, inProc, head, cursor>>
    /\ atomic' = atomic

\* The next frame: the largest LSN at or below every unit's known that lies
\* inside no unit's gap. The client applies it whole.
Frame ==
    LET K == Min({Known(u) : u \in Units})
        cands == {L \in (cursor + 1)..K : Control = "noGaps" \/ \A u \in Units : ~InGap(u, L)}
    IN
    /\ cands /= {}
    /\ LET L == Max(cands) IN
        /\ cursor' = L
        /\ atomic' = (atomic /\ \A u \in Units : View(u, L) = Oracle(u, L))
    /\ UNCHANGED <<touch, committed, inProc, head, pending, q, needFull, rows, hist>>

Next ==
    \/ Commit
    \/ Leave
    \/ Route
    \/ \E u \in Units : Issue(u) \/ Resolve(u)
    \/ Frame

Spec == Init /\ [][Next]_vars
    /\ WF_vars(Commit) /\ WF_vars(Leave) /\ WF_vars(Route) /\ WF_vars(Frame)
    /\ \A u \in Units : WF_vars(Issue(u)) /\ WF_vars(Resolve(u))

Atomic == atomic

\* Bounds the history for runs whose control lets a unit resolve without
\* progress (each resolution appends an entry).
HistBound == \A u \in Units : Len(hist[u]) <= N + 2

Converges == <>(cursor = N)

=============================================================================
