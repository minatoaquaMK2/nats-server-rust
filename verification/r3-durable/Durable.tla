------------------------------- MODULE Durable -------------------------------
EXTENDS Naturals, RustRows

\* A step from a single named reader is a Pull, a committed Ack application,
\* or completion of the waiting client call. The two readers may interleave.
\* Stop, Reopen and Bind are barriers for the ordinary quiescent cold restart.
VARIABLES work, audit, phase
vars == <<work, audit, phase>>

Init == /\ work = 0
        /\ audit = 0
        /\ phase = "Live"

Live == phase = "Live"
Pulled(p) == (p + 2) \div 3
Applied(p) == (p + 1) \div 3
Confirmed(p) == p \div 3
\* Each consumed record has two effects on the replicated application.
\* Observing the ACK reply does not apply it a second time.
Index(p) == 2 * (p \div 3) + (p % 3)
Entry == Rows[1 + Index(work) * (2 * Count + 1) + Index(audit)]
Observed == Entry[1]
Recovered == Entry[2]
SameImage == Entry[3]
Progress == <<work, audit>>

PullWork == /\ Live /\ work % 3 = 0 /\ work < 3 * Count
            /\ work' = work + 1 /\ UNCHANGED <<audit, phase>>
PullAudit == /\ Live /\ audit % 3 = 0 /\ audit < 3 * Count
             /\ audit' = audit + 1 /\ UNCHANGED <<work, phase>>
ApplyWork == /\ Live /\ work % 3 = 1
             /\ work' = work + 1 /\ UNCHANGED <<audit, phase>>
ApplyAudit == /\ Live /\ audit % 3 = 1
              /\ audit' = audit + 1 /\ UNCHANGED <<work, phase>>
ConfirmWork == /\ Live /\ work % 3 = 2
               /\ work' = work + 1 /\ UNCHANGED <<audit, phase>>
ConfirmAudit == /\ Live /\ audit % 3 = 2
                /\ audit' = audit + 1 /\ UNCHANGED <<work, phase>>

Stop == /\ Live /\ work % 3 = 0 /\ audit % 3 = 0
        /\ phase' = "Stopped" /\ UNCHANGED <<work, audit>>
Reopen == /\ phase = "Stopped" /\ phase' = "Reopened"
          /\ UNCHANGED <<work, audit>>
Bind == /\ phase = "Reopened" /\ phase' = "Live"
        /\ UNCHANGED <<work, audit>>
Done == /\ Live /\ work = 3 * Count /\ audit = 3 * Count
        /\ UNCHANGED vars
Next == PullWork \/ PullAudit \/ ApplyWork \/ ApplyAudit \/ ConfirmWork
        \/ ConfirmAudit \/ Stop \/ Reopen \/ Bind \/ Done

\* The eight fields come from actual Rust code. Expectations use only each
\* reader's own history of SDK steps. The other reader may be at any point.
DeliveryOrder == Live => \A i \in 1..2 :
    LET row == Observed[i]
        n == Pulled(Progress[i])
    IN /\ row[1] = n /\ row[2] = n
       /\ row[5] = Count - n
       /\ row[7] = 1 /\ row[8] = n

AckPosition == Live => \A i \in 1..2 :
    LET row == Observed[i]
        p == Progress[i]
    IN /\ row[3] = Applied(p) /\ row[4] = Applied(p)
       /\ row[6] = Pulled(p) - Applied(p)
       /\ Confirmed(p) <= row[3] /\ row[3] <= row[1]

ColdResume == phase = "Reopened" =>
    /\ SameImage
    /\ Recovered = Observed
    /\ \A i \in 1..2 :
       LET n == Confirmed(Progress[i])
       IN Recovered[i] = <<n, n, n, n, Count - n, 0, 1, n>>
=============================================================================
