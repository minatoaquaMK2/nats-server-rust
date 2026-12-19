------------------------------- MODULE Reuse -------------------------------
EXTENDS Naturals, QueueRows
CONSTANT Mode
\* A fixed leader epoch and two admitted INFO calls. The first threshold is
\* (t,0). The second enters at (t,1) or (t+1,1). The leader may commit a new
\* log entry before it. The second call may arrive after the first returns.
VARIABLES first, second, clock, floor, applied, left, right, arrival
vars == <<first, second, clock, floor, applied, left, right, arrival>>
ReadStates == {"Waiting","Ready","Answered","Cancelled"}
Proofs == {"Prior","One","Two","Append","Later"}
Init == /\ first = "Waiting" /\ second = "Absent" /\ clock = "None"
        /\ floor = 9 /\ applied = 9 /\ left = "None" /\ right = "None"
        /\ arrival = "None"

Join == /\ second = "Absent"
        /\ clock' \in {"Same","Tick"} /\ floor' \in {9,10}
        /\ arrival' = first /\ second' = "Waiting"
        /\ UNCHANGED <<first, applied, left, right>>
Apply == /\ applied < floor /\ applied' = floor
         /\ UNCHANGED <<first, second, clock, floor, left, right, arrival>>

\* Only authenticated, current-term majority watermarks enter this module.
\* RPC stamps are fixed at send, even if the reply arrives after Join.
\* Prior=(t,0), One=(t,1), Two=(t,2), Append=(t+1,0), Later=(t+1,2).
Events == CASE clock = "None" -> {"Prior","One"}
             [] clock = "Same" -> Proofs
             [] OTHER -> {"Prior","One","Append","Later"}
Early(k) == first = "Waiting" /\ QueueFirst[k]
Later(k) == second = "Waiting" /\
            (CASE Mode = "SingleFlight" /\ first = "Waiting" -> QueueFirst[k]
               [] Mode = "FirstResult" /\ arrival = "Answered" -> k = left
               [] clock = "Same" -> QueueSame[k]
               [] OTHER -> QueueTick[k])
\* The same observation can drain multiple waiters. No arrival after a
\* broadcast shares its authority just because a response was delayed.
Drain == \E k \in Events :
           /\ Early(k) \/ Later(k)
           /\ first' = IF Early(k) THEN "Ready" ELSE first
           /\ second' = IF Later(k) THEN "Ready" ELSE second
           /\ left' = IF Early(k) THEN k ELSE left
           /\ right' = IF Later(k) THEN k ELSE right
           /\ UNCHANGED <<clock, floor, applied, arrival>>

ReplyOne == /\ first = "Ready" /\ first' = "Answered"
            /\ UNCHANGED <<second, clock, floor, applied, left, right, arrival>>
ReplyTwo == /\ second = "Ready" /\ (applied >= floor \/ Mode = "ShareFloor")
            /\ second' = "Answered"
            /\ UNCHANGED <<first, clock, floor, applied, left, right, arrival>>
CancelOne == /\ first \in {"Waiting","Ready"} /\ first' = "Cancelled"
             /\ UNCHANGED <<second, clock, floor, applied, left, right, arrival>>
CancelTwo == /\ second \in {"Waiting","Ready"} /\ second' = "Cancelled"
             /\ UNCHANGED <<first, clock, floor, applied, left, right, arrival>>
Done == /\ first \in {"Answered","Cancelled"} /\ second \in {"Answered","Cancelled"}
        /\ UNCHANGED vars
Next == Join \/ Apply \/ Drain \/ ReplyOne \/ ReplyTwo \/ CancelOne \/ CancelTwo \/ Done

\* These sets come from independent event order, not the compiled table.
Types == /\ first \in ReadStates /\ second \in ReadStates \cup {"Absent"}
         /\ clock \in {"None","Same","Tick"} /\ floor \in {9,10} /\ applied \in 9..floor
         /\ left \in Proofs \cup {"None"} /\ right \in Proofs \cup {"None"}
         /\ arrival \in ReadStates \cup {"None"}
FreshFirst == first \in {"Ready","Answered"} => left \in {"One","Two","Append","Later"}
FreshSecond == second \in {"Ready","Answered"} =>
               IF clock = "Same" THEN right \in {"Two","Append","Later"} ELSE right = "Later"
OwnFloor == second = "Answered" => applied >= floor
NoCarry == (arrival = "Answered" /\ second = "Answered") => left # right
=============================================================================
