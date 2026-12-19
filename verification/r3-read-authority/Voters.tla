------------------------------ MODULE Voters ------------------------------
EXTENDS Naturals, FiniteSets, VoterRows
CONSTANT Policy
\* Fixed voters A, B, C. A's initial request has issued round 1. The next
\* read registers after round 1 and can issue round 2. Equal clock readings
\* give the most demanding tie case. Only RPCs of A's current incarnation,
\* tied to one verified route/request, are represented. No clock expiry.
VARIABLES network, b, c, committed, second
vars == <<network, b, c, committed, second>>
All == {"A", "B", "C"}
Other == {"B","C"}
InitialPeer == [promised |-> FALSE, granted |-> 0, delivered |-> 0]
Init == /\ network = "Both" /\ b = InitialPeer /\ c = InitialPeer
        /\ committed = FALSE /\ second = "Absent"

\* Losing an edge does not recall old packets. Model one full or partial
\* partition. Healing and local resumption are covered in Authority.
Partition == /\ network = "Both" /\ network' \in {"B","C","Neither"}
             /\ UNCHANGED <<b,c,committed,second>>
Isolate == /\ network \in Other /\ network' = "Neither"
           /\ UNCHANGED <<b,c,committed,second>>
Visible(v) == network = "Both" \/ network = v

\* Term promises persist independently. Timers can cause votes even before
\* A learns of a split. Completion by a new leader requires both other voters.
Promise(p, q) == /\ ~p.promised /\ q = [p EXCEPT !.promised = TRUE]
VoteB == /\ Promise(b,b') /\ UNCHANGED <<network,c,committed,second>>
VoteC == /\ Promise(c,c') /\ UNCHANGED <<network,b,committed,second>>
Commit == /\ b.promised /\ c.promised /\ ~committed /\ committed' = TRUE
          /\ UNCHANGED <<network,b,c,second>>

\* Encode history for the independent safety checks. Only the distinction
\* between Absent and an admitted read is visible to the read algorithm.
Join == /\ second = "Absent"
        /\ second' = CASE committed -> "AfterWrite"
                       [] network = "Neither" -> "InMinority"
                       [] OTHER -> "Pending"
        /\ UNCHANGED <<network,b,c,committed>>
Round == IF second = "Absent" THEN 1 ELSE 2

\* A still-valid peer can process an earlier or later challenge. It may
\* process neither. A vote for the next term precludes new grants to A.
Grant(p,q) == /\ ~p.promised
              /\ \E r \in (p.granted+1)..Round : q = [p EXCEPT !.granted = r]
GrantB == /\ Visible("B") /\ Grant(b,b') /\ UNCHANGED <<network,c,committed,second>>
GrantC == /\ Visible("C") /\ Grant(c,c') /\ UNCHANGED <<network,b,committed,second>>

\* Only deliver an actual granted round. The maximum sent stamp dominates
\* an older reply in the same term, including out-of-order or duplicate ACKs.
Receive(p,q) == /\ p.delivered < p.granted
                /\ q = [p EXCEPT !.delivered = IF Policy = "Arrival" THEN Round ELSE p.granted]
ReceiveB == /\ Receive(b,b') /\ UNCHANGED <<network,c,committed,second>>
ReceiveC == /\ Receive(c,c') /\ UNCHANGED <<network,b,committed,second>>

Members(r) == {"A"} \cup (IF b.delivered >= r THEN {"B"} ELSE {})
                    \cup (IF c.delivered >= r THEN {"C"} ELSE {})
Enough(r) == (IF r = 1 THEN VoterFirst ELSE VoterSecond)[b.delivered+1][c.delivered+1]
Returnable == second # "Absent" /\ Enough(2)
Done == /\ network = "Neither" /\ committed /\ second # "Absent"
        /\ b.delivered >= b.granted /\ c.delivered >= c.granted /\ UNCHANGED vars
Next == Partition \/ Isolate \/ VoteB \/ VoteC \/ Commit \/ Join \/
        GrantB \/ GrantC \/ ReceiveB \/ ReceiveC \/ Done

PeerType == [promised: BOOLEAN, granted: 0..2, delivered: 0..2]
Types == /\ network \in {"Both","B","C","Neither"} /\ b \in PeerType /\ c \in PeerType
         /\ committed \in BOOLEAN /\ second \in {"Absent","AfterWrite","InMinority","Pending"}
         /\ Members(2) \subseteq All
Grounded == b.delivered <= b.granted /\ c.delivered <= c.granted
Distinct == \A r \in {1,2} : Enough(r) = (Cardinality(Members(r)) >= 2)
Intersect == Returnable => Members(2) \cap Other # {}
NoOldRead == Returnable => second # "AfterWrite"
NoSolo == Returnable => second # "InMinority"
SatisfiesEarlier == Returnable => Enough(1)
=============================================================================
