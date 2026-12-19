----------------------- MODULE Metadata -----------------------
EXTENDS RustRows

\* One admitted INFO on the new leader or its surviving follower. The
\* initial request watermark is 20. Log 9 is the ReadIndex boundary.
VARIABLES path, phase, grant, image, evidence, peer, source, origin
vars == <<path, phase, grant, image, evidence, peer, source, origin>>
Init == /\ path \in {"Direct", "Forwarded"} /\ phase = "Waiting"
        /\ grant = "None" /\ image = "None" /\ evidence = "None"
        /\ peer = "Unknown" /\ source = "None" /\ origin = "None"

\* Raft supplies a new quorum result or fails. A changed voter view can
\* be observed both here and when the caller is ready to send the reply.
Barrier == /\ phase = "Waiting"
           /\ \E k \in DOMAIN RustGrant :
                 /\ phase' = IF RustGrant[k] THEN "Reading" ELSE "Refused"
                 /\ grant' = k
           /\ UNCHANGED <<path, image, evidence, peer, source, origin>>

\* One concurrent write may apply between authorization and the machine
\* lock. Capturing the actual log ID and JSON is one critical section.
Advance == /\ phase = "Reading"
           /\ phase' = "Newer"
           /\ UNCHANGED <<path, grant, image, evidence, peer, source, origin>>
Capture == /\ phase \in {"Reading", "Newer"}
           /\ \E k \in DOMAIN RustCapture :
                 /\ (k = "Advanced") = (phase = "Newer")
                 /\ image' = k
                 /\ phase' = IF RustCapture[k] THEN "Checking" ELSE "Refused"
           /\ UNCHANGED <<path, grant, evidence, peer, source, origin>>

\* The applied sample is bound to its own signed RPC, independently of
\* the quorum result. Lack of evidence requires the regular Applied RPC.
Reports == IF image = "Advanced" THEN RustAdvanced ELSE RustExact
Check == /\ phase = "Checking"
         /\ \E k \in (DOMAIN Reports) \cup {"Absent"} :
               LET proven == IF k = "Absent" THEN FALSE ELSE Reports[k]
               IN /\ evidence' = k
                  /\ peer' = IF proven THEN "Reported" ELSE "Unknown"
                  /\ phase' = IF proven THEN "Leader" ELSE "Ask"
         /\ UNCHANGED <<path, grant, image, source, origin>>
Applied == /\ phase = "Ask" /\ peer' \in {"Confirmed", "NotCurrent"}
           /\ phase' = "Leader"
           /\ UNCHANGED <<path, grant, image, evidence, source, origin>>

Finish == /\ phase = "Leader"
          /\ \E k \in DOMAIN RustCurrent :
                /\ source' = k
                /\ phase' = IF ~RustCurrent[k] THEN "Refused"
                       ELSE IF path = "Direct" THEN "Return" ELSE "InTransit"
          /\ UNCHANGED <<path, grant, image, evidence, peer, origin>>
Receive == /\ phase = "InTransit"
           /\ \E k \in DOMAIN RustCurrent :
                 /\ origin' = k
                 /\ phase' = IF RustCurrent[k] THEN "Return" ELSE "Refused"
           /\ UNCHANGED <<path, grant, image, evidence, peer, source>>
Done == /\ phase \in {"Refused", "Return"} /\ UNCHANGED vars
Next == Barrier \/ Advance \/ Capture \/ Check \/ Applied \/ Finish \/ Receive \/ Done

\* Independent of the Rust tables.
Authorized == phase \notin {"Waiting", "Refused"}
Captured == phase \in {"Checking", "Ask", "Leader", "InTransit", "Return"}
FreshMajority == Authorized => grant # "Missing"
SameLeadership == Authorized => grant \notin {"Old", "Changed", "Later", "Lost"}
CurrentImage == Captured => image \notin {"OtherTerm", "Behind"}
SameVoters == Captured => image # "WrongVoters"
NewRequest == peer = "Reported" => evidence \notin {"Earlier", "Outstanding"}
SameSession == peer = "Reported" => evidence # "Replaced"
\* Independent position check. Earlier, Outstanding and Replaced all
\* carry the exact returned position. Their own rules reject their use.
CoversReply == (peer = "Reported" /\ image \in {"Exact", "Advanced"}) =>
                (evidence \notin {"Absent", "Behind", "OtherTerm"}
                 /\ (evidence = "Floor" => image = "Exact"))
FinalCheck == phase = "Return" =>
                 (source = "Stable" /\ (path = "Direct" \/ origin = "Stable"))
===============================================================
