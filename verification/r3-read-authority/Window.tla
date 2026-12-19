----------------------------- MODULE Window -----------------------------
EXTENDS Naturals
\* One established group, one surviving member, the last quorum contact at 0.
\* Event abstraction. Suppress uneventful ticks before the first eligible one.
\* No new quorum contacts. Fixed R3, leaders already processed. Demotion
\* here entails no known successor and a member old enough for leaderless
\* fallback. HigherTerm represents a higher vote without a known leader.
\* An append from an identified new leader has different routing semantics.
VARIABLES due, age, phase, hold
vars == <<due, age, phase, hold>>

Init == /\ due \in 10..19 /\ age = 9 /\ phase = "Leading" /\ hold = "None"

Tick == /\ phase = "Leading"
        /\ age' = due /\ phase' = "Due" /\ UNCHANGED <<due, hold>>

\* One deferral represents an arbitrary run of deferrals. There is no
\* wall-time claim. A paused process cannot serve while suspended.
Defer == /\ phase = "Due" /\ hold = "None"
         /\ hold' \in {"Queued", "ScaleUp"} /\ age' = age + 10
         /\ UNCHANGED <<phase, due>>
Pause == /\ phase \in {"Leading", "Due"} /\ hold = "None"
         /\ phase' = "Suspended" /\ hold' = "Pause" /\ age' = due + 30
         /\ UNCHANGED due
Resume == /\ phase = "Suspended" /\ phase' = "Due"
          /\ UNCHANGED <<due, age, hold>>
Check == /\ phase = "Due" /\ age >= 10 /\ phase' = "Demoted"
         /\ UNCHANGED <<due, age, hold>>
HigherTerm == /\ phase = "Leading" /\ phase' = "Demoted" /\ hold' = "NewTerm"
              /\ UNCHANGED <<due, age>>
Done == /\ phase = "Demoted" /\ UNCHANGED vars
Next == Tick \/ Defer \/ Pause \/ Resume \/ Check \/ HigherTerm \/ Done

Published == phase \in {"Leading", "Due"}
Leaderless == phase = "Demoted"
StreamOK == Published \/ Leaderless
ConsumerOK == Published /\ ~Leaderless

Types == /\ age \in 9..49 /\ due \in 10..19
         /\ phase \in {"Leading", "Due", "Suspended", "Demoted"}
         /\ hold \in {"None", "NewTerm", "Queued", "ScaleUp", "Pause"}
Scheduled == /\ (phase = "Demoted" /\ hold = "None" => age = due)
             /\ (phase = "Due" => age >= 10)
             /\ (hold = "NewTerm" => ~Published)
Responses == /\ (Leaderless => StreamOK /\ ~ConsumerOK)
             /\ (phase = "Suspended" => ~StreamOK /\ ~ConsumerOK)
             /\ (Published => StreamOK /\ ConsumerOK)

\* Falsifiable claims, checked only as negative controls.
HardTen == age < 10 \/ ~ConsumerOK
HardTwenty == age <= 20 \/ ~Published
StreamOnlyLeader == ~StreamOK \/ Published
=============================================================================
