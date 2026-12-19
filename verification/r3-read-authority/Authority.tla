---------------------------- MODULE Authority ----------------------------
EXTENDS Naturals, RustRows
CONSTANT Policy
\* A is leader in term 1. B and C form the only election quorum excluding A.
\* world 1 = old term, 2 = B and C elected, 3 = their next write completed.
\* The read is handled by A. need and admittedIn are specification history,
\* invisible to A. A can learn about a change strictly later than it happens.
VARIABLES world, link, cpu, view, stage, need, admittedIn, vote, image
vars == <<world, link, cpu, view, stage, need, admittedIn, vote, image>>
env == <<world, link, cpu, view>>
op == <<stage, need, admittedIn, vote, image>>
Init == /\ world = 1 /\ link = "Up" /\ cpu = "Live" /\ view = "Stable"
        /\ stage = "Idle" /\ need = 0 /\ admittedIn = "None"
        /\ vote = "None" /\ image = "None"

Active == stage \notin {"Returned", "Rejected"}
Running == cpu # "Stopped"
CanContact == link # "Cut"
Split == /\ Active /\ link = "Up" /\ link' = "Cut"
         /\ UNCHANGED <<world, cpu, view, op>>
Heal == /\ Active /\ link = "Cut" /\ link' = "Healed"
        /\ UNCHANGED <<world, cpu, view, op>>
Pause == /\ Active /\ cpu = "Live" /\ cpu' = "Stopped"
         /\ UNCHANGED <<world, link, view, op>>
Resume == /\ Active /\ cpu = "Stopped" /\ cpu' = "Awake"
          /\ UNCHANGED <<world, link, view, op>>
Elect == /\ Active /\ world = 1 /\ (link = "Cut" \/ ~Running)
         /\ world' = 2 /\ UNCHANGED <<link, cpu, view, op>>
Write == /\ Active /\ world = 2 /\ world' = 3
         /\ UNCHANGED <<link, cpu, view, op>>
Learn == /\ Active /\ Running /\ CanContact /\ world > 1 /\ view = "Stable"
         /\ view' = "Later" /\ UNCHANGED <<world, link, cpu, op>>
\* Loss of the local session cancels this invocation. A restarted process has
\* no waiting caller and must not gain authority by replaying disk data.
Restart == /\ Active /\ stage # "Idle" /\ stage' = "Rejected"
           /\ view' = "Lost" /\ UNCHANGED <<world, link, cpu, need, admittedIn, vote, image>>

Admit == /\ Running /\ stage = "Idle" /\ view = "Stable"
         /\ stage' = "Waiting" /\ need' = IF world = 3 THEN 2 ELSE 1
         /\ admittedIn' = link /\ UNCHANGED <<env, vote, image>>
NoLeader == /\ Running /\ stage = "Idle" /\ view = "Later"
            /\ stage' = "Rejected" /\ UNCHANGED <<env, need, admittedIn, vote, image>>
Issue == /\ Running /\ stage = "Waiting" /\ vote = "None" /\ view = "Stable"
         /\ vote' = "Sent" /\ UNCHANGED <<env, stage, need, admittedIn, image>>
\* The other voter received a request that followed this invocation. It can
\* reply while A sleeps. A reply in transit can be delivered after a split.
Voter == /\ stage = "Waiting" /\ vote = "Sent" /\ world = 1 /\ CanContact
         /\ vote' \in {"B", "C"} /\ UNCHANGED <<env, stage, need, admittedIn, image>>
Fresh == vote \in {"B", "C"}
\* Alternative policies are counterfactual. In particular, no elapsed-time
\* bound is placed on the two other voters while A's CPU is stopped.
LocalPermission == Policy = "Flag" \/ (Policy = "FrozenCache" /\ cpu = "Awake")
Gate == IF view # "Stable" THEN RustGrant[view]
        ELSE IF Fresh \/ LocalPermission THEN RustGrant.Fresh ELSE RustGrant.Missing
Authorize == /\ Running /\ stage = "Waiting" /\ Gate
             /\ stage' = "Authorized" /\ UNCHANGED <<env, need, admittedIn, vote, image>>
\* Select a locked image. Behind abstracts the time before application.
Capture == /\ Running /\ stage = "Authorized"
           /\ image' \in {"Behind", "Exact", "WrongVoters", "OtherTerm"}
           /\ stage' = IF RustCapture[image'] THEN "Captured" ELSE "Rejected"
           /\ UNCHANGED <<env, need, admittedIn, vote>>
Finish == /\ Running /\ stage = "Captured"
          /\ stage' = IF RustCurrent[view] THEN "Returned" ELSE "Rejected"
          /\ UNCHANGED <<env, need, admittedIn, vote, image>>
Expire == /\ Running /\ Active /\ stage # "Idle" /\ stage' = "Rejected"
          /\ UNCHANGED <<env, need, admittedIn, vote, image>>
Done == /\ ~Active /\ UNCHANGED vars
Next == Split \/ Heal \/ Pause \/ Resume \/ Elect \/ Write \/ Learn \/ Restart
        \/ Admit \/ NoLeader \/ Issue \/ Voter \/ Authorize \/ Capture \/ Finish \/ Expire \/ Done

Types == /\ world \in 1..3 /\ link \in {"Up","Cut","Healed"}
         /\ cpu \in {"Live","Stopped","Awake"} /\ view \in {"Stable","Later","Lost"}
         /\ stage \in {"Idle","Waiting","Authorized","Captured","Returned","Rejected"}
         /\ need \in 0..2 /\ admittedIn \in {"None","Up","Cut","Healed"}
         /\ vote \in {"None","Sent","B","C"}
         /\ image \in {"None","Behind","Exact","WrongVoters","OtherTerm"}
ReadOK == stage = "Returned"
FreshEvidence == stage \in {"Authorized","Captured","Returned"} => Fresh
NoMinority == ReadOK => ~(admittedIn = "Cut" /\ link = "Cut")
KnownEpoch == ReadOK => view = "Stable"
Covered == stage \in {"Captured","Returned"} => image = "Exact"
PriorWrites == ReadOK => need <= 1
\* Deliberately too strong. Service at the response instant is unknowable.
OnlineAtReturn == ReadOK => link # "Cut"
=============================================================================
