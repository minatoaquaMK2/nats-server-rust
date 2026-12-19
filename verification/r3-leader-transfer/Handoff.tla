--------------------------- MODULE Handoff ---------------------------
EXTENDS Naturals, RustRows
\* One departing leader, two survivors and one representative SDK call.
\* The Rust rows are observations. The six predicates at the bottom are
\* independent expectations on the cases named in probe.rs.
VARIABLES phase, evidence, client, resumed, elapsed
vars == <<phase, evidence, client, resumed, elapsed>>
Closed == phase \in {"Complete", "Incomplete"}

Init == /\ phase = "Draining" /\ evidence = "None"
        /\ client = "Absent" /\ resumed = "None" /\ elapsed = 0

\* A call wins the read permit before the writer, or arrives after it.
InFlight == /\ phase = "Draining" /\ client = "Absent"
            /\ client' = "OldCall"
            /\ UNCHANGED <<phase, evidence, resumed, elapsed>>
FinishOld == /\ phase = "Draining" /\ client = "OldCall"
             /\ client' = "Finished"
             /\ UNCHANGED <<phase, evidence, resumed, elapsed>>
Prepared == /\ phase = "Draining" /\ client # "OldCall"
            /\ phase' = "Prepared"
            /\ UNCHANGED <<client, evidence, resumed, elapsed>>
During == /\ phase \in {"Prepared", "Queued", "Observed", "Checking"}
          /\ client = "Absent" /\ client' = "Waiting"
          /\ UNCHANGED <<phase, evidence, resumed, elapsed>>

\* At each boundary the membership, log or RPC outcome may have changed.
\* The preparation event abstracts completion of the two independent drains.
Select == /\ phase = "Prepared"
          /\ \E k \in DOMAIN RustSelect :
              /\ phase' = IF RustSelect[k] # 0 THEN "Queued" ELSE "Incomplete"
              /\ evidence' = IF phase' = "Queued" THEN k ELSE "None"
          /\ UNCHANGED <<client, resumed, elapsed>>
Observe == /\ phase = "Queued"
           /\ \E k \in DOMAIN RustElection :
               /\ phase' = IF RustElection[k] THEN "Observed" ELSE phase
               /\ evidence' = IF RustElection[k] THEN k ELSE evidence
           /\ UNCHANGED <<client, resumed, elapsed>>
Barrier == /\ phase = "Observed"
           /\ \E k \in DOMAIN RustSurvivors :
               /\ phase' = IF RustSurvivors[k] THEN "Checking" ELSE "Incomplete"
               /\ evidence' = IF RustSurvivors[k] THEN k ELSE "None"
           /\ UNCHANGED <<client, resumed, elapsed>>
\* A positive remote result can be lost. The outgoing node must check
\* its own current view again even after a positive reply.
Confirm == /\ phase = "Checking"
           /\ \E k \in DOMAIN RustConfirm :
               /\ phase' = IF RustConfirm[k] THEN "Complete" ELSE "Incomplete"
               /\ evidence' = IF RustConfirm[k] THEN k ELSE "None"
           /\ UNCHANGED <<client, resumed, elapsed>>

\* The survivor can apply a new term before the old leader observes it.
\* A released call still needs its ordinary fresh quorum and client_write.
Resume == /\ ~Closed /\ client = "Waiting"
          /\ \E k \in DOMAIN RustResume :
               /\ client' = IF RustResume[k] THEN "Checking" ELSE client
               /\ resumed' = IF RustResume[k] THEN k ELSE resumed
          /\ UNCHANGED <<phase, evidence, elapsed>>
Submit == /\ ~Closed /\ client = "Checking"
          /\ client' \in {"Submitted", "Declined"}
          /\ UNCHANGED <<phase, evidence, resumed, elapsed>>
Abort == /\ ~Closed /\ phase' = "Incomplete" /\ evidence' = "None"
         /\ UNCHANGED <<client, resumed, elapsed>>
\* One tick is one elapsed second. All waits share the same budget.
Tick == /\ ~Closed /\ elapsed' = elapsed + 1
        /\ phase' = IF elapsed' >= RustLimits.Transfer THEN "Incomplete" ELSE phase
        /\ evidence' = IF phase' = "Incomplete" THEN "None" ELSE evidence
        /\ UNCHANGED <<client, resumed>>
Done == /\ Closed /\ UNCHANGED vars
Next == InFlight \/ FinishOld \/ Prepared \/ During \/ Select \/ Observe \/ Barrier
        \/ Confirm \/ Resume \/ Submit \/ Abort \/ Tick \/ Done

BothApplied == phase = "Queued" => evidence = "Both" /\ RustSelect[evidence] = 2
NewTerm == phase = "Observed" => evidence = "Elected"
SurvivorQuorum == phase = "Checking" => evidence = "Proof7"
StillCurrent == phase = "Complete" => evidence \in {"YesCurrent", "YesFurther"}
WaitBeforeSubmit == client \in {"Checking", "Submitted", "Declined"} =>
                      resumed \in {"Fresh", "Later"}
TransferBound == /\ ~Closed => elapsed < 3
                 /\ RustLimits.Transfer > 0
                 /\ RustLimits.Stop = 8
                 /\ RustLimits.Transfer < RustLimits.Stop
======================================================================
