# Client write-deadline decision

[Production leaf](../../src/write_budget/decision.rs) used by [the actual frame writer](../../src/write_budget.rs). The only selected function is `retry_after_deadline(retry_configured, progressed)`. Its inputs describe the configured policy and whether the current attempt advanced. A retry is eligible only for the fourth row below. The broker can still veto a retry if the client has ended.

| retry configured | attempt made progress | eligible |
|---|---|---|
| false | false | false |
| false | true | false |
| true | false | false |
| true | true | true |

The [specification](Spec.lean) states the Boolean relation, total termination and expected normal return over every input pair. [verify.py](verify.py) checks the selected source and theorem, containment, taints, axioms and replay, then tests a disjunction mutant in an isolated copy. **Not formally verified here**: both policies stopped before proof elaboration because the host lacked the required OS containment. Neither Lean success nor rejection of the Lean mutant was observed.

A separate command, `python3 -B verification/write-timeout/truth_table.py --report target/write-table.json`, compiles the production bytes and a separately mutated copy with rustc. It compares the four possible outcomes against the table. It does not bypass, substitute for, or change the result of either Anneal policy.

This scope does not validate cursor advancement, partial socket writes, the retry observer, broker locking, cancellation, or TLS/framing behavior. See the [local process tests](../../parity/write_timeout.py) and the deterministic paused-time unit tests in the frame writer for distinct evidence.
