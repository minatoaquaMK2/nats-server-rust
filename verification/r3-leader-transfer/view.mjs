// SPDX-License-Identifier: Apache-2.0
export const title = "SIGTERM on the current R3 leader";
export function state(v) {
  const stages = {
    Draining: "Finishing earlier calls",
    Prepared: "Both peers drained",
    Queued: "Transfer queued",
    Observed: "New term observed",
    Checking: "Survivors confirmed",
    Complete: "Handoff complete",
    Incomplete: "Stop without confirmation",
  };
  const calls = {
    Absent: "No request",
    OldCall: "Already admitted",
    Finished: "Earlier call finished",
    Waiting: "Waiting for new term",
    Checking: "Check fresh quorum",
    Submitted: "Submit once",
    Declined: "Decline",
  };
  if (v.phase === "Queued" && v.evidence !== "Both") stages.Queued = "Queued without both peers";
  if (v.phase === "Observed" && v.evidence !== "Elected") stages.Observed = "Accepted stale election";
  if (v.phase === "Checking" && v.evidence !== "Proof7") stages.Checking = "Missing survivor proof";
  if (v.phase === "Complete" && !["YesCurrent", "YesFurther"].includes(v.evidence)) {
    stages.Complete = "Confirmed after change";
  }
  if (!["None","Fresh","Later"].includes(v.resumed)) {
    calls[v.client] = "Released in the old term";
  }
  const late = v.elapsed >= 3 && !["Incomplete", "Complete"].includes(v.phase);
  return { Leader: late ? "Transfer over budget" : stages[v.phase], Request: calls[v.client] };
}
export function step(action, from, to) {
  if (to.phase === "Incomplete" && from.phase !== to.phase) return "Failure or deadline";
  return {
    InFlight: "Call arrives first", FinishOld: "Finish call", Prepared: "Drain both peers",
    During: "Call arrives during handoff", Select: "Check both logs and queue",
    Observe: "Observe the selected voter", Barrier: "Check ReadIndex and third voter",
    Confirm: "Check local view again", Resume: "Observe applied term",
    Submit: to.client === "Submitted" ? "Quorum observed" : "No quorum",
    Abort: "Give up", Tick: "One second elapses", Done: "Exit",
  }[action];
}
