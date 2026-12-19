// SPDX-License-Identifier: Apache-2.0
export const title = "One authorized metadata request after a leader change";
export function state(v) {
  const labels = {
    Waiting: "Request admitted", Reading: "Quorum confirmed", Newer: "A write was applied",
    Checking: "Image captured", Ask: "Need separate evidence", Leader: "Status assembled",
    InTransit: "Returning to caller", Return: "Reply", Refused: "Decline",
  };
  if (v.phase === "Refused" || v.phase === "Waiting") return labels[v.phase];
  if (v.grant !== "Fresh") return "Missing or obsolete quorum proof";
  if (!["None", "Exact", "Advanced"].includes(v.image)) return "Wrong image or voters";
  if (v.peer === "Reported" && !(["Fresh", "Ahead"].includes(v.evidence) ||
      (v.image === "Exact" && v.evidence === "Floor"))) return "Unproven replica marked current";
  if (v.phase === "Return" && (v.source !== "Stable" ||
      (v.path === "Forwarded" && v.origin !== "Stable"))) return "Returned after leadership changed";
  return labels[v.phase];
}
export function step(action, from, to) {
  if (to.phase === "Refused") return "No valid proof";
  return {
    Barrier: "Check fresh majority", Advance: "Apply concurrent write",
    Capture: "Read position and reply together",
    Check: to.phase === "Ask" ? "Need fresh applied position" : "Use authenticated applied position",
    Applied: "Ask peer once", Finish: "Recheck leader", Receive: "Recheck origin",
    Done: "Finish",
  }[action];
}
