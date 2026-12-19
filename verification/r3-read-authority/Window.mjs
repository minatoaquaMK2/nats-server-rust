// SPDX-License-Identifier: Apache-2.0
export const title = "One established Go group after last contact";
export function state(v) {
  if (v.phase === "Demoted") return "No leader, stream state only";
  if (v.phase === "Suspended") return "Process suspended";
  if (v.phase === "Leading") return "Last contact under ten seconds";
  return v.hold === "None" ? "Check due, leader still published" : "Delayed check, leader still published";
}
export function step(action, from, to) {
  return {Tick: "Reach check time", Defer: to.hold, Pause: "Pause", Resume: "Resume",
    Check: "Check loses quorum", HigherTerm: "Learn higher term", Done: "Finish"}[action];
}
