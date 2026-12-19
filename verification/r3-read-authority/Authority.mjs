// SPDX-License-Identifier: Apache-2.0
export const title = "Authority while the old leader may still be running";
export function state(v) {
  if (v.stage === "Rejected") return "Unavailable or cancelled";
  if (v.stage === "Returned") {
    if (Number(v.need) > 1) return "Missed a completed write";
    if (v.view !== "Stable") return "Ignored known leadership change";
    if (v.image !== "Exact") return "Wrong snapshot";
    return v.link === "Cut" ? "Returned during a split" : "Returned";
  }
  if (v.cpu === "Stopped") return "Leader suspended";
  if (v.view === "Later") return "Learned higher term";
  if (v.stage === "Waiting" && ["B","C"].includes(v.vote)) return "Quorum reply in flight";
  return {Idle:"Before admission", Waiting:"Waiting for a new vote",
          Authorized:"Read authorized", Captured:"Image captured"}[v.stage];
}
export function step(action) {
  return {Admit:"Admit", NoLeader:"Already stepped down", Split:"Isolate old leader",
          Heal:"Link restored", Pause:"Pause", Resume:"Resume", Elect:"Other two elect",
          Write:"New leader commits", Learn:"Observe term", Restart:"Discard volatile requests",
          Issue:"Send after admission", Voter:"Peer answers", Authorize:"Check majority",
          Capture:"Check applied image", Finish:"Check current term", Expire:"Deadline", Done:"Finish"}[action];
}
