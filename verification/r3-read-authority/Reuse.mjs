// SPDX-License-Identifier: Apache-2.0
export const title = "Two INFO calls, independent thresholds and applied floors";
export function state(v) {
  if (v.second === "Absent") return "Only the first read";
  if (v.second === "Cancelled") return "Second cancelled";
  if (v.second === "Answered" && Number(v.applied) < Number(v.floor)) return "Answered below floor";
  if (v.second === "Waiting") return v.first === "Waiting" ? "Two waiting" : "Second still waiting";
  if (v.right === "One" || v.right === "Prior") return "Second uses an old proof";
  if (v.left === "Prior") return "First uses an old proof";
  if (v.left === v.right) return v.second === "Ready" ? "Shared proof" : "Shared proof returned";
  return v.second === "Ready" ? "Second has proof" : "Returned on separate proof";
}
export function step(action) {
  return {Join:"Second arrives", Drain:"Deliver quorum watermark", ReplyOne:"Return first",
          ReplyTwo:"Return second", CancelOne:"Cancel first", CancelTwo:"Cancel second",
          Apply:"Apply next commit", Done:"Finish"}[action];
}
