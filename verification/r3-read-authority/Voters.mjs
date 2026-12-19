// SPDX-License-Identifier: Apache-2.0
export const title = "Delayed acknowledgements across two voters and a term change";
export function state(v) {
  if (v.second === "AfterWrite") return "Read after new write";
  if (v.second === "InMinority") return "Read in isolation";
  if (v.committed === true || v.committed === "TRUE") return "New leader committed";
  if (v.network === "Neither") return "Old leader isolated";
  if (v.second === "Pending") return "Second read pending";
  return "First round";
}
export function step(action) {
  return {Partition:"Split network", Isolate:"Lose remaining link",
          VoteB:"B promises next term", VoteC:"C promises next term",
          Commit:"New leader commits", Join:"New request", GrantB:"B grants", GrantC:"C grants",
          ReceiveB:"Deliver B response", ReceiveC:"Deliver C response", Done:"Finish"}[action];
}
