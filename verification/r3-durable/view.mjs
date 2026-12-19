// SPDX-License-Identifier: Apache-2.0
export const title = "Two durable readers on the same file stream";
export function state(v) {
  if (v.phase === "Stopped") return "All three voters stopped";
  if (v.phase === "Reopened") return "Positions restored";
  const pending = [v.work % 3, v.audit % 3];
  if (pending.includes(1) && pending.includes(2)) return "One pulled, one awaiting reply";
  if (pending.includes(1)) return "Delivery awaiting ACK";
  if (pending.includes(2)) return "ACK applied, reply pending";
  return "Both readers ready";
}
export function step(action) {
  if (action.startsWith("Pull")) return "Fetch one message";
  if (action.startsWith("Apply")) return "Apply the reader's ACK";
  if (action.startsWith("Confirm")) return "AckSync returns";
  return {
    Stop: "Stop after all replies",
    Reopen: "Recover the same stores",
    Bind: "Bind existing names",
    Done: "No work left",
  }[action];
}
export const group = (v) => v.phase;
export const colors = { Live: "blue", Stopped: "tan", Reopened: "teal" };
