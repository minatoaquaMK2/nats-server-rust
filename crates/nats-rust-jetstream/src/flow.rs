// SPDX-License-Identifier: Apache-2.0
//! Push-consumer flow control. State describes an individual live interest
//! binding; in-flight credits are not durable and are reset on a new binding.
use crate::Message;
const MAX_WINDOW: u64 = 32 * 1024 * 1024;
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Flow {
    pending: u64,
    window: u64,
    request: Option<(String, u64)>,
    pub next_heartbeat: u64,
}
impl Default for Flow {
    fn default() -> Self {
        Self {
            pending: 0,
            window: MAX_WINDOW / 16,
            request: None,
            next_heartbeat: u64::MAX,
        }
    }
}
impl Flow {
    pub fn stalled(&self) -> bool {
        self.pending >= self.window
    }
    pub fn sent(
        &mut self,
        name: &str,
        consumer: &str,
        dest: &str,
        delivery: u64,
        now: u64,
        bytes: u64,
    ) -> Option<Message> {
        self.pending = self.pending.saturating_add(bytes);
        if self.pending <= self.window / 2 || self.request.is_some() {
            return None;
        }
        let reply = format!("$JS.FC.{name}.{consumer}.{now:x}{delivery:x}");
        self.request = Some((reply.clone(), self.pending));
        let mut m = Message::status(dest, "100 FlowControl Request");
        m.reply = Some(reply);
        Some(m)
    }
    pub fn confirm(&mut self, subject: &str) {
        if let Some((key, size)) = &self.request {
            if subject == key {
                self.window = (self.window * 2).min(MAX_WINDOW);
                self.pending = self.pending.saturating_sub(*size);
                self.request = None;
            }
        }
    }
    pub fn heartbeat(&self, dest: &str, delivery: u64, cursor: u64) -> Message {
        let mut h = format!(
            "100 Idle Heartbeat\r\nNats-Last-Consumer: {delivery}\r\nNats-Last-Stream: {cursor}"
        );
        if let Some((id, _)) = &self.request {
            h.push_str(&format!("\r\nNats-Consumer-Stalled: {id}"));
        }
        Message::status(dest, &h)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stalls_and_requires_matching_credit() {
        let mut flow = Flow::default();
        let msg = flow.sent("S", "C", "inbox", 3, 1, MAX_WINDOW / 16).unwrap();
        let reply = msg.reply.unwrap();
        assert!(flow.stalled());
        flow.confirm("old");
        assert!(flow.stalled());
        let hb = flow.heartbeat("inbox", 3, 4);
        assert!(String::from_utf8(hb.headers).unwrap().contains(&reply));
        flow.confirm(&reply);
        assert!(!flow.stalled());
        assert_eq!(flow.pending, 0);
        assert_eq!(flow.window, MAX_WINDOW / 8);
        flow.confirm(&reply);
        assert_eq!(flow.window, MAX_WINDOW / 8);
    }
}
