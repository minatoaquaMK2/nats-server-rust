//! Isolated, total state transition for one inbound MQTT QoS 2 packet ID.
//! No network, allocation, clock or external state. A message may be
//! forwarded only when accepting PUBREL while a unique PUBLISH is staged.
pub const STAGE_AND_REC: u8 = 1;
pub const REPEAT_REC: u8 = 2;
pub const DELIVER_AND_COMP: u8 = 3;
pub const REPEAT_COMP: u8 = 4;

pub fn inbound_qos2_step(staged: bool, pubrel: bool) -> u8 {
    if pubrel {
        if staged {
            DELIVER_AND_COMP
        } else {
            REPEAT_COMP
        }
    } else if staged {
        REPEAT_REC
    } else {
        STAGE_AND_REC
    }
}
