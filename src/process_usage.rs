//! Linux process stats for VARZ. Use the operating system's clock tick and
//! page sizes, and never synthesize zeros if procfs cannot supply a sample.
use serde_json::{json, Value};
use std::{cell::Cell, time::Instant};

#[derive(Default)]
pub(crate) struct ProcessUsage {
    previous: Cell<Option<(Instant, u64, f64)>>,
}

fn parse_stat(line: &[u8]) -> Option<(u64, u64)> {
    // A process name (second field) may contain ')' or spaces; only the last
    // ')' separates it from the single-letter state and the numeric fields.
    let end = line.iter().rposition(|x| *x == b')')?;
    let rest = std::str::from_utf8(line.get(end + 1..)?).ok()?;
    let mut fields = rest.split_ascii_whitespace(); // field 3
    let user = fields.nth(11)?.parse::<u64>().ok()?; // field 14
    let kernel = fields.next()?.parse::<u64>().ok()?;
    let pages = fields.nth(8)?.parse::<u64>().ok()?; // field 24
    Some((user.checked_add(kernel)?, pages))
}
impl ProcessUsage {
    pub fn start() -> Self {
        let previous = std::fs::read("/proc/self/stat")
            .ok()
            .and_then(|v| parse_stat(&v))
            .map(|(ticks, _)| (Instant::now(), ticks, 0.0));
        Self {
            previous: Cell::new(previous),
        }
    }
    pub fn update(&self, v: &mut Value) {
        let Some((ticks, pages)) = std::fs::read("/proc/self/stat")
            .ok()
            .and_then(|x| parse_stat(&x))
        else {
            return;
        };
        if let Some(bytes) = pages.checked_mul(rustix::param::page_size() as u64) {
            v["mem"] = json!(bytes);
        }
        let now = Instant::now();
        let Some((prev, base, cpu)) = self.previous.get() else {
            self.previous.set(Some((now, ticks, 0.)));
            return;
        };
        let seconds = now.duration_since(prev).as_secs_f64();
        if seconds < 1.0 && cpu > 0.0 {
            v["cpu"] = json!(cpu);
            return;
        }
        let hz = rustix::param::clock_ticks_per_second();
        if seconds > 0.0 && hz > 0 && ticks >= base {
            let cpu = (ticks - base) as f64 * 100.0 / hz as f64 / seconds;
            v["cpu"] = json!(cpu);
            if seconds >= 1.0 {
                self.previous.set(Some((now, ticks, cpu)));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn kernel_format_keeps_spaces_parentheses_and_non_utf8_in_comm() {
        let data =
            b"555 (x ) \xff) R 4 5 6 7 8 9 10 11 12 13 140 150 16 17 18 19 20 21 22 23 240 25 26";
        assert_eq!(parse_stat(data), Some((290, 240)));
        assert_eq!(parse_stat(&data[..32]), None);
        assert_eq!(parse_stat(b"unsupported"), None);
    }
}
