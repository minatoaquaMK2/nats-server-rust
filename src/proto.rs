//! Incremental command decoder: caps each line before allocating a known-size binary body.
use bytes::{Buf, Bytes, BytesMut};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Connect {
    pub verbose: bool,
    pub echo: bool,
    pub pedantic: bool,
    pub headers: bool,
    pub no_responders: bool,
    pub name: String,
    pub lang: String,
    pub version: String,
    pub user: String,
    pub pass: String,
    pub auth_token: String,
    pub protocol: i32,
    pub nkey: String,
    pub sig: String,
    pub jwt: String,
}
impl Default for Connect {
    fn default() -> Self {
        Self {
            verbose: true,
            echo: true,
            pedantic: true,
            headers: false,
            no_responders: false,
            name: String::new(),
            lang: String::new(),
            version: String::new(),
            user: String::new(),
            pass: String::new(),
            auth_token: String::new(),
            protocol: 0,
            nkey: String::new(),
            sig: String::new(),
            jwt: String::new(),
        }
    }
}

impl Connect {
    fn decode(raw: &str) -> Result<Self, &'static str> {
        // Go's encoding/json leaves a scalar's initialized default in place for null.
        // async-nats emits explicit nulls for several optional fields.
        const ERR: &str = "Invalid Client Protocol";
        let value: serde_json::Value = serde_json::from_str(raw).map_err(|_| ERR)?;
        let serde_json::Value::Object(obj) = value else {
            return Err(ERR);
        };
        let clean = obj
            .into_iter()
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect();
        serde_json::from_value(serde_json::Value::Object(clean)).map_err(|_| ERR)
    }
}
#[derive(Debug, Clone)]
pub struct Publication {
    pub subject: String,
    pub reply: Option<String>,
    pub headers: Bytes,
    pub payload: Bytes,
}
impl Publication {
    pub fn size(&self) -> usize {
        self.headers.len() + self.payload.len()
    }
    pub fn encode(&self, sid: &str, wants_headers: bool) -> Bytes {
        let mut line = if wants_headers && !self.headers.is_empty() {
            format!("HMSG {} {}", self.subject, sid)
        } else {
            format!("MSG {} {}", self.subject, sid)
        };
        if let Some(r) = self.reply.as_ref() {
            line.push(' ');
            line.push_str(r)
        }
        let h = if wants_headers {
            self.headers.as_ref()
        } else {
            &[]
        };
        if !h.is_empty() {
            line.push_str(&format!(" {}", h.len()))
        }
        line.push_str(&format!(" {}\r\n", h.len() + self.payload.len()));
        let mut out = BytesMut::with_capacity(line.len() + h.len() + self.payload.len() + 2);
        out.extend_from_slice(line.as_bytes());
        out.extend_from_slice(h);
        out.extend_from_slice(&self.payload);
        out.extend_from_slice(b"\r\n");
        out.freeze()
    }
}

#[derive(Debug)]
pub enum Command {
    Ping,
    Pong,
    Connect(Connect),
    Sub {
        pattern: String,
        queue: Option<String>,
        sid: String,
    },
    Unsub {
        sid: String,
        max: Option<u64>,
    },
    Pub(Publication),
    Ignore,
}
#[derive(Debug)]
struct Waiting {
    subject: String,
    reply: Option<String>,
    hlen: usize,
    n: usize,
}
#[derive(Default)]
pub struct Codec {
    waiting: Option<Waiting>,
    scanned: usize,
    connect_offset: Option<usize>,
}
const BAD: &str = "Unknown Protocol Operation";
fn number(s: &str) -> Result<usize, &'static str> {
    if s.is_empty() || !s.as_bytes().iter().all(u8::is_ascii_digit) {
        return Err(BAD);
    }
    s.parse().map_err(|_| BAD)
}
impl Codec {
    pub fn parse(
        &mut self,
        buf: &mut BytesMut,
        max_line: usize,
        max_connect_line: usize,
        max_payload: usize,
        headers: bool,
    ) -> Result<Option<Command>, &'static str> {
        if let Some(w) = &self.waiting {
            if buf.len() < w.n + 2 {
                return Ok(None);
            }
            if &buf[w.n..w.n + 2] != b"\r\n" {
                return Err(BAD);
            }
            let mut body = buf.split_to(w.n).freeze();
            buf.advance(2);
            let w = self.waiting.take().unwrap();
            let headers = body.split_to(w.hlen);
            return Ok(Some(Command::Pub(Publication {
                subject: w.subject,
                reply: w.reply,
                headers,
                payload: body,
            })));
        }
        let end = buf[self.scanned..]
            .iter()
            .position(|b| *b == b'\n')
            .map(|i| self.scanned + i);
        let line = &buf[..end.unwrap_or(buf.len())];
        const CONNECT: &[u8] = b"CONNECT";
        const LIMIT: &str = "maximum control line exceeded";
        if line
            .get(..CONNECT.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(CONNECT))
        {
            // CLIENT CONNECT is limited by the argument bytes, not the
            // operation, leading horizontal space, or CR/LF. Remember the
            // argument start across split reads; never rescan a long body.
            let first = self.connect_offset.unwrap_or_else(|| {
                line[CONNECT.len()..]
                    .iter()
                    .position(|b| !matches!(b, b' ' | b'\t'))
                    .map_or(line.len(), |i| i + CONNECT.len())
            });
            if first == line.len() && end.is_none() {
                // OP_CONNECT consumes separator bytes, even across buffers.
                buf.truncate(CONNECT.len());
                self.scanned = CONNECT.len();
                return Ok(None);
            }
            let raw = &line[first..];
            let arg = raw.strip_suffix(b"\r").unwrap_or(raw);
            if arg.len() > max_connect_line {
                return Err(LIMIT);
            }
            if let Some(end) = end {
                let connect = Connect::decode(std::str::from_utf8(arg).map_err(|_| BAD)?)?;
                self.scanned = 0;
                self.connect_offset = None;
                buf.advance(end + 1);
                return Ok(Some(Command::Connect(connect)));
            }
            self.connect_offset = Some(first);
            self.scanned = line.len();
            return Ok(None);
        }
        let Some(end) = end else {
            self.scanned = line.len();
            let partial_connect =
                line.len() < CONNECT.len() && CONNECT[..line.len()].eq_ignore_ascii_case(line);
            if !partial_connect && line.len() > max_line {
                return Err(LIMIT);
            }
            return Ok(None);
        };
        self.scanned = 0;
        if end > max_line {
            return Err(LIMIT);
        }
        let raw = buf.split_to(end + 1);
        let line = std::str::from_utf8(&raw[..end])
            .map_err(|_| BAD)?
            .trim_end_matches('\r');
        let (cmd, arg) = line.split_once([' ', '\t']).unwrap_or((line, ""));
        let arg = arg.trim_matches([' ', '\t']);
        let args: Vec<_> = arg.split_ascii_whitespace().collect();
        let result = match cmd.to_ascii_uppercase().as_str() {
            "PING" if arg.is_empty() => Command::Ping,
            "PONG" if arg.is_empty() => Command::Pong,
            "+OK" | "-ERR" => Command::Ignore,
            "SUB" if matches!(args.len(), 2 | 3) => Command::Sub {
                pattern: args[0].into(),
                queue: (args.len() == 3).then(|| args[1].into()),
                sid: args.last().unwrap().to_string(),
            },
            "UNSUB" if matches!(args.len(), 1 | 2) => Command::Unsub {
                sid: args[0].into(),
                max: args.get(1).and_then(|v| v.parse().ok()),
            },
            "PUB" | "HPUB" => {
                let hp = cmd.eq_ignore_ascii_case("HPUB");
                if hp && !headers {
                    return Err("message headers not supported");
                }
                let base = 2 + hp as usize;
                if args.len() != base && args.len() != base + 1 {
                    return Err(BAD);
                }
                let n = number(args.last().unwrap())?;
                let hlen = if hp { number(args[args.len() - 2])? } else { 0 };
                if n > max_payload || n > usize::MAX - 2 {
                    return Err("Maximum Payload Violation");
                }
                if hlen > n {
                    return Err(BAD);
                }
                self.waiting = Some(Waiting {
                    subject: args[0].to_owned(),
                    reply: (args.len() == base + 1).then(|| args[1].into()),
                    hlen,
                    n,
                });
                return self.parse(buf, max_line, max_connect_line, max_payload, headers);
            }
            _ => return Err(BAD),
        };
        Ok(Some(result))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn optional_null_connect() {
        let c=Connect::decode(r#"{"verbose":false,"echo":null,"name":null,"user":null,"pass":null,"auth_token":null,"nkey":null,"sig":null,"jwt":null,"headers":true,"protocol":1}"#).unwrap();
        assert!(c.echo && c.headers && !c.verbose && c.user.is_empty());
        assert!(Connect::decode(r#"{"echo":"false"}"#).is_err());
    }
    #[test]
    fn fragmented() {
        let wire = b"HPUB a r 12 17\r\nNATS/1.0\r\n\r\n\0\r\n\xffz\r\nPING\r\n";
        let mut b = BytesMut::new();
        let mut decoder = Codec::default();
        let mut n = 0;
        for byte in wire {
            b.extend_from_slice(&[*byte]);
            if let Some(command) = decoder.parse(&mut b, 4096, 4096, 1024, true).unwrap() {
                match command {
                    Command::Pub(p) => {
                        assert_eq!(p.payload.as_ref(), b"\0\r\n\xffz");
                        assert_eq!(p.headers.len(), 12);
                        assert_eq!(
                            p.encode("1", false).as_ref(),
                            b"MSG a 1 r 5\r\n\0\r\n\xffz\r\n"
                        )
                    }
                    Command::Ping => {}
                    _ => panic!(),
                };
                n += 1
            }
        }
        assert_eq!(n, 2);
        assert!(b.is_empty())
    }
    #[test]
    fn connect_argument_uses_its_own_byte_budget_at_every_split() {
        let raw = "{\"name\":\"蓝海\",\"verbose\":false} ".as_bytes();
        let wire = [b"cOnNeCt   \t".as_slice(), raw, b"\r\nPING\r\n"].concat();
        for boundary in 0..=wire.len() {
            let mut codec = Codec::default();
            let mut buf = BytesMut::new();
            let mut commands = Vec::new();
            for piece in [&wire[..boundary], &wire[boundary..]] {
                buf.extend_from_slice(piece);
                while let Some(c) = codec.parse(&mut buf, 8, raw.len(), 64, true).unwrap() {
                    commands.push(c);
                }
            }
            assert!(
                matches!(commands.as_slice(),[Command::Connect(c), Command::Ping] if c.name=="蓝海")
            );
            assert!(buf.is_empty());
        }
        for n in [raw.len() - 1, 2] {
            let mut b = BytesMut::from(wire.as_slice());
            assert!(matches!(
                Codec::default().parse(&mut b, 4096, n, 64, true),
                Err("maximum control line exceeded")
            ));
        }
    }

    #[test]
    fn only_connect_may_use_the_larger_budget() {
        let mut c = Codec::default();
        let mut data = BytesMut::from("CONNECT \t\t ");
        assert!(c.parse(&mut data, 8, 64, 64, true).unwrap().is_none());
        data.extend_from_slice(b"{\"verbose\":false}\r");
        assert!(c.parse(&mut data, 8, 64, 64, true).unwrap().is_none());
        data.extend_from_slice(b"\nSUB longer.subject foo\r\n");
        assert!(matches!(
            c.parse(&mut data, 8, 64, 64, true),
            Ok(Some(Command::Connect(_)))
        ));
        assert!(matches!(
            c.parse(&mut data, 8, 64, 64, true),
            Err("maximum control line exceeded")
        ));
    }

    #[test]
    fn oversized_connect_fragment_is_rejected_before_newline() {
        let mut c = Codec::default();
        let mut data = BytesMut::from("CONNECT {}");
        assert!(c.parse(&mut data, 4096, 2, 64, true).unwrap().is_none());
        data.extend_from_slice(b" ");
        assert!(matches!(
            c.parse(&mut data, 4096, 2, 64, true),
            Err("maximum control line exceeded")
        ));
    }

    #[test]
    fn limits() {
        let mut b = BytesMut::from("PUB p 1025\r\n");
        assert!(matches!(
            Codec::default().parse(&mut b, 4096, 4096, 1024, true),
            Err("Maximum Payload Violation")
        ))
    }
}
