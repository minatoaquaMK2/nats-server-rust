//! MQTT 3.1.1 wire adapter and bounded clean session state. Broker admission,
//! account isolation, retained storage and routing are separate concerns.
pub mod decision;
use bytes::{Bytes, BytesMut};
use decision::*;
pub use mqttbytes::{
    v4::{Connect, Packet, Publish, SubscribeFilter},
    Protocol, QoS,
};
use std::collections::BTreeMap;
use std::io;
use std::time::Duration;
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    time::Instant,
};

fn protocol() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid MQTT 3.1.1 packet")
}

fn limit() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "MQTT message or pending limit exceeded",
    )
}

pub struct Decoder {
    data: BytesMut,
    max_payload: usize,
}

impl Decoder {
    pub fn new(max_payload: usize) -> Self {
        Self {
            data: BytesMut::with_capacity(4096),
            max_payload,
        }
    }

    /// Incomplete frames remain in self even if the caller cancels this future.
    pub async fn next<R: AsyncRead + Unpin>(&mut self, reader: &mut R) -> io::Result<Packet> {
        loop {
            if let Some(packet) = self.decode()? {
                return Ok(packet);
            }
            if reader.read_buf(&mut self.data).await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
    }

    fn decode(&mut self) -> io::Result<Option<Packet>> {
        let cap = self.max_payload.saturating_add(u16::MAX as usize + 4);
        let size = match mqttbytes::check(self.data.iter(), cap) {
            Ok(header) => header.frame_length(),
            Err(mqttbytes::Error::InsufficientBytes(_)) => return Ok(None),
            Err(_) => return Err(protocol()),
        };
        let head = self.data[1..size]
            .iter()
            .position(|b| b & 128 == 0)
            .ok_or_else(protocol)?
            + 2;
        let body = &self.data[head..size];
        let kind = self.data[0];
        let flags = match kind {
            0x10 if body.len() >= 12 && body.starts_with(b"\x00\x04MQTT") => {
                let flags = body[7];
                if flags & 1 != 0 || flags & 0xc0 == 0x40 {
                    return Err(protocol());
                }
                flags
            }
            0x30..=0x3f if kind & 6 != 6 && (kind & 8 == 0 || kind & 6 != 0) => 0,
            0x40 | 0x50 | 0x62 | 0x70 if body.len() == 2 && body != [0, 0] => 0,
            0x82 | 0xa2 if body.len() >= 5 && body[..2] != [0, 0] => {
                // Bound fanout and reject MQTT 5 subscription options.
                let mut items = &body[2..];
                let mut count = 0;
                while !items.is_empty() {
                    count += 1;
                    if count > 4096 || items.len() < 2 {
                        return Err(protocol());
                    }
                    let len = u16::from_be_bytes([items[0], items[1]]) as usize;
                    if len == 0 || items.len() < len + 2 {
                        return Err(protocol());
                    }
                    items = &items[len + 2..];
                    if kind == 0x82 {
                        if !matches!(items.first(), Some(0..=2)) {
                            return Err(protocol());
                        }
                        items = &items[1..];
                    }
                }
                0
            }
            0xc0 | 0xe0 if body.is_empty() => 0,
            _ => return Err(protocol()),
        };
        let len = body.len();
        let packet = mqttbytes::v4::read(&mut self.data, cap).map_err(|_| protocol())?;
        match &packet {
            Packet::Connect(c) => {
                let login = c.login.as_ref();
                let mut expected = 12 + c.client_id.len();
                if let Some(will) = &c.last_will {
                    if will.message.len() > self.max_payload {
                        return Err(limit());
                    }
                    expected += 4 + will.topic.len() + will.message.len();
                }
                if flags & 128 != 0 {
                    let user = login.map(|l| l.username.as_str()).unwrap_or("");
                    if user.is_empty() || user.contains('\0') {
                        return Err(protocol());
                    }
                    expected += 2 + user.len();
                }
                if flags & 64 != 0 {
                    expected += 2 + login.map_or(0, |l| l.password.len());
                }
                if len != expected || c.client_id.contains('\0') {
                    return Err(protocol());
                }
            }
            Packet::Publish(p) if p.payload.len() > self.max_payload => return Err(limit()),
            _ => (),
        }
        Ok(Some(packet))
    }
}

/// Translate MQTT levels to NATS tokens. Empty levels and literal dots follow
/// the encoding in nats-server's mqttToNATSSubjectConversion.
pub fn subject(topic: &str, filter: bool) -> io::Result<String> {
    if topic.is_empty()
        || topic.len() > u16::MAX as usize
        || topic
            .chars()
            .any(|c| c.is_ascii_whitespace() || c.is_control())
    {
        return Err(protocol());
    }
    let mut out = String::with_capacity(topic.len());
    let mut levels = topic.split('/').peekable();
    while let Some(level) = levels.next() {
        if !out.is_empty() {
            out.push('.');
        }
        match level {
            "" => out.push('/'),
            "+" if filter => out.push('*'),
            "#" if filter && levels.peek().is_none() => out.push('>'),
            "*" | ">" => return Err(protocol()),
            value if value.contains(['+', '#']) => return Err(protocol()),
            value => out.push_str(&value.replace('.', "//")),
        }
    }
    if out == "$MQTT" || out.starts_with("$MQTT.") {
        return Err(protocol());
    }
    Ok(out)
}

pub fn patterns(filter: &str) -> io::Result<Vec<String>> {
    let main = subject(filter, true)?;
    // MQTT a/# matches "a" too, whereas a.> requires one more NATS token.
    let parent = main.strip_suffix(".>").map(str::to_owned);
    let mut result = vec![main];
    result.extend(parent);
    Ok(result)
}

pub fn topic(subject: &str) -> io::Result<String> {
    let mut out = String::with_capacity(subject.len());
    let mut chars = subject.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '.' => out.push('/'),
            '/' => match chars.peek() {
                Some('/') => {
                    chars.next();
                    out.push('.');
                }
                Some('.') => {
                    chars.next();
                    out.push('/');
                }
                _ => (),
            },
            '+' | '#' | '\0' => return Err(protocol()),
            _ => out.push(ch),
        }
    }
    if out.is_empty() || out.len() > u16::MAX as usize {
        return Err(protocol());
    }
    Ok(out)
}

pub fn ack(kind: u8, id: u16) -> Bytes {
    let [hi, lo] = id.to_be_bytes();
    Bytes::copy_from_slice(&[kind, 2, hi, lo])
}

pub fn suback(id: u16, results: &[u8]) -> io::Result<Bytes> {
    use mqttbytes::v4::{SubAck, SubscribeReasonCode};
    let codes = results
        .iter()
        .map(|&code| match mqttbytes::qos(code) {
            Ok(qos) => SubscribeReasonCode::Success(qos),
            Err(_) => SubscribeReasonCode::Failure,
        })
        .collect();
    let mut bytes = BytesMut::new();
    SubAck::new(id, codes)
        .write(&mut bytes)
        .map_err(|_| protocol())?;
    Ok(bytes.freeze())
}

fn encode(p: &Publish) -> io::Result<Bytes> {
    if p.topic.len() > u16::MAX as usize {
        return Err(protocol());
    }
    let mut bytes = BytesMut::new();
    p.write(&mut bytes).map_err(|_| protocol())?;
    Ok(bytes.freeze())
}

/// Handshake state is scoped to a single clean session. Inbound and outbound
/// packet IDs use independent namespaces, both count- and byte-limited.
pub struct Flow {
    incoming: BTreeMap<u16, Publish>,
    outgoing: BTreeMap<u16, Pending>,
    next: u16,
    count_limit: usize,
    byte_limit: usize,
    bytes: usize,
    wait: Duration,
}

struct Pending {
    packet: Bytes,
    expecting: u8,
    deadline: Instant,
}

impl Flow {
    pub fn new(count_limit: usize, byte_limit: usize, wait: Duration) -> Self {
        Self {
            incoming: BTreeMap::new(),
            outgoing: BTreeMap::new(),
            next: 0,
            count_limit,
            byte_limit,
            bytes: 0,
            wait,
        }
    }

    /// On duplicate PUBLISH, keep the first copy until its release.
    pub fn stage(&mut self, publish: Publish) -> io::Result<Bytes> {
        let id = publish.pkid;
        if id == 0 || publish.qos != QoS::ExactlyOnce {
            return Err(protocol());
        }
        if inbound_qos2_step(self.incoming.contains_key(&id), false) == STAGE_AND_REC {
            let size = publish.len();
            if self.incoming.len() >= self.count_limit
                || self.bytes.saturating_add(size) > self.byte_limit
            {
                return Err(limit());
            }
            self.bytes += size;
            self.incoming.insert(id, publish);
        }
        Ok(ack(0x50, id))
    }

    /// A duplicate PUBREL must receive PUBCOMP without republishing.
    pub fn release(&mut self, id: u16) -> Option<Publish> {
        if inbound_qos2_step(self.incoming.contains_key(&id), true) != DELIVER_AND_COMP {
            return None;
        }
        let p = self.incoming.remove(&id)?;
        self.bytes -= p.len();
        Some(p)
    }

    pub fn deliver(
        &mut self,
        name: String,
        data: Bytes,
        qos: u8,
        retained: bool,
    ) -> io::Result<Bytes> {
        let qos = mqttbytes::qos(qos).map_err(|_| protocol())?;
        let mut p = Publish::from_bytes(name, qos, data);
        p.retain = retained;
        if qos == QoS::AtMostOnce {
            return encode(&p);
        }
        if self.outgoing.len() >= self.count_limit || self.outgoing.len() >= u16::MAX as usize {
            return Err(limit());
        }
        loop {
            self.next = self.next.wrapping_add(1).max(1);
            if !self.outgoing.contains_key(&self.next) {
                break;
            }
        }
        p.pkid = self.next;
        let data = encode(&p)?;
        if self.bytes.saturating_add(data.len()) > self.byte_limit {
            return Err(limit());
        }
        self.bytes += data.len();
        self.outgoing.insert(
            p.pkid,
            Pending {
                packet: data.clone(),
                expecting: if qos == QoS::AtLeastOnce { 0x40 } else { 0x50 },
                deadline: Instant::now() + self.wait,
            },
        );
        Ok(data)
    }

    pub fn received(&mut self, kind: u8, id: u16) -> io::Result<Option<Bytes>> {
        let Some(entry) = self.outgoing.get_mut(&id) else {
            return Ok(None);
        };
        if kind == 0x50 && matches!(entry.expecting, 0x50 | 0x70) {
            self.bytes -= entry.packet.len();
            entry.packet = ack(0x62, id);
            self.bytes += entry.packet.len();
            entry.expecting = 0x70;
            entry.deadline = Instant::now() + self.wait;
            return Ok(Some(entry.packet.clone()));
        }
        if kind != entry.expecting {
            return Err(protocol());
        }
        self.bytes -= entry.packet.len();
        self.outgoing.remove(&id);
        Ok(None)
    }

    pub fn next_retry(&self) -> Option<Instant> {
        self.outgoing.values().map(|p| p.deadline).min()
    }

    pub fn retry(&mut self, now: Instant) -> Vec<Bytes> {
        let mut resend = Vec::new();
        for entry in self.outgoing.values_mut().filter(|p| p.deadline <= now) {
            entry.deadline = now + self.wait;
            if entry.expecting == 0x70 {
                resend.push(entry.packet.clone());
            } else {
                let mut buf = BytesMut::from(entry.packet.as_ref());
                buf[0] |= 8;
                resend.push(buf.freeze());
            }
        }
        resend
    }
}
