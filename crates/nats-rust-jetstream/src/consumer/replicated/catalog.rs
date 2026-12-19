// SPDX-License-Identifier: Apache-2.0
//! Checkpoints for the bounded R3 catalog. Keep v1–5 byte-compatible when
//! representable. Ordered rows make duplicate or ambiguous identities errors.
use super::*;

#[derive(Clone, Debug, Default)]
pub(crate) struct Histories {
    pub(super) streams: BTreeMap<String, BTreeMap<String, History>>,
    // A single boundary survives even when the last durable goes away.
    // No list of previously used names grows with consumer churn.
    pub(super) retired: BTreeMap<String, u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum HistoryImage {
    One(History),
    PerStream(Vec<History>),
    Durables {
        entries: Vec<History>,
        retired: Vec<(String, u64)>,
    },
}

impl Histories {
    pub(crate) fn drop_stream(&mut self, stream: &str) {
        self.streams.remove(stream);
        self.retired.remove(stream);
    }

    fn needs_v6(&self) -> bool {
        !self.retired.is_empty() || self.streams.values().any(|rows| rows.len() > 1)
    }

    pub(crate) fn image(&self, catalog: bool) -> (u8, Option<HistoryImage>) {
        let mut entries = self.streams.values().flat_map(|m| m.values()).cloned();
        if self.needs_v6() {
            let retired = self
                .retired
                .iter()
                .map(|(s, &at)| (s.clone(), at))
                .collect();
            return (
                6,
                Some(HistoryImage::Durables {
                    entries: entries.collect(),
                    retired,
                }),
            );
        }
        match self.streams.len() {
            0 => (if catalog { 2 } else { 1 }, None),
            1 => {
                let h = entries.next().expect("nonempty history");
                (if h.folded() { 4 } else { 3 }, Some(HistoryImage::One(h)))
            }
            _ => (5, Some(HistoryImage::PerStream(entries.collect()))),
        }
    }

    pub(crate) fn restore(version: u8, image: Option<HistoryImage>) -> Option<Self> {
        let mut map = Self::default();
        let rows = match (version, image) {
            (1 | 2, None) => vec![],
            (3 | 4, Some(HistoryImage::One(h))) if h.folded() == (version == 4) => vec![h],
            (5, Some(HistoryImage::PerStream(rows))) if rows.len() >= 2 => rows,
            (6, Some(HistoryImage::Durables { entries, retired })) => {
                if !retired.windows(2).all(|w| w[0].0 < w[1].0) {
                    return None;
                }
                map.retired = retired.into_iter().collect();
                entries
            }
            _ => return None,
        };
        fn key(h: &History) -> (&str, &str) {
            (&h.stream, &h.name)
        }
        if !rows.windows(2).all(|w| key(&w[0]) < key(&w[1])) {
            return None;
        }
        for h in rows {
            map.streams
                .entry(h.stream.clone())
                .or_default()
                .insert(h.name.clone(), h);
        }
        (map.needs_v6() == (version == 6)).then_some(map)
    }

    pub(super) fn generation(&self, stream: &str, created: u64) -> Option<u64> {
        self.retired
            .get(stream)
            .is_some_and(|&at| created > at)
            .then_some(created)
    }

    pub(crate) fn valid(&self, state: &State, clock: u64) -> bool {
        // Require a bijection before independently reconstructing every cursor.
        if self.streams.len()
            != state
                .streams
                .values()
                .filter(|s| !s.consumers.is_empty())
                .count()
            || !self.retired.iter().all(|(name, &at)| {
                state
                    .streams
                    .get(name)
                    .is_some_and(|s| s.created <= at && at < clock)
            })
        {
            return false;
        }
        self.streams.iter().all(|(stream, rows)| {
            state.streams.get(stream).is_some_and(|s| {
                rows.len() == s.consumers.len()
                    && rows.len() <= limit(s)
                    && rows.values().all(|h| {
                        s.consumers.get(&h.name).is_some_and(|c| {
                            h.generation == self.generation(stream, c.created)
                                && valid_history(s, h, c, clock)
                        })
                    })
            })
        })
    }
}
