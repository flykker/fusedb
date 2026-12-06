use std::collections::BTreeMap;
use std::fmt;

use serde::de::{Error, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::{SEQUENCE_BITS, SEQUENCE_MAX};

/// Exact set of retired physical IDs, stored as disjoint inclusive ranges.
#[derive(Default)]
pub(super) struct Retired {
    ranges: BTreeMap<u64, u64>,
    len: u64,
}

impl Retired {
    pub(super) fn insert(&mut self, id: u64) {
        let previous = self
            .ranges
            .range(..=id)
            .next_back()
            .map(|(&lo, &hi)| (lo, hi));
        if previous.is_some_and(|(_, hi)| hi >= id) {
            return;
        }
        let start = previous
            .filter(|&(_, hi)| hi.checked_add(1) == Some(id))
            .map_or(id, |(lo, _)| lo);
        let end = id
            .checked_add(1)
            .and_then(|next| self.ranges.remove(&next))
            .unwrap_or(id);
        self.ranges.insert(start, end);
        self.len += 1;
    }

    pub(super) fn contains(&self, id: u64) -> bool {
        self.ranges
            .range(..=id)
            .next_back()
            .is_some_and(|(_, &hi)| hi >= id)
    }

    pub(super) fn after(&self, after: Option<u64>) -> impl Iterator<Item = u64> + '_ {
        use std::ops::Bound::{Excluded, Unbounded};
        let tail = after.and_then(|after| {
            let (_, &hi) = self.ranges.range(..=after).next_back()?;
            (after < hi).then(|| after + 1..=hi)
        });
        tail.into_iter().flatten().chain(
            self.ranges
                .range((after.map_or(Unbounded, Excluded), Unbounded))
                .flat_map(|(&lo, &hi)| lo..=hi),
        )
    }

    pub(super) fn len(&self) -> u64 {
        self.len
    }

    pub(super) fn valid(&self, last_applied: u64) -> bool {
        self.ranges.iter().all(|(&lo, &hi)| {
            lo & SEQUENCE_MAX != 0
                && lo >> SEQUENCE_BITS == hi >> SEQUENCE_BITS
                && (lo > SEQUENCE_MAX || hi <= last_applied)
        })
    }
}

impl FromIterator<u64> for Retired {
    fn from_iter<T: IntoIterator<Item = u64>>(ids: T) -> Self {
        let mut retired = Self::default();
        for id in ids {
            retired.insert(id);
        }
        retired
    }
}

impl Serialize for Retired {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut end = 0;
        // Each pair encodes the distance from the previous end and the span.
        serializer.collect_seq(self.ranges.iter().map(|(&lo, &hi)| {
            let pair = (lo - end, hi - lo);
            end = hi;
            pair
        }))
    }
}

impl<'de> Deserialize<'de> for Retired {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Ranges;

        impl<'de> Visitor<'de> for Ranges {
            type Value = Retired;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a sequence of retired ID range gaps and spans")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Retired, A::Error> {
                let invalid = || A::Error::custom("invalid retired ID range");
                let mut retired = Retired::default();
                let mut end = 0_u64;
                while let Some((gap, span)) = seq.next_element::<(u64, u64)>()? {
                    // Disallow overlapping and adjacent ranges. The first range
                    // can start at 1, the smallest valid legacy ID.
                    if gap == 0 || (end != 0 && gap == 1) {
                        return Err(invalid());
                    }
                    let lo = end.checked_add(gap).ok_or_else(invalid)?;
                    let hi = lo.checked_add(span).ok_or_else(invalid)?;
                    retired.ranges.insert(lo, hi);
                    retired.len += span + 1;
                    end = hi;
                }
                Ok(retired)
            }
        }

        deserializer.deserialize_seq(Ranges)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn ranges_match_an_exact_set_and_paginate_after_arbitrary_ids() {
        let base = 1 << SEQUENCE_BITS;
        let ids = [
            base + 3,
            base + 1,
            base + 2,
            base + 7,
            base + 6,
            base + 3,
            u64::MAX,
            1,
        ];
        let expected = BTreeSet::from(ids);
        let retired: Retired = ids.into_iter().collect();
        let bytes = postcard::to_allocvec(&retired).unwrap();
        let retired: Retired = postcard::from_bytes(&bytes).unwrap();
        assert!(retired.valid(1));
        assert_eq!(retired.ranges.len(), 4);
        assert_eq!(retired.len(), expected.len() as u64);
        for cursor in [
            None,
            Some(0),
            Some(1),
            Some(base + 2),
            Some(base + 3),
            Some(base + 4),
            Some(u64::MAX),
        ] {
            assert_eq!(
                retired.after(cursor).take(3).collect::<Vec<_>>(),
                expected
                    .iter()
                    .copied()
                    .filter(|&id| cursor.is_none_or(|after| id > after))
                    .take(3)
                    .collect::<Vec<_>>()
            );
        }
        for id in base..=base + 8 {
            assert_eq!(retired.contains(id), expected.contains(&id));
        }
    }

    #[test]
    fn rejects_invalid_snapshot_ranges_without_expanding_them() {
        let decode = |ranges: &[(u64, u64)]| {
            let bytes = postcard::to_allocvec(&ranges).unwrap();
            postcard::from_bytes::<Retired>(&bytes)
        };
        assert!(decode(&[(0, 0)]).is_err());
        assert!(decode(&[(1, 1), (1, 1)]).is_err());
        assert!(decode(&[(u64::MAX, 1)]).is_err());
        assert!(decode(&[(u64::MAX, 0), (2, 0)]).is_err());
        assert!(!decode(&[(SEQUENCE_MAX, 2)]).unwrap().valid(u64::MAX));
        assert!(!decode(&[(1, SEQUENCE_MAX - 1)]).unwrap().valid(1));
        let large = decode(&[(SEQUENCE_MAX + 2, SEQUENCE_MAX - 1)]).unwrap();
        assert!(large.valid(1));
        assert_eq!(large.len(), SEQUENCE_MAX);
        assert_eq!(
            large.after(Some(2 * SEQUENCE_MAX)).collect::<Vec<_>>(),
            [2 * SEQUENCE_MAX + 1]
        );
    }
}
