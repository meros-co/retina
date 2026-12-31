// Copyright (C) The Retina Authors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Puts RTP packets received over UDP back in order.

use std::collections::BTreeMap;
use std::time::Duration;

use tokio::time::Instant;

/// The most packets held for a missing one.
const MAX_HELD: usize = 4096;

struct Held {
    arrived: Instant,
    ctx: crate::PacketContext,
    data: Vec<u8>,
}

/// Holds packets that arrive ahead of a missing one until it comes, or until
/// they've waited long enough.
pub(crate) struct Reorder {
    wait: Duration,
    /// The next expected sequence number, extended to not wrap.
    next: Option<u64>,
    /// By extended sequence number; all are `next` or later.
    held: BTreeMap<u64, Held>,
}

impl Reorder {
    pub fn new(wait: Duration) -> Self {
        Self {
            wait,
            next: None,
            held: BTreeMap::new(),
        }
    }

    /// Takes note of a packet that just arrived. Returns true if it's to be
    /// processed right away, and false if it has to wait for an earlier one;
    /// then the caller passes a copy to [`Self::hold`].
    ///
    /// The packets before the expected one (late or repeated) are for the
    /// caller to skip.
    pub fn arrived(&mut self, seq: u16) -> bool {
        let Some(next) = self.next else {
            // Leaves room for `extended` to go back.
            self.next = Some((1 << 32) + u64::from(seq) + 1);
            return true;
        };
        let at = Self::extended(next, seq);
        if at == next {
            self.next = Some(next + 1);
        }
        at <= next
    }

    pub fn hold(&mut self, seq: u16, ctx: crate::PacketContext, data: Vec<u8>, now: Instant) {
        let next = self.next.expect("first packet is never held");
        self.held.entry(Self::extended(next, seq)).or_insert(Held {
            arrived: now,
            ctx,
            data,
        });
    }

    /// Returns the next packet that has waited for its turn or long enough.
    pub fn pop(&mut self, now: Instant) -> Option<(crate::PacketContext, Vec<u8>)> {
        let first = self.held.first_entry()?;
        let due = Some(*first.key()) == self.next
            || now >= first.get().arrived + self.wait
            || self.held.len() >= MAX_HELD;
        if !due {
            return None;
        }
        let (at, held) = self.held.pop_first()?;
        self.next = Some(at + 1);
        Some((held.ctx, held.data))
    }

    /// When [`Self::pop`] will return a packet even if no other arrives.
    pub fn deadline(&self) -> Option<Instant> {
        self.held
            .first_key_value()
            .map(|(_, h)| h.arrived + self.wait)
    }

    /// The extended sequence number closest to `next`.
    fn extended(next: u64, seq: u16) -> u64 {
        let ahead = seq.wrapping_sub(next as u16) as i16;
        next.wrapping_add_signed(i64::from(ahead))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_millis(20);

    /// The order in which the packets come out that arrive at `(ms, seq)`.
    fn order(arrivals: &[(u64, u16)]) -> Vec<(u64, u16)> {
        let start = Instant::now();
        let mut reorder = Reorder::new(WAIT);
        let mut out = Vec::new();
        let last = arrivals.last().unwrap().0 + 100;
        for ms in 0..=last {
            let now = start + Duration::from_millis(ms);
            for (_, seq) in arrivals.iter().filter(|a| a.0 == ms) {
                if reorder.arrived(*seq) {
                    out.push((ms, *seq));
                } else {
                    let data = seq.to_be_bytes().to_vec();
                    reorder.hold(*seq, crate::PacketContext::dummy(), data, now);
                }
                while let Some((_, data)) = reorder.pop(now) {
                    out.push((ms, u16::from_be_bytes([data[0], data[1]])));
                }
            }
            while let Some((_, data)) = reorder.pop(now) {
                out.push((ms, u16::from_be_bytes([data[0], data[1]])));
            }
        }
        assert!(reorder.deadline().is_none());
        out
    }

    #[test]
    fn in_order_passes_at_once() {
        let all = [(0, 65534), (1, 65535), (2, 0), (3, 1)];
        assert_eq!(order(&all), all);
    }

    #[test]
    fn swapped_packets_are_put_in_order() {
        assert_eq!(
            order(&[(0, 65534), (1, 0), (2, 1), (3, 65535), (4, 2)]),
            [(0, 65534), (3, 65535), (3, 0), (3, 1), (4, 2)]
        );
    }

    #[test]
    fn a_lost_packet_is_waited_for_only_so_long() {
        assert_eq!(
            order(&[(0, 1), (1, 3), (2, 4), (4, 6), (30, 7)]),
            [(0, 1), (21, 3), (21, 4), (24, 6), (30, 7)]
        );
    }

    #[test]
    fn late_and_repeated_packets_are_left_to_the_caller() {
        assert_eq!(
            order(&[(0, 1), (1, 3), (2, 3), (3, 2), (4, 2), (5, 4)]),
            [(0, 1), (3, 2), (3, 3), (4, 2), (5, 4)]
        );
    }
}
