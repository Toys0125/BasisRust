//! LiteNetLib fragment validation, bounded assembly and completion reservations.
use crate::{
    reorder_budget::{PeerReorderUsage, ReorderBudget, ReorderBudgetToken},
    wire::{
        LITENETLIB_FRAGMENTED_HEADER_SIZE, LITENETLIB_MTU_STEPS, MAX_RELIABLE_FRAGMENT_PARTS,
        RELIABLE_FRAGMENT_PAYLOAD_SIZE,
    },
};
use bytes::Bytes;
use std::{collections::HashMap, sync::Arc};

pub(crate) const MAX_INCOMING_FRAGMENT_ASSEMBLIES: usize = 4;
pub(crate) const MAX_INCOMING_FRAGMENT_BYTES_PER_PEER: usize = 128 * 1024;
/// Maximum reassembled payload supported by the reliable transport.
pub const MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES: usize =
    MAX_RELIABLE_FRAGMENT_PARTS * RELIABLE_FRAGMENT_PAYLOAD_SIZE;
const MAX_FRAGMENT_PAYLOAD: usize =
    LITENETLIB_MTU_STEPS[LITENETLIB_MTU_STEPS.len() - 1] - LITENETLIB_FRAGMENTED_HEADER_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IncomingFragment {
    pub(crate) id: u16,
    pub(crate) part: u16,
    pub(crate) total: u16,
}

impl IncomingFragment {
    pub(crate) fn valid_payload(self, len: usize) -> bool {
        self.total >= 2
            && self.total as usize <= MAX_RELIABLE_FRAGMENT_PARTS
            && self.part < self.total
            && (1..=MAX_FRAGMENT_PAYLOAD).contains(&len)
    }

    /// The final part can be shorter but must contain at least one byte.
    fn assembly_capacity(self, chunk_size: usize) -> Option<usize> {
        let total = self.total as usize;
        let minimum = (total - 1) * chunk_size + 1;
        (minimum <= MAX_INCOMING_FRAGMENT_BYTES_PER_PEER)
            .then_some((total * chunk_size).min(MAX_INCOMING_FRAGMENT_BYTES_PER_PEER))
    }
}

#[derive(Debug, Hash, PartialEq, Eq, Clone)]
pub(crate) struct IncomingFragmentKey {
    channel_id: u8,
    id: u16,
}

#[derive(Debug)]
pub(crate) struct IncomingFragmentAssembly {
    total: u16,
    parts: Vec<Option<Bytes>>,
    received: usize,
    bytes: usize,
    reserved_bytes: usize,
    fragment_size: Option<usize>,
    _metadata_budget: ReorderBudgetToken,
    _budgets: Vec<ReorderBudgetToken>,
    completion_budgets: Vec<Option<ReorderBudgetToken>>,
}

#[derive(Debug, Default)]
pub(crate) struct IncomingFragmentState {
    pub(crate) assemblies: HashMap<IncomingFragmentKey, IncomingFragmentAssembly>,
    /// Actual fragment payload bytes retained so far.
    pub(crate) bytes: usize,
    /// Per-assembly completion capacity reserved against the peer limit.
    pub(crate) reserved_bytes: usize,
}

#[derive(Debug)]
pub(crate) enum FragmentInsertError {
    Invalid(Bytes, ReorderBudgetToken),
    Limit(Bytes, ReorderBudgetToken),
    Budget(Bytes, ReorderBudgetToken),
}

impl IncomingFragmentAssembly {
    fn try_reserve(
        fragment: IncomingFragment,
        payload_len: usize,
        reserved_bytes: usize,
        budget: &ReorderBudgetToken,
        already_buffered_parts: &[bool],
    ) -> Option<Self> {
        let total = fragment.total as usize;
        let metadata = budget.try_reserve_related(std::mem::size_of::<Option<Bytes>>() * total)?;
        let part_bytes = if fragment.part + 1 == fragment.total {
            MAX_FRAGMENT_PAYLOAD
        } else {
            payload_len
        };
        // Dropping a partially filled vector rolls back every reservation on failure.
        let mut completion_budgets = Vec::with_capacity(total);
        for part in 0..total {
            let covered = part == fragment.part as usize
                || already_buffered_parts.get(part).copied().unwrap_or(false);
            completion_budgets.push(if covered {
                None
            } else {
                Some(budget.try_reserve_related(part_bytes)?)
            });
        }
        Some(Self {
            total: fragment.total,
            parts: vec![None; total],
            received: 0,
            bytes: 0,
            reserved_bytes,
            fragment_size: None,
            _metadata_budget: metadata,
            _budgets: Vec::new(),
            completion_budgets,
        })
    }
}

impl IncomingFragmentState {
    /// Reuse the completion reservation when the first part already paid
    /// for this part. A new assembly needs a fresh payload reservation.
    pub(crate) fn reserve_part(
        &mut self,
        channel_id: u8,
        fragment: IncomingFragment,
        payload_bytes: usize,
        budget: &Arc<ReorderBudget>,
        peer: &Arc<PeerReorderUsage>,
    ) -> Option<ReorderBudgetToken> {
        self.assemblies
            .get_mut(&IncomingFragmentKey {
                channel_id,
                id: fragment.id,
            })
            .and_then(|assembly| assembly.completion_budgets.get_mut(fragment.part as usize))
            .and_then(Option::take)
            .or_else(|| budget.try_reserve(peer, payload_bytes))
    }

    pub(crate) fn insert(
        &mut self,
        channel_id: u8,
        fragment: IncomingFragment,
        payload: Bytes,
        budget: ReorderBudgetToken,
        already_buffered_parts: &[bool],
    ) -> std::result::Result<Option<(Bytes, Vec<ReorderBudgetToken>)>, FragmentInsertError> {
        if !fragment.valid_payload(payload.len()) {
            return Err(FragmentInsertError::Invalid(payload, budget));
        }
        let key = IncomingFragmentKey {
            channel_id,
            id: fragment.id,
        };
        let index = fragment.part as usize;
        if !self.assemblies.contains_key(&key) {
            if self.assemblies.len() >= MAX_INCOMING_FRAGMENT_ASSEMBLIES {
                return Err(FragmentInsertError::Limit(payload, budget));
            }
            let final_part = fragment.part + 1 == fragment.total;
            // A final-part-first assembly temporarily claims the peer limit
            // until the first non-final part tells us the chunk size.
            let reserved_bytes = if final_part {
                MAX_INCOMING_FRAGMENT_BYTES_PER_PEER
            } else if let Some(bytes) = fragment.assembly_capacity(payload.len()) {
                bytes
            } else {
                return Err(FragmentInsertError::Invalid(payload, budget));
            };
            if self
                .reserved_bytes
                .checked_add(reserved_bytes)
                .is_none_or(|n| n > MAX_INCOMING_FRAGMENT_BYTES_PER_PEER)
            {
                return Err(FragmentInsertError::Limit(payload, budget));
            }
            let Some(assembly) = IncomingFragmentAssembly::try_reserve(
                fragment,
                payload.len(),
                reserved_bytes,
                &budget,
                already_buffered_parts,
            ) else {
                return Err(FragmentInsertError::Budget(payload, budget));
            };
            self.assemblies.insert(key.clone(), assembly);
            self.reserved_bytes += reserved_bytes;
        }
        let assembly = self.assemblies.get_mut(&key).unwrap();
        if assembly.total != fragment.total {
            return Err(FragmentInsertError::Invalid(payload, budget));
        }
        if let Some(existing) = &assembly.parts[index] {
            if existing != &payload {
                return Err(FragmentInsertError::Invalid(payload, budget));
            }
            return Ok(None);
        }
        let full_part = index + 1 != fragment.total as usize;
        if full_part {
            if let Some(size) = assembly.fragment_size {
                if size != payload.len() {
                    return Err(FragmentInsertError::Invalid(payload, budget));
                }
            } else {
                if assembly.parts.iter().enumerate().any(|(i, part)| {
                    i + 1 != fragment.total as usize
                        && part.as_ref().is_some_and(|p| p.len() != payload.len())
                }) || assembly
                    .parts
                    .last()
                    .is_some_and(|part| part.as_ref().is_some_and(|p| p.len() > payload.len()))
                {
                    return Err(FragmentInsertError::Invalid(payload, budget));
                }
                let Some(reserved_bytes) = fragment.assembly_capacity(payload.len()) else {
                    return Err(FragmentInsertError::Invalid(payload, budget));
                };
                // A final-part-first assembly reserved the whole peer budget. Once the
                // chunk size is known, release any excess for other channel assemblies.
                self.reserved_bytes -= assembly.reserved_bytes - reserved_bytes;
                assembly.reserved_bytes = reserved_bytes;
                assembly.fragment_size = Some(payload.len());
                for reservation in assembly.completion_budgets.iter_mut().flatten() {
                    reservation.shrink_to_payload_bytes(payload.len());
                }
            }
        } else if assembly
            .fragment_size
            .is_some_and(|size| payload.len() > size)
        {
            return Err(FragmentInsertError::Invalid(payload, budget));
        }
        if assembly
            .bytes
            .checked_add(payload.len())
            .is_none_or(|n| n > MAX_INCOMING_FRAGMENT_BYTES_PER_PEER)
        {
            return Err(FragmentInsertError::Invalid(payload, budget));
        }
        assembly.bytes += payload.len();
        self.bytes += payload.len();
        assembly.received += 1;
        assembly.parts[index] = Some(payload);
        if let Some(mut reservation) = assembly.completion_budgets[index].take() {
            drop(budget);
            reservation.shrink_to_payload_bytes(assembly.parts[index].as_ref().unwrap().len());
            assembly._budgets.push(reservation);
        } else {
            assembly._budgets.push(budget);
        }
        if assembly.received != assembly.total as usize {
            return Ok(None);
        }
        let assembly = self.assemblies.remove(&key).unwrap();
        self.bytes -= assembly.bytes;
        self.reserved_bytes -= assembly.reserved_bytes;
        let mut joined = Vec::with_capacity(assembly.bytes);
        for part in &assembly.parts {
            joined.extend_from_slice(part.as_ref().unwrap());
        }
        Ok(Some((Bytes::from(joined), assembly._budgets)))
    }
}
