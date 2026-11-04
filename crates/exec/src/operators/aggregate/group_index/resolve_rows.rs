use super::*;

impl GroupIndex {
    /// Resolves one batch while keeping optional diagnostics out of production hot loops.
    pub(in crate::operators::aggregate) fn resolve_rows_with_metrics(
        &mut self,
        hashes: &[u64],
        group_slots: &mut Vec<usize>,
        collect_metrics: bool,
        mut resolve: impl FnMut(usize, Option<usize>) -> Result<ProbeResolution>,
    ) -> Result<GroupIndexMetrics> {
        group_slots.clear();
        group_slots.reserve(hashes.len());
        let mut observed_capacity = self.entries.capacity();
        let mut candidate_checks = 0u64;
        let mut capacity_growth_events = 0u64;
        let mut entries_at_capacity_growth = 0u64;
        let entries_started = collect_metrics.then(Instant::now);

        for (row, &hash) in hashes.iter().enumerate() {
            let mut resolved_slot = None;
            let mut resolution_error = None;
            let entry = self.entries.entry(hash, |entry| {
                if collect_metrics { candidate_checks = candidate_checks.saturating_add(1); }
                if resolution_error.is_some() || entry.hash != hash { return resolution_error.is_some(); }
                match resolve(row, Some(entry.slot)) {
                    Ok(ProbeResolution::Match(slot)) => {
                        resolved_slot = Some(slot);
                        true
                    }
                    Ok(ProbeResolution::Retry) => false,
                    Ok(ProbeResolution::Insert(_)) => {
                        resolution_error = Some(VeinError::internal(
                            "aggregate resolver tried to insert into an occupied bucket"));
                        true
                    }
                    Err(error) => {
                        resolution_error = Some(error);
                        true
                    }
                }
            }, |entry| entry.hash);
            if let Some(error) = resolution_error { return Err(error); }
            match entry {
                hashbrown::hash_table::Entry::Occupied(_) => group_slots.push(
                    resolved_slot.expect("an occupied aggregate entry resolves its group slot")),
                hashbrown::hash_table::Entry::Vacant(vacant) => match resolve(row, None)? {
                    ProbeResolution::Insert(slot) => {
                        vacant.insert(GroupIndexEntry { hash, slot });
                        let capacity = self.entries.capacity();
                        if collect_metrics && capacity > observed_capacity {
                            capacity_growth_events = capacity_growth_events.saturating_add(1);
                            entries_at_capacity_growth = entries_at_capacity_growth
                                .saturating_add(self.entries.len().saturating_sub(1) as u64);
                            observed_capacity = capacity;
                        }
                        group_slots.push(slot);
                    }
                    ProbeResolution::Match(_) | ProbeResolution::Retry => return Err(
                        VeinError::internal("aggregate resolver did not insert a missing group")),
                },
            }
        }

        Ok(GroupIndexMetrics {
            candidate_checks,
            reserve_ns: 0,
            capacity_growth_events,
            entries_at_capacity_growth,
            capacity: self.entries.capacity(),
            entries_ns: entries_started.map_or(0, |started| started.elapsed().as_nanos() as u64),
        })
    }
}
