use super::super::{cursor::SortOutputCursor, input::SortInput};
use super::SortSinkStage;
use crate::pipeline::DataChunkView;
use common::protocol::LimitSpec;
use common::{Result, VeinError};

impl SortSinkStage {
    pub(super) fn start_local_top_n(&mut self) -> Result<bool> {
        if self.local_top_n_started { return Ok(false); }
        self.local_top_n_started = true;
        let Some(limit) = self.limit.filter(|limit| limit.count > 0) else { return Ok(false); };
        let local = self.local.as_mut().ok_or_else(|| VeinError::internal("sort input was taken"))?;
        if !local.runs.is_empty() || local.views.is_empty() { return Ok(false); }
        let input_rows = local.views.iter().try_fold(0usize, |total, view| {
            total.checked_add(view.num_rows())
                .ok_or_else(|| VeinError::internal("sort local row count overflow"))
        })?;
        let candidate_rows = usize::try_from(limit.offset.saturating_add(limit.count))
            .unwrap_or(usize::MAX).min(input_rows);
        if candidate_rows >= input_rows { return Ok(false); }
        let batches = candidate_rows.div_ceil(self.config.output_batch_rows().get());
        let required = SortInput::workspace_bytes(candidate_rows, batches)?;
        let candidate_workspace = match self.tracker.reserve(required, "sort local Top-N candidates") {
            Ok(reservation) => reservation,
            Err(VeinError::ResourceExhausted { .. }) => return Ok(false),
            Err(error) => return Err(error),
        };
        let workspace = std::mem::replace(
            &mut local.workspace,
            self.tracker.reserve(0, "sort retained workspace")?,
        );
        let views = std::mem::take(&mut local.views);
        let candidates = LimitSpec { offset: 0, count: limit.offset.saturating_add(limit.count) };
        self.local_top_n = Some(SortOutputCursor::new(
            self.plan.clone(), None, Some(candidates), views, self.tracker.clone(), self.config,
        )?.with_workspace(workspace));
        self.local_candidate_workspace = Some(candidate_workspace);
        Ok(true)
    }

    pub(super) fn retain_local_candidate(&mut self, view: DataChunkView) -> Result<()> {
        self.local.as_mut().ok_or_else(|| VeinError::internal("sort input was taken"))?
            .retain_reserved(view)
    }

    pub(super) fn finish_local_top_n(&mut self) -> Result<()> {
        let mut workspace = self.local_candidate_workspace.take()
            .ok_or_else(|| VeinError::internal("local Top-N reservation is missing"))?;
        let local = self.local.as_mut().ok_or_else(|| VeinError::internal("sort input was taken"))?;
        let required = local.required_workspace_bytes()?;
        if workspace.bytes() > required {
            workspace.shrink(workspace.bytes() - required);
        } else if workspace.bytes() < required {
            workspace.grow(required - workspace.bytes(), "sort retained workspace")?;
        }
        local.workspace.absorb(workspace)
    }
}
