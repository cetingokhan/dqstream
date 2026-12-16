// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! The per-pipeline consume loop.

use dqstream_sdk::{Error, Record, RecordHandler, Source};
use dqstream_state::PipelineState;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::config::PipelineConfig;

/// Most records taken from the source before the loop looks for a shutdown request again.
const MAX_BATCH: usize = 1000;

pub struct PipelineRunner {
    config: PipelineConfig,
    source: Box<dyn Source>,
    cancel_token: CancellationToken,
}

impl std::fmt::Debug for PipelineRunner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineRunner")
            .field("pipeline", &self.config.name)
            .finish_non_exhaustive()
    }
}

/// Counts records into windows. Records are looked at where they are and never kept.
struct Windows<'a> {
    pipeline: &'a str,
    window_size: usize,
    state: PipelineState,
}

impl RecordHandler for Windows<'_> {
    fn record(&mut self, record: Record<'_>) {
        // Metadata only: payloads can hold personal data.
        debug!(
            pipeline = %self.pipeline,
            lane     = record.lane,
            position = %record.position,
            bytes    = record.payload.len(),
            "Record received"
        );

        self.state.messages_processed += 1;
        self.state.current_window_progress += 1;

        // Checks will observe the configured fields of the record here.

        if self.state.current_window_progress >= self.window_size as u64 {
            self.state.windows_completed += 1;
            self.state.current_window_progress = 0;
            info!(
                pipeline          = %self.pipeline,
                window_size       = self.window_size,
                windows_completed = self.state.windows_completed,
                messages_total    = self.state.messages_processed,
                "Window complete — windowed checks will run here"
            );
        }
    }
}

impl PipelineRunner {
    #[must_use]
    pub fn new(
        config: PipelineConfig,
        source: Box<dyn Source>,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            config,
            source,
            cancel_token,
        }
    }

    /// Reads from the source until cancelled.
    ///
    /// # Errors
    ///
    /// Returns the source error that stopped the pipeline.
    pub async fn run(&mut self) -> Result<(), Error> {
        let name = &self.config.name;
        let window_size = self.config.processing.window_size;
        info!(pipeline = %name, window_size, "Pipeline started");

        let mut windows = Windows {
            pipeline: name,
            window_size,
            state: PipelineState {
                pipeline_name: name.clone(),
                ..PipelineState::default()
            },
        };

        loop {
            tokio::select! {
                biased;

                () = self.cancel_token.cancelled() => break,

                polled = self.source.poll(MAX_BATCH, &mut windows) => match polled {
                    Ok(0) => debug!(pipeline = %name, "Source idle, polling again"),
                    Ok(_) => {}
                    Err(e) => {
                        error!(pipeline = %name, error = %e, "Source error — pipeline stopping");
                        return Err(e);
                    }
                }
            }
        }

        if windows.state.current_window_progress > 0 {
            warn!(
                pipeline      = %name,
                buffered_msgs = windows.state.current_window_progress,
                window_size,
                "Partial window discarded on shutdown"
            );
        }
        info!(
            pipeline           = %name,
            messages_processed = windows.state.messages_processed,
            windows_completed  = windows.state.windows_completed,
            "Pipeline stopped"
        );
        Ok(())
    }
}
