use dqstream_common::{DqsError, RawMessage, Source};
use dqstream_state::{PipelineState};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};


use crate::config::PipelineConfig;

 

pub struct PipelineRunner<S: Source> {
    pub config: PipelineConfig,
    pub source: S,
    pub cancel_token: CancellationToken,
}


impl<S: Source> PipelineRunner<S> {
    pub fn new(
        config: PipelineConfig,
        source: S,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            config,
            source,
            cancel_token,
        }
    }

    /// Start the pipeline stream loop.
    pub async fn run(&self) -> Result<(), DqsError> {
        let name = &self.config.name;
        let window_size = self.config.processing.window_size;


        info!(
            pipeline                = %name,
            source_kind             = %self.source.kind(),
            window_size,
            messages_processed      = 0, // Initial value
            windows_completed       = 0, // Initial value
            current_window_progress = 0, // Initial value
            "Pipeline started"
        );


        let mut window_buffer: Vec<RawMessage> = Vec::with_capacity(window_size);
        let mut state = PipelineState {
            pipeline_name: name.clone(),
            messages_processed: 0,
            windows_completed: 0,
            current_window_progress: 0,
        };

        loop {
            tokio::select! {
                biased;

                // ── Graceful shutdown ────────────────────────────────────────────
                _ = self.cancel_token.cancelled() => {
                    info!(pipeline = %name, "Shutdown signal received, stopping pipeline");

                    if !window_buffer.is_empty() {
                        warn!(
                            pipeline      = %name,
                            buffered_msgs = window_buffer.len(),
                            window_size,
                            "Partial window discarded on shutdown"
                        );
                    }

                    break;
                }

                // ── Stream iteration ─────────────────────────────────────────────
                fetch_result = self.source.fetch_one() => {
                    match fetch_result {
                        Err(e) => {
                            error!(pipeline = %name, error = %e, "Source fetch error — pipeline stopping");
                            return Err(e);
                        }

                        Ok(None) => {
                            debug!(pipeline = %name, "Source idle, polling again");
                        }

                        Ok(Some(msg)) => {
                            let payload_str = String::from_utf8_lossy(&msg.payload);
                            let msg_topic: String = msg.topic
                                .as_deref()
                                .unwrap_or(&self.config.source.topic)
                                .to_owned();
                            let msg_partition = msg.partition.unwrap_or(0);
                            let msg_offset    = msg.offset.unwrap_or(-1);

                            info!(
                                pipeline  = %name,
                                topic     = %msg_topic,
                                partition = msg_partition,
                                offset    = msg_offset,
                                bytes     = msg.payload.len(),
                                payload   = %payload_str,
                                "Message received"
                            );

                            

                            // ── Update counters ──────────────────────────────────────
                            state.messages_processed      += 1;
                            state.current_window_progress += 1;

                            // ── TODO: Convert layer ──────────────────────────────────
                            // Extract field values per target rules, run per-message
                            // checks (e.g. schema) immediately on the extracted value.

                            window_buffer.push(msg);

                            // ── Window complete ──────────────────────────────────────
                            if window_buffer.len() >= window_size {
                                state.windows_completed       += 1;
                                state.current_window_progress  = 0;

                                info!(
                                    pipeline          = %name,
                                    window_size,
                                    windows_completed = state.windows_completed,
                                    messages_total    = state.messages_processed,
                                    "Window complete — windowed checks will run here"
                                );

                                // ── TODO: Windowed checks ────────────────────────────
                                // Convert window_buffer to columnar format, run
                                // windowed checks (PSI, null_ratio, outlier),
                                // merge results, publish to output sink.

                                window_buffer.clear();
                            }

                        }
                    }
                }
            }
        }

        info!(
            pipeline           = %name,
            messages_processed = state.messages_processed,
            windows_completed  = state.windows_completed,
            "Pipeline stopped"
        );
        Ok(())
    }
}