mod homeserver;

pub use homeserver::HsEventProcessorRunner;

use std::sync::Arc;
use std::time::Instant;

use nexus_common::types::DynError;
use tokio::sync::watch::Receiver;
use tracing::{error, info};

use crate::service::{
    indexer::{RunError, TEventProcessor},
    stats::{ProcessedStats, ProcessorRunStatus, RunAllProcessorsStats},
};

pub fn status_from_run_result(result: Result<(), RunError>) -> ProcessorRunStatus {
    match result {
        Ok(_) => ProcessorRunStatus::Ok,
        Err(RunError::Internal(_)) => ProcessorRunStatus::Error,
        Err(RunError::Panicked) => ProcessorRunStatus::Panic,
    }
}

/// The orchestrator that helps build and run event processors in the Watcher service.
///
/// # Implementation Notes
/// - The `build` method should create and return a fully configured event processor ready for immediate use
/// - Implementors should ensure that created processors are properly isolated and don't share mutable state unless explicitly intended
#[async_trait::async_trait]
pub trait TEventProcessorRunner: Send + Sync {
    /// Returns the shutdown signal receiver
    fn shutdown_rx(&self) -> Receiver<bool>;

    /// Creates and returns a new event processor instance for the specified homeserver.
    ///
    /// # Parameters
    /// * `hs_id` - The homeserver PubkyId. Represents the homeserver this event processor will
    ///   fetch and process events from.
    ///
    /// # Returns
    /// A reference to the event processor instance, ready to be executed with its `run` method.
    ///
    /// # Errors
    /// Returns an error if the event processor couldn't be built
    async fn build(&self, hs_id: &str) -> Result<Arc<dyn TEventProcessor>, DynError>;

    /// Pre-processing step before the main run loop.
    ///
    /// Determines the list of target HS IDs to process in this run cycle, ordered by priority.
    async fn pre_run(&self) -> Result<Vec<String>, DynError>;

    /// Post-processing of the run results.
    ///
    /// No-op default implementation. Callers that perform post-processing should overwrite this.
    async fn post_run(&self, stats: RunAllProcessorsStats) -> ProcessedStats {
        ProcessedStats(stats)
    }

    /// Main run loop: builds and runs event processors for the relevant targets.
    ///
    /// # Returns
    /// Statistics about the event processor run results, summarized as [`ProcessedStats`]
    async fn run(&self) -> Result<ProcessedStats, DynError> {
        let hs_ids = self.pre_run().await?;
        let mut run_stats = RunAllProcessorsStats::default();

        for hs_id in hs_ids {
            if *self.shutdown_rx().borrow() {
                info!(homeserver = %hs_id, "Shutdown detected; exiting run loop");
                break;
            }

            let t0 = Instant::now();
            let status = match self.build(&hs_id).await {
                Ok(event_processor) => status_from_run_result(event_processor.run().await),
                Err(e) => {
                    error!(homeserver = %hs_id, error = %e, "Failed to build event processor");
                    ProcessorRunStatus::FailedToBuild
                }
            };
            let duration = t0.elapsed();

            run_stats.add_run_result(hs_id, duration, status);
        }

        let processed_stats = self.post_run(run_stats).await;
        Ok(processed_stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::EventProcessorError;
    use crate::events::{Event, EventHandler};
    use nexus_common::utils::test_utils::random_pubky_id;
    use pubky_social_specs::PubkyId;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Mutex;

    struct NoopHandler;

    #[async_trait::async_trait]
    impl EventHandler for NoopHandler {
        async fn handle(
            &self,
            _event: &Event,
            _homeserver_id: &PubkyId,
        ) -> Result<(), EventProcessorError> {
            Ok(())
        }
    }

    /// Processor whose run takes `work`, and is slow past `slow_run_threshold`. It counts the most
    /// of its runs going at once.
    struct SlowProcessor {
        handler: Arc<dyn EventHandler>,
        homeserver_id: PubkyId,
        work: Duration,
        slow_run_threshold: Duration,
        running: AtomicUsize,
        peak: AtomicUsize,
    }

    impl SlowProcessor {
        fn new(work: Duration, slow_run_threshold: Duration) -> Self {
            Self {
                handler: Arc::new(NoopHandler),
                homeserver_id: random_pubky_id(),
                work,
                slow_run_threshold,
                running: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
            }
        }

        /// The most runs that were going at once.
        fn peak(&self) -> usize {
            self.peak.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl TEventProcessor for SlowProcessor {
        fn event_handler(&self) -> &Arc<dyn EventHandler> {
            &self.handler
        }

        fn instance_name(&self) -> &'static str {
            "SlowProcessor"
        }

        fn homeserver_id(&self) -> &PubkyId {
            &self.homeserver_id
        }

        fn slow_run_threshold(&self) -> Option<Duration> {
            Some(self.slow_run_threshold)
        }

        async fn run_internal(self: Arc<Self>) -> Result<(), EventProcessorError> {
            let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(running, Ordering::SeqCst);
            tokio::time::sleep(self.work).await;
            self.running.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Runner over fixed HS IDs that records which ones it was asked to build.
    struct RecordingRunner {
        hs_ids: Vec<String>,
        built: Mutex<Vec<String>>,
        /// The processor every build returns. Builds fail unless it is set.
        processor: Option<Arc<SlowProcessor>>,
        shutdown_rx: Receiver<bool>,
    }

    impl RecordingRunner {
        fn new(hs_ids: &[&str]) -> Self {
            Self {
                hs_ids: hs_ids.iter().map(|id| id.to_string()).collect(),
                built: Mutex::new(vec![]),
                processor: None,
                shutdown_rx: tokio::sync::watch::channel(false).1,
            }
        }

        /// Builds return one processor, whose runs take `work` and are slow past
        /// `slow_run_threshold`.
        fn with_processors_taking(mut self, work: Duration, slow_run_threshold: Duration) -> Self {
            self.processor = Some(Arc::new(SlowProcessor::new(work, slow_run_threshold)));
            self
        }
    }

    #[async_trait::async_trait]
    impl TEventProcessorRunner for RecordingRunner {
        fn shutdown_rx(&self) -> Receiver<bool> {
            self.shutdown_rx.clone()
        }

        async fn build(&self, hs_id: &str) -> Result<Arc<dyn TEventProcessor>, DynError> {
            self.built.lock().await.push(hs_id.to_string());
            let processor = self.processor.clone().ok_or("not built in this test")?;
            Ok(processor)
        }

        async fn pre_run(&self) -> Result<Vec<String>, DynError> {
            Ok(self.hs_ids.clone())
        }
    }

    /// Back-to-back ticks, as the periodic task runs them, never run one homeserver twice at
    /// once, even when its run is slow: the tick waits for the run to end.
    #[tokio::test(start_paused = true)]
    async fn a_homeserver_never_runs_twice_at_once() {
        let runner = RecordingRunner::new(&["hs1"])
            .with_processors_taking(Duration::from_millis(300), Duration::from_millis(50));

        let ProcessedStats(first) = runner.run().await.unwrap();
        let ProcessedStats(second) = runner.run().await.unwrap();

        let processor = runner.processor.as_ref().expect("set above");
        assert_eq!(processor.peak(), 1, "two runs of hs1 were going at once");
        assert_eq!(
            first.count_ok() + second.count_ok(),
            2,
            "both runs finished"
        );
    }

    /// The warning is the only sign of a run that never returns, so it repeats after every
    /// threshold, with how long the run has been going.
    #[tokio::test(start_paused = true)]
    #[tracing_test::traced_test]
    async fn a_slow_run_is_logged_at_every_threshold() {
        let processor = Arc::new(SlowProcessor::new(
            Duration::from_secs(250),
            Duration::from_secs(60),
        ));

        processor.run().await.unwrap();

        logs_assert(|lines| {
            for secs in [180, 240] {
                let field = format!("running_for_secs={secs}");
                if !lines
                    .iter()
                    .any(|line| line.contains(" WARN ") && line.contains(&field))
                {
                    return Err(format!("no WARN line with {field}"));
                }
            }
            Ok(())
        });
    }

    /// Pins a known limitation: the tick waits for every run, so a run that never returns
    /// holds up the homeservers after it for good. Bounding the calls a run makes fixes it.
    #[tokio::test(start_paused = true)]
    async fn a_run_that_never_returns_holds_up_the_homeservers_after_it() {
        let runner = RecordingRunner::new(&["hs1", "hs2"])
            .with_processors_taking(Duration::MAX, Duration::from_secs(60));

        let tick = tokio::time::timeout(Duration::from_secs(24 * 3600), runner.run()).await;

        assert!(tick.is_err(), "the tick ended");
        assert_eq!(*runner.built.lock().await, ["hs1"]);
    }
}
