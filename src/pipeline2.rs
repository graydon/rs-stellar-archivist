pub use crate::pipeline::{Error, Operation, PipelineConfig};
pub(crate) use crate::pipeline::{FileTaskSource, BUCKET_LRU_CACHE_SIZE};
use crate::{
    history_format::{self, bucket_path, checkpoint_path, HistoryFileState},
    pipeline::PROGRESS_REPORTING_FREQUENCY,
    storage::ReaderResult,
};
use futures_util::{
    future::{join, join3, join_all},
    stream::{self},
    StreamExt,
};
use lru::LruCache;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::{
    io::AsyncReadExt,
    sync::Semaphore,
    task::{JoinError, JoinHandle},
};
use tracing::{debug, error, info};

pub struct Pipeline<Op: Operation> {
    operation: Op,
    config: PipelineConfig,
    source_op: crate::storage::StorageRef,
    bucket_lru: Mutex<LruCache<String, ()>>,
    io_permits: Semaphore,
    progress_tracker: AtomicUsize,
}

impl<Op: Operation> Pipeline<Op> {
    /// Create a new pipeline
    pub async fn new(operation: Op, config: PipelineConfig) -> Result<Self, Error> {
        let retry_config = crate::storage::HttpRetryConfig {
            max_retries: config.max_retries,
            initial_backoff_ms: config.initial_backoff_ms,
        };
        let source_op =
            crate::storage::StorageBackend::from_url(&config.source, Some(retry_config))
                .await
                .map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::Other,
                        format!(
                            "Failed to create storage backend for {}: {}",
                            config.source, e
                        ),
                    )
                })?;
        // Create LRU cache for bucket deduplication
        let bucket_lru = Mutex::new(LruCache::new(BUCKET_LRU_CACHE_SIZE.try_into().unwrap()));
        let io_permits = Semaphore::new(config.concurrency);
        Ok(Self {
            operation,
            config,
            source_op,
            bucket_lru,
            io_permits,
            progress_tracker: AtomicUsize::new(0),
        })
    }

    pub async fn run(self: Arc<Self>) -> Result<(), Error> {
        // Get checkpoint bounds from the operation
        let (lower_bound, upper_bound) = self
            .operation
            .get_checkpoint_bounds(&self.source_op)
            .await?;

        let total_count = history_format::count_checkpoints_in_range(lower_bound, upper_bound);
        if total_count == 0 {
            info!("No checkpoints to process");
            return Ok(());
        }

        // Form a (lazy) iterator that produces checkpoint-processing tasks.
        let cks = (lower_bound..=upper_bound)
            .step_by(history_format::CHECKPOINT_FREQUENCY as usize)
            .map(|ck| self.clone().process_checkpoint_task(ck));

        // Convert iter to async stream and await them all, concurrently
        // awaiting self.config.concurrency worth of them at a time.
        stream::iter(cks)
            .for_each_concurrent(self.config.concurrency, |jh| async {
                let _ = jh.await;
                let n = self.progress_tracker.fetch_add(1, Ordering::Relaxed) + 1;
                if n % PROGRESS_REPORTING_FREQUENCY == 0 || n == total_count {
                    info!("Progress: {}/{} checkpoints processed", n, total_count);
                }
            })
            .await;

        // Finalize operation with the highest checkpoint we processed
        self.operation.finalize(upper_bound).await?;

        Ok(())
    }

    fn process_checkpoint_task(self: Arc<Self>, checkpoint: u32) -> tokio::task::JoinHandle<()> {
        let s = self.clone();
        tokio::spawn(s.process_checkpoint(checkpoint))
    }

    async fn process_checkpoint(self: Arc<Self>, checkpoint: u32) {
        let hist = self.clone().process_history(checkpoint);
        let cats = join_all(["ledger", "transactions", "results"].map(|cat| {
            let path = checkpoint_path(cat, checkpoint);
            self.clone()
                .process_file_task(path, FileTaskSource::Storage { is_optional: false })
        }));
        // Optionally add SCP files
        if self.config.skip_optional {
            let _ = join(hist, cats).await;
        } else {
            let path = checkpoint_path("scp", checkpoint);
            let scp = self
                .clone()
                .process_file_task(path, FileTaskSource::Storage { is_optional: true });
            let _ = join3(hist, cats, scp).await;
        }
    }

    async fn process_history(self: Arc<Self>, checkpoint: u32) -> Result<(), Error> {
        let history_path = checkpoint_path("history", checkpoint);
        // Download the history file into a buffer. We'll need to process it to generate
        // file fetching work and also forward the buffer to the archival op.
        let mut reader = self.source_op.open_reader(&history_path).await?;
        let mut buffer = Vec::new();
        reader.read_to_end(&mut buffer).await?;
        let state: HistoryFileState =
            serde_json::from_slice(&buffer).map_err(|e| history_format::Error::InvalidJson {
                path: history_path.clone(),
                error: e.to_string(),
            })?;
        state.validate()?;

        let histfile = self
            .clone()
            .process_file_task(history_path, FileTaskSource::Buffered(buffer));
        let buckets = self.process_buckets(state);
        let _ = join(histfile, buckets).await;
        Ok(())
    }

    fn process_buckets(
        self: Arc<Self>,
        state: HistoryFileState,
    ) -> impl Future<Output = Vec<Result<(), JoinError>>> {
        let s = self.clone();
        let mut cache = self.bucket_lru.lock().unwrap();
        join_all(state.buckets().iter().cloned().filter_map(|bucket| {
            if cache.put(bucket.clone(), ()).is_none() {
                let bucket_path = bucket_path(&bucket).unwrap();
                let source = FileTaskSource::Storage { is_optional: false };
                Some(s.clone().process_file_task(bucket_path, source))
            } else {
                None
            }
        }))
    }

    fn process_file_task(self: Arc<Self>, path: String, source: FileTaskSource) -> JoinHandle<()> {
        let s = self.clone();
        tokio::spawn(s.process_file(path, source))
    }

    async fn process_file(self: Arc<Self>, path: String, source: FileTaskSource) {
        let _permit = self.io_permits.acquire().await.unwrap();
        // Get or create the reader based on the source
        let reader_result = match source {
            // Open a reader stream for the file from backend storage
            FileTaskSource::Storage { is_optional } => {
                match self.source_op.open_reader(&path).await {
                    Ok(reader) => ReaderResult::Ok(reader),
                    Err(e) => {
                        if is_optional {
                            debug!("Failed to get reader for optional {}: {}", path, e);
                        } else {
                            error!("Failed to get reader for {}: {}", path, e);
                        }
                        ReaderResult::Err(e.into())
                    }
                }
            }
            // Use already-buffered content
            FileTaskSource::Buffered(buffer) => {
                let reader =
                    Box::new(std::io::Cursor::new(buffer)) as crate::storage::BoxedAsyncRead;
                ReaderResult::Ok(reader)
            }
            // We tried to fetch this file earlier but failed, so just pass the
            // error to the op.
            FileTaskSource::Error(error) => ReaderResult::Err(error),
        };

        self.operation.process_object(&path, reader_result).await
    }
}
