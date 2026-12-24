use std::collections::VecDeque;

use crate::StatsigEvent;

/// A retained group of events that should be flushed together.
#[derive(Clone, Debug)]
pub(crate) struct EventBatch {
    id: u64,
    sequence_id: u64,
    events: Vec<StatsigEvent>,
    attempts: usize,
}

impl EventBatch {
    /// Returns the current queue-local batch ID.
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// Returns the events currently retained by this batch.
    pub(crate) fn events(&self) -> &[StatsigEvent] {
        &self.events
    }

    /// Consumes the batch and returns its events.
    pub(crate) fn into_events(self) -> Vec<StatsigEvent> {
        self.events
    }

    /// Returns the number of events in the batch.
    pub(crate) fn len(&self) -> usize {
        self.events.len()
    }

    /// Returns how many times this batch has been attempted.
    pub(crate) fn attempts(&self) -> usize {
        self.attempts
    }

    /// Records that this batch has been attempted once more.
    pub(crate) fn increment_attempts(&mut self) {
        self.attempts = self.attempts.saturating_add(1);
    }

    /// Assigns a new current ID while preserving the original ordering sequence.
    pub(crate) fn with_new_id(mut self, id: u64) -> Self {
        self.id = id;
        self
    }

    /// Returns the original batch ID used to preserve retry ordering.
    pub(crate) fn sequence_id(&self) -> u64 {
        self.sequence_id
    }

    /// Returns true when the batch is large enough to flush due to batch size.
    fn is_full(&self, batch_size: usize) -> bool {
        self.len() >= batch_size
    }

    /// Returns true when the batch has no events.
    fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Creates a batch with the given queue-local ID and retry count.
    fn new(id: u64, events: Vec<StatsigEvent>, attempts: usize) -> Self {
        Self {
            id,
            sequence_id: id,
            events,
            attempts,
        }
    }
}

#[cfg(test)]
impl EventBatch {
    pub(crate) fn new_for_test(events: Vec<StatsigEvent>) -> Self {
        Self::new(0, events, 0)
    }
}

/// Result of adding an event to the queue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AddEventResult {
    Pending,
    BatchCreated { dropped_event_count: usize },
}

/// In-memory queue that turns individual events into flushable batches.
#[derive(Debug)]
pub(crate) struct EventQueue {
    batch_size: usize,
    max_pending_batches: usize,
    next_batch_id: u64,
    pending_events: VecDeque<StatsigEvent>,
    pending_batches: VecDeque<EventBatch>,
}

impl EventQueue {
    /// Creates a queue, clamping batch and pending-batch limits to at least one.
    pub(crate) fn new(batch_size: usize, max_pending_batches: usize) -> Self {
        Self {
            batch_size: batch_size.max(1),
            max_pending_batches: max_pending_batches.max(1),
            next_batch_id: 1,
            pending_events: VecDeque::new(),
            pending_batches: VecDeque::new(),
        }
    }

    /// Adds one event and creates a batch when enough pending events have accumulated.
    pub(crate) fn add_event(&mut self, event: StatsigEvent) -> AddEventResult {
        self.pending_events.push_back(event);

        if self.pending_events.len() < self.batch_size {
            return AddEventResult::Pending;
        }

        let batch = self.take_pending_batch(self.batch_size);
        let dropped_event_count = self.push_batch(batch);

        AddEventResult::BatchCreated {
            dropped_event_count,
        }
    }

    /// Drops all pending events and returns the number of dropped events.
    pub(crate) fn clear(&mut self) -> usize {
        let dropped_event_count = self.pending_event_count();
        self.pending_events.clear();
        self.pending_batches.clear();
        dropped_event_count
    }

    /// Returns true when no individual events or batches are retained.
    pub(crate) fn is_empty(&self) -> bool {
        self.pending_events.is_empty() && self.pending_batches.is_empty()
    }

    /// Returns the number of retained events across pending events and batches.
    pub(crate) fn pending_event_count(&self) -> usize {
        self.pending_events.len()
            + self
                .pending_batches
                .iter()
                .map(EventBatch::len)
                .sum::<usize>()
    }

    /// Removes the oldest flushable batch.
    pub(crate) fn take_next_batch(&mut self) -> Option<EventBatch> {
        self.pending_batches.pop_front()
    }

    /// Returns true when at least one retained batch is full.
    pub(crate) fn contains_full_batch(&self) -> bool {
        self.pending_batches
            .iter()
            .any(|batch| batch.is_full(self.batch_size))
    }

    /// Rebuilds batches from retained events so partial retries can be flushed together.
    pub(crate) fn reconcile_batches(&mut self) -> usize {
        let mut reconciled_batches = VecDeque::new();
        let mut reconciled_pending_events = VecDeque::new();
        let mut reconciled_pending_attempts = 0;

        while let Some(batch) = self.pending_batches.pop_front() {
            if batch.is_full(self.batch_size) {
                reconciled_batches.push_back(batch);
            } else {
                reconciled_pending_attempts = reconciled_pending_attempts.max(batch.attempts());
                reconciled_pending_events.extend(batch.events);
            }
        }

        reconciled_pending_events.extend(std::mem::take(&mut self.pending_events));
        self.pending_batches = reconciled_batches;
        self.pending_events = reconciled_pending_events;

        let mut dropped_event_count = 0;
        while self.pending_events.len() >= self.batch_size {
            let batch =
                self.take_pending_batch_with_attempts(self.batch_size, reconciled_pending_attempts);
            dropped_event_count += self.push_batch(batch);
        }

        if !self.pending_events.is_empty() {
            let batch = self.take_pending_batch_with_attempts(
                self.pending_events.len(),
                reconciled_pending_attempts,
            );
            dropped_event_count += self.push_batch(batch);
        }

        dropped_event_count
    }

    /// Converts all retained events into batches and takes ownership of them.
    pub(crate) fn take_all_batches(&mut self) -> (VecDeque<EventBatch>, usize) {
        let dropped_event_count = self.reconcile_batches();
        (
            std::mem::take(&mut self.pending_batches),
            dropped_event_count,
        )
    }

    /// Takes all retained full batches while leaving partial batches queued.
    pub(crate) fn take_all_full_batches(&mut self) -> (VecDeque<EventBatch>, usize) {
        let dropped_event_count = self.reconcile_batches();
        let mut full_batches = VecDeque::new();
        let mut remaining_batches = VecDeque::new();

        while let Some(batch) = self.pending_batches.pop_front() {
            if batch.is_full(self.batch_size) {
                full_batches.push_back(batch);
            } else {
                remaining_batches.push_back(batch);
            }
        }

        self.pending_batches = remaining_batches;
        (full_batches, dropped_event_count)
    }

    /// Requeues a failed batch in sequence order and returns any queue-limit drops.
    pub(crate) fn requeue_failed_batch(&mut self, batch: EventBatch) -> Result<usize, EventBatch> {
        if batch.is_empty() {
            return Err(batch);
        }

        let batch_id = self.reserve_batch_id();
        let sequence_id = batch.sequence_id();
        let batch = batch.with_new_id(batch_id);
        let insert_index = self
            .pending_batches
            .iter()
            .position(|pending_batch| pending_batch.sequence_id() > batch.sequence_id())
            .unwrap_or(self.pending_batches.len());

        self.pending_batches.insert(insert_index, batch);
        self.trim_pending_batches_after_requeue(sequence_id)
    }

    /// Takes a new batch from pending individual events.
    fn take_pending_batch(&mut self, count: usize) -> EventBatch {
        self.take_pending_batch_with_attempts(count, 0)
    }

    /// Takes a new batch from pending individual events with an inherited attempt count.
    fn take_pending_batch_with_attempts(&mut self, count: usize, attempts: usize) -> EventBatch {
        let drain_count = count.min(self.pending_events.len());
        let events = self.pending_events.drain(..drain_count).collect();
        EventBatch::new(self.reserve_batch_id(), events, attempts)
    }

    /// Appends a non-empty batch, dropping oldest batches when the queue is full.
    fn push_batch(&mut self, batch: EventBatch) -> usize {
        if batch.is_empty() {
            return 0;
        }

        let mut dropped_event_count = 0;
        while self.pending_batches.len() >= self.max_pending_batches {
            if let Some(dropped_batch) = self.pending_batches.pop_front() {
                dropped_event_count += dropped_batch.len();
            }
        }

        self.pending_batches.push_back(batch);
        dropped_event_count
    }

    /// Trims the queue after a retry insert and reports if the inserted batch was dropped.
    fn trim_pending_batches_after_requeue(
        &mut self,
        sequence_id: u64,
    ) -> Result<usize, EventBatch> {
        let mut dropped_event_count = 0;

        while self.pending_batches.len() > self.max_pending_batches {
            let dropped_batch = match self.pending_batches.pop_front() {
                Some(batch) => batch,
                None => break,
            };

            dropped_event_count += dropped_batch.len();
            if dropped_batch.sequence_id() == sequence_id {
                return Err(dropped_batch);
            }
        }

        Ok(dropped_event_count)
    }

    /// Reserves the next queue-local batch ID.
    fn reserve_batch_id(&mut self) -> u64 {
        let id = self.next_batch_id;
        self.next_batch_id = self.next_batch_id.saturating_add(1);
        id
    }
}
