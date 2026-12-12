use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use ahash::AHashMap;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tracing::debug;

use crate::StatsigEvent;
use crate::evaluations::evaluations_store::EvaluationLookup;
use crate::evaluations::init_response::{
    DynamicConfigEvaluation, FeatureGateEvaluation, LayerEvaluation,
};
use crate::event::{ExposureTrigger, current_time_ms};
use crate::internal::error_observer::sdk_error_unassigned;
use crate::options::StatsigOptions;
use crate::statsig_name::StatsigName;
use crate::user_internal::StatsigUserInternal;

/// Exposure waiting for the next event flush.
pub(crate) enum PendingExpo {
    Gate {
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<FeatureGateEvaluation>,
        trigger: ExposureTrigger,
        time_ms: u64,
    },
    DynamicConfig {
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
        time_ms: u64,
    },
    Experiment {
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
        time_ms: u64,
    },
    LayerParam {
        user: Arc<StatsigUserInternal>,
        name: StatsigName,
        lookup: EvaluationLookup<LayerEvaluation>,
        trigger: ExposureTrigger,
        time_ms: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ExpoRecordResult {
    Recorded,
    AlreadyPending,
    NonExposureCheckRecorded,
    CapacityLimited,
    Disabled,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct LayerParamExposureKey {
    layer_name: StatsigName,
    parameter_name: StatsigName,
}

impl LayerParamExposureKey {
    fn new(layer_name: StatsigName, parameter_name: StatsigName) -> Self {
        Self {
            layer_name,
            parameter_name,
        }
    }
}

#[derive(Default)]
struct PendingExposures {
    feature_gates: DashMap<StatsigName, PendingExpo>,
    dynamic_configs: DashMap<StatsigName, PendingExpo>,
    layer_configs: DashMap<LayerParamExposureKey, PendingExpo>,
}

/// Shared pending exposure state written by client calls and drained by flushes.
pub(crate) struct PendingExposureStore {
    enabled: bool,
    max_pending_entries: AtomicUsize,
    pending_exposures: PendingExposures,
    custom_events: DashMap<u64, StatsigEvent>,
    non_exposure_checks: DashMap<StatsigName, AtomicUsize>,
    pending_entry_count: AtomicUsize,
    pending_exposure_count: AtomicUsize,
    pending_custom_event_count: AtomicUsize,
    pending_non_exposure_check_count: AtomicUsize,
    next_custom_event_id: AtomicU64,
    wake_pending: AtomicBool,
}

impl PendingExposureStore {
    /// Creates shared pending exposure state.
    pub(crate) fn new(enabled: bool, max_pending_entries: usize) -> Self {
        Self {
            enabled,
            max_pending_entries: AtomicUsize::new(max_pending_entries.max(1)),
            pending_exposures: PendingExposures::default(),
            custom_events: DashMap::new(),
            non_exposure_checks: DashMap::new(),
            pending_entry_count: AtomicUsize::new(0),
            pending_exposure_count: AtomicUsize::new(0),
            pending_custom_event_count: AtomicUsize::new(0),
            pending_non_exposure_check_count: AtomicUsize::new(0),
            next_custom_event_id: AtomicU64::new(1),
            wake_pending: AtomicBool::new(false),
        }
    }

    /// Creates shared pending exposure state with the smaller pre-initialization cap.
    pub(crate) fn new_pre_start_for_options(options: &StatsigOptions) -> Self {
        Self::new(
            !options.disable_all_logging,
            pre_start_max_pending_entries_for_options(options),
        )
    }

    /// Raises the pending event cap to the normal event logger capacity.
    pub(crate) fn promote_capacity_for_options(&self, options: &StatsigOptions) {
        self.max_pending_entries
            .store(max_pending_entries_for_options(options), Ordering::Release);
    }

    /// Records a custom or diagnostics event in the shared pending event store.
    pub(crate) fn insert_custom_event(&self, event: StatsigEvent) -> bool {
        if !self.enabled {
            return false;
        }

        if !self.try_reserve_custom_event_entry() {
            return false;
        }

        debug!(event_name = event.event_name(), "queued Statsig event");

        let event_id = self.next_custom_event_id.fetch_add(1, Ordering::AcqRel);
        self.custom_events.insert(event_id, event);
        self.pending_custom_event_count
            .fetch_add(1, Ordering::AcqRel);
        true
    }

    /// Records a gate exposure or non-exposed check according to evaluation options.
    pub(crate) fn try_record_gate_expo(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<FeatureGateEvaluation>,
        trigger: ExposureTrigger,
    ) -> ExpoRecordResult {
        if !self.enabled {
            return ExpoRecordResult::Disabled;
        }

        if !trigger.should_record_exposure() {
            return self.insert_non_exposure_check(name);
        }

        self.insert_gate_expo(user, name, lookup, trigger)
    }

    /// Records a dynamic config exposure or non-exposed check according to evaluation options.
    pub(crate) fn try_record_dynamic_config_expo(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
    ) -> ExpoRecordResult {
        if !self.enabled {
            return ExpoRecordResult::Disabled;
        }

        if !trigger.should_record_exposure() {
            return self.insert_non_exposure_check(name);
        }

        self.insert_dynamic_config_expo(user, name, lookup, trigger)
    }

    /// Records an experiment exposure or non-exposed check according to evaluation options.
    pub(crate) fn try_record_experiment_expo(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
    ) -> ExpoRecordResult {
        if !self.enabled {
            return ExpoRecordResult::Disabled;
        }

        if !trigger.should_record_exposure() {
            return self.insert_non_exposure_check(name);
        }

        self.insert_experiment_expo(user, name, lookup, trigger)
    }

    /// Records a layer parameter exposure when layer parameter exposure logging is enabled.
    pub(crate) fn try_record_layer_param_expo(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<LayerEvaluation>,
        parameter_name: &StatsigName,
        trigger: ExposureTrigger,
    ) -> ExpoRecordResult {
        if !self.enabled {
            return ExpoRecordResult::Disabled;
        }

        if !trigger.should_record_exposure() {
            return ExpoRecordResult::Disabled;
        }

        self.insert_layer_param_expo(user, name, lookup, parameter_name, trigger)
    }

    /// Records a non-exposed check by evaluation name.
    pub(crate) fn try_record_non_exposure_check(&self, name: &StatsigName) -> ExpoRecordResult {
        if !self.enabled {
            return ExpoRecordResult::Disabled;
        }

        self.insert_non_exposure_check(name)
    }

    /// Returns the number of events that would be created by draining this store.
    pub(crate) fn pending_event_count(&self) -> usize {
        self.pending_custom_event_count.load(Ordering::Acquire)
            + self.pending_exposure_count.load(Ordering::Acquire)
            + usize::from(
                self.pending_non_exposure_check_count
                    .load(Ordering::Acquire)
                    > 0,
            )
    }

    /// Returns true when the store has no pending exposure or non-exposed state.
    pub(crate) fn is_empty(&self) -> bool {
        self.pending_entry_count.load(Ordering::Acquire) == 0
    }

    /// Drops all pending exposure and non-exposed state.
    pub(crate) fn clear(&self) {
        self.custom_events.clear();
        self.pending_exposures.feature_gates.clear();
        self.pending_exposures.dynamic_configs.clear();
        self.pending_exposures.layer_configs.clear();
        self.non_exposure_checks.clear();
        self.pending_entry_count.store(0, Ordering::Release);
        self.pending_custom_event_count.store(0, Ordering::Release);
        self.pending_exposure_count.store(0, Ordering::Release);
        self.pending_non_exposure_check_count
            .store(0, Ordering::Release);
        self.wake_pending.store(false, Ordering::Release);
    }

    /// Returns true once while pending events are at or above the batch-size threshold.
    pub(crate) fn should_wake_worker(&self, batch_size: usize) -> bool {
        if self.pending_event_count() < batch_size {
            return false;
        }

        !self.wake_pending.swap(true, Ordering::AcqRel)
    }

    /// Drains all pending exposure and non-exposed state into flushable events.
    pub(crate) fn drain_events(&self) -> Vec<StatsigEvent> {
        self.wake_pending.store(false, Ordering::Release);

        let mut events = Vec::new();
        let mut drained_exposure_count = 0;

        self.drain_custom_events(&mut events);
        self.drain_exposure_map(
            &self.pending_exposures.feature_gates,
            &mut events,
            &mut drained_exposure_count,
        );
        self.drain_exposure_map(
            &self.pending_exposures.dynamic_configs,
            &mut events,
            &mut drained_exposure_count,
        );
        self.drain_layer_exposure_map(&mut events, &mut drained_exposure_count);

        if drained_exposure_count > 0 {
            self.pending_exposure_count
                .fetch_sub(drained_exposure_count, Ordering::AcqRel);
            self.release_pending_entries(drained_exposure_count);
        }

        let non_exposure_checks = self.drain_non_exposure_checks();
        if !non_exposure_checks.is_empty() {
            events.push(StatsigEvent::non_exposed_checks(non_exposure_checks));
        }

        events
    }

    fn drain_custom_events(&self, events: &mut Vec<StatsigEvent>) {
        let mut event_ids = self
            .custom_events
            .iter()
            .map(|entry| *entry.key())
            .collect::<Vec<_>>();
        event_ids.sort_unstable();

        let mut drained_event_count = 0;
        for event_id in event_ids {
            let Some((_, event)) = self.custom_events.remove(&event_id) else {
                continue;
            };

            drained_event_count += 1;
            events.push(event);
        }

        if drained_event_count > 0 {
            self.pending_custom_event_count
                .fetch_sub(drained_event_count, Ordering::AcqRel);
            self.release_pending_entries(drained_event_count);
        }
    }

    fn insert_exposure<K>(
        &self,
        map: &DashMap<K, PendingExpo>,
        key: &K,
        make_pending: impl FnOnce() -> PendingExpo,
    ) -> ExpoRecordResult
    where
        K: Clone + Eq + Hash,
    {
        if map.contains_key(key) {
            return ExpoRecordResult::AlreadyPending;
        }

        match map.entry(key.clone()) {
            Entry::Occupied(_) => ExpoRecordResult::AlreadyPending,
            Entry::Vacant(entry) => {
                if !self.try_reserve_pending_entry("exposure") {
                    return ExpoRecordResult::CapacityLimited;
                }

                entry.insert(make_pending());
                self.pending_exposure_count.fetch_add(1, Ordering::AcqRel);
                ExpoRecordResult::Recorded
            }
        }
    }

    fn insert_gate_expo(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<FeatureGateEvaluation>,
        trigger: ExposureTrigger,
    ) -> ExpoRecordResult {
        self.insert_exposure(&self.pending_exposures.feature_gates, name, || {
            PendingExpo::Gate {
                user: Arc::clone(user),
                name: name.clone(),
                lookup: lookup.clone(),
                trigger,
                time_ms: current_time_ms(),
            }
        })
    }

    fn insert_dynamic_config_expo(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
    ) -> ExpoRecordResult {
        self.insert_exposure(&self.pending_exposures.dynamic_configs, name, || {
            PendingExpo::DynamicConfig {
                user: Arc::clone(user),
                name: name.clone(),
                lookup: lookup.clone(),
                trigger,
                time_ms: current_time_ms(),
            }
        })
    }

    fn insert_experiment_expo(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<DynamicConfigEvaluation>,
        trigger: ExposureTrigger,
    ) -> ExpoRecordResult {
        self.insert_exposure(&self.pending_exposures.dynamic_configs, name, || {
            PendingExpo::Experiment {
                user: Arc::clone(user),
                name: name.clone(),
                lookup: lookup.clone(),
                trigger,
                time_ms: current_time_ms(),
            }
        })
    }

    fn insert_layer_param_expo(
        &self,
        user: &Arc<StatsigUserInternal>,
        name: &StatsigName,
        lookup: &EvaluationLookup<LayerEvaluation>,
        parameter_name: &StatsigName,
        trigger: ExposureTrigger,
    ) -> ExpoRecordResult {
        self.insert_exposure(
            &self.pending_exposures.layer_configs,
            &LayerParamExposureKey::new(name.clone(), parameter_name.clone()),
            || PendingExpo::LayerParam {
                user: Arc::clone(user),
                name: name.clone(),
                lookup: lookup.clone(),
                trigger,
                time_ms: current_time_ms(),
            },
        )
    }

    fn insert_non_exposure_check(&self, name: &StatsigName) -> ExpoRecordResult {
        if let Some(count) = self.non_exposure_checks.get(name) {
            count.fetch_add(1, Ordering::AcqRel);
            return ExpoRecordResult::NonExposureCheckRecorded;
        }

        match self.non_exposure_checks.entry(name.clone()) {
            Entry::Occupied(entry) => {
                entry.get().fetch_add(1, Ordering::AcqRel);
                ExpoRecordResult::NonExposureCheckRecorded
            }
            Entry::Vacant(entry) => {
                if !self.try_reserve_pending_entry("non_exposure_check") {
                    return ExpoRecordResult::CapacityLimited;
                }

                entry.insert(AtomicUsize::new(1));
                self.pending_non_exposure_check_count
                    .fetch_add(1, Ordering::AcqRel);
                ExpoRecordResult::NonExposureCheckRecorded
            }
        }
    }

    fn drain_exposure_map<K>(
        &self,
        map: &DashMap<K, PendingExpo>,
        events: &mut Vec<StatsigEvent>,
        drained_exposure_count: &mut usize,
    ) where
        K: Clone + Eq + Hash,
    {
        let names = map
            .iter()
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();

        for name in names {
            let Some((_, pending)) = map.remove(&name) else {
                continue;
            };

            *drained_exposure_count += 1;
            match pending {
                PendingExpo::Gate {
                    user,
                    name,
                    lookup,
                    trigger,
                    time_ms,
                } => {
                    events.push(StatsigEvent::from_gate_exposure(
                        user, name, lookup, trigger, time_ms,
                    ));
                }
                PendingExpo::DynamicConfig {
                    user,
                    name,
                    lookup,
                    trigger,
                    time_ms,
                } => {
                    events.push(StatsigEvent::from_dynamic_config_exposure(
                        user, name, lookup, trigger, time_ms,
                    ));
                }
                PendingExpo::Experiment {
                    user,
                    name,
                    lookup,
                    trigger,
                    time_ms,
                } => {
                    events.push(StatsigEvent::from_experiment_exposure(
                        user, name, lookup, trigger, time_ms,
                    ));
                }
                PendingExpo::LayerParam { .. } => {}
            }
        }
    }

    fn drain_layer_exposure_map(
        &self,
        events: &mut Vec<StatsigEvent>,
        drained_exposure_count: &mut usize,
    ) {
        let keys = self
            .pending_exposures
            .layer_configs
            .iter()
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();

        for key in keys {
            let Some((key, pending)) = self.pending_exposures.layer_configs.remove(&key) else {
                continue;
            };

            *drained_exposure_count += 1;
            let PendingExpo::LayerParam {
                user,
                name,
                lookup,
                trigger,
                time_ms,
            } = pending
            else {
                continue;
            };

            events.push(StatsigEvent::from_layer_parameter_exposure(
                user,
                name,
                lookup,
                key.parameter_name,
                trigger,
                time_ms,
            ));
        }
    }

    fn drain_non_exposure_checks(&self) -> AHashMap<StatsigName, usize> {
        let names = self
            .non_exposure_checks
            .iter()
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        let mut checks = AHashMap::new();

        for name in names {
            if let Some((name, count)) = self.non_exposure_checks.remove(&name) {
                checks.insert(name, count.into_inner());
            }
        }

        let drained_check_count = checks.len();
        if drained_check_count > 0 {
            self.pending_non_exposure_check_count
                .fetch_sub(drained_check_count, Ordering::AcqRel);
            self.release_pending_entries(drained_check_count);
        }

        checks
    }

    fn try_reserve_pending_entry(&self, entry_kind: &'static str) -> bool {
        loop {
            let current = self.pending_entry_count.load(Ordering::Acquire);
            let max_pending_entries = self.max_pending_entries.load(Ordering::Acquire);
            if current >= max_pending_entries {
                sdk_error_unassigned!(
                    entry_kind,
                    pending_entry_count = current,
                    max_pending_entries,
                    "Statsig pending event store limit reached; dropping pending event"
                );
                return false;
            }

            if self
                .pending_entry_count
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    fn try_reserve_custom_event_entry(&self) -> bool {
        if self.try_reserve_pending_entry("custom_event") {
            return true;
        }

        if !self.drop_oldest_custom_event_for_capacity() {
            return false;
        }

        self.try_reserve_pending_entry("custom_event")
    }

    fn drop_oldest_custom_event_for_capacity(&self) -> bool {
        let oldest_event_id = self.custom_events.iter().map(|entry| *entry.key()).min();
        let Some(event_id) = oldest_event_id else {
            return false;
        };

        if self.custom_events.remove(&event_id).is_none() {
            return false;
        }

        self.pending_custom_event_count
            .fetch_sub(1, Ordering::AcqRel);
        self.release_pending_entries(1);
        true
    }

    fn release_pending_entries(&self, count: usize) {
        self.pending_entry_count.fetch_sub(count, Ordering::AcqRel);
    }
}

#[cfg(test)]
impl PendingExposureStore {
    pub(crate) fn new_for_options(options: &StatsigOptions) -> Self {
        Self::new(
            !options.disable_all_logging,
            max_pending_entries_for_options(options),
        )
    }
}

fn pre_start_max_pending_entries_for_options(options: &StatsigOptions) -> usize {
    options.event_logging.batch_size.max(1)
}

fn max_pending_entries_for_options(options: &StatsigOptions) -> usize {
    options
        .event_logging
        .batch_size
        .max(1)
        .saturating_mul(options.event_logging.max_pending_batches.max(1))
}
