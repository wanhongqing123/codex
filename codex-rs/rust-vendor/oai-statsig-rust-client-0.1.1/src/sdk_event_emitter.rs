use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use ahash::AHashMap;
use arc_swap::ArcSwap;
use serde_json::{Map, Value};

use crate::evaluations::evaluations_store::{ClientState, EvaluationLookup};
use crate::evaluations::evaluations_update::EvaluationsUpdateTrigger;
use crate::evaluations::init_response::{
    DynamicConfigEvaluation, FeatureGateEvaluation, LayerEvaluation,
};
use crate::evaluations::source_info::EvaluationsSource;
use crate::internal::error_observer::sdk_error_unassigned;
use crate::statsig_name::StatsigName;
use crate::user::StatsigUser;

type SdkEventListener = dyn for<'event> Fn(&SdkEvent<'event>) + Send + Sync + 'static;

#[derive(Clone)]
struct Listener {
    id: u64,
    callback: Arc<SdkEventListener>,
}

#[derive(Clone, Default)]
struct ListenerRegistry {
    listeners: AHashMap<SdkEventName, Vec<Listener>>,
}

impl ListenerRegistry {
    fn has_any_listeners_for(&self, event: SdkEventName) -> bool {
        self.listeners.contains_key(&SdkEventName::All) || self.listeners.contains_key(&event)
    }
}

fn empty_config_values() -> &'static Map<String, Value> {
    static EMPTY_CONFIG_VALUES: LazyLock<Map<String, Value>> = LazyLock::new(Map::new);

    &EMPTY_CONFIG_VALUES
}

/// Manage SDK event subscriptions for a [`crate::StatsigClient`].
#[derive(Clone)]
pub struct StatsigClientEmitter {
    listeners: Arc<ArcSwap<ListenerRegistry>>,
    next_listener_id: Arc<AtomicU64>,
}

impl Default for StatsigClientEmitter {
    fn default() -> Self {
        Self {
            listeners: Arc::new(ArcSwap::from_pointee(ListenerRegistry::default())),
            next_listener_id: Arc::new(AtomicU64::new(1)),
        }
    }
}

/// Event kinds accepted by [`crate::StatsigClientEmitter::subscribe`].
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum SdkEventName {
    /// Receives every emitted SDK event.
    All,
    /// Fired when a feature gate is evaluated through the client.
    GateEvaluated,
    /// Fired when a dynamic config is evaluated through the client.
    DynamicConfigEvaluated,
    /// Fired when an experiment is evaluated through the client.
    ExperimentEvaluated,
    /// Fired when a layer is evaluated through the client.
    LayerEvaluated,
    /// Fired when the client's current user changes.
    UserUpdated,
    /// Fired when the client's in-memory evaluation values are replaced.
    ValuesUpdated,
    /// Fired immediately before the client starts shutting down.
    PreShutdown,
}

impl SdkEventName {
    /// Returns the stable string name for this event kind.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::All => "*",
            Self::GateEvaluated => "gate_evaluated",
            Self::DynamicConfigEvaluated => "dynamic_config_evaluated",
            Self::ExperimentEvaluated => "experiment_evaluated",
            Self::LayerEvaluated => "layer_evaluated",
            Self::UserUpdated => "user_updated",
            Self::ValuesUpdated => "values_updated",
            Self::PreShutdown => "pre_shutdown",
        }
    }
}

/// Identifies where a freshly applied set of evaluation values came from.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SdkValueSource {
    /// Values were loaded from the initialize endpoint.
    Network,
    /// Values were loaded from a configured cache source.
    Cache,
    /// Values were loaded from a cluster leader's shared evaluation cache.
    ClusterLeader,
    /// Values were loaded from caller-provided initialize response bytes.
    Bootstrap,
    /// Values were loaded from a caller-defined source.
    Custom(&'static str),
}

impl SdkValueSource {
    pub(crate) fn from_evaluations_source(source: EvaluationsSource) -> Option<Self> {
        match source {
            EvaluationsSource::Network => Some(Self::Network),
            EvaluationsSource::NetworkNotModified => None,
            EvaluationsSource::Cache => Some(Self::Cache),
            EvaluationsSource::ClusterLeader => Some(Self::ClusterLeader),
            EvaluationsSource::Bootstrap => Some(Self::Bootstrap),
            EvaluationsSource::Custom(source) => Some(Self::Custom(source)),
            EvaluationsSource::NoValues => None,
            EvaluationsSource::Uninitialized => None,
        }
    }
}

/// Payload emitted by the Statsig Rust client for subscribed SDK events.
#[derive(Clone, Debug)]
pub enum SdkEvent<'a> {
    /// Fired after `check_gate` or `get_feature_gate` completes.
    GateEvaluated {
        /// Gate name that was requested.
        name: &'a str,
        /// Evaluated gate value.
        value: bool,
        /// Identifies the Statsig rule that produced this gate, when present.
        rule_id: Option<&'a str>,
        /// Identifies which user ID field Statsig used for this gate, when present.
        id_type: Option<&'a str>,
        /// Statsig-compatible evaluation reason.
        reason: &'a str,
        /// Epoch milliseconds when the backing evaluation payload was loaded, when present.
        received_at: Option<u64>,
        /// Latest config update time associated with the result, when present.
        lcut: Option<u64>,
    },
    /// Fired after `get_dynamic_config` completes.
    DynamicConfigEvaluated {
        /// Config name that was requested.
        name: &'a str,
        /// Evaluated config parameter map.
        value: &'a Map<String, Value>,
        /// Identifies the Statsig rule that produced this config, when present.
        rule_id: Option<&'a str>,
        /// Identifies which user ID field Statsig used for this config, when present.
        id_type: Option<&'a str>,
        /// Statsig-compatible evaluation reason.
        reason: &'a str,
        /// Epoch milliseconds when the backing evaluation payload was loaded, when present.
        received_at: Option<u64>,
        /// Latest config update time associated with the result, when present.
        lcut: Option<u64>,
    },
    /// Fired after `get_experiment` completes.
    ExperimentEvaluated {
        /// Experiment name that was requested.
        name: &'a str,
        /// Evaluated experiment parameter map.
        value: &'a Map<String, Value>,
        /// Assigned experiment group, when present.
        group_name: Option<&'a str>,
        /// Identifies the Statsig rule that assigned this experiment, when present.
        rule_id: Option<&'a str>,
        /// Identifies which user ID field Statsig used for this experiment, when present.
        id_type: Option<&'a str>,
        /// Statsig-compatible evaluation reason.
        reason: &'a str,
        /// Epoch milliseconds when the backing evaluation payload was loaded, when present.
        received_at: Option<u64>,
        /// Latest config update time associated with the result, when present.
        lcut: Option<u64>,
    },
    /// Fired after `get_layer` completes.
    LayerEvaluated {
        /// Layer name that was requested.
        name: &'a str,
        /// Evaluated layer parameter map.
        value: &'a Map<String, Value>,
        /// Assigned layer group, when present.
        group_name: Option<&'a str>,
        /// Identifies the Statsig rule that assigned this layer, when present.
        rule_id: Option<&'a str>,
        /// Identifies which user ID field Statsig used for this layer, when present.
        id_type: Option<&'a str>,
        /// Statsig-compatible evaluation reason.
        reason: &'a str,
        /// Epoch milliseconds when the backing evaluation payload was loaded, when present.
        received_at: Option<u64>,
        /// Latest config update time associated with the result, when present.
        lcut: Option<u64>,
    },
    /// Fired when the client's current user changes.
    UserUpdated {
        /// Trigger that caused the user swap.
        trigger: EvaluationsUpdateTrigger,
        /// New current user.
        user: &'a StatsigUser,
    },
    /// Fired when the client's evaluation values are replaced.
    ValuesUpdated {
        /// Trigger that caused the update.
        trigger: EvaluationsUpdateTrigger,
        /// Source of the applied values.
        source: SdkValueSource,
        /// User associated with the updated values.
        user: &'a StatsigUser,
    },
    /// Fired immediately before shutdown begins.
    PreShutdown,
}

impl<'a> PartialEq for SdkEvent<'a> {
    fn eq(&self, other: &Self) -> bool {
        if let (Some(left), Some(right)) = (self.evaluated_parts(), other.evaluated_parts()) {
            return left == right;
        }

        match (self, other) {
            (
                Self::UserUpdated {
                    trigger: left_trigger,
                    user: left_user,
                },
                Self::UserUpdated {
                    trigger: right_trigger,
                    user: right_user,
                },
            ) => left_trigger == right_trigger && left_user.is_exact_same_as(right_user),
            (
                Self::ValuesUpdated {
                    trigger: left_trigger,
                    source: left_source,
                    user: left_user,
                },
                Self::ValuesUpdated {
                    trigger: right_trigger,
                    source: right_source,
                    user: right_user,
                },
            ) => {
                left_trigger == right_trigger
                    && left_source == right_source
                    && left_user.is_exact_same_as(right_user)
            }
            (Self::PreShutdown, Self::PreShutdown) => true,
            _ => false,
        }
    }
}

impl SdkEvent<'_> {
    fn evaluated_parts(&self) -> Option<EvaluatedEventParts<'_>> {
        match self {
            Self::GateEvaluated {
                name,
                value,
                rule_id,
                id_type,
                reason,
                received_at,
                lcut,
            } => Some(EvaluatedEventParts::Gate {
                name,
                value: *value,
                rule_id: *rule_id,
                id_type: *id_type,
                reason,
                received_at: *received_at,
                lcut: *lcut,
            }),
            Self::DynamicConfigEvaluated {
                name,
                value,
                rule_id,
                id_type,
                reason,
                received_at,
                lcut,
            } => Some(EvaluatedEventParts::DynamicConfig {
                name,
                value,
                rule_id: *rule_id,
                id_type: *id_type,
                reason,
                received_at: *received_at,
                lcut: *lcut,
            }),
            Self::ExperimentEvaluated {
                name,
                value,
                group_name,
                rule_id,
                id_type,
                reason,
                received_at,
                lcut,
            } => Some(EvaluatedEventParts::Experiment {
                name,
                value,
                group_name: *group_name,
                rule_id: *rule_id,
                id_type: *id_type,
                reason,
                received_at: *received_at,
                lcut: *lcut,
            }),
            Self::LayerEvaluated {
                name,
                value,
                group_name,
                rule_id,
                id_type,
                reason,
                received_at,
                lcut,
            } => Some(EvaluatedEventParts::Layer {
                name,
                value,
                group_name: *group_name,
                rule_id: *rule_id,
                id_type: *id_type,
                reason,
                received_at: *received_at,
                lcut: *lcut,
            }),
            Self::UserUpdated { .. } | Self::ValuesUpdated { .. } | Self::PreShutdown => None,
        }
    }

    /// Returns the event kind for this payload.
    pub fn name(&self) -> SdkEventName {
        match self {
            Self::GateEvaluated { .. } => SdkEventName::GateEvaluated,
            Self::DynamicConfigEvaluated { .. } => SdkEventName::DynamicConfigEvaluated,
            Self::ExperimentEvaluated { .. } => SdkEventName::ExperimentEvaluated,
            Self::LayerEvaluated { .. } => SdkEventName::LayerEvaluated,
            Self::UserUpdated { .. } => SdkEventName::UserUpdated,
            Self::ValuesUpdated { .. } => SdkEventName::ValuesUpdated,
            Self::PreShutdown => SdkEventName::PreShutdown,
        }
    }
}

#[derive(PartialEq)]
enum EvaluatedEventParts<'a> {
    Gate {
        name: &'a str,
        value: bool,
        rule_id: Option<&'a str>,
        id_type: Option<&'a str>,
        reason: &'a str,
        received_at: Option<u64>,
        lcut: Option<u64>,
    },
    DynamicConfig {
        name: &'a str,
        value: &'a Map<String, Value>,
        rule_id: Option<&'a str>,
        id_type: Option<&'a str>,
        reason: &'a str,
        received_at: Option<u64>,
        lcut: Option<u64>,
    },
    Experiment {
        name: &'a str,
        value: &'a Map<String, Value>,
        group_name: Option<&'a str>,
        rule_id: Option<&'a str>,
        id_type: Option<&'a str>,
        reason: &'a str,
        received_at: Option<u64>,
        lcut: Option<u64>,
    },
    Layer {
        name: &'a str,
        value: &'a Map<String, Value>,
        group_name: Option<&'a str>,
        rule_id: Option<&'a str>,
        id_type: Option<&'a str>,
        reason: &'a str,
        received_at: Option<u64>,
        lcut: Option<u64>,
    },
}

/// Identifier returned by [`crate::StatsigClientEmitter::subscribe`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubscriptionId {
    id: u64,
    event: SdkEventName,
}

impl SubscriptionId {
    /// Returns the subscribed event kind.
    pub fn event(&self) -> SdkEventName {
        self.event
    }
}

impl StatsigClientEmitter {
    /// Subscribes a callback for the requested SDK event kind.
    ///
    /// Listeners run synchronously on the thread performing the SDK work, which
    /// may be the caller thread or the event logger worker thread. Keep handlers
    /// short and non-blocking.
    pub fn subscribe<F>(&self, event: SdkEventName, listener: F) -> SubscriptionId
    where
        F: for<'event> Fn(&SdkEvent<'event>) + Send + Sync + 'static,
    {
        let id = self.next_listener_id.fetch_add(1, Ordering::Relaxed);
        let callback: Arc<SdkEventListener> = Arc::new(listener);

        self.listeners.rcu(|current| {
            let mut next = (**current).clone();
            next.listeners.entry(event).or_default().push(Listener {
                id,
                callback: Arc::clone(&callback),
            });
            Arc::new(next)
        });

        SubscriptionId { id, event }
    }

    /// Removes all listeners for the requested SDK event kind.
    pub fn unsubscribe(&self, event: SdkEventName) {
        self.listeners.rcu(|current| {
            let mut next = (**current).clone();
            next.listeners.remove(&event);
            Arc::new(next)
        });
    }

    /// Removes a single SDK event subscription by identifier.
    pub fn unsubscribe_by_id(&self, subscription_id: &SubscriptionId) {
        self.listeners.rcu(|current| {
            let mut next = (**current).clone();
            if let Some(listeners) = next.listeners.get_mut(&subscription_id.event) {
                listeners.retain(|listener| listener.id != subscription_id.id);
                if listeners.is_empty() {
                    next.listeners.remove(&subscription_id.event);
                }
            }
            Arc::new(next)
        });
    }

    /// Removes every registered SDK event listener.
    pub fn unsubscribe_all(&self) {
        self.listeners.store(Arc::new(ListenerRegistry::default()));
    }

    pub(crate) fn try_emit_gate_evaluation(
        &self,
        name: &StatsigName,
        lookup: &EvaluationLookup<FeatureGateEvaluation>,
    ) {
        let evaluation = lookup.evaluation.as_ref();
        let details = &lookup.details;
        self.try_emit(SdkEvent::GateEvaluated {
            name: name.as_str(),
            value: evaluation.is_some_and(|evaluation| evaluation.value),
            rule_id: evaluation.and_then(|evaluation| evaluation.rule_id.as_deref()),
            id_type: evaluation.and_then(|evaluation| evaluation.id_type.as_deref()),
            reason: details.reason(),
            received_at: details.received_at(),
            lcut: details.lcut(),
        });
    }

    pub(crate) fn try_emit_dynamic_config_evaluation(
        &self,
        name: &StatsigName,
        lookup: &EvaluationLookup<DynamicConfigEvaluation>,
    ) {
        let evaluation = lookup.evaluation.as_ref();
        let details = &lookup.details;
        let value = match evaluation {
            Some(evaluation) => &evaluation.value,
            None => empty_config_values(),
        };
        self.try_emit(SdkEvent::DynamicConfigEvaluated {
            name: name.as_str(),
            value,
            rule_id: evaluation.and_then(|evaluation| evaluation.rule_id.as_deref()),
            id_type: evaluation.and_then(|evaluation| evaluation.id_type.as_deref()),
            reason: details.reason(),
            received_at: details.received_at(),
            lcut: details.lcut(),
        });
    }

    pub(crate) fn try_emit_experiment_evaluation(
        &self,
        name: &StatsigName,
        lookup: &EvaluationLookup<DynamicConfigEvaluation>,
    ) {
        let evaluation = lookup.evaluation.as_ref();
        let details = &lookup.details;
        let value = match evaluation {
            Some(evaluation) => &evaluation.value,
            None => empty_config_values(),
        };
        self.try_emit(SdkEvent::ExperimentEvaluated {
            name: name.as_str(),
            value,
            group_name: evaluation.and_then(|evaluation| evaluation.group_name.as_deref()),
            rule_id: evaluation.and_then(|evaluation| evaluation.rule_id.as_deref()),
            id_type: evaluation.and_then(|evaluation| evaluation.id_type.as_deref()),
            reason: details.reason(),
            received_at: details.received_at(),
            lcut: details.lcut(),
        });
    }

    pub(crate) fn try_emit_layer_evaluation(
        &self,
        name: &StatsigName,
        lookup: &EvaluationLookup<LayerEvaluation>,
    ) {
        let evaluation = lookup.evaluation.as_ref();
        let details = &lookup.details;
        let value = match evaluation {
            Some(evaluation) => &evaluation.value,
            None => empty_config_values(),
        };
        self.try_emit(SdkEvent::LayerEvaluated {
            name: name.as_str(),
            value,
            group_name: evaluation.and_then(|evaluation| evaluation.group_name.as_deref()),
            rule_id: evaluation.and_then(|evaluation| evaluation.rule_id.as_deref()),
            id_type: evaluation.and_then(|evaluation| evaluation.id_type.as_deref()),
            reason: details.reason(),
            received_at: details.received_at(),
            lcut: details.lcut(),
        });
    }

    fn try_emit(&self, event: SdkEvent<'_>) {
        let listeners = self.listeners.load();
        if !listeners.has_any_listeners_for(event.name()) {
            return;
        }

        self.emit_to_matching_listeners(&listeners, &event);
    }

    pub(crate) fn emit_pre_shutdown(&self) {
        let listeners = self.listeners.load();
        if !listeners.has_any_listeners_for(SdkEventName::PreShutdown) {
            return;
        }

        let event = SdkEvent::PreShutdown;
        self.emit_to_matching_listeners(&listeners, &event);
    }

    pub(crate) fn emit_state_updated(
        &self,
        previous: &ClientState,
        next: &ClientState,
        trigger: EvaluationsUpdateTrigger,
        source: Option<EvaluationsSource>,
    ) {
        let listeners = self.listeners.load();

        if !previous.user.is_exact_same_as(next.user.as_ref())
            && listeners.has_any_listeners_for(SdkEventName::UserUpdated)
        {
            let event = SdkEvent::UserUpdated {
                trigger,
                user: next.user.inner(),
            };
            self.emit_to_matching_listeners(&listeners, &event);
        }

        let Some(source) = source.and_then(SdkValueSource::from_evaluations_source) else {
            return;
        };

        if Arc::ptr_eq(&previous.snapshot, &next.snapshot)
            || !listeners.has_any_listeners_for(SdkEventName::ValuesUpdated)
        {
            return;
        }

        let event = SdkEvent::ValuesUpdated {
            trigger,
            source,
            user: next.user.inner(),
        };
        self.emit_to_matching_listeners(&listeners, &event);
    }

    fn emit_to_matching_listeners(&self, listeners: &ListenerRegistry, event: &SdkEvent<'_>) {
        self.emit_to_listeners(event, listeners.listeners.get(&SdkEventName::All));
        self.emit_to_listeners(event, listeners.listeners.get(&event.name()));
    }

    fn emit_to_listeners(&self, event: &SdkEvent<'_>, listeners: Option<&Vec<Listener>>) {
        let Some(listeners) = listeners else {
            return;
        };

        for listener in listeners {
            let callback = Arc::clone(&listener.callback);
            if catch_unwind(AssertUnwindSafe(|| callback(event))).is_err() {
                sdk_error_unassigned!(
                    event = event.name().as_str(),
                    "Statsig SDK event listener panicked"
                );
            }
        }
    }
}
