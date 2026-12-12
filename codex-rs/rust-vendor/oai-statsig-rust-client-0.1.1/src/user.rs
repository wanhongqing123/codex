use ahash::AHashMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Custom user attributes that participate in evaluation and may be logged.
pub type StatsigUserAttributes = AHashMap<String, StatsigUserValue>;
/// Alternate stable identifiers for a Statsig user, such as account or device IDs.
pub type StatsigUserCustomIds = AHashMap<String, String>;
/// Metadata sent with logged events but not used for gate/config evaluation.
pub type StatsigUserAnalyticsOnlyMetadata = AHashMap<String, StatsigUserAnalyticsValue>;

/// User identity and attributes used for Statsig evaluation.
///
/// Private attributes are sent to initialize requests for evaluation but are
/// intentionally omitted from event logging payloads.
#[serde_with::skip_serializing_none]
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsigUser {
    /// Primary stable identifier for the user.
    #[serde(rename = "userID")]
    pub user_id: Option<String>,
    /// Alternate stable identifiers used by Statsig targeting.
    #[serde(rename = "customIDs")]
    pub custom_ids: Option<StatsigUserCustomIds>,
    /// Email address available for targeting and event logging.
    pub email: Option<String>,
    /// IP address available for targeting and event logging.
    pub ip: Option<String>,
    /// User agent available for targeting and event logging.
    pub user_agent: Option<String>,
    /// Country code or country value available for targeting and event logging.
    pub country: Option<String>,
    /// Locale available for targeting and event logging.
    pub locale: Option<String>,
    /// Application version available for targeting and event logging.
    pub app_version: Option<String>,
    /// Custom attributes available for targeting and event logging.
    pub custom: Option<StatsigUserAttributes>,
    /// Custom attributes available for targeting but omitted from event logging.
    pub private_attributes: Option<StatsigUserPrivateAttributes>,
    /// Metadata attached only to event logging payloads.
    pub analytics_only_metadata: Option<StatsigUserAnalyticsOnlyMetadata>,
}

impl StatsigUser {
    /// Creates a user with only a primary user ID set.
    pub fn new(user_id: impl Into<String>) -> Self {
        Self {
            user_id: Some(user_id.into()),
            ..Self::default()
        }
    }

    /// Replaces the primary user ID.
    pub fn with_user_id(mut self, user_id: impl Into<String>) -> Self {
        self.user_id = Some(user_id.into());
        self
    }

    /// Adds or replaces one custom ID while preserving existing custom IDs.
    pub fn with_custom_id(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.custom_ids
            .get_or_insert_with(AHashMap::new)
            .insert(key.into(), value.into());
        self
    }

    /// Replaces all custom IDs with the provided entries.
    pub fn with_custom_ids<I, K, V>(mut self, custom_ids: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.custom_ids = Some(
            custom_ids
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        );
        self
    }

    /// Sets the email field used in evaluation and event logging payloads.
    pub fn with_email(mut self, email: impl Into<String>) -> Self {
        self.email = Some(email.into());
        self
    }

    /// Sets the IP field used in evaluation and event logging payloads.
    pub fn with_ip(mut self, ip: impl Into<String>) -> Self {
        self.ip = Some(ip.into());
        self
    }

    /// Sets the user-agent field used in evaluation and event logging payloads.
    pub fn with_user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = Some(user_agent.into());
        self
    }

    /// Sets the country field used in evaluation and event logging payloads.
    pub fn with_country(mut self, country: impl Into<String>) -> Self {
        self.country = Some(country.into());
        self
    }

    /// Sets the locale field used in evaluation and event logging payloads.
    pub fn with_locale(mut self, locale: impl Into<String>) -> Self {
        self.locale = Some(locale.into());
        self
    }

    /// Sets the app version field used in evaluation and event logging payloads.
    pub fn with_app_version(mut self, app_version: impl Into<String>) -> Self {
        self.app_version = Some(app_version.into());
        self
    }

    /// Adds or replaces one custom attribute while preserving existing attributes.
    pub fn with_custom(
        mut self,
        key: impl Into<String>,
        value: impl Into<StatsigUserValue>,
    ) -> Self {
        self.custom
            .get_or_insert_with(AHashMap::new)
            .insert(key.into(), value.into());
        self
    }

    /// Replaces all custom attributes with the provided entries.
    pub fn with_custom_attributes<I, K, V>(mut self, attributes: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<StatsigUserValue>,
    {
        self.custom = Some(
            attributes
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        );
        self
    }

    /// Adds or replaces one private attribute while preserving existing private attributes.
    ///
    /// If private attributes were previously set to JSON null, this replaces
    /// that null marker with an attribute map.
    pub fn with_private_attribute(
        mut self,
        key: impl Into<String>,
        value: impl Into<StatsigUserValue>,
    ) -> Self {
        let mut attributes = match self.private_attributes.take() {
            Some(StatsigUserPrivateAttributes::Attributes(attributes)) => attributes,
            Some(StatsigUserPrivateAttributes::Null) | None => AHashMap::new(),
        };
        attributes.insert(key.into(), value.into());
        self.private_attributes = Some(StatsigUserPrivateAttributes::Attributes(attributes));
        self
    }

    /// Replaces all private attributes with the provided entries.
    pub fn with_private_attributes<I, K, V>(mut self, attributes: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<StatsigUserValue>,
    {
        self.private_attributes = Some(StatsigUserPrivateAttributes::Attributes(
            attributes
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        ));
        self
    }

    /// Serializes private attributes as explicit JSON null.
    pub fn with_private_attributes_null(mut self) -> Self {
        self.private_attributes = Some(StatsigUserPrivateAttributes::Null);
        self
    }

    /// Adds or replaces one analytics-only metadata entry.
    pub fn with_analytics_only_metadata(
        mut self,
        key: impl Into<String>,
        value: impl Into<StatsigUserAnalyticsValue>,
    ) -> Self {
        self.analytics_only_metadata
            .get_or_insert_with(AHashMap::new)
            .insert(key.into(), value.into());
        self
    }

    /// Replaces all analytics-only metadata entries.
    pub fn with_analytics_only_metadata_entries<I, K, V>(mut self, metadata: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<StatsigUserAnalyticsValue>,
    {
        self.analytics_only_metadata = Some(
            metadata
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        );
        self
    }

    /// Returns whether every user field is equal.
    pub fn is_exact_same_as(&self, other: &Self) -> bool {
        self == other
    }
}

/// JSON-compatible value for custom and private user attributes.
///
/// Strings, booleans, numeric primitives, string arrays, and null values are supported.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StatsigUserValue {
    value: Value,
}

impl StatsigUserValue {
    /// Creates an explicit JSON null attribute value.
    pub fn null() -> Self {
        Self { value: Value::Null }
    }
}

impl From<String> for StatsigUserValue {
    fn from(value: String) -> Self {
        Self {
            value: Value::String(value),
        }
    }
}

impl From<&str> for StatsigUserValue {
    fn from(value: &str) -> Self {
        Self::from(value.to_string())
    }
}

impl From<bool> for StatsigUserValue {
    fn from(value: bool) -> Self {
        Self {
            value: Value::from(value),
        }
    }
}

impl<T> From<Vec<T>> for StatsigUserValue
where
    T: Into<String>,
{
    fn from(values: Vec<T>) -> Self {
        Self {
            value: Value::Array(
                values
                    .into_iter()
                    .map(|value| Value::String(value.into()))
                    .collect(),
            ),
        }
    }
}

impl<T, const N: usize> From<[T; N]> for StatsigUserValue
where
    T: Into<String>,
{
    fn from(values: [T; N]) -> Self {
        Self::from(Vec::from(values))
    }
}

macro_rules! impl_numeric_statsig_user_value {
    ($value_ty:ty; $($number_ty:ty),* $(,)?) => {
        $(
            impl From<$number_ty> for $value_ty {
                fn from(value: $number_ty) -> Self {
                    Self {
                        value: Value::from(value),
                    }
                }
            }
        )*
    };
}

impl_numeric_statsig_user_value!(
    StatsigUserValue;
    f32, f64, i8, i16, i32, i64, isize, u8, u16, u32, u64, usize,
);

/// Private attributes used for evaluation but stripped from event payloads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StatsigUserPrivateAttributes {
    /// Map of private targeting attributes.
    Attributes(StatsigUserAttributes),
    /// Serialize private attributes as explicit JSON null.
    Null,
}

impl From<StatsigUserAttributes> for StatsigUserPrivateAttributes {
    fn from(attributes: StatsigUserAttributes) -> Self {
        Self::Attributes(attributes)
    }
}

/// JSON-compatible value for analytics-only metadata.
///
/// This mirrors the scalar user attribute conversions but is kept separate so
/// analytics-only metadata cannot be confused with targeting attributes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StatsigUserAnalyticsValue {
    value: Value,
}

impl From<String> for StatsigUserAnalyticsValue {
    fn from(value: String) -> Self {
        Self {
            value: Value::String(value),
        }
    }
}

impl From<&str> for StatsigUserAnalyticsValue {
    fn from(value: &str) -> Self {
        Self::from(value.to_string())
    }
}

impl From<bool> for StatsigUserAnalyticsValue {
    fn from(value: bool) -> Self {
        Self {
            value: Value::from(value),
        }
    }
}

impl_numeric_statsig_user_value!(
    StatsigUserAnalyticsValue;
    f32, f64, i8, i16, i32, i64, isize, u8, u16, u32, u64, usize,
);
