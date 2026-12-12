use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Retained evaluation name used by top-level get and check APIs.
///
/// Use a string literal to avoid allocation for static names, `Arc<str>` to
/// reuse a shared allocation for names built at runtime, or `String` /
/// `Arc<String>` to retain owned names without copying string contents.
#[derive(Clone)]
pub enum StatsigName {
    /// String literal retained without allocation.
    Static(&'static str),
    /// Shared string slice retained through reference counting.
    SharedStr(Arc<str>),
    /// Shared owned string retained through reference counting.
    SharedString(Arc<String>),
}

impl StatsigName {
    /// Returns the retained evaluation name.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Static(name) => name,
            Self::SharedStr(name) => name,
            Self::SharedString(name) => name,
        }
    }
}

impl From<&'static str> for StatsigName {
    fn from(name: &'static str) -> Self {
        Self::Static(name)
    }
}

impl From<Arc<str>> for StatsigName {
    fn from(name: Arc<str>) -> Self {
        Self::SharedStr(name)
    }
}

impl From<Arc<String>> for StatsigName {
    fn from(name: Arc<String>) -> Self {
        Self::SharedString(name)
    }
}

impl From<String> for StatsigName {
    fn from(name: String) -> Self {
        Self::SharedString(Arc::new(name))
    }
}

impl AsRef<str> for StatsigName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Debug for StatsigName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("StatsigName")
            .field(&self.as_str())
            .finish()
    }
}

impl PartialEq for StatsigName {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for StatsigName {}

impl Hash for StatsigName {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}
