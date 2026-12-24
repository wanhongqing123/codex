use std::sync::LazyLock;

use serde_json::{Map, Value};

pub(crate) type ConfigValues = Map<String, Value>;

pub(crate) fn empty_config_values() -> &'static ConfigValues {
    static EMPTY_CONFIG_VALUES: LazyLock<ConfigValues> = LazyLock::new(ConfigValues::new);

    &EMPTY_CONFIG_VALUES
}

pub(crate) fn deserialize_parameter_value<'a, T>(value: Option<&'a Value>) -> Option<T>
where
    T: serde::Deserialize<'a>,
{
    value.and_then(|value| T::deserialize(value).ok())
}

pub(crate) fn lookup_bool(value: Option<&Value>) -> Option<bool> {
    value.and_then(Value::as_bool)
}

pub(crate) fn lookup_u64(value: Option<&Value>) -> Option<u64> {
    value.and_then(Value::as_u64)
}

pub(crate) fn lookup_i64(value: Option<&Value>) -> Option<i64> {
    value.and_then(Value::as_i64)
}

pub(crate) fn lookup_f64(value: Option<&Value>) -> Option<f64> {
    value.and_then(Value::as_f64)
}

pub(crate) fn lookup_str(value: Option<&Value>) -> Option<&str> {
    value.and_then(Value::as_str)
}

pub(crate) fn lookup_array(value: Option<&Value>) -> Option<&[Value]> {
    value.and_then(Value::as_array).map(Vec::as_slice)
}

pub(crate) fn lookup_object(value: Option<&Value>) -> Option<&ConfigValues> {
    value.and_then(Value::as_object)
}

macro_rules! add_common_accessors {
    (
        name_doc: $name_doc:literal,
        rule_doc: $rule_doc:literal,
        id_type_doc: $id_type_doc:literal,
        details_doc: $details_doc:literal
        $(,)?
    ) => {
        #[doc = $name_doc]
        pub fn name(&self) -> &str {
            self.name.as_str()
        }

        #[doc = $rule_doc]
        pub fn rule_id(&self) -> Option<&str> {
            self.lookup
                .evaluation
                .as_ref()
                .and_then(|evaluation| evaluation.rule_id.as_deref())
        }

        #[doc = $id_type_doc]
        pub fn id_type(&self) -> Option<&str> {
            self.lookup
                .evaluation
                .as_ref()
                .and_then(|evaluation| evaluation.id_type.as_deref())
        }

        #[doc = $details_doc]
        pub fn details(&self) -> &super::evaluation_details::EvaluationDetails {
            &self.lookup.details
        }
    };
}

pub(crate) use add_common_accessors;

macro_rules! maybe_log_value_access {
    ($self:ident, $parameter_name:expr, None) => {};
    ($self:ident, $parameter_name:expr, Some($param_exposure_logger:ident)) => {
        $self.$param_exposure_logger($parameter_name);
    };
}

pub(crate) use maybe_log_value_access;

macro_rules! add_convenience_accessors {
    (
        value_accessor: $value_accessor:ident,
        logger: $logger_kind:ident $(($param_exposure_logger:ident))?,
        borrow_doc: $borrow_doc:literal
        $(,)?
    ) => {
        /// Deserializes a parameter into `T`.
        ///
        #[doc = $borrow_doc]
        pub fn get_typed<'a, T>(
            &'a self,
            parameter_name: impl Into<$crate::statsig_name::StatsigName>,
        ) -> Option<T>
        where
            T: ::serde::Deserialize<'a>,
        {
            self.lookup_parameter(
                parameter_name.into(),
                $crate::statsig_types::type_accessors::deserialize_parameter_value,
            )
        }

        /// Returns a boolean parameter when present and of the expected type.
        pub fn get_bool(
            &self,
            parameter_name: impl Into<$crate::statsig_name::StatsigName>,
        ) -> Option<bool> {
            self.lookup_parameter(
                parameter_name.into(),
                $crate::statsig_types::type_accessors::lookup_bool,
            )
        }

        /// Returns an unsigned integer parameter when present and of the expected type.
        pub fn get_u64(
            &self,
            parameter_name: impl Into<$crate::statsig_name::StatsigName>,
        ) -> Option<u64> {
            self.lookup_parameter(
                parameter_name.into(),
                $crate::statsig_types::type_accessors::lookup_u64,
            )
        }

        /// Returns a signed integer parameter when present and of the expected type.
        pub fn get_i64(
            &self,
            parameter_name: impl Into<$crate::statsig_name::StatsigName>,
        ) -> Option<i64> {
            self.lookup_parameter(
                parameter_name.into(),
                $crate::statsig_types::type_accessors::lookup_i64,
            )
        }

        /// Returns a floating-point parameter when present and of the expected type.
        pub fn get_f64(
            &self,
            parameter_name: impl Into<$crate::statsig_name::StatsigName>,
        ) -> Option<f64> {
            self.lookup_parameter(
                parameter_name.into(),
                $crate::statsig_types::type_accessors::lookup_f64,
            )
        }

        /// Returns a string parameter when present and of the expected type.
        pub fn get_str(
            &self,
            parameter_name: impl Into<$crate::statsig_name::StatsigName>,
        ) -> Option<&str> {
            self.lookup_parameter(
                parameter_name.into(),
                $crate::statsig_types::type_accessors::lookup_str,
            )
        }

        /// Returns an array parameter when present and of the expected type.
        pub fn get_array(
            &self,
            parameter_name: impl Into<$crate::statsig_name::StatsigName>,
        ) -> Option<&[Value]> {
            self.lookup_parameter(
                parameter_name.into(),
                $crate::statsig_types::type_accessors::lookup_array,
            )
        }

        /// Returns an object parameter when present and of the expected type.
        pub fn get_object(
            &self,
            parameter_name: impl Into<$crate::statsig_name::StatsigName>,
        ) -> Option<&ConfigValues> {
            self.lookup_parameter(
                parameter_name.into(),
                $crate::statsig_types::type_accessors::lookup_object,
            )
        }

        fn lookup_parameter<'a, T>(
            &'a self,
            parameter_name: $crate::statsig_name::StatsigName,
            lookup: impl FnOnce(Option<&'a Value>) -> Option<T>,
        ) -> Option<T> {
            let value = lookup(self.$value_accessor().get(parameter_name.as_str()))?;
            $crate::statsig_types::type_accessors::maybe_log_value_access!(
                self,
                &parameter_name,
                $logger_kind $(($param_exposure_logger))?
            );
            Some(value)
        }
    };
}

pub(crate) use add_convenience_accessors;
