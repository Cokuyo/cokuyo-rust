//! Values, and how a program names a variable.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::wire::{self, Reason};

macro_rules! reference {
    ($(#[$doc:meta])* $name:ident, $what:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        pub enum $name {
            /// Its id, which never changes.
            Id(u64),
            /// Its path, such as `/north/line1`.
            Path(Arc<str>),
        }

        impl $name {
            /// The id, when it is named by it.
            pub fn id(&self) -> Option<u64> {
                match self {
                    Self::Id(id) => Some(*id),
                    Self::Path(_) => None,
                }
            }

            /// The path, when it is named by it.
            pub fn path(&self) -> Option<&str> {
                match self {
                    Self::Id(_) => None,
                    Self::Path(path) => Some(path),
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    Self::Id(id) => write!(formatter, "{} {id}", $what),
                    Self::Path(path) => formatter.write_str(path),
                }
            }
        }

        impl From<u64> for $name {
            fn from(id: u64) -> Self {
                Self::Id(id)
            }
        }

        impl From<&str> for $name {
            fn from(path: &str) -> Self {
                Self::Path(path.into())
            }
        }

        impl From<String> for $name {
            fn from(path: String) -> Self {
                Self::Path(path.into())
            }
        }

        impl From<&String> for $name {
            fn from(path: &String) -> Self {
                Self::Path(path.as_str().into())
            }
        }

        impl From<&$name> for $name {
            fn from(named: &$name) -> Self {
                named.clone()
            }
        }
    };
}

reference!(
    /// A variable, as a program names it.
    VariableRef,
    "variable"
);
reference!(
    /// A folder, as a program names it. The root is `/`.
    FolderRef,
    "folder"
);

impl From<&VariableRef> for wire::VariableRef {
    fn from(named: &VariableRef) -> Self {
        use wire::variable_ref::Variable;
        Self {
            variable: Some(match named {
                VariableRef::Id(id) => Variable::Id(*id),
                VariableRef::Path(path) => Variable::Path(path.to_string()),
            }),
        }
    }
}

/// The data of a value, of one of the four types of variable.
#[derive(Debug, Clone, PartialEq)]
pub enum Data {
    /// A 64-bit signed integer. A variable of floats takes it too.
    Int(i64),
    /// A 64-bit floating-point number.
    Float(f64),
    /// True or false.
    Bool(bool),
    /// A text.
    Text(String),
}

impl Data {
    /// `None` when it is of a type that this version does not know.
    pub(crate) fn read(data: wire::Data) -> Option<Self> {
        use wire::data::Data as Wire;
        Some(match data.data? {
            Wire::IntValue(value) => Self::Int(value),
            Wire::FloatValue(value) => Self::Float(value),
            Wire::BoolValue(value) => Self::Bool(value),
            Wire::TextValue(value) => Self::Text(value),
        })
    }

    /// The number, when it is one, of either type.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            #[expect(clippy::cast_precision_loss, reason = "it is what is asked for")]
            Self::Int(value) => Some(*value as f64),
            Self::Float(value) => Some(*value),
            Self::Bool(_) | Self::Text(_) => None,
        }
    }

    /// The integer, when it is one.
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            _ => None,
        }
    }

    /// Whether it is true, when it is true or false.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    /// The text, when it is one.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(value) => Some(value),
            _ => None,
        }
    }
}

impl fmt::Display for Data {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(value) => value.fmt(formatter),
            Self::Float(value) => value.fmt(formatter),
            Self::Bool(value) => value.fmt(formatter),
            Self::Text(value) => value.fmt(formatter),
        }
    }
}

macro_rules! data_from {
    ($($type:ty => $kind:ident),*) => {$(
        impl From<$type> for Data {
            fn from(value: $type) -> Self {
                Self::$kind(value.into())
            }
        }
    )*};
}
data_from!(i64 => Int, i32 => Int, u32 => Int, f64 => Float, f32 => Float, bool => Bool,
    String => Text, &str => Text);

impl From<Data> for wire::Data {
    fn from(data: Data) -> Self {
        use wire::data::Data as Wire;
        Self {
            data: Some(match data {
                Data::Int(value) => Wire::IntValue(value),
                Data::Float(value) => Wire::FloatValue(value),
                Data::Bool(value) => Wire::BoolValue(value),
                Data::Text(value) => Wire::TextValue(value),
            }),
        }
    }
}

/// Whether a value can be trusted, and why not. The reason is not there when the
/// server has none, or one that this version does not know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quality {
    /// Current and trusted.
    Good,
    /// Usable with care.
    Uncertain(Option<Reason>),
    /// Not to be trusted.
    Bad(Option<Reason>),
}

impl Quality {
    pub(crate) fn read(quality: i32, reason: i32) -> Self {
        let reason = Reason::try_from(reason).ok();
        let reason = reason.filter(|reason| *reason != Reason::Unspecified);
        match wire::Quality::try_from(quality) {
            Ok(wire::Quality::Good) => Self::Good,
            Ok(wire::Quality::Uncertain) => Self::Uncertain(reason),
            // One that is not known is never shown as good.
            Ok(wire::Quality::Bad | wire::Quality::Unspecified) | Err(_) => Self::Bad(reason),
        }
    }

    /// Whether it is good.
    pub fn is_good(self) -> bool {
        self == Self::Good
    }

    /// The numbers of the protocol for it and for its reason.
    pub(crate) fn parts(self) -> (i32, i32) {
        let (quality, reason) = match self {
            Self::Good => (wire::Quality::Good, None),
            Self::Uncertain(reason) => (wire::Quality::Uncertain, reason),
            Self::Bad(reason) => (wire::Quality::Bad, reason),
        };
        (quality.into(), reason.unwrap_or_default().into())
    }
}

/// A value of a variable.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Value {
    /// The data.
    pub data: Data,
    /// When it was produced, as its device or whoever wrote it says. It never
    /// orders values.
    pub time: SystemTime,
    /// Whether it can be trusted.
    pub quality: Quality,
}

impl Value {
    /// `None` when its data is of a type that this version does not know.
    pub(crate) fn read(value: wire::Value) -> Option<Self> {
        Some(Self {
            data: Data::read(value.data?)?,
            time: time(value.source_time_us),
            quality: Quality::read(value.quality, value.reason),
        })
    }
}

/// What a variable has now.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Reading {
    /// The id of the variable.
    pub id: u64,
    /// `None` when the variable has had no value yet.
    pub value: Option<Value>,
}

impl From<wire::CurrentValue> for Reading {
    fn from(current: wire::CurrentValue) -> Self {
        Self {
            id: current.variable,
            value: current.value.and_then(Value::read),
        }
    }
}

/// A write that is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stored {
    /// The batch it is in.
    pub seq: u64,
    /// Its number, which [`Change::write_id`](crate::Change::write_id) repeats.
    pub write_id: u64,
}

/// A time of the protocol: microseconds since 1970, in UTC.
pub(crate) fn time(micros: i64) -> SystemTime {
    let distance = Duration::from_micros(micros.unsigned_abs());
    let time = if micros < 0 {
        UNIX_EPOCH.checked_sub(distance)
    } else {
        UNIX_EPOCH.checked_add(distance)
    };
    time.unwrap_or(UNIX_EPOCH)
}

pub(crate) fn micros(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_micros()).unwrap_or(i64::MAX),
        Err(before) => {
            i64::try_from(before.duration().as_micros()).map_or(i64::MIN, |before| -before)
        }
    }
}
