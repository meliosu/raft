//! Deterministic application state, separate from Raft's log and transport.
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandError {
    pub code: &'static str,
    pub message: String,
}

impl CommandError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for CommandError {}

/// Every member must start with the same initial state and use the same
/// implementation/schema. Methods must be deterministic, fast, and free of
/// external side effects: durable recovery rebuilds state by replaying the log.
pub trait StateMachine: Send {
    /// Check syntax/schema, not current state: other commands may be pending.
    /// Rejection here prevents the command from entering the log.
    fn validate(&self, command: &Value) -> Result<(), CommandError>;

    /// Apply one committed command. An error is a deterministic rejection:
    /// leave state unchanged, but consume the log entry and continue.
    fn apply(&mut self, command: &Value) -> Result<(), CommandError>;

    /// An owned snapshot, taken only when a client needs its application result.
    fn state(&self) -> Value;

    /// Optional lookup in the locally applied state.
    fn get(&self, _key: &str) -> Option<&Value> {
        None
    }
}

/// A JSON key-value store. Applying a write replaces the previous value.
#[derive(Default)]
pub struct KeyValueStore {
    values: Map<String, Value>,
}

#[derive(Serialize)]
pub(crate) struct KeyValueCommand<'a> {
    pub key: &'a str,
    pub value: &'a Value,
}

pub(crate) struct KeyValueValidationError {
    pub field: Option<&'static str>,
    pub code: &'static str,
    pub message: &'static str,
}

impl<'a> KeyValueCommand<'a> {
    pub fn parse(command: &'a Value) -> Result<Self, KeyValueValidationError> {
        let fields = command.as_object().ok_or(KeyValueValidationError {
            field: None,
            code: "object_type",
            message: "Input must be an object",
        })?;
        let required = |field| {
            fields.get(field).ok_or(KeyValueValidationError {
                field: Some(field),
                code: "missing",
                message: "Field required",
            })
        };
        let key = required("key")?.as_str().ok_or(KeyValueValidationError {
            field: Some("key"),
            code: "string_type",
            message: "Key must be a string",
        })?;
        let value = required("value")?;
        if value.is_boolean() {
            return Err(KeyValueValidationError {
                field: Some("value"),
                code: "value_error",
                message: "Value must be a string, number, array, object, or null",
            });
        }
        Ok(Self { key, value })
    }
}

impl From<KeyValueValidationError> for CommandError {
    fn from(error: KeyValueValidationError) -> Self {
        Self::new("invalid_command", error.message)
    }
}

impl StateMachine for KeyValueStore {
    fn validate(&self, command: &Value) -> Result<(), CommandError> {
        KeyValueCommand::parse(command)?;
        Ok(())
    }

    fn apply(&mut self, command: &Value) -> Result<(), CommandError> {
        let KeyValueCommand { key, value } = KeyValueCommand::parse(command)?;
        self.values.insert(key.to_owned(), value.clone());
        Ok(())
    }

    fn state(&self) -> Value {
        Value::Object(self.values.clone())
    }

    fn get(&self, key: &str) -> Option<&Value> {
        self.values.get(key)
    }
}

/// The example machine. Negative values are allowed; reset always sets zero.
#[derive(Default)]
pub struct Counter {
    value: i64,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum CounterCommand {
    Inc {},
    Dec {},
    Reset {},
}

fn decode(command: &Value) -> Result<CounterCommand, CommandError> {
    CounterCommand::deserialize(command).map_err(|error| {
        CommandError::new(
            "invalid_command",
            format!("invalid counter command: {error}"),
        )
    })
}

impl StateMachine for Counter {
    fn validate(&self, command: &Value) -> Result<(), CommandError> {
        decode(command).map(|_| ())
    }

    fn apply(&mut self, command: &Value) -> Result<(), CommandError> {
        let next = match decode(command)? {
            CounterCommand::Inc {} => self.value.checked_add(1),
            CounterCommand::Dec {} => self.value.checked_sub(1),
            CounterCommand::Reset {} => Some(0),
        };
        self.value = next.ok_or_else(|| {
            CommandError::new(
                "counter_overflow",
                "counter operation exceeds the signed 64-bit range",
            )
        })?;
        Ok(())
    }

    fn state(&self) -> Value {
        json!({ "value": self.value })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn increments_decrements_below_zero_and_resets() {
        let mut counter = Counter::default();
        for (op, value) in [
            ("inc", 1),
            ("inc", 2),
            ("dec", 1),
            ("reset", 0),
            ("dec", -1),
        ] {
            counter.apply(&json!({"op": op})).unwrap();
            assert_eq!(counter.state(), json!({"value": value}));
        }
    }

    #[test]
    fn rejects_invalid_commands_without_mutation() {
        let mut counter = Counter { value: 42 };
        for command in [
            Value::Null,
            json!("inc"),
            json!({}),
            json!({"op":"set"}),
            json!({"op":"inc","amount":2}),
            json!({"op":null}),
        ] {
            assert!(counter.validate(&command).is_err());
            assert!(counter.apply(&command).is_err());
            assert_eq!(counter.state(), json!({"value": 42}));
        }
    }

    #[test]
    fn overflow_and_underflow_do_not_mutate_or_prevent_reset() {
        for (value, op) in [(i64::MAX, "inc"), (i64::MIN, "dec")] {
            let mut counter = Counter { value };
            assert!(counter.validate(&json!({"op":op})).is_ok()); // schema only
            assert_eq!(
                counter.apply(&json!({"op":op})).unwrap_err().code,
                "counter_overflow"
            );
            assert_eq!(counter.state(), json!({"value":value}));
            counter.apply(&json!({"op":"reset"})).unwrap();
            assert_eq!(counter.state(), json!({"value":0}));
        }
    }
}
