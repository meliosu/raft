//! Deterministic application state, separate from Raft's log and transport.
use std::{
    collections::{HashMap, HashSet},
    fmt,
    time::Duration,
};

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
    /// Attach leader metadata before validation and replication. Never called on replay.
    fn prepare(&self, _command: &mut Value, _context: ProposalContext) -> Result<(), CommandError> {
        Ok(())
    }

    /// Check syntax/schema, not current state: other commands may be pending.
    /// Rejection here prevents the command from entering the log.
    fn validate(&self, command: &Value) -> Result<(), CommandError>;

    /// Apply one committed command. An error is a deterministic rejection:
    /// skip the requested mutation, but consume the entry and advance replicated time.
    fn apply(&mut self, command: &Value) -> Result<(), CommandError>;

    /// An owned snapshot, taken only when a client needs its application result.
    fn state(&self) -> Value;

    /// Optional lookup in the locally applied state.
    fn get(&self, _key: &str) -> Option<&Value> {
        None
    }
}

/// Metadata available when the leader accepts a proposal. Elapsed time starts
/// only after the current term's no-op and all inherited entries have applied.
pub struct ProposalContext {
    pub term: u64,
    pub index: u64,
    pub leader_elapsed: Option<Duration>,
}

#[derive(Default)]
pub struct KeyValueStore {
    values: Map<String, Value>,
    leases: HashMap<String, LeaseSlot>,
}

#[derive(Default)]
struct LeaseSlot {
    active: Option<Lease>,
    retired: HashSet<String>,
}

struct Lease {
    owner: String,
    version: u64,
    term: u64,
    start_ns: u64,
    ttl_ns: u64,
}

#[derive(Deserialize, Serialize)]
struct Stamp {
    term: u64,
    elapsed_ns: u64,
    version: u64,
}

impl LeaseSlot {
    fn retire(&mut self) {
        if let Some(lease) = self.active.take() {
            self.retired.insert(lease.owner);
        }
    }

    fn apply(&mut self, owner: &str, ttl: Option<f64>, stamp: Stamp) -> Result<(), CommandError> {
        // Only replicated time advances expiration. In a new term conservatively
        // wait the entire inherited TTL from the new leader's apply barrier.
        if self.active.as_ref().is_some_and(|lease| {
            let start = if lease.term == stamp.term {
                lease.start_ns
            } else {
                0
            };
            stamp.elapsed_ns.saturating_sub(start) >= lease.ttl_ns
        }) {
            self.retire();
        }

        let retired = || CommandError::new("owner_retired", "No active lease for this token");
        if let Some(ttl) = ttl {
            if self.retired.contains(owner) {
                return Err(retired());
            }
            if self
                .active
                .as_ref()
                .is_some_and(|lease| lease.owner != owner)
            {
                return Err(CommandError::new(
                    "lease_held",
                    "Lease held by another owner",
                ));
            }
            self.active = Some(Lease {
                owner: owner.to_owned(),
                version: stamp.version,
                term: stamp.term,
                start_ns: stamp.elapsed_ns,
                ttl_ns: (ttl * 1e9).ceil().max(1.0) as u64,
            });
        } else {
            let lease = self
                .active
                .as_ref()
                .filter(|lease| lease.owner == owner)
                .ok_or_else(retired)?;
            if lease.version != stamp.version {
                return Err(CommandError::new(
                    "lease_changed",
                    "Lease changed before release",
                ));
            }
            self.retire();
        }
        Ok(())
    }
}

pub(crate) enum KeyValueCommand<'a> {
    Put {
        key: &'a str,
        value: &'a Value,
    },
    Cas {
        key: &'a str,
        expected: &'a Value,
        new: &'a Value,
    },
    Lease {
        key: &'a str,
        owner: &'a str,
        ttl: Option<f64>,
    },
}

pub(crate) struct KeyValueValidationError {
    pub field: Option<&'static str>,
    pub code: &'static str,
    pub message: &'static str,
}

impl<'a> KeyValueCommand<'a> {
    pub fn parse(op: &str, command: &'a Value) -> Result<Self, KeyValueValidationError> {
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
        let string = |field, nonempty| {
            let s = required(field)?.as_str().ok_or(KeyValueValidationError {
                field: Some(field),
                code: "string_type",
                message: "Input must be a string",
            })?;
            if nonempty && s.is_empty() {
                return Err(KeyValueValidationError {
                    field: Some(field),
                    code: "string_too_short",
                    message: "Input must have at least 1 character",
                });
            }
            Ok(s)
        };
        let key = string("key", matches!(op, "lock" | "release"))?;
        match op {
            "query" => Ok(Self::Put {
                key,
                value: required("value")?,
            }),
            "cas" => Ok(Self::Cas {
                key,
                expected: required("expected")?,
                new: required("new")?,
            }),
            "lock" | "release" => {
                let owner = string("owner_id", true)?;
                let ttl = if op == "lock" {
                    Some(
                        required("ttl")?
                            .as_f64()
                            .filter(|t| *t > 0.0 && *t <= 86400.0)
                            .ok_or(KeyValueValidationError {
                                field: Some("ttl"),
                                code: "value_error",
                                message: "TTL must be a number in (0, 86400]",
                            })?,
                    )
                } else {
                    None
                };
                Ok(Self::Lease { key, owner, ttl })
            }
            _ => Err(KeyValueValidationError {
                field: Some("op"),
                code: "value_error",
                message: "Unknown operation",
            }),
        }
    }

    // Only the route selects the operation. Never copy client-supplied log
    // metadata into the proposal. Keep the original format for plain writes.
    pub fn normalize(op: &str, mut body: Value) -> Result<Value, KeyValueValidationError> {
        let fields: &[&str] = match KeyValueCommand::parse(op, &body)? {
            KeyValueCommand::Put { .. } => &["key", "value"],
            KeyValueCommand::Cas { .. } => &["key", "expected", "new"],
            KeyValueCommand::Lease { ttl: Some(_), .. } => &["key", "owner_id", "ttl"],
            KeyValueCommand::Lease { ttl: None, .. } => &["key", "owner_id"],
        };
        // Keep the parsed values in place, especially for large payloads.
        body.as_object_mut()
            .unwrap()
            .retain(|field, _| fields.contains(&field.as_str()));
        if op != "query" {
            body["op"] = Value::String(op.to_owned());
        }
        Ok(body)
    }

    fn decode(command: &'a Value) -> Result<Self, CommandError> {
        Ok(Self::parse(
            command["op"].as_str().unwrap_or("query"),
            command,
        )?)
    }
}

impl From<KeyValueValidationError> for CommandError {
    fn from(error: KeyValueValidationError) -> Self {
        Self::new("invalid_command", error.message)
    }
}

fn stamp(command: &Value) -> Result<Stamp, CommandError> {
    Stamp::deserialize(&command["stamp"])
        .map_err(|_| CommandError::new("invalid_command", "Invalid lease metadata"))
}

impl StateMachine for KeyValueStore {
    fn prepare(&self, command: &mut Value, context: ProposalContext) -> Result<(), CommandError> {
        if let KeyValueCommand::Lease { key, ttl, .. } = KeyValueCommand::decode(command)? {
            let elapsed = context.leader_elapsed.ok_or_else(|| {
                CommandError::new("leader_not_ready", "Leader has not applied its no-op")
            })?;
            // Guard release against a renewal already in flight but not applied.
            let version = if ttl.is_some() {
                context.index
            } else {
                self.leases
                    .get(key)
                    .and_then(|slot| slot.active.as_ref())
                    .map_or(0, |lease| lease.version)
            };
            command["stamp"] = json!(Stamp {
                term: context.term,
                elapsed_ns: elapsed.as_nanos() as u64,
                version,
            });
        }
        Ok(())
    }

    fn validate(&self, command: &Value) -> Result<(), CommandError> {
        if let KeyValueCommand::Lease { .. } = KeyValueCommand::decode(command)? {
            stamp(command)?;
        }
        Ok(())
    }

    fn apply(&mut self, command: &Value) -> Result<(), CommandError> {
        match KeyValueCommand::decode(command)? {
            KeyValueCommand::Put { key, value } => {
                self.values.insert(key.to_owned(), value.clone());
            }
            KeyValueCommand::Cas { key, expected, new } => {
                let value = self
                    .values
                    .get_mut(key)
                    .ok_or_else(|| CommandError::new("not_found", "Key does not exist"))?;
                if !json_equal(value, expected) {
                    return Err(CommandError::new("mismatch", "Value does not match"));
                }
                *value = new.clone();
            }
            KeyValueCommand::Lease { key, owner, ttl } => {
                let stamp = stamp(command)?;
                self.leases
                    .entry(key.to_owned())
                    .or_default()
                    .apply(owner, ttl, stamp)?;
            }
        }
        Ok(())
    }

    fn state(&self) -> Value {
        Value::Object(self.values.clone())
    }

    fn get(&self, key: &str) -> Option<&Value> {
        self.values.get(key)
    }
}

// JSON has one number type. Compare integral floats to integers exactly,
// without rounding large integers to the nearest representable float.
fn json_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) if x.is_f64() != y.is_f64() => {
            let (float, integer) = if x.is_f64() { (x, y) } else { (y, x) };
            let f = float.as_f64().unwrap();
            let i = integer
                .as_i64()
                .map(i128::from)
                .or_else(|| integer.as_u64().map(i128::from));
            f.fract() == 0.0 && i == Some(f as i128)
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(a, b)| json_equal(a, b))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, a)| y.get(k).is_some_and(|b| json_equal(a, b)))
        }
        _ => a == b,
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
    fn cas_compares_nested_json_and_preserves_values_on_mismatch() {
        let mut store = KeyValueStore::default();
        let original = json!({"a":[1,true,null],"b":9007199254740993_u64});
        store.apply(&json!({"key":"","value":original})).unwrap();
        for wrong in [
            json!({"b":9007199254740993_u64,"a":[true,1,null]}),
            json!({"b":9007199254740993_u64,"a":[1,1,null]}),
            json!({"b":9007199254740992.0,"a":[1,true,null]}),
            json!({"a":[1,true,null]}),
        ] {
            let cmd = json!({"op":"cas","key":"","expected":wrong,"new":null});
            assert_eq!(store.apply(&cmd).unwrap_err().code, "mismatch");
            assert_eq!(store.get(""), Some(&original));
        }
        let expected = json!({"b":9007199254740993_u64,"a":[1.0,true,null]});
        store
            .apply(&json!({"op":"cas","key":"","expected":expected,"new":null}))
            .unwrap();
        assert_eq!(store.get(""), Some(&Value::Null));
    }

    #[test]
    fn a_release_prepared_before_a_pending_renewal_cannot_revoke_it() {
        let mut store = KeyValueStore::default();
        let context = |index| ProposalContext {
            term: 1,
            index,
            leader_elapsed: Some(Duration::from_millis(index)),
        };
        let mut lock = json!({"op":"lock","key":"k","owner_id":"a","ttl":1});
        store.prepare(&mut lock, context(2)).unwrap();
        store.apply(&lock).unwrap();
        store.prepare(&mut lock, context(3)).unwrap();
        let mut release = json!({"op":"release","key":"k","owner_id":"a"});
        store.prepare(&mut release, context(4)).unwrap();
        store.apply(&lock).unwrap();
        assert_eq!(store.apply(&release).unwrap_err().code, "lease_changed");
        store.prepare(&mut release, context(5)).unwrap();
        store.apply(&release).unwrap();
    }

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
