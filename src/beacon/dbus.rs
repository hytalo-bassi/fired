//! Shared D-Bus connection, owner, and value-conversion helpers.

use std::collections::BTreeMap;

use zbus::names::{BusName, InterfaceName, OwnedUniqueName};
use zbus::{Connection, MatchRule, OwnedVariant, Variant};

use crate::config::BusName as ConfiguredBus;
use crate::event::{FieldType, FieldValue, ObjectType};

/// Open the configured bus.
///
/// # Errors
///
/// Returns the zbus connection error when the bus is unavailable.
pub async fn connect(bus: ConfiguredBus) -> zbus::Result<Connection> {
    match bus {
        ConfiguredBus::System => Connection::system().await,
        ConfiguredBus::Session => Connection::session().await,
    }
}

/// Resolve the unique owner of a well-known service.
///
/// # Errors
///
/// Returns the zbus error when the service is unavailable or the bus call
/// fails.
pub async fn resolve_owner(
    connection: &Connection,
    service: &str,
) -> Result<OwnedUniqueName, String> {
    let proxy = match zbus::fdo::DBusProxy::new(connection).await {
        Ok(proxy) => proxy,
        Err(error) => return Err(error.to_string()),
    };
    let name: BusName<'_> = match service.try_into() {
        Ok(name) => name,
        Err(_) => return Err("invalid D-Bus service name".to_string()),
    };
    match proxy.get_name_owner(name).await {
        Ok(owner) => Ok(owner),
        Err(error) => Err(error.to_string()),
    }
}

/// Add a bus match rule.
///
/// # Errors
///
/// Returns a zbus error when the rule is rejected.
pub async fn add_match(connection: &Connection, rule: MatchRule<'_>) -> Result<(), String> {
    let proxy = match zbus::fdo::DBusProxy::new(connection).await {
        Ok(proxy) => proxy,
        Err(error) => return Err(error.to_string()),
    };
    match proxy.add_match_rule(rule).await {
        Ok(()) => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

/// Return whether a signal was sent by the expected unique owner.
#[must_use]
pub fn sender_is_owner(message: &zbus::Message, owner: &str) -> bool {
    message
        .header()
        .sender()
        .is_some_and(|sender| sender.as_str() == owner)
}

fn variant_u64(value: &Variant<'_>) -> Option<u64> {
    match value {
        Variant::U8(value) => Some(u64::from(*value)),
        Variant::U16(value) => Some(u64::from(*value)),
        Variant::U32(value) => Some(u64::from(*value)),
        Variant::U64(value) => Some(*value),
        Variant::I16(value) => u64::try_from(*value).ok(),
        Variant::I32(value) => u64::try_from(*value).ok(),
        Variant::I64(value) => u64::try_from(*value).ok(),
        _ => None,
    }
}

fn variant_i64(value: &Variant<'_>) -> Option<i64> {
    match value {
        Variant::U8(value) => Some(i64::from(*value)),
        Variant::U16(value) => Some(i64::from(*value)),
        Variant::U32(value) => Some(i64::from(*value)),
        Variant::U64(value) => i64::try_from(*value).ok(),
        Variant::I16(value) => Some(i64::from(*value)),
        Variant::I32(value) => Some(i64::from(*value)),
        Variant::I64(value) => Some(*value),
        _ => None,
    }
}

fn variant_f64(value: &Variant<'_>) -> Option<f64> {
    match value {
        Variant::F64(value) => Some(*value),
        Variant::U8(value) => Some(f64::from(*value)),
        Variant::U16(value) => Some(f64::from(*value)),
        Variant::U32(value) => Some(f64::from(*value)),
        Variant::I16(value) => Some(f64::from(*value)),
        Variant::I32(value) => Some(f64::from(*value)),
        _ => None,
    }
}

/// Convert a property variant to a typed field value.
///
/// # Errors
///
/// Returns a human-readable type error when the value cannot be represented.
pub fn variant_to_field(value: &Variant<'_>, expected: &FieldType) -> Result<FieldValue, String> {
    match expected {
        FieldType::Bool => bool::try_from(value)
            .map(FieldValue::Bool)
            .map_err(|_| "expected bool".to_string()),
        FieldType::I64 => variant_i64(value)
            .map(FieldValue::I64)
            .ok_or_else(|| "expected integer".to_string()),
        FieldType::U64 => variant_u64(value)
            .map(FieldValue::U64)
            .ok_or_else(|| "expected integer".to_string()),
        FieldType::F64 => variant_f64(value)
            .map(FieldValue::F64)
            .ok_or_else(|| "expected number".to_string()),
        FieldType::String => String::try_from(value)
            .map(FieldValue::String)
            .map_err(|_| "expected string".to_string()),
        FieldType::Array(element) => {
            let Variant::Array(array) = value else {
                return Err("expected array".to_string());
            };
            let items = array.inner();
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                let value = variant_to_field(item, element)?;
                let scalar = value
                    .to_scalar()
                    .map_err(|error| format!("array element is not scalar: {error}"))?;
                values.push(scalar);
            }
            Ok(FieldValue::Array(
                values
                    .into_iter()
                    .map(|value| value.to_field_value())
                    .collect(),
            ))
        }
    }
}

/// Convert an owned variant to a typed field value.
///
/// # Errors
///
/// Returns a human-readable type error.
pub fn owned_variant_to_field(
    value: OwnedVariant,
    expected: &FieldType,
) -> Result<FieldValue, String> {
    match expected {
        FieldType::Bool => bool::try_from(&value)
            .map(FieldValue::Bool)
            .map_err(|_| "expected bool".to_string()),
        FieldType::I64 => {
            if let Ok(value) = i64::try_from(&value) {
                return Ok(FieldValue::I64(value));
            }
            u64::try_from(&value)
                .map(FieldValue::U64)
                .map_err(|_| "expected integer".to_string())
        }
        FieldType::U64 => {
            if let Ok(value) = u64::try_from(&value) {
                return Ok(FieldValue::U64(value));
            }
            i64::try_from(&value)
                .map(FieldValue::I64)
                .map_err(|_| "expected integer".to_string())
        }
        FieldType::F64 => f64::try_from(&value)
            .map(FieldValue::F64)
            .map_err(|_| "expected number".to_string()),
        FieldType::String => String::try_from(value)
            .map(FieldValue::String)
            .map_err(|_| "expected string".to_string()),
        FieldType::Array(element) => {
            let array: zbus::Array<'static> =
                zbus::Array::try_from(value).map_err(|_| "expected array".to_string())?;
            let items = array.inner();
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                let value = variant_to_field(item, element)?;
                let scalar = value
                    .to_scalar()
                    .map_err(|error| format!("array element is not scalar: {error}"))?;
                values.push(scalar.to_field_value());
            }
            Ok(FieldValue::Array(values))
        }
    }
}

/// Read all properties of an interface on one object.
///
/// # Errors
///
/// Returns a zbus error when the object or interface is unavailable.
pub async fn read_all_properties(
    connection: &Connection,
    service: &str,
    path: &str,
    interface: &str,
) -> Result<BTreeMap<String, OwnedVariant>, String> {
    let proxy = match zbus::Proxy::new(connection, service, path, "org.freedesktop.DBus.Properties")
        .await
    {
        Ok(proxy) => proxy,
        Err(error) => return Err(error.to_string()),
    };
    let interface: InterfaceName<'_> = match interface.try_into() {
        Ok(interface) => interface,
        Err(_) => return Err("invalid interface name".to_string()),
    };
    let values: std::collections::HashMap<String, OwnedVariant> =
        match proxy.call("GetAll", &(interface,)).await {
            Ok(values) => values,
            Err(error) => return Err(error.to_string()),
        };
    Ok(values.into_iter().collect())
}

/// Normalize a UPower device kind into a fired object type.
#[must_use]
pub fn upower_object_type(kind: u32) -> ObjectType {
    let name = match kind {
        1 => "line-power",
        2 => "battery",
        3 => "ups",
        5 => "mouse",
        6 => "keyboard",
        7 => "pda",
        8 => "phone",
        9 => "media-player",
        10 => "tablet",
        11 => "computer",
        12 => "gaming-input",
        13 => "pen",
        14 => "touchpad",
        15 => "modem",
        16 => "network",
        17 => "headset",
        18 => "speakers",
        19 => "headphones",
        20 => "video",
        21 => "other-audio-video",
        22 => "remote-control",
        23 => "printer",
        24 => "scanner",
        25 => "camera",
        26 => "wearable",
        27 => "toy",
        28 => "bluetooth-generic",
        _ => "other",
    };
    match ObjectType::new(name.to_string()) {
        Ok(object) => object,
        Err(_) => ObjectType::new("other".to_string()).expect("static object type is valid"),
    }
}

/// Normalize a UPower state enum to its documented fired name.
#[must_use]
pub fn upower_state_name(state: u32) -> &'static str {
    match state {
        1 => "charging",
        2 => "discharging",
        3 => "empty",
        4 => "fully-charged",
        5 => "pending-charge",
        6 => "pending-discharge",
        _ => "unknown",
    }
}

/// Property-change fence used to reject stale initial reads.
#[derive(Debug, Default)]
pub struct PropertyFence {
    epoch: u64,
    changed: BTreeMap<(String, String), u64>,
}

impl PropertyFence {
    /// Record a newer signal for a property.
    pub fn record(&mut self, path: &str, property: &str) {
        self.epoch = self.epoch.saturating_add(1);
        self.changed
            .insert((path.to_string(), property.to_string()), self.epoch);
    }

    /// Return the current mark.
    #[must_use]
    pub fn mark(&self) -> u64 {
        self.epoch
    }

    /// Return whether a snapshot read with `mark` may still assign the field.
    #[must_use]
    pub fn accepts(&self, path: &str, property: &str, mark: u64) -> bool {
        self.changed
            .get(&(path.to_string(), property.to_string()))
            .is_none_or(|changed| *changed <= mark)
    }

    /// Forget per-property history for an object that disappeared.
    pub fn forget(&mut self, path: &str) {
        self.changed.retain(|(object, _), _| object != path);
    }
}

#[cfg(test)]
pub(crate) mod test_bus {
    //! A private session bus used by live D-Bus adapter tests.

    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, Stdio};

    /// A private `dbus-daemon` child process.
    pub(crate) struct PrivateBus {
        child: Child,
        address: String,
    }

    impl PrivateBus {
        /// Return the bus address.
        pub(crate) fn address(&self) -> &str {
            &self.address
        }
    }

    impl Drop for PrivateBus {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    /// Start an isolated session bus.
    pub(crate) fn start() -> PrivateBus {
        let mut child = Command::new("dbus-daemon")
            .args(["--session", "--nofork", "--print-address=1"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("start dbus-daemon");
        let stdout = child.stdout.take().expect("daemon stdout");
        let mut address = String::new();
        BufReader::new(stdout)
            .read_line(&mut address)
            .expect("read bus address");
        PrivateBus {
            child,
            address: address.trim().to_string(),
        }
    }

    /// Connect to a private bus.
    pub(crate) async fn connect(bus: &PrivateBus) -> zbus::Connection {
        zbus::connection::Builder::address(bus.address())
            .build()
            .await
            .expect("connect to private bus")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upower_names_and_types_are_normalized() {
        assert_eq!(upower_state_name(0), "unknown");
        assert_eq!(upower_state_name(1), "charging");
        assert_eq!(upower_state_name(2), "discharging");
        assert_eq!(upower_state_name(3), "empty");
        assert_eq!(upower_state_name(4), "fully-charged");
        assert_eq!(upower_state_name(5), "pending-charge");
        assert_eq!(upower_state_name(6), "pending-discharge");
        assert_eq!(upower_state_name(99), "unknown");
        assert_eq!(upower_object_type(1).as_str(), "line-power");
        assert_eq!(upower_object_type(2).as_str(), "battery");
        assert_eq!(upower_object_type(14).as_str(), "touchpad");
        assert_eq!(upower_object_type(99).as_str(), "other");
    }

    #[test]
    fn fence_rejects_only_newer_signals() {
        let mut fence = PropertyFence::default();
        let mark = fence.mark();
        assert!(fence.accepts("/d", "Percentage", mark));
        fence.record("/d", "Percentage");
        assert!(!fence.accepts("/d", "Percentage", mark));
        assert!(fence.accepts("/d", "State", mark));
        let newer = fence.mark();
        assert!(fence.accepts("/d", "Percentage", newer));
        fence.forget("/d");
        assert!(fence.accepts("/d", "Percentage", 0));
    }

    #[test]
    fn variants_convert_to_typed_fields() {
        let value = Variant::from(42_u32);
        assert_eq!(
            variant_to_field(&value, &FieldType::U64).expect("u64"),
            FieldValue::U64(42)
        );
        assert_eq!(
            variant_to_field(&value, &FieldType::I64).expect("i64"),
            FieldValue::I64(42)
        );
        let value = Variant::from(1.5_f64);
        assert_eq!(
            variant_to_field(&value, &FieldType::F64).expect("f64"),
            FieldValue::F64(1.5)
        );
        let value = Variant::from("hello");
        assert_eq!(
            variant_to_field(&value, &FieldType::String).expect("string"),
            FieldValue::String("hello".into())
        );
        let value = Variant::from(true);
        assert_eq!(
            variant_to_field(&value, &FieldType::Bool).expect("bool"),
            FieldValue::Bool(true)
        );
        assert!(variant_to_field(&value, &FieldType::U64).is_err());

        let value = Variant::from(vec![1_u32, 2_u32]);
        assert_eq!(
            variant_to_field(&value, &FieldType::Array(Box::new(FieldType::U64))).expect("array"),
            FieldValue::Array(vec![FieldValue::U64(1), FieldValue::U64(2)])
        );

        // Additional variant conversions for U8, U16, I16, I32, I64, F32, etc.
        assert_eq!(
            variant_to_field(&Variant::from(10_u8), &FieldType::U64).unwrap(),
            FieldValue::U64(10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_u16), &FieldType::U64).unwrap(),
            FieldValue::U64(10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(-10_i16), &FieldType::I64).unwrap(),
            FieldValue::I64(-10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(-10_i32), &FieldType::I64).unwrap(),
            FieldValue::I64(-10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(-10_i64), &FieldType::I64).unwrap(),
            FieldValue::I64(-10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_u8), &FieldType::I64).unwrap(),
            FieldValue::I64(10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_u16), &FieldType::I64).unwrap(),
            FieldValue::I64(10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_u32), &FieldType::I64).unwrap(),
            FieldValue::I64(10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_u64), &FieldType::U64).unwrap(),
            FieldValue::U64(10)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_u8), &FieldType::F64).unwrap(),
            FieldValue::F64(10.0)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_u16), &FieldType::F64).unwrap(),
            FieldValue::F64(10.0)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_u32), &FieldType::F64).unwrap(),
            FieldValue::F64(10.0)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_i16), &FieldType::F64).unwrap(),
            FieldValue::F64(10.0)
        );
        assert_eq!(
            variant_to_field(&Variant::from(10_i32), &FieldType::F64).unwrap(),
            FieldValue::F64(10.0)
        );

        assert_eq!(
            variant_to_field(
                &Variant::from(vec![1_u8]),
                &FieldType::Array(Box::new(FieldType::U64))
            )
            .unwrap(),
            FieldValue::Array(vec![FieldValue::U64(1)])
        );
        assert!(variant_to_field(
            &Variant::from(42_u32),
            &FieldType::Array(Box::new(FieldType::U64))
        )
        .is_err());
        assert!(variant_to_field(&Variant::from(42_u32), &FieldType::Bool).is_err());
        assert!(variant_to_field(&Variant::from(42_u32), &FieldType::String).is_err());
        assert!(variant_to_field(&Variant::from(true), &FieldType::I64).is_err());
        assert!(variant_to_field(&Variant::from(true), &FieldType::U64).is_err());
        assert!(variant_to_field(&Variant::from(true), &FieldType::F64).is_err());
    }

    fn owned(value: impl Into<Variant<'static>>) -> OwnedVariant {
        OwnedVariant::try_from(value.into()).expect("owned variant")
    }

    #[test]
    fn owned_variants_convert_and_reject_type_mismatches() {
        assert_eq!(
            owned_variant_to_field(owned(7_u64), &FieldType::U64).expect("u64"),
            FieldValue::U64(7)
        );
        assert_eq!(
            owned_variant_to_field(owned(7_i64), &FieldType::I64).expect("i64"),
            FieldValue::I64(7)
        );
        assert_eq!(
            owned_variant_to_field(owned(-7_i64), &FieldType::I64).expect("negative"),
            FieldValue::I64(-7)
        );
        assert_eq!(
            owned_variant_to_field(owned(1.5_f64), &FieldType::F64).expect("f64"),
            FieldValue::F64(1.5)
        );
        assert_eq!(
            owned_variant_to_field(owned(true), &FieldType::Bool).expect("bool"),
            FieldValue::Bool(true)
        );
        assert_eq!(
            owned_variant_to_field(owned("text"), &FieldType::String).expect("string"),
            FieldValue::String("text".into())
        );
        assert_eq!(
            owned_variant_to_field(
                owned(vec![1_u32, 2_u32]),
                &FieldType::Array(Box::new(FieldType::U64))
            )
            .expect("array"),
            FieldValue::Array(vec![FieldValue::U64(1), FieldValue::U64(2)])
        );

        assert!(owned_variant_to_field(owned(1_u32), &FieldType::Bool).is_err());
        assert!(owned_variant_to_field(owned(true), &FieldType::I64).is_err());
        assert!(owned_variant_to_field(owned(true), &FieldType::U64).is_err());
        assert!(owned_variant_to_field(owned(true), &FieldType::F64).is_err());
        assert!(owned_variant_to_field(owned(1_u32), &FieldType::String).is_err());
        assert!(
            owned_variant_to_field(owned(1_u32), &FieldType::Array(Box::new(FieldType::U64)))
                .is_err()
        );

        let nested = FieldType::Array(Box::new(FieldType::Array(Box::new(FieldType::U64))));
        assert!(variant_to_field(&Variant::from(vec![vec![1_u32, 2_u32]]), &nested).is_err());
        assert!(owned_variant_to_field(owned(vec![vec![1_u32, 2_u32]]), &nested).is_err());
    }

    #[tokio::test]
    async fn live_bus_resolves_owners_matches_and_properties() {
        let bus = test_bus::start();
        let connection = test_bus::connect(&bus).await;
        connection
            .request_name("org.example.FiredTest")
            .await
            .expect("request name");
        let unique = connection.unique_name().expect("unique name").to_string();

        let owner = resolve_owner(&connection, "org.example.FiredTest")
            .await
            .expect("owner");
        assert_eq!(owner.as_str(), unique);
        assert!(resolve_owner(&connection, "org.example.Missing")
            .await
            .is_err());
        assert!(resolve_owner(&connection, "not a valid name!")
            .await
            .is_err());

        let rule = MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .interface("org.example.FiredTest")
            .build()
            .expect("match rule");
        add_match(&connection, rule).await.expect("match rule");

        let properties = read_all_properties(
            &connection,
            "org.freedesktop.DBus",
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
        )
        .await
        .expect("properties");
        assert!(properties.contains_key("Features"));
        assert!(read_all_properties(
            &connection,
            "org.freedesktop.DBus",
            "/org/freedesktop/DBus",
            "not a valid interface",
        )
        .await
        .is_err());
        assert!(read_all_properties(
            &connection,
            "org.example.Missing",
            "/org/example/Missing",
            "org.example.Missing",
        )
        .await
        .is_err());
    }
}
