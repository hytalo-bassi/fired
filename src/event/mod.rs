//! Event model, typed values, identifiers, and Beacon catalogues.

pub mod catalogue;
pub mod ids;
pub mod model;
pub mod value;

pub use catalogue::{
    builtin_beacon_types, dbus_signal_descriptor, is_builtin_type, process_descriptor,
    upower_descriptor, BeaconDescriptor, BeaconTypeInfo, EventDescriptor, StateCapability,
    StateFieldCatalogue,
};
pub use ids::{EventName, FieldName, ObjectId, ObjectType, SourceId};
pub use model::{Event, EventData, EventEnvelope, EventError, EventKind, FieldScope};
pub use value::{FieldType, FieldValue, ScalarValue, ValueError};
