//! Strict configuration loading, validation, compilation, and fingerprints.

pub mod compiler;
pub mod fingerprint;
pub mod loader;
pub mod schema;
pub mod validation;

pub use compiler::{
    compile_candidate, compile_initial, ActionPlan, BeaconConfig, BeaconDefinition, BusName,
    CompiledCondition, CompiledConfiguration, ControlSettings, CooldownPolicy, CooldownScope,
    DebouncePolicy, ExecutionPolicy, ExecutionSettings, FieldRef, IngressSettings, Operator,
    ProcessConfig, RateLimitPolicy, ReceiverRuntime, ReceiverSelector, RunMode, RuntimeSettings,
    SignalFieldMapping, SignalSource, Trigger,
};
pub use fingerprint::{ConfigKey, ConfigKind, Fingerprint, Manifest};
pub use loader::{load_raw, RawConfiguration, RawFile};
pub use schema::{
    ArgumentFile, BeaconFile, BeaconTypeName, BusNameFile, ConditionFile, ConditionsFile,
    CooldownFile, CooldownScopeFile, DebounceFile, ExecutionPolicyFile, MainConfigFile,
    OperatorName, ProducerFile, RateLimitFile, ReceiverFile, RunFile, RunModeFile, TriggerFile,
};
pub use validation::{validate_beacon, validate_main, validate_receiver};
