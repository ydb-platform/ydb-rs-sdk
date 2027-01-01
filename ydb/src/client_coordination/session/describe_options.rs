use crate::errors;

/// What a semaphore watch reports a change of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchMode {
    /// The semaphore's data.
    Data,
    /// The semaphore's owners.
    Owners,
    /// Both the data and the owners.
    All,
}

impl WatchMode {
    /// Whether the watch covers the data and the owners, in that order.
    pub(crate) fn flags(self) -> (bool, bool) {
        match self {
            WatchMode::Data => (true, false),
            WatchMode::Owners => (false, true),
            WatchMode::All => (true, true),
        }
    }
}

#[derive(derive_builder::Builder, Clone)]
#[builder(build_fn(error = "errors::YdbError"))]
#[allow(dead_code)]
pub struct DescribeOptions {
    #[builder(default = "false")]
    pub(crate) with_owners: bool,

    #[builder(default = "false")]
    pub(crate) with_waiters: bool,
}

/// Options of [`CoordinationSession::watch_semaphore`](crate::CoordinationSession::watch_semaphore).
#[derive(derive_builder::Builder, Clone)]
#[builder(build_fn(error = "errors::YdbError"))]
pub struct WatchOptions {
    /// What the watch reports a change of; [`WatchMode::Data`] by default.
    #[builder(default = "WatchMode::Data")]
    pub(crate) watch_mode: WatchMode,

    /// What the description returned with the watch includes; neither owners
    /// nor waiters by default.
    #[builder(default = "DescribeOptionsBuilder::default().build()?")]
    pub(crate) describe_options: DescribeOptions,
}
