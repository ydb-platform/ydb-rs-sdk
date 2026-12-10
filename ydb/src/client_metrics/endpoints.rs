//! Endpoint label policy for gRPC metric series.

/// Level of detail for gRPC transport metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(not(feature = "force-exhaustive-all"), non_exhaustive)]
pub enum MetricsDetail {
    /// Aggregate gRPC series across endpoints, without an `endpoint` label.
    #[default]
    Basic,
    /// Split gRPC series by their original endpoint addresses.
    /// External backends may retain series already registered for removed endpoints.
    Endpoints,
}
