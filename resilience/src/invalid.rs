//! Configuration values a constructor refuses.

use std::{error::Error, fmt};

/// A policy was built with a value that cannot be used.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub enum InvalidPolicy {
    /// A circuit breaker threshold of zero would open before any call.
    ZeroThreshold,
    /// A hedge count of zero cannot start an attempt.
    ZeroHedges,
    /// Hedge concurrency exceeds the resource bound of 1024.
    TooManyHedges,
    /// Multiple hedge layers would multiply retained work.
    NestedHedge,
    /// A zero rate-limit interval cannot refill or roll a window.
    ZeroInterval,
    /// GCRA requires at least one cell.
    ZeroGcraMax,
    /// GCRA cannot represent rates finer than one nanosecond per cell.
    GcraResolution,
    /// GCRA span or conservative capacity horizon exceeds u64 nanoseconds.
    GcraOutOfRange,
    /// A CAS retry policy needs at least one attempt.
    ZeroCasAttempts,
}

impl fmt::Display for InvalidPolicy {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::ZeroThreshold => "circuit breaker threshold must be at least one",
            Self::ZeroHedges => "hedge count must be at least one",
            Self::TooManyHedges => "hedge count must not exceed 1024",
            Self::NestedHedge => "nested hedge layers are not supported",
            Self::ZeroInterval => "rate limit interval must be non-zero",
            Self::ZeroGcraMax => "GCRA maximum must be at least one",
            Self::GcraResolution => "GCRA interval must be at least one nanosecond per cell",
            Self::GcraOutOfRange => "GCRA span or capacity horizon exceeds u64 nanoseconds",
            Self::ZeroCasAttempts => "CAS retry budget must be at least one attempt",
        };
        output.write_str(message)
    }
}

impl Error for InvalidPolicy {}
