//! The points where tests observe or steer the write engine. Outside tests
//! every type here is empty and every function does nothing.

#[cfg(not(test))]
mod disabled;
#[cfg(test)]
mod enabled;

#[cfg(not(test))]
pub(crate) use disabled::*;
#[cfg(test)]
pub(crate) use enabled::*;
