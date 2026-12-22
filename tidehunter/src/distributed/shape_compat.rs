//! Compatible-shape checks shared by the authority manifest, owner
//! registration, host provision requests and owner status checks.
//!
//! A shape change is legal when every existing keyspace keeps its position,
//! name, mutexes, key type, key indexing and destroyed flag, and any new
//! keyspaces are appended. Runtime [`KeySpaceConfig`](crate::key_shape::KeySpaceConfig)
//! settings are deliberately not compared: a changed cache size or bloom
//! filter must not refuse a reopen.

use crate::key_shape::{KeyShape, KeySpace, KeySpaceDesc};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io;

/// The largest canonical shape the native keyspace-id space can address.
pub(crate) const MAX_KEY_SPACES: usize = u8::MAX as usize;

#[derive(Debug)]
pub(crate) struct ShapeCompatError {
    kind: io::ErrorKind,
    message: String,
}

impl ShapeCompatError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            kind: io::ErrorKind::InvalidInput,
            message: message.into(),
        }
    }

    fn invalid_data(message: impl Into<String>) -> Self {
        Self {
            kind: io::ErrorKind::InvalidData,
            message: message.into(),
        }
    }

    pub(crate) fn kind(&self) -> io::ErrorKind {
        self.kind
    }
}

impl fmt::Display for ShapeCompatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ShapeCompatError {}

/// Parse a stored or requested shape YAML with a contextual error.
pub(crate) fn parse_shape(yaml: &str, context: &str) -> Result<KeyShape, ShapeCompatError> {
    KeyShape::from_yaml(yaml)
        .map_err(|error| ShapeCompatError::invalid_data(format!("{context}: {error}")))
}

/// Check the invariants every shape needs before indexing it.
pub(crate) fn validate_shape(shape: &KeyShape) -> Result<(), ShapeCompatError> {
    let count = shape.num_ks();
    if count > MAX_KEY_SPACES {
        return Err(ShapeCompatError::invalid(format!(
            "shape has {count} key spaces; the maximum is {MAX_KEY_SPACES}"
        )));
    }
    let mut live_names = HashSet::with_capacity(count);
    for (index, desc) in shape.iter_ks().enumerate() {
        if desc.id().as_usize() != index {
            return Err(ShapeCompatError::invalid_data(format!(
                "key space '{}' has id {} at canonical position {index}",
                desc.name(),
                desc.id().as_usize()
            )));
        }
        if !desc.destroyed() && !live_names.insert(desc.name()) {
            return Err(ShapeCompatError::invalid(format!(
                "duplicate key space name '{}' at canonical position {index}",
                desc.name()
            )));
        }
    }
    Ok(())
}

fn validate_declared_shape(shape: &KeyShape) -> Result<(), ShapeCompatError> {
    validate_shape(shape)?;
    if shape.iter_ks().any(KeySpaceDesc::destroyed) {
        return Err(ShapeCompatError::invalid(
            "declared shape contains a destroyed key space",
        ));
    }
    Ok(())
}

/// Compare the fields that fix the on-disk key layout. Runtime settings in
/// `KeySpaceConfig` are not part of this comparison.
fn compare_layout(stored: &KeySpaceDesc, requested: &KeySpaceDesc) -> Result<(), ShapeCompatError> {
    if stored.num_mutexes() != requested.num_mutexes()
        || stored.key_type() != requested.key_type()
        || stored.key_indexing() != requested.key_indexing()
        || stored.destroyed() != requested.destroyed()
    {
        return Err(ShapeCompatError::invalid(format!(
            "key space '{}' layout differs: stored mutexes={} key_type={:?} key_indexing={:?} destroyed={}, requested mutexes={} key_type={:?} key_indexing={:?} destroyed={}",
            requested.name(),
            stored.num_mutexes(),
            stored.key_type(),
            stored.key_indexing(),
            stored.destroyed(),
            requested.num_mutexes(),
            requested.key_type(),
            requested.key_indexing(),
            requested.destroyed(),
        )));
    }
    Ok(())
}

/// One canonical shape entry comparison: position, name and layout fields.
fn compare_entry(
    stored: &KeySpaceDesc,
    requested: &KeySpaceDesc,
    position: usize,
) -> Result<(), ShapeCompatError> {
    if stored.id() != requested.id() {
        return Err(ShapeCompatError::invalid(format!(
            "key space position {position} differs: stored id {}, requested id {}",
            stored.id().as_usize(),
            requested.id().as_usize()
        )));
    }
    if stored.name() != requested.name() {
        return Err(ShapeCompatError::invalid(format!(
            "key space position {position} differs: stored '{}', requested '{}'",
            stored.name(),
            requested.name()
        )));
    }
    compare_layout(stored, requested)
}

/// Two canonical shapes match when they have the same entries in the same
/// order and each entry has the same position, name and layout fields.
pub(crate) fn same_compatible(
    stored: &KeyShape,
    requested: &KeyShape,
) -> Result<(), ShapeCompatError> {
    validate_shape(stored)?;
    validate_shape(requested)?;
    if stored.num_ks() != requested.num_ks() {
        return Err(ShapeCompatError::invalid(format!(
            "shape has {} key spaces; requested shape has {}",
            stored.num_ks(),
            requested.num_ks()
        )));
    }
    for (position, (stored, requested)) in stored.iter_ks().zip(requested.iter_ks()).enumerate() {
        compare_entry(stored, requested, position)?;
    }
    Ok(())
}

/// The requested shape may be the stored shape or append new keyspaces after
/// it. A destroyed transition is refused until replay can skip its frames.
/// Returns `true` when entries were appended.
pub(crate) fn prefix_extension(
    stored: &KeyShape,
    requested: &KeyShape,
) -> Result<bool, ShapeCompatError> {
    validate_shape(stored)?;
    validate_shape(requested)?;
    if stored.num_ks() > requested.num_ks() {
        return Err(ShapeCompatError::invalid(format!(
            "stored shape has {} key spaces; requested shape has only {}",
            stored.num_ks(),
            requested.num_ks()
        )));
    }
    for (position, (stored, requested)) in stored.iter_ks().zip(requested.iter_ks()).enumerate() {
        if !stored.destroyed() && requested.destroyed() {
            return Err(ShapeCompatError::invalid(format!(
                "key space '{}' cannot become destroyed in a prefix extension",
                stored.name()
            )));
        }
        if stored.destroyed() && !requested.destroyed() {
            return Err(ShapeCompatError::invalid(format!(
                "key space '{}' cannot become live in a prefix extension",
                stored.name()
            )));
        }
        compare_entry(stored, requested, position)?;
    }
    Ok(requested.num_ks() > stored.num_ks())
}

/// The reconciled canonical shape and the declared keyspace handles.
pub(crate) struct ReconciledShape {
    pub(crate) shape: KeyShape,
    /// Handles for the keyspaces declared by the caller. Retained and
    /// destroyed canonical entries are not in this map.
    pub(crate) exposed: HashMap<String, KeySpace>,
    /// True when new keyspaces were appended to the registry shape.
    pub(crate) appended: bool,
}

/// Reconcile a declared shape against the canonical registry shape, matching
/// by name. Undeclared registry keyspaces stay in the canonical shape, new
/// declared keyspaces append, declared runtime settings win for exposed
/// keyspaces, and a same-name layout change is a typed error.
pub(crate) fn reconcile(
    declared: KeyShape,
    registry: Option<&KeyShape>,
) -> Result<ReconciledShape, ShapeCompatError> {
    validate_declared_shape(&declared)?;
    if let Some(registry) = registry {
        validate_shape(registry)?;
        let live: HashMap<&str, &KeySpaceDesc> = registry
            .iter_ks()
            .filter(|desc| !desc.destroyed())
            .map(|desc| (desc.name(), desc))
            .collect();
        let matched = declared
            .iter_ks()
            .filter(|desc| live.contains_key(desc.name()))
            .count();
        let total = registry
            .num_ks()
            .checked_add(declared.num_ks().saturating_sub(matched))
            .ok_or_else(|| ShapeCompatError::invalid("shape key-space count overflows"))?;
        if total > MAX_KEY_SPACES {
            return Err(ShapeCompatError::invalid(format!(
                "reconciled shape has {total} key spaces; the maximum is {MAX_KEY_SPACES}"
            )));
        }
        for desc in declared.iter_ks() {
            if let Some(stored) = live.get(desc.name()) {
                compare_layout(stored, desc)?;
            }
        }
    } else if declared.num_ks() > MAX_KEY_SPACES {
        return Err(ShapeCompatError::invalid(format!(
            "shape has {} key spaces; the maximum is {MAX_KEY_SPACES}",
            declared.num_ks()
        )));
    }
    // The pre-checks above guarantee that the existing helper cannot panic on
    // a layout mismatch or the u8 id limit; it still performs the canonical
    // ordering, retention and configuration override.
    let (shape, keyspaces, appended) = declared.reorder_to_canonical(registry);
    let exposed = keyspaces
        .names()
        .filter_map(|name| keyspaces.try_ks(name).map(|ks| (name.to_owned(), ks)))
        .collect();
    Ok(ReconciledShape {
        shape,
        exposed,
        appended,
    })
}

#[cfg(test)]
mod tests;
