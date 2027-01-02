use super::*;

#[cfg(test)]
mod loader_cadence_tests;

/// Decode one native WAL entry payload taken from a distributed member frame.
///
/// The distributed value path verifies the member frame itself (its length
/// header and its CRC) and then needs the native
/// entry decode. It is gated because only the distributed build has a caller, so
/// native code generation is unchanged. A distributed member is a put
/// (`Record`) or a delete (`Remove`); anything else — including a compressed
/// batch, whose lookup can answer `None` for a key it does not hold and would
/// read as a false tombstone — is an error, never the native `panic!`: these
/// bytes came from another host, so the entry type and the fixed header of a put
/// or delete are checked before [`WalEntry::from_bytes`], which panics on an
/// unknown type or a short header.
///
/// Returns the key the entry carries, with the value of a put and `None` for a
/// delete. The caller binds the key: a delete is a tombstone only for the key it
/// carries.
///
/// `entry` is the fetched frame sliced past its member header: the decoded key
/// and value are further slices of the same allocation, so a read copies no
/// payload bytes.
#[cfg(feature = "experimental-distributed")]
pub(crate) fn decode_record_frame(entry: Bytes) -> DbResult<(Bytes, Option<Bytes>)> {
    let invalid = |what: String| DbError::Io(io::Error::new(io::ErrorKind::InvalidData, what));
    match entry.first().copied() {
        Some(WalEntry::WAL_ENTRY_RECORD | WalEntry::WAL_ENTRY_RELOCATED_RECORD) => {
            // `[type][keyspace][key length u16][key][value]`.
            let key_len = entry
                .get(2..4)
                .map(|length| usize::from(u16::from_be_bytes([length[0], length[1]])));
            if key_len.is_none_or(|key_len| entry.len() < 4 + key_len) {
                return Err(invalid(
                    "distributed member frame holds a truncated record entry".into(),
                ));
            }
        }
        Some(WalEntry::WAL_ENTRY_REMOVE) => {
            if entry.len() < 2 {
                return Err(invalid(
                    "distributed member frame holds a truncated delete entry".into(),
                ));
            }
        }
        Some(other) => {
            return Err(invalid(format!(
                "distributed member frame holds a non-record entry (type {other})"
            )));
        }
        None => return Err(invalid("distributed member frame holds no entry".into())),
    }
    match WalEntry::from_bytes(entry) {
        WalEntry::Record(_, key, value, _) => Ok((key, Some(value))),
        WalEntry::Remove(_, key) => Ok((key, None)),
        other => Err(invalid(format!(
            "distributed member frame holds a non-record entry: {other:?}"
        ))),
    }
}

/// A [`WalEntry::Index`] whose blob is `tag` followed by `index`, framed
/// without first joining the two.
#[cfg(feature = "experimental-distributed")]
pub(crate) struct TaggedIndexEntry<'a> {
    pub(crate) keyspace: KeySpace,
    pub(crate) tag: &'a [u8],
    pub(crate) index: &'a [u8],
}

#[cfg(feature = "experimental-distributed")]
impl IntoBytesFixed for TaggedIndexEntry<'_> {
    fn len(&self) -> usize {
        1 + 1 + self.tag.len() + self.index.len()
    }

    fn write_into_bytes(&self, buf: &mut BytesMut) {
        buf.put_u8(WalEntry::WAL_ENTRY_INDEX);
        buf.put_u8(self.keyspace.0);
        buf.put_slice(self.tag);
        buf.put_slice(self.index);
    }
}

impl Db {
    /// Conservative durability barrier for bounded comparisons with the
    /// experimental distributed backend. Call after completed foreground writes;
    /// this is not a concurrent-write snapshot or an index publication barrier.
    ///
    /// Synchronizes all currently registered Value WAL files and their directory.
    /// Large benchmark cases can span multiple files; unlike the partition's
    /// exact-frame-file barrier this can synchronize clean older files too.
    /// Native asynchronous acknowledgement remains unchanged.
    #[cfg(feature = "experimental-distributed")]
    pub fn persist_value_wal_for_benchmark(&self) -> DbResult<()> {
        self.wal.persist_registered_files()?;
        Ok(())
    }
}
