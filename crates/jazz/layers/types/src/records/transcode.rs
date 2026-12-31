//! Logical descriptors for records with interned fields.

use super::RecordDescriptor;

/// The logical descriptor of a stored descriptor: every interned field
/// replaced by its logical type. Names and identities are kept, so a field
/// index means the same field in both descriptors.
pub(crate) fn logical_record_descriptor(descriptor: &RecordDescriptor) -> RecordDescriptor {
    if !descriptor
        .fields()
        .iter()
        .any(|field| field.value_type.contains_interned())
    {
        return *descriptor;
    }
    RecordDescriptor::new_with_fields(descriptor.fields().iter().map(|field| {
        let mut field = field.clone();
        field.value_type = field.value_type.logical();
        field
    }))
}

impl RecordDescriptor {
    /// Whether any field of this descriptor is interned at any depth.
    pub fn contains_interned(&self) -> bool {
        self.fields()
            .iter()
            .any(|field| field.value_type.contains_interned())
    }

    /// This descriptor with interned fields replaced by their logical types.
    pub fn logical(&self) -> RecordDescriptor {
        logical_record_descriptor(self)
    }
}
