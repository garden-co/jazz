//! Serde codecs for row batches. Ordinary rows keep their original fields.
//! On the same Rows enum tag, an impossible image count marks Rows v1.

use super::*;
use serde::de::{
    DeserializeSeed, EnumAccess, Error as _, SeqAccess, VariantAccess, Visitor,
    value::{EnumAccessDeserializer, U32Deserializer},
};
use serde::ser::SerializeTupleVariant;
use std::fmt;

const ROWS_TAG: u32 = 8;
const LEGACY_MERGE_ROWS_TAG: u32 = 23;
const ENCRYPTION_STAGE_TAG: u32 = 24;
const CURRENT_HIDDEN_TAG: u32 = 25;
const JOIN_GENERATION: u32 = 26;
const CLIENT_DB_GENERATION: u32 = 27;
// No admissible message can hold this many images, even if each took one byte.
const VERSIONED_ROWS: usize = u32::MAX as usize;
const ROWS_V1: u8 = 1;

#[derive(Serialize, Deserialize)]
struct Floor {
    image: u32,
    floor: Pos,
    purged: bool,
}

pub(super) struct ForPeer<'a> {
    pub(super) message: &'a SyncMessage,
    pub(super) features: crate::wire::WireFeatures,
}

impl Serialize for SyncMessage {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ForPeer {
            message: self,
            features: crate::wire::current_wire_features(),
        }
        .serialize(serializer)
    }
}

impl Serialize for ForPeer<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if !serializer.is_human_readable() {
            match self.message {
                SyncMessage::JoinGeneration(generation, version, known) => {
                    return serializer.serialize_newtype_variant(
                        "SyncMessage",
                        JOIN_GENERATION,
                        "JoinGeneration",
                        &(generation, version, known),
                    );
                }
                SyncMessage::ClientDbGeneration(generation, namespace) => {
                    return serializer.serialize_newtype_variant(
                        "SyncMessage",
                        CLIENT_DB_GENERATION,
                        "ClientDbGeneration",
                        &(generation, namespace),
                    );
                }
                _ => {}
            }
        }
        // Serde derives positional tags, and MergeRows now exists only on
        // the wire. Keep the encryption stage at its established tag.
        if !serializer.is_human_readable()
            && let SyncMessage::EncryptionStage(stages) = self.message
        {
            return serializer.serialize_newtype_variant(
                "SyncMessage",
                ENCRYPTION_STAGE_TAG,
                "EncryptionStage",
                stages,
            );
        }
        if !serializer.is_human_readable()
            && let SyncMessage::CurrentHidden(hidden) = self.message
        {
            return serializer.serialize_newtype_variant(
                "SyncMessage",
                CURRENT_HIDDEN_TAG,
                "CurrentHidden",
                hidden,
            );
        }
        let SyncMessage::Rows {
            images,
            tx_ids,
            merges,
            fates,
        } = self.message
        else {
            return SyncMessage::serialize(self.message, serializer);
        };
        if serializer.is_human_readable() {
            return SyncMessage::serialize(self.message, serializer);
        }
        if self.features & FEATURE_ROWS_V1 != 0
            && (!merges.is_empty()
                || !fates.is_empty()
                || images.iter().any(|image| image.floor.is_some()))
        {
            let floors: Vec<_> = images
                .iter()
                .enumerate()
                .filter_map(|(index, image)| {
                    Some(Floor {
                        image: index as u32,
                        floor: image.floor?,
                        purged: image.purged,
                    })
                })
                .collect();
            let mut variant =
                serializer.serialize_tuple_variant("SyncMessage", ROWS_TAG, "Rows", 7)?;
            variant.serialize_field(&VERSIONED_ROWS)?;
            variant.serialize_field(&ROWS_V1)?;
            variant.serialize_field(images)?;
            variant.serialize_field(tx_ids)?;
            variant.serialize_field(merges)?;
            variant.serialize_field(fates)?;
            variant.serialize_field(&floors)?;
            return variant.end();
        }
        if !merges.is_empty() || !fates.is_empty() {
            let mut variant = serializer.serialize_tuple_variant(
                "SyncMessage",
                LEGACY_MERGE_ROWS_TAG,
                "MergeRows",
                4,
            )?;
            variant.serialize_field(images)?;
            variant.serialize_field(merges)?;
            variant.serialize_field(tx_ids)?;
            variant.serialize_field(fates)?;
            return variant.end();
        }
        SyncMessage::serialize(self.message, serializer)
    }
}

impl<'de> Deserialize<'de> for SyncMessage {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            return SyncMessage::deserialize(deserializer);
        }
        deserializer.deserialize_enum("SyncMessage", &[], MessageVisitor)
    }
}

struct MessageVisitor;

impl<'de> Visitor<'de> for MessageVisitor {
    type Value = SyncMessage;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a Jazz sync message")
    }

    fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<SyncMessage, A::Error> {
        let (tag, body) = data.variant::<u32>()?;
        match tag {
            // Postcard tuples have no length prefix. The visitor consumes
            // exactly the fields named by the row count or version marker.
            ROWS_TAG => body.tuple_variant(usize::MAX, RowsVisitor),
            LEGACY_MERGE_ROWS_TAG => body.tuple_variant(4, LegacyMergeRowsVisitor),
            ENCRYPTION_STAGE_TAG => body.newtype_variant().map(SyncMessage::EncryptionStage),
            CURRENT_HIDDEN_TAG => body.newtype_variant().map(SyncMessage::CurrentHidden),
            JOIN_GENERATION => body.newtype_variant().map(|(generation, version, known)| {
                SyncMessage::JoinGeneration(generation, version, known)
            }),
            CLIENT_DB_GENERATION => body.newtype_variant().map(|(generation, namespace)| {
                SyncMessage::ClientDbGeneration(generation, namespace)
            }),
            _ => SyncMessage::deserialize(EnumAccessDeserializer::new(MessageTag { tag, body })),
        }
    }
}

/// Replay the inspected tag so the derived decoder handles other variants.
struct MessageTag<V> {
    tag: u32,
    body: V,
}

impl<'de, V: VariantAccess<'de>> EnumAccess<'de> for MessageTag<V> {
    type Error = V::Error;
    type Variant = V;

    fn variant_seed<S: DeserializeSeed<'de>>(self, seed: S) -> Result<(S::Value, V), V::Error> {
        Ok((seed.deserialize(U32Deserializer::new(self.tag))?, self.body))
    }
}

struct RowsVisitor;

impl<'de> Visitor<'de> for RowsVisitor {
    type Value = SyncMessage;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a Jazz row batch")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<SyncMessage, A::Error> {
        let count: usize = field(&mut seq)?;
        if count == VERSIONED_ROWS {
            let version: u8 = field(&mut seq)?;
            if version != ROWS_V1 {
                return Err(A::Error::custom("unsupported Rows encoding"));
            }
            let mut images: Vec<Image> = field(&mut seq)?;
            let tx_ids = field(&mut seq)?;
            let merges = field(&mut seq)?;
            let fates = field(&mut seq)?;
            for Floor {
                image,
                floor,
                purged,
            } in field::<Vec<Floor>, _>(&mut seq)?
            {
                let image = images
                    .get_mut(image as usize)
                    .ok_or_else(|| A::Error::custom("history floor has no matching image"))?;
                if image.floor.is_some()
                    || floor > image.at
                    || (purged
                        && (!image.at.accepted()
                            || floor != image.at
                            || !image.deleted
                            || image.content))
                {
                    return Err(A::Error::custom("invalid row history floor"));
                }
                image.floor = Some(floor);
                image.purged = purged;
            }
            return Ok(SyncMessage::Rows {
                images,
                tx_ids,
                merges,
                fates,
            });
        }
        if count > jazz_protocol::protocol_limits::MAX_LOGICAL_MESSAGE_BYTES {
            return Err(A::Error::custom("invalid row count"));
        }
        let mut images = Vec::with_capacity(count.min(4096));
        for _ in 0..count {
            images.push(field(&mut seq)?);
        }
        Ok(SyncMessage::Rows {
            images,
            tx_ids: field(&mut seq)?,
            merges: Vec::new(),
            fates: Vec::new(),
        })
    }
}

struct LegacyMergeRowsVisitor;

impl<'de> Visitor<'de> for LegacyMergeRowsVisitor {
    type Value = SyncMessage;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a legacy Jazz merge row batch")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<SyncMessage, A::Error> {
        Ok(SyncMessage::Rows {
            images: field(&mut seq)?,
            merges: field(&mut seq)?,
            tx_ids: field(&mut seq)?,
            fates: field(&mut seq)?,
        })
    }
}

fn field<'de, T: Deserialize<'de>, A: SeqAccess<'de>>(seq: &mut A) -> Result<T, A::Error> {
    seq.next_element()?
        .ok_or_else(|| A::Error::custom("incomplete row batch"))
}
