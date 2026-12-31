//! The WebSocket carriage of wire frames: the opening `Hello` (and the
//! refusal for a peer on another wire version), and batches of encoded
//! frames packed into bounded WebSocket messages.

use jazz::wire::{WireError, WireErrorCode, WireHello, WireRetry};

/// Decode the opening `Hello`, which arrives as a one-frame batch or a bare
/// frame. A peer on another wire version gets `UnsupportedProtocolVersion`
/// even when the rest of its `Hello` uses that version's layout.
pub fn decode_ws_hello(bytes: &[u8]) -> Result<WireHello, WireError> {
    let not_hello = || {
        WireError::new(
            WireErrorCode::MalformedFrame,
            WireRetry::Never,
            "websocket expects first wire frame to be WireFrame::Hello",
        )
    };
    let frame = match decode_ws_encoded_frame_batch(bytes) {
        Ok(mut frames) if frames.len() == 1 => frames.remove(0),
        Ok(_) => return Err(not_hello()),
        Err(_) => bytes.to_vec(),
    };
    jazz::wire::decode_hello_frame(&frame).map_err(|error| match error.code {
        WireErrorCode::UnsupportedProtocolVersion => error,
        _ => not_hello(),
    })
}

/// The refusal for a client whose `Hello` advertises a wire version range
/// without this server's, encoded so that client decodes it: an alpha.59
/// client is told to upgrade instead of failing on a frame it cannot read.
/// `None` when the first frame is not a `Hello` or speaks this version.
pub fn ws_foreign_version_refusal(bytes: &[u8]) -> Option<Vec<u8>> {
    let frame = match decode_ws_encoded_frame_batch(bytes) {
        Ok(mut frames) if frames.len() == 1 => frames.remove(0),
        Ok(_) => return None,
        Err(_) => bytes.to_vec(),
    };
    let (min, max) = jazz::wire::wire_hello_version_range(&frame)?;
    let ours = jazz::wire::WIRE_PROTOCOL_VERSION;
    let message = if max < ours {
        format!(
            "this Jazz client speaks wire protocol {min}..={max}, older than this server's \
             {ours}: upgrade the client to the server's Jazz release (a client from \
             2.0.0-alpha.59 or earlier cannot connect to 2.0.0-alpha.60 or later)"
        )
    } else if min > ours {
        format!(
            "this Jazz client speaks wire protocol {min}..={max}, newer than this server's \
             {ours}: upgrade the server to the client's Jazz release"
        )
    } else if min == ours && max == ours {
        return None;
    } else {
        format!(
            "this Jazz client advertises wire protocol {min}..={max}; this server speaks \
             exactly {ours}: use the same Jazz release on client and server"
        )
    };
    let error = WireError::new(
        WireErrorCode::UnsupportedProtocolVersion,
        WireRetry::Never,
        message,
    );
    jazz::wire::encode_error_frame_for_peer(&error, max).ok()
}

#[cfg(test)]
pub fn decode_ws_frame_batch(bytes: &[u8]) -> Result<Vec<jazz::wire::WireFrame>, postcard::Error> {
    let encoded_frames = decode_ws_encoded_frame_batch(bytes)?;
    encoded_frames
        .iter()
        .map(|frame| jazz::wire::decode_frame(frame))
        .collect()
}

pub fn decode_ws_encoded_frame_batch(bytes: &[u8]) -> Result<Vec<Vec<u8>>, postcard::Error> {
    jazz::wire::decode_websocket_frame_batch(bytes)
}

/// Pack encoded wire frames into as few bounded WebSocket batch payloads as fit.
pub fn encode_ws_frame_batches(frames: &[Vec<u8>]) -> Result<Vec<Vec<u8>>, postcard::Error> {
    use jazz::protocol_limits::{MAX_WIRE_BATCH_FRAMES, MAX_WIRE_FRAME_BYTES};
    // Sizes are added up instead of encoding every prefix of a batch again for
    // each frame, which took time quadratic in the number of frames.
    let prefix = |mut n: usize| {
        let mut bytes = 1;
        while n >= 0x80 {
            n >>= 7;
            bytes += 1;
        }
        bytes
    };
    let mut batches = Vec::new();
    let (mut start, mut size) = (0, 0);
    for (index, frame) in frames.iter().enumerate() {
        let framed = prefix(frame.len()) + frame.len();
        if index > start
            && (index - start == MAX_WIRE_BATCH_FRAMES
                || prefix(index - start + 1) + size + framed > MAX_WIRE_FRAME_BYTES)
        {
            batches.push(encode_ws_carrier(&frames[start..index], size)?);
            (start, size) = (index, 0);
        }
        if prefix(1) + framed > MAX_WIRE_FRAME_BYTES {
            return Err(postcard::Error::SerializeBufferFull);
        }
        size += framed;
    }
    if start < frames.len() {
        batches.push(encode_ws_carrier(&frames[start..], size)?);
    }
    Ok(batches)
}

/// The bytes `jazz::wire::encode_websocket_frame_batch` gives for `frames`,
/// copied a frame at a time.
fn encode_ws_carrier(frames: &[Vec<u8>], size: usize) -> Result<Vec<u8>, postcard::Error> {
    let mut carrier = Vec::with_capacity(size + 10);
    carrier.extend_from_slice(&postcard::to_allocvec(&frames.len())?);
    for frame in frames {
        carrier.extend_from_slice(&postcard::to_allocvec(&frame.len())?);
        carrier.extend_from_slice(frame);
    }
    Ok(carrier)
}

#[cfg(test)]
mod tests {
    use super::*;
    use jazz::protocol_limits::{MAX_WIRE_BATCH_FRAMES, MAX_WIRE_FRAME_BYTES};

    /// The same batches, found by encoding every prefix: what the packing
    /// must give, byte for byte.
    fn encode_every_prefix(frames: &[Vec<u8>]) -> Option<Vec<Vec<u8>>> {
        let encode = |frames: &[Vec<u8>]| jazz::wire::encode_websocket_frame_batch(frames).ok();
        let (mut batches, mut start) = (Vec::new(), 0);
        for end in 0..frames.len() {
            if encode(&frames[start..=end]).is_none() && end > start {
                batches.push(encode(&frames[start..end])?);
                start = end;
            }
            encode(&frames[start..=end])?;
        }
        if start < frames.len() {
            batches.push(encode(&frames[start..])?);
        }
        Some(batches)
    }

    fn frames(lens: &[usize]) -> Vec<Vec<u8>> {
        let frame = |(i, len): (usize, &usize)| vec![i as u8; *len];
        lens.iter().enumerate().map(frame).collect()
    }

    /// Frames of sizes around where a length takes another byte, and around
    /// what fits in a batch, are split or refused as encoding every prefix
    /// would, into the same bytes.
    #[test]
    fn batches_are_those_of_encoding_every_prefix() {
        let max = MAX_WIRE_FRAME_BYTES;
        let mut cases: Vec<Vec<usize>> = vec![
            vec![],
            vec![0],
            vec![127, 128, 129, 16383, 16384, 16385],
            vec![max],
            vec![1, max],
            vec![1, max - 4],
            vec![max - 4, 1],
            vec![max - 5],
            vec![max - 6, 0, 1],
        ];
        for less in 0..14 {
            cases.push(vec![max / 2, max / 2 - less, 3, 9]);
        }
        for more in 0..8 {
            // The batch's 128th frame, whose number takes another byte.
            let mut lens = vec![0; 126];
            lens.extend([max - 132 + more, 1]);
            cases.push(lens);
        }
        let (mut split, mut refused) = (0, 0);
        for lens in cases {
            let frames = frames(&lens);
            let packed = encode_ws_frame_batches(&frames).ok();
            let expected = encode_every_prefix(&frames);
            assert!(packed == expected, "{:?}", &lens[..lens.len().min(6)]);
            split += usize::from(packed.as_ref().is_some_and(|batches| batches.len() > 1));
            refused += usize::from(packed.is_none());
        }
        assert!(split > 5 && refused > 1, "{split} split, {refused} refused");
    }

    /// A batch holds at most [`MAX_WIRE_BATCH_FRAMES`] frames.
    #[test]
    fn a_batch_is_full_at_its_number_of_frames() {
        let frames = frames(&vec![0; MAX_WIRE_BATCH_FRAMES + 1]);
        let batches = encode_ws_frame_batches(&frames).expect("batches");
        let unpacked: Vec<_> = batches
            .iter()
            .map(|batch| jazz::wire::decode_websocket_frame_batch(batch).expect("a batch"))
            .collect();
        let sizes: Vec<_> = unpacked.iter().map(Vec::len).collect();
        assert_eq!(sizes, [MAX_WIRE_BATCH_FRAMES, 1]);
        assert_eq!(unpacked.concat(), frames);
    }
}
