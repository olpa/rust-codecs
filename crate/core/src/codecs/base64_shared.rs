//! Constants shared by [`super::base64_enc`] and [`super::base64_dec`].
//!
//! Base64 has atomic units: 3 bytes of data are 4 bytes of base64.
//! Both codecs use [`UnitCodecBase`](crate::unit_codec_base) to
//! accept input and output that are split at any byte.

/// The stream ended where it should not have.
pub(super) const SUBCODE_UNEXPECTED_END: usize = 1;
/// A bug in the engine: it broke its contract. It refused to write
/// into a buffer of the right size, or it reported a bad byte, but the
/// groups before the byte do not decode.
///
/// The kind is `ContractViolation`, not `BehindLimits`. The buffers
/// hold whole base64 groups, and a group always has the same size. No
/// input and no setting can make a buffer too small. Only a bug can.
pub(super) const SUBCODE_ENGINE_BUG: usize = 2;

// 3 bytes (24 bits) = four 6-bit groups, always — this ratio is part
// of the base64 algorithm itself, not a detail of any one alphabet or
// padding config. It's also a documented requirement of every `Engine`
// impl (see `Engine::internal_decode`'s doc: "each complete 4-byte
// chunk of encoded data decodes to 3 bytes"), so these constants hold
// no matter which `Engine` a caller plugs in via `with_engine`.
pub(super) const GROUP: usize = 3;
pub(super) const ENCODED_GROUP: usize = 4;
