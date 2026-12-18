//! SIMD-0759 typed signature schemes and wire encoding

use solana_signature::Signature;

use crate::error::TxV2Error;
use crate::{
    ED25519_SIGNATURE_BYTES, ML_DSA_44_BUMP_BYTES, ML_DSA_44_PUBLIC_KEY_BYTES,
    ML_DSA_44_SIGNATURE_BYTES,
};

/// Signature scheme identifier byte for SIMD-0759 typed signatures
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum SignatureScheme {
    /// Native Ed25519 signature (`0x00`)
    Ed25519 = 0x00,
    /// Post-quantum ML-DSA-44 (FIPS 204) signature (`0x01`)
    MlDsa44 = 0x01,
}

impl SignatureScheme {
    /// Return the single-byte wire discriminant for this scheme
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Byte length of the signer PDA bump field for this scheme
    pub const fn bump_len(self) -> usize {
        match self {
            Self::Ed25519 => 0,
            Self::MlDsa44 => ML_DSA_44_BUMP_BYTES,
        }
    }

    /// Byte length of the inline public key field for this scheme
    pub const fn public_key_len(self) -> usize {
        match self {
            Self::Ed25519 => 0,
            Self::MlDsa44 => ML_DSA_44_PUBLIC_KEY_BYTES,
        }
    }

    /// Byte length of the raw cryptographic signature for this scheme
    pub const fn signature_len(self) -> usize {
        match self {
            Self::Ed25519 => ED25519_SIGNATURE_BYTES,
            Self::MlDsa44 => ML_DSA_44_SIGNATURE_BYTES,
        }
    }

    /// Byte length of the unprefixed payload (`bump || public_key || signature`)
    pub const fn data_len(self) -> usize {
        self.bump_len() + self.public_key_len() + self.signature_len()
    }

    /// Total wire byte length including the leading 1-byte scheme tag
    pub const fn prefixed_len(self) -> usize {
        1 + self.data_len()
    }
}

impl TryFrom<u8> for SignatureScheme {
    type Error = TxV2Error;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0x00 => Ok(Self::Ed25519),
            0x01 => Ok(Self::MlDsa44),
            scheme => Err(TxV2Error::UnknownSignatureScheme { scheme }),
        }
    }
}

impl From<SignatureScheme> for u8 {
    fn from(scheme: SignatureScheme) -> Self {
        scheme.as_u8()
    }
}

/// Owned SIMD-0759 typed signature entry
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TypedSignature {
    /// Native 64-byte Ed25519 signature (public key lives in `message.account_keys`)
    Ed25519([u8; ED25519_SIGNATURE_BYTES]),
    /// ML-DSA-44 signature carrying its PDA bump and 1,312-byte public key inline
    MlDsa44 {
        bump: u8,
        public_key: Vec<u8>,
        signature: Vec<u8>,
    },
}

impl TypedSignature {
    /// Construct an Ed25519 typed signature from raw bytes
    pub const fn ed25519(signature: [u8; ED25519_SIGNATURE_BYTES]) -> Self {
        Self::Ed25519(signature)
    }

    /// Construct an Ed25519 typed signature from a Solana `Signature`
    pub fn from_ed25519_signature(signature: Signature) -> Self {
        Self::Ed25519(signature.into())
    }

    /// Construct and validate an ML-DSA-44 typed signature
    pub fn try_ml_dsa_44(
        bump: u8,
        public_key: Vec<u8>,
        signature: Vec<u8>,
    ) -> Result<Self, TxV2Error> {
        let entry = Self::MlDsa44 {
            bump,
            public_key,
            signature,
        };
        entry.validate()?;
        Ok(entry)
    }

    /// Return the scheme tag for this typed signature
    pub fn scheme(&self) -> SignatureScheme {
        match self {
            Self::Ed25519(_) => SignatureScheme::Ed25519,
            Self::MlDsa44 { .. } => SignatureScheme::MlDsa44,
        }
    }

    /// Validate that inline byte slices match the scheme's fixed wire lengths
    pub fn validate(&self) -> Result<(), TxV2Error> {
        match self {
            Self::Ed25519(_) => Ok(()),
            Self::MlDsa44 {
                bump: _,
                public_key,
                signature,
            } => {
                if public_key.len() != ML_DSA_44_PUBLIC_KEY_BYTES {
                    return Err(TxV2Error::InvalidPublicKeyLength {
                        expected: ML_DSA_44_PUBLIC_KEY_BYTES,
                        actual: public_key.len(),
                    });
                }
                if signature.len() != ML_DSA_44_SIGNATURE_BYTES {
                    return Err(TxV2Error::InvalidSignatureLength {
                        expected: ML_DSA_44_SIGNATURE_BYTES,
                        actual: signature.len(),
                    });
                }
                Ok(())
            }
        }
    }

    /// Wire byte length of this signature including the leading scheme byte
    pub fn wire_len(&self) -> usize {
        self.scheme().prefixed_len()
    }

    /// Append `scheme || bump || public_key || signature` to `output`
    pub fn write_prefixed(&self, output: &mut Vec<u8>) -> Result<(), TxV2Error> {
        self.validate()?;

        match self {
            Self::Ed25519(signature) => {
                output.push(SignatureScheme::Ed25519.as_u8());
                output.extend_from_slice(signature);
            }
            Self::MlDsa44 {
                bump,
                public_key,
                signature,
            } => {
                output.push(SignatureScheme::MlDsa44.as_u8());
                output.push(*bump);
                output.extend_from_slice(public_key);
                output.extend_from_slice(signature);
            }
        }

        Ok(())
    }

    /// Serialize this signature into a newly allocated wire buffer
    pub fn to_prefixed_bytes(&self) -> Result<Vec<u8>, TxV2Error> {
        let mut output = Vec::with_capacity(self.wire_len());
        self.write_prefixed(&mut output)?;
        Ok(output)
    }

    /// Decode one prefixed typed signature from the front of `input`, returning the remainder
    pub fn decode_prefixed(input: &[u8]) -> Result<(Self, &[u8]), TxV2Error> {
        let (&scheme_byte, after_scheme) = input.split_first().ok_or(TxV2Error::EmptyPayload)?;
        let scheme = SignatureScheme::try_from(scheme_byte)?;
        let expected = scheme.data_len();

        if after_scheme.len() < expected {
            return Err(TxV2Error::TruncatedSignature {
                scheme,
                expected,
                available: after_scheme.len(),
            });
        }

        let (payload, remaining) = after_scheme.split_at(expected);
        let parsed = match scheme {
            SignatureScheme::Ed25519 => {
                let bytes: [u8; ED25519_SIGNATURE_BYTES] =
                    payload
                        .try_into()
                        .map_err(|_| TxV2Error::TruncatedSignature {
                            scheme,
                            expected,
                            available: payload.len(),
                        })?;
                Self::Ed25519(bytes)
            }
            SignatureScheme::MlDsa44 => {
                let bump = payload[0];
                let public_key_end = ML_DSA_44_BUMP_BYTES + ML_DSA_44_PUBLIC_KEY_BYTES;
                let public_key = payload[ML_DSA_44_BUMP_BYTES..public_key_end].to_vec();
                let signature = payload[public_key_end..].to_vec();
                Self::MlDsa44 {
                    bump,
                    public_key,
                    signature,
                }
            }
        };

        Ok((parsed, remaining))
    }
}

/// Sequence of SIMD-0759 typed signatures trailing a V2 transaction message
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TypedSignatures(pub Vec<TypedSignature>);

impl TypedSignatures {
    /// Validate and wrap a list of typed signatures
    pub fn try_new(signatures: Vec<TypedSignature>) -> Result<Self, TxV2Error> {
        for signature in &signatures {
            signature.validate()?;
        }
        Ok(Self(signatures))
    }

    /// Borrow the underlying signature slice
    pub fn as_slice(&self) -> &[TypedSignature] {
        &self.0
    }

    /// Consume the wrapper and return the inner signature vector
    pub fn into_inner(self) -> Vec<TypedSignature> {
        self.0
    }

    /// Number of typed signatures contained
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no typed signatures are present
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Total serialized byte length of all signatures in wire order
    pub fn wire_len(&self) -> usize {
        let mut total = 0usize;
        for signature in &self.0 {
            total = total.saturating_add(signature.wire_len());
        }
        total
    }

    /// Append all prefixed typed signatures to `output`
    pub fn write_to(&self, output: &mut Vec<u8>) -> Result<(), TxV2Error> {
        for signature in &self.0 {
            signature.write_prefixed(output)?;
        }
        Ok(())
    }

    /// Serialize all typed signatures to a contiguous byte vector
    pub fn to_bytes(&self) -> Result<Vec<u8>, TxV2Error> {
        let mut output = Vec::with_capacity(self.wire_len());
        self.write_to(&mut output)?;
        Ok(output)
    }

    /// Decode exactly `expected_count` typed signatures, rejecting any trailing bytes
    pub fn decode_exact(mut input: &[u8], expected_count: usize) -> Result<Self, TxV2Error> {
        let mut signatures = Vec::with_capacity(expected_count);

        for _ in 0..expected_count {
            if input.is_empty() {
                return Err(TxV2Error::SignatureCountMismatch {
                    expected: expected_count,
                    actual: signatures.len(),
                });
            }
            let (signature, remaining) = TypedSignature::decode_prefixed(input)?;
            signatures.push(signature);
            input = remaining;
        }

        if !input.is_empty() {
            return Err(TxV2Error::TrailingBytes { count: input.len() });
        }

        Ok(Self(signatures))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Scheme byte lengths match the SIMD-0759 specification table
    #[test]
    fn scheme_lengths() {
        assert_eq!(SignatureScheme::Ed25519.as_u8(), 0x00);
        assert_eq!(SignatureScheme::Ed25519.bump_len(), 0);
        assert_eq!(SignatureScheme::Ed25519.public_key_len(), 0);
        assert_eq!(SignatureScheme::Ed25519.signature_len(), 64);
        assert_eq!(SignatureScheme::Ed25519.data_len(), 64);
        assert_eq!(SignatureScheme::Ed25519.prefixed_len(), 65);

        assert_eq!(SignatureScheme::MlDsa44.as_u8(), 0x01);
        assert_eq!(SignatureScheme::MlDsa44.bump_len(), 1);
        assert_eq!(SignatureScheme::MlDsa44.public_key_len(), 1312);
        assert_eq!(SignatureScheme::MlDsa44.signature_len(), 2420);
        assert_eq!(SignatureScheme::MlDsa44.data_len(), 3733);
        assert_eq!(SignatureScheme::MlDsa44.prefixed_len(), 3734);
    }

    // Unknown signature scheme bytes are rejected cleanly
    #[test]
    fn unknown_scheme() {
        assert_eq!(SignatureScheme::try_from(0x00).ok(), Some(SignatureScheme::Ed25519));
        assert_eq!(SignatureScheme::try_from(0x01).ok(), Some(SignatureScheme::MlDsa44));
        assert!(matches!(
            SignatureScheme::try_from(0x02),
            Err(TxV2Error::UnknownSignatureScheme { scheme: 0x02 })
        ));
    }

    // Mixed Ed25519 and ML-DSA-44 typed signatures round-trip losslessly
    #[test]
    fn mixed_roundtrip() {
        let ed = TypedSignature::ed25519([0x11; 64]);
        let pq = TypedSignature::try_ml_dsa_44(253, vec![0x22; 1312], vec![0x33; 2420])
            .expect("valid ml-dsa-44 signature");
        let list = TypedSignatures::try_new(vec![ed, pq]).expect("valid signature list");

        let encoded = list.to_bytes().expect("encode typed signatures");
        let decoded = TypedSignatures::decode_exact(&encoded, 2).expect("decode typed signatures");

        assert_eq!(encoded.len(), 65 + 3734);
        assert_eq!(decoded, list);
    }

    // Wrong ML-DSA-44 key or signature sizes fail validation
    #[test]
    fn bad_lengths() {
        assert!(matches!(
            TypedSignature::try_ml_dsa_44(1, vec![0u8; 1311], vec![0u8; 2420]),
            Err(TxV2Error::InvalidPublicKeyLength {
                expected: 1312,
                actual: 1311
            })
        ));
        assert!(matches!(
            TypedSignature::try_ml_dsa_44(1, vec![0u8; 1312], vec![0u8; 2419]),
            Err(TxV2Error::InvalidSignatureLength {
                expected: 2420,
                actual: 2419
            })
        ));
    }
}
