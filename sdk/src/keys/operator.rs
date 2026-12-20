//! Tape operator abstraction.

use tape_api::state::Tape;
use tape_crypto::address::Address;
use tape_crypto::SigningKey;
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::keys::errors::KeyError;
use tape_privacy::keys::read_key::ReadKey;

use crate::keys::tape_key::TapeKey;

/// An identity authorized to operate (write and delete tracks) on a tape.
pub trait TapeOperator: Send + Sync {
    /// Signing key for track instructions on this tape.
    fn signing_key(&self) -> &SigningKey;

    /// Operator authority address placed in the instruction's signer slot.
    fn authority(&self) -> Address {
        self.signing_key().address()
    }

    /// On-chain address of the tape being operated on.
    fn address(&self) -> Address;

    /// Encryption key for the tape, when this operator holds one.
    fn encryption_key(&self) -> Result<Option<EncryptionKey>, PrivacyError> {
        Ok(None)
    }

    /// Read key for the whole tape at the given live tape state, when this operator holds the tape's encryption key.
    fn derive_read_key(&self, tape: &Tape) -> Result<Option<ReadKey>, PrivacyError> {
        let Some(key) = self.encryption_key()? else {
            return Ok(None);
        };

        let encryption_index = u16::try_from(tape.encryption_index)
            .map_err(|_| PrivacyError::Key(KeyError::Derivation))?;

        Ok(Some(ReadKey::from_encryption_key(
            &key,
            self.address(),
            tape.id.as_u64(),
            tape.rewind_count,
            encryption_index,
        )?))
    }
}

impl TapeOperator for TapeKey {
    fn signing_key(&self) -> &SigningKey {
        TapeKey::signing_key(self)
    }

    fn address(&self) -> Address {
        TapeKey::address(self)
    }

    fn encryption_key(&self) -> Result<Option<EncryptionKey>, PrivacyError> {
        Ok(Some(self.get_encryption_key()?))
    }
}

/// A delegate authorized to write to a tape it does not own.
pub struct TapeDelegate {
    signing_key: SigningKey,
    tape: Address,
    encryption_key: Option<EncryptionKey>,
}

impl TapeDelegate {
    /// Bind a delegate signing key to the tape it may operate on.
    pub fn new(signing_key: impl Into<SigningKey>, tape: Address) -> Self {
        Self {
            signing_key: signing_key.into(),
            tape,
            encryption_key: None,
        }
    }

    /// The tape this delegate operates on.
    pub fn tape(&self) -> Address {
        self.tape
    }

    /// Hold the tape's encryption key so this delegate's private writes are encrypted.
    pub fn set_encryption_key(&mut self, key: EncryptionKey) {
        self.encryption_key = Some(key);
    }
}

impl TapeOperator for TapeDelegate {
    fn signing_key(&self) -> &SigningKey {
        &self.signing_key
    }

    fn address(&self) -> Address {
        self.tape
    }

    fn encryption_key(&self) -> Result<Option<EncryptionKey>, PrivacyError> {
        Ok(self.encryption_key.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytemuck::Zeroable;
    use tape_core::types::TapeNumber;
    use tape_crypto::SignatureScheme;
    use tape_privacy::keys::encryption_key::ENCRYPTION_KEY_BYTES;

    const NAME: &[u8] = b"notes/a.txt";

    fn supplied_key() -> EncryptionKey {
        EncryptionKey::new([7; ENCRYPTION_KEY_BYTES])
    }

    fn sample_tape() -> Tape {
        Tape {
            id: TapeNumber(42),
            rewind_count: 1,
            encryption_index: 2,
            ..Tape::zeroed()
        }
    }

    fn stored_name(operator: &impl TapeOperator) -> String {
        operator
            .derive_read_key(&sample_tape())
            .expect("derive")
            .expect("read key")
            .encrypt_name(NAME)
            .expect("encrypt")
    }

    #[test]
    fn operator_accessors() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let key = TapeKey::generate(scheme).expect("generate");
            let operator: &dyn TapeOperator = &key;
            assert_eq!(operator.authority(), key.authority());
            assert_eq!(operator.address(), key.address());
        }
    }

    #[test]
    fn delegate_identity() {
        for scheme in [SignatureScheme::Ed25519, SignatureScheme::MlDsa44] {
            let owner = TapeKey::generate(scheme).expect("owner");
            let delegate_key = SigningKey::generate(scheme).expect("delegate");
            let delegate_addr = delegate_key.address();
            let delegate = TapeDelegate::new(delegate_key, owner.address());

            assert_eq!(delegate.authority(), delegate_addr);
            assert_eq!(delegate.address(), owner.address());
            assert_ne!(delegate.authority(), owner.authority());
        }
    }

    #[test]
    fn cassette_read_key() {
        let mut owner = TapeKey::generate_ed25519().expect("owner");
        let from_cassette = stored_name(&owner);

        assert_eq!(stored_name(&owner), from_cassette);

        owner.set_encryption_key(supplied_key());

        assert_ne!(stored_name(&owner), from_cassette);
    }

    #[test]
    fn delegate_read_key() {
        let mut owner = TapeKey::generate_ml_dsa_44().expect("owner");
        owner.set_encryption_key(supplied_key());
        let delegate_key = SigningKey::generate_ml_dsa_44().expect("delegate");
        let mut delegate = TapeDelegate::new(delegate_key, owner.address());
        let tape = sample_tape();

        assert!(delegate.encryption_key().expect("enc").is_none());
        assert!(delegate.derive_read_key(&tape).expect("derive").is_none());

        delegate.set_encryption_key(supplied_key());

        assert!(delegate.encryption_key().expect("enc").is_some());
        assert_eq!(stored_name(&delegate), stored_name(&owner));
        let owner_key = owner.derive_read_key(&tape).unwrap().unwrap();
        let delegate_key = delegate.derive_read_key(&tape).unwrap().unwrap();
        assert_eq!(delegate_key.tape_number(), 42);
        assert_eq!(delegate_key.tape_rewind_count(), 1);
        assert_eq!(delegate_key.encryption_index(), 2);
        assert_eq!(
            delegate_key.content_key(NAME).unwrap().get_hash(),
            owner_key.content_key(NAME).unwrap().get_hash(),
        );
    }

    #[test]
    fn encryption_index_overflow_does_not_fabricate_u16_max() {
        let owner = TapeKey::generate_ed25519().expect("owner");
        let mut tape = sample_tape();
        tape.encryption_index = u64::from(u16::MAX) + 1;

        let err = owner
            .derive_read_key(&tape)
            .expect_err("overflowing encryption_index must fail");
        assert!(matches!(err, PrivacyError::Key(KeyError::Derivation)));
    }
}
