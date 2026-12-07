//! Tape operator abstraction.

use tape_api::state::Tape;
use tape_crypto::address::Address;
use tape_crypto::ed25519::{Keypair, Pubkey};
use tape_privacy::errors::PrivacyError;
use tape_privacy::keys::encryption_key::EncryptionKey;
use tape_privacy::keys::read_key::ReadKey;

use crate::keys::tape_key::TapeKey;

/// An identity authorized to operate (write and delete tracks) on a tape.
pub trait TapeOperator: Send + Sync {
    /// Keypair that signs track instructions for this tape.
    fn keypair(&self) -> &Keypair;

    /// Operator pubkey placed in the instruction's signer slot.
    fn pubkey(&self) -> Pubkey;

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
            .map_err(|_| PrivacyError::UnknownEncryptionIndex { index: u16::MAX })?;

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
    fn keypair(&self) -> &Keypair {
        TapeKey::keypair(self)
    }

    fn pubkey(&self) -> Pubkey {
        TapeKey::pubkey(self)
    }

    fn address(&self) -> Address {
        TapeKey::address(self)
    }

    /// The cassette derives or holds the tape's encryption key
    fn encryption_key(&self) -> Result<Option<EncryptionKey>, PrivacyError> {
        Ok(Some(self.get_encryption_key()?))
    }
}

/// A delegate authorized to write to a tape it does not own.
pub struct TapeDelegate {
    signing_key: Keypair,
    tape: Address,
    encryption_key: Option<EncryptionKey>,
}

impl TapeDelegate {
    /// Bind a delegate keypair to the tape it may operate on.
    pub fn new(keypair: Keypair, tape: Address) -> Self {
        Self {
            signing_key: keypair,
            tape,
            encryption_key: None,
        }
    }

    /// The tape this delegate operates on.
    pub fn tape(&self) -> Address {
        self.tape
    }

    /// Hold the tape's encryption key, so this delegate's private writes are encrypted
    pub fn set_encryption_key(&mut self, key: EncryptionKey) {
        self.encryption_key = Some(key);
    }
}

impl TapeOperator for TapeDelegate {
    fn keypair(&self) -> &Keypair {
        &self.signing_key
    }

    fn pubkey(&self) -> Pubkey {
        self.signing_key.pubkey()
    }

    fn address(&self) -> Address {
        self.tape
    }

    /// A delegate holds no cassette, so it has an encryption key only once one was supplied
    fn encryption_key(&self) -> Result<Option<EncryptionKey>, PrivacyError> {
        Ok(self.encryption_key.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytemuck::Zeroable;
    use tape_core::types::TapeNumber;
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

    // operator trait matches TapeKey's inherent accessors
    #[test]
    fn operator_accessors() {
        let key = TapeKey::generate();
        let operator: &dyn TapeOperator = &key;
        assert_eq!(operator.pubkey(), key.pubkey());
        assert_eq!(operator.address(), key.address());
    }

    // delegate signs with its own pubkey but targets the owner's tape
    #[test]
    fn delegate_identity() {
        let owner = TapeKey::generate();
        let delegate_keypair = Keypair::new(&mut rand::thread_rng());
        let delegate_pubkey = delegate_keypair.pubkey();
        let delegate = TapeDelegate::new(delegate_keypair, owner.address());

        assert_eq!(delegate.pubkey(), delegate_pubkey);
        assert_eq!(delegate.address(), owner.address());
        assert_ne!(delegate.pubkey(), owner.pubkey());
    }

    // one cassette gives the same read key every time, and a supplied encryption key replaces it
    #[test]
    fn cassette_read_key() {
        let mut owner = TapeKey::generate();
        let from_cassette = stored_name(&owner);

        assert_eq!(stored_name(&owner), from_cassette);

        owner.set_encryption_key(supplied_key());

        assert_ne!(stored_name(&owner), from_cassette);
    }

    // a delegate has a read key only once it holds the encryption key, and it then matches the owner's
    #[test]
    fn delegate_read_key() {
        let mut owner = TapeKey::generate();
        owner.set_encryption_key(supplied_key());
        let delegate_keypair = Keypair::new(&mut rand::thread_rng());
        let mut delegate = TapeDelegate::new(delegate_keypair, owner.address());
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
}
