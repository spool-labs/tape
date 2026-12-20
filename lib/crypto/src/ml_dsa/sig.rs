#![allow(unexpected_cfgs)]

#[cfg(not(target_os = "solana"))]
use ml_dsa::{MlDsa44, Signature as MlDsaSignature, VerifyingKey};

#[cfg(not(target_os = "solana"))]
use crate::address::Address;

#[cfg(not(target_os = "solana"))]
use super::consts::{ML_DSA_44_PUBKEY_LEN, ML_DSA_44_SIG_LEN};
#[cfg(not(target_os = "solana"))]
use super::errors::MlDsaError;
#[cfg(not(target_os = "solana"))]
use super::utils::derive_ml_dsa_44_address;

/// Verify an ML-DSA-44 signature bound to a derived signer address.
///
/// Checks that the public key and bump derive the given address, then verifies
/// the signature over the message using the address as signing context.
#[cfg(not(target_os = "solana"))]
pub fn sig_verify(
    address: &Address,
    bump: u8,
    public_key: &[u8; ML_DSA_44_PUBKEY_LEN],
    message: &[u8],
    signature: &[u8; ML_DSA_44_SIG_LEN],
) -> Result<(), MlDsaError> {
    if derive_ml_dsa_44_address(bump, public_key) != Some(*address) {
        return Err(MlDsaError::InvalidPublicKey);
    }

    let sig = MlDsaSignature::<MlDsa44>::decode(&(*signature).into())
        .ok_or(MlDsaError::InvalidSignature)?;

    let vk = VerifyingKey::<MlDsa44>::decode(&(*public_key).into());
    if vk.verify_with_context(message, address.as_ref(), &sig) {
        Ok(())
    } else {
        Err(MlDsaError::VerificationFailed)
    }
}

/// Verify an ML-DSA-44 signature, returning true if valid.
#[cfg(not(target_os = "solana"))]
pub fn verify(
    address: &Address,
    bump: u8,
    public_key: &[u8; ML_DSA_44_PUBKEY_LEN],
    message: &[u8],
    signature: &[u8; ML_DSA_44_SIG_LEN],
) -> bool {
    sig_verify(address, bump, public_key, message, signature).is_ok()
}

#[cfg(all(test, not(target_os = "solana")))]
mod tests {
    use crate::address::Address;

    use super::{sig_verify, verify};
    use crate::ml_dsa::{Keypair, MlDsaError};

    // ML-DSA-44 sign/verify accepts valid signatures and rejects tampered inputs
    #[test]
    fn sign_and_verify() {
        let keypair = Keypair::new().expect("generate keypair");
        let other = Keypair::new().expect("generate other keypair");
        let message = b"solana v2 post-quantum transaction body";

        let signature = keypair.try_sign(message).expect("sign message");

        assert!(verify(
            &keypair.address(),
            keypair.bump(),
            keypair.public_key(),
            message,
            signature.as_bytes(),
        ));

        // Tampered message
        assert!(matches!(
            sig_verify(
                &keypair.address(),
                keypair.bump(),
                keypair.public_key(),
                b"solana v2 post-quantum transaction bodY",
                signature.as_bytes(),
            ),
            Err(MlDsaError::VerificationFailed)
        ));

        // Tampered signature
        let mut bad_sig = signature.to_bytes();
        bad_sig[0] ^= 0x01;
        assert!(!verify(
            &keypair.address(),
            keypair.bump(),
            keypair.public_key(),
            message,
            &bad_sig,
        ));

        // Wrong address
        let wrong_address = Address::new_unique();
        assert!(matches!(
            sig_verify(
                &wrong_address,
                keypair.bump(),
                keypair.public_key(),
                message,
                signature.as_bytes(),
            ),
            Err(MlDsaError::InvalidPublicKey)
        ));

        // Wrong bump
        let wrong_bump = keypair.bump().wrapping_sub(1);
        assert!(matches!(
            sig_verify(
                &keypair.address(),
                wrong_bump,
                keypair.public_key(),
                message,
                signature.as_bytes(),
            ),
            Err(MlDsaError::InvalidPublicKey)
        ));

        // Substituted public key
        assert!(matches!(
            sig_verify(
                &keypair.address(),
                keypair.bump(),
                other.public_key(),
                message,
                signature.as_bytes(),
            ),
            Err(MlDsaError::InvalidPublicKey)
        ));
    }

    // Deterministic ML-DSA-44 signing is byte-identical across calls and verifies identically to randomized signing
    #[test]
    fn sign_deterministic_and_verify() {
        let seed: [u8; 32] = core::array::from_fn(|i| i as u8);
        let keypair = Keypair::from_seed(&seed).expect("derive keypair");
        let message = b"deterministic fips 204 ml-dsa-44 test message";

        let det1 = keypair.sign_deterministic(message);
        let det2 = keypair.sign_deterministic(message);
        let det3 = keypair
            .try_sign_deterministic(message)
            .expect("try_sign_deterministic");
        let rand_sig = keypair.try_sign(message).expect("randomized try_sign");

        assert_eq!(det1, det2);
        assert_eq!(det1, det3);
        assert_ne!(det1, rand_sig);

        assert!(verify(
            &keypair.address(),
            keypair.bump(),
            keypair.public_key(),
            message,
            det1.as_bytes(),
        ));
        assert!(verify(
            &keypair.address(),
            keypair.bump(),
            keypair.public_key(),
            message,
            rand_sig.as_bytes(),
        ));
        assert!(!verify(
            &keypair.address(),
            keypair.bump(),
            keypair.public_key(),
            b"tampered message",
            det1.as_bytes(),
        ));
    }
}
