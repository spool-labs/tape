//! Encodes bytes into an upload plan and computes the etag of their write

use tape_core::erasure::MAX_GROUP_SIZE;
use tape_core::prelude::{BlobEncoding, ErasureCode, StorageUnits, StripeCount};
use tape_core::types::ContentType;
use tape_crypto::hash::hash;
use tape_crypto::prelude::Hash;
use tape_privacy::keys::read_key::ReadKey;
use tape_protocol::Api;
use tape_rpc::Rpc;
use tape_slicer::num_stripes;

use crate::codec::encoder::BlobEncoder;
use crate::error::TapedriveError;
use crate::metrics::{Operation, Phase};
use crate::tapedrive::Tapedrive;
use crate::track::helpers::encrypt_owned;
use crate::track::network_params;
use crate::track::register::{inline_write_fits, to_key_input};
use crate::transfer::uploader::SliceWithProof;

#[derive(Clone)]
pub struct UploadPlan {
    pub profile: ErasureCode,
    pub slices: Vec<SliceWithProof>,
    pub commitment_hash: Hash,
    pub storage_units: StorageUnits,
    pub stripe_size: usize,
    pub stripe_count: usize,
    pub leaves: [Hash; MAX_GROUP_SIZE],
    pub content_hash: Option<Hash>,
}

/// An etag and, for coded sizes, the encode that produced it.
pub struct ContentEtag {
    pub etag: Hash,
    pub plan: Option<UploadPlan>,
}

/// The etag content ends up with when written as a named object: the value
/// hash for inline-sized payloads, the coded commitment otherwise.
///
/// The commitment depends on the network's profile, so the same bytes get a
/// different coded etag on a network with another profile.
///
/// Encoding runs in full for coded sizes, so this trades CPU for detecting
/// unchanged content before paying for a write. A caller that then writes can
/// hand the returned plan back rather than encoding twice.
pub async fn content_etag<Data>(
    profile: ErasureCode,
    data: Data,
) -> Result<ContentEtag, TapedriveError>
where
    Data: AsRef<[u8]> + Send + 'static,
{
    content_etag_named(profile, b"", data).await
}

/// Get the etag a private one-track write of these bytes would store
///
/// The bytes are encrypted under the content key of the name and encoded as
/// the write would encode them, and nothing is written. The same bytes under
/// the same name and content type give the same etag every time.
pub async fn private_content_etag<Data>(
    profile: ErasureCode,
    key: &ReadKey,
    name: &[u8],
    content_type: ContentType,
    data: Data,
) -> Result<Hash, TapedriveError>
where
    Data: AsRef<[u8]> + Send + 'static,
{
    let stored = key.encrypt_name(name)?;
    let (content_key, encryption_index) = key.write_content_key(name)?;
    let encrypted = encrypt_owned(content_key, encryption_index, content_type, data).await?;
    let computed = content_etag_named(profile, stored.as_bytes(), encrypted).await?;

    Ok(computed.etag)
}

/// `content_etag` for a named write: the object trailer shares the inline
/// budget with the payload, so a name can push a payload that would be inline
/// unnamed onto the coded path, and the etag must follow that decision.
pub async fn content_etag_named<Data>(
    profile: ErasureCode,
    name: &[u8],
    data: Data,
) -> Result<ContentEtag, TapedriveError>
where
    Data: AsRef<[u8]> + Send + 'static,
{
    // the write's length goes by the name's length alone, so no content type and size are needed here
    let key_input = to_key_input(name, ContentType::Unknown, StorageUnits::zero());
    if inline_write_fits(key_input.as_slice(), data.as_ref().len()) {
        return Ok(ContentEtag {
            etag: hash(data.as_ref()),
            plan: None,
        });
    }
    let encode = move || prepare_checked_plan(profile, data.as_ref());
    match tokio::task::spawn_blocking(encode).await {
        Ok(plan) => {
            let plan = plan?;
            Ok(ContentEtag {
                etag: plan.commitment_hash,
                plan: Some(plan),
            })
        }
        Err(join) => Err(TapedriveError::Encoding(format!("etag encode task failed: {join}"))),
    }
}

/// Encode a blob into its upload plan on a blocking thread; encoding a 64 MiB
/// chunk is seconds of CPU work that would otherwise stall the runtime.
///
/// The network's profile picks the code, so this fetches the network state
/// first when the client has none yet.
pub(crate) async fn encode_blob<Blockchain: Rpc, Cluster: Api>(
    client: &Tapedrive<Blockchain, Cluster>,
    data: Vec<u8>,
    operation: Operation,
) -> Result<UploadPlan, TapedriveError> {
    let profile = network_params(client, Some(operation)).await?.profile;

    let encode_timer = client
        .timer(operation, Phase::Encode)
        .bytes(data.len() as u64);
    let encode = move || prepare_plan(profile, &data);
    let result = match tokio::task::spawn_blocking(encode).await {
        Ok(plan) => plan,
        Err(join) => Err(TapedriveError::Encoding(format!("encode task failed: {join}"))),
    };
    encode_timer.finish_result(&result);
    result
}

/// Refuse a plan that is not the encode of `data`, which would otherwise store
/// the wrong content under an etag computed from the right one.
pub(crate) fn check_plan_matches(plan: &UploadPlan, data: &[u8]) -> Result<(), TapedriveError> {
    if plan.storage_units.to_bytes() != data.len() as u64 || plan.content_hash != Some(hash(data)) {
        return Err(TapedriveError::Encoding(
            "upload plan was not encoded from these bytes".into(),
        ));
    }
    Ok(())
}

/// The on-chain blob encoding a plan registers as. Its hash is a coded
/// track's `value_hash`, and the `key_hash` of one written with no name.
pub(crate) fn plan_blob(plan: &UploadPlan) -> BlobEncoding {
    BlobEncoding {
        size: plan.storage_units,
        commitment: plan.commitment_hash,
        stripe_size: StorageUnits::from_bytes(plan.stripe_size as u64),
        stripe_count: StripeCount(plan.stripe_count as u64),
        leaves: plan.leaves,
    }
}

pub(crate) fn prepare_plan(profile: ErasureCode, data: &[u8]) -> Result<UploadPlan, TapedriveError> {
    let data_len = data.len();
    let mut encoder =
        BlobEncoder::try_new(profile).map_err(|e| TapedriveError::Encoding(e.to_string()))?;
    let (slices, merkle_root, leaves) = encoder
        .encode_with_leaves(data)
        .map_err(|e| TapedriveError::Encoding(e.to_string()))?;

    // Stripe geometry must come from the encoder so the plan always matches
    // the slice metadata it just produced.
    let stripe_size = encoder.stripe_size();

    Ok(UploadPlan {
        profile,
        slices,
        commitment_hash: merkle_root,
        storage_units: StorageUnits::from_bytes(data_len as u64),
        stripe_size,
        stripe_count: num_stripes(data_len, stripe_size),
        leaves,
        content_hash: None,
    })
}

/// Encode `data` and hash it, so a write can check the plan when it comes back
fn prepare_checked_plan(profile: ErasureCode, data: &[u8]) -> Result<UploadPlan, TapedriveError> {
    let content_hash = hash(data);
    let mut plan = prepare_plan(profile, data)?;
    plan.content_hash = Some(content_hash);
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use bytemuck::Zeroable;
    use tape_api::instruction::MAX_INLINE_WRITE;
    use tape_api::state::Tape;
    use tape_core::encoding::{RSParams, TAPENET_PROFILE};
    use tape_privacy::encrypt::object::{encrypt_object, EncryptedObject};

    use crate::keys::operator::TapeOperator;
    use crate::keys::tape_key::TapeKey;
    use crate::testing::blob;

    use super::{
        check_plan_matches, content_etag, content_etag_named, hash, inline_write_fits,
        prepare_plan, private_content_etag, to_key_input, ContentType, ErasureCode, Hash,
        ReadKey, StorageUnits,
    };

    // a reused plan writes exactly what a fresh encode would have
    #[tokio::test]
    async fn plan_reuse() {
        let data = blob(MAX_INLINE_WRITE * 4);
        let computed = content_etag(TAPENET_PROFILE, data.clone()).await.expect("etag");
        let plan = computed.plan.expect("coded payload carries its plan");
        let fresh = prepare_plan(TAPENET_PROFILE, &data).expect("fresh plan");

        assert_eq!(plan.commitment_hash, fresh.commitment_hash);
        assert_eq!(computed.etag, fresh.commitment_hash);
        assert_eq!(plan.storage_units, fresh.storage_units);
        assert_eq!(plan.stripe_size, fresh.stripe_size);
        assert_eq!(plan.stripe_count, fresh.stripe_count);
        assert_eq!(plan.leaves, fresh.leaves);
        assert_eq!(plan.slices.len(), fresh.slices.len());
    }

    // the same bytes get a different coded etag under another profile
    #[tokio::test]
    async fn etag_follows_profile() {
        let data = blob(MAX_INLINE_WRITE * 4);
        let small = ErasureCode::ReedSolomon(RSParams::new(3, 1));

        let tapenet = content_etag(TAPENET_PROFILE, data.clone()).await.expect("etag");
        let other = content_etag(small, data).await.expect("etag");

        assert_ne!(tapenet.etag, other.etag);
    }

    // a plan from a plain encode skipped the content hash, so it cannot pass as a checked reuse
    #[test]
    fn unhashed_plan() {
        let data = blob(MAX_INLINE_WRITE * 4);
        let plan = prepare_plan(TAPENET_PROFILE, &data).expect("plan");

        assert!(check_plan_matches(&plan, &data).is_err());
    }

    // a plan from other bytes is refused, whatever its length
    #[tokio::test]
    async fn unpaired_plan() {
        let data = blob(MAX_INLINE_WRITE * 4);
        let plan = content_etag(TAPENET_PROFILE, data.clone())
            .await
            .expect("etag")
            .plan
            .expect("coded plan");

        assert!(check_plan_matches(&plan, &data).is_ok());

        // Same length, different content: the length check alone would pass it.
        let mut altered = data.clone();
        altered[0] ^= 0xFF;
        assert!(check_plan_matches(&plan, &altered).is_err());

        assert!(check_plan_matches(&plan, &data[..data.len() - 1]).is_err());
    }

    // inline payloads never encode, so they carry no plan
    #[tokio::test]
    async fn inline_no_plan() {
        let data = blob(MAX_INLINE_WRITE);
        let computed = content_etag(TAPENET_PROFILE, data.clone()).await.expect("etag");

        assert!(computed.plan.is_none());
        assert_eq!(computed.etag, hash(&data));
    }

    // A payload that is inline unnamed but not with its name must take the
    // coded path, and its etag must be the coded commitment.
    #[tokio::test]
    async fn named_etag_trailer_budget() {
        let name = b"obj-23-4643.txt";
        let data = blob(MAX_INLINE_WRITE);
        let key_input = to_key_input(name, ContentType::Unknown, StorageUnits::zero());
        assert!(!inline_write_fits(key_input.as_slice(), data.len()));

        let unnamed = content_etag(TAPENET_PROFILE, data.clone()).await.expect("etag");
        assert!(unnamed.plan.is_none());

        let named = content_etag_named(TAPENET_PROFILE, name, data.clone())
            .await
            .expect("etag");
        let plan = named.plan.expect("coded plan");
        assert_eq!(named.etag, plan.commitment_hash);
    }

    const NAME: &[u8] = b"notes/a.txt";
    const NOTE: &[u8] = b"a short note";

    /// A payload too big for an inline write, so its write is coded
    const PAGE_BYTES: usize = 64 * 1024;

    fn read_key(cassette: &TapeKey) -> ReadKey {
        cassette
            .derive_read_key(&Tape::zeroed())
            .expect("derive the read key")
            .expect("a cassette gives a read key")
    }

    async fn etag(cassette: &TapeKey, name: &[u8], content_type: ContentType, data: &[u8]) -> Hash {
        let key = read_key(cassette);

        private_content_etag(TAPENET_PROFILE, &key, name, content_type, data.to_vec())
            .await
            .expect("private etag")
    }

    /// Encrypt a payload as a private write of it under `NAME` does
    fn encrypt(cassette: &TapeKey, data: &[u8]) -> EncryptedObject {
        let key = read_key(cassette);

        encrypt_object(&key, NAME, ContentType::TextPlain, data).expect("encrypt")
    }

    // an inline private write stores the hash of its encrypted bytes as its etag
    #[tokio::test]
    async fn inline_etag() {
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let encrypted = encrypt(&cassette, NOTE);

        let stored = encrypted.name.as_bytes();
        let key_input = to_key_input(stored, ContentType::Unknown, StorageUnits::zero());

        let computed = etag(&cassette, NAME, ContentType::TextPlain, NOTE).await;

        assert!(inline_write_fits(key_input.as_slice(), encrypted.data.len()));
        assert_eq!(computed, hash(&encrypted.data));
    }

    // a coded private write stores the commitment of its encrypted bytes as its etag
    #[tokio::test]
    async fn coded_etag() {
        let cassette = TapeKey::generate_ed25519().expect("tape key");
        let page = vec![0x5Au8; PAGE_BYTES];
        let encrypted = encrypt(&cassette, &page);
        let stored_name = encrypted.name.clone();
        let encoded = content_etag_named(TAPENET_PROFILE, stored_name.as_bytes(), encrypted.data)
            .await
            .expect("encode the encrypted bytes");

        let computed = etag(&cassette, NAME, ContentType::TextPlain, &page).await;

        assert!(encoded.plan.is_some());
        assert_eq!(computed, encoded.etag);
    }

    // the same object gives the same etag, and other bytes, another name or another content type give another
    #[tokio::test]
    async fn follows_content() {
        let cassette = TapeKey::generate_ed25519().expect("tape key");

        let first = etag(&cassette, NAME, ContentType::TextPlain, NOTE).await;
        let again = etag(&cassette, NAME, ContentType::TextPlain, NOTE).await;
        let changed = etag(&cassette, NAME, ContentType::TextPlain, b"a longer note").await;
        let renamed = etag(&cassette, b"notes/b.txt", ContentType::TextPlain, NOTE).await;
        let retyped = etag(&cassette, NAME, ContentType::TextMarkdown, NOTE).await;

        assert_eq!(first, again);
        assert_ne!(first, changed);
        assert_ne!(first, renamed);
        assert_ne!(first, retyped);
    }

    // another cassette gives another etag for the same object
    #[tokio::test]
    async fn follows_key() {
        let first = etag(&TapeKey::generate_ed25519().expect("tape key"), NAME, ContentType::TextPlain, NOTE).await;
        let second = etag(&TapeKey::generate_ed25519().expect("tape key"), NAME, ContentType::TextPlain, NOTE).await;

        assert_ne!(first, second);
    }
}
