//! Runs `tape object head`

use std::path::Path;

use ratatui::text::Text;
use serde::Serialize;

use tape_core::tape::TapeFlags;
use tape_core::types::StorageUnits;
use tape_crypto::address::Address;
use tape_sdk::error::TapedriveError;
use tape_sdk::object::ObjectMeta;

use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::style;
use crate::ui::format::{format_size, format_time};
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;
use super::bucket::{
    derive_owner_read_key, discover_reader_shares, is_private_tape, resolve_bucket_address,
    select_read_key_for_name, validate_name,
};
use super::list::ENCRYPTED_TYPE;

#[derive(Serialize)]
pub struct HeadOutput {
    pub bucket_address: String,
    pub name: String,
    pub size: u64,
    pub etag: String,
    pub content_type: String,
    #[serde(rename = "private")]
    pub is_private: bool,
    pub last_modified: Option<i64>,
    pub slot: u64,
}

impl CliOutput for HeadOutput {
    fn print_text(&self) {
        println!("bucket address:   {}", self.bucket_address);
        println!("object:           {}", self.name);
        println!("size:             {}", self.size);
        println!("etag:             {}", style::id(&self.etag));
        println!("content type:     {}", self.content_type);
        println!(
            "last modified:    {}",
            option_i64(self.last_modified)
        );
        println!("slot:             {}", self.slot);
    }
}

impl Styled for HeadOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![Row::text("etag", &self.etag)];
        if let Some(modified) = self.last_modified {
            rows.push(Row::text("modified", &format_time(modified)));
        }
        rows.push(Row::text("bucket", &self.bucket_address));

        let receipt = Receipt {
            headline: self.name.to_string(),
            facts: vec![
                format_size(StorageUnits::from_bytes(self.size)),
                self.content_type.to_string(),
            ],
            rows,
        };
        receipt.to_view(theme)
    }
}

pub async fn run_head(
    ctx: &Context,
    name: String,
    bucket_flag: Option<&str>,
    tape_flag: Option<&Path>,
) -> Result<HeadOutput> {
    validate_name(&name)?;
    let bucket = resolve_bucket_address(ctx, bucket_flag, tape_flag)?;

    if let Some(key) = ctx.find_cassette(tape_flag, bucket)? {
        let sdk = ctx.operator_sdk(&key)?;
        let (tape, read_key) = derive_owner_read_key(&sdk, &key).await?;
        if !TapeFlags::is_private(tape.flags) {
            match sdk.head_object(&bucket, &name).await {
                Ok(meta) => return Ok(head_output(bucket, name, meta, false)),
                Err(TapedriveError::NotFound) => {}
                Err(error) => return Err(Error::Sdk(format!("head_object: {error}"))),
            }
        }
        let meta = sdk
            .head_private_object(&read_key, name.as_bytes())
            .await
            .map_err(|e| Error::Sdk(format!("head_private_object: {e}")))?;

        return Ok(head_output(bucket, name, meta, true));
    }

    // Remote tape with no local cassette: try public object on non-private tapes first,
    // then auto-discover active on-chain shares granted to this machine's reader key.
    let sdk = ctx.sdk()?;
    let is_private = is_private_tape(&sdk, &bucket).await?;
    if !is_private {
        match sdk.head_object(&bucket, &name).await {
            Ok(meta) => return Ok(head_output(bucket, name, meta, false)),
            Err(TapedriveError::NotFound) => {}
            Err(error) => return Err(Error::Sdk(format!("head_object: {error}"))),
        }
    }

    if let Some((reader_sdk, keys)) = discover_reader_shares(ctx, &bucket).await? {
        let Some(read_key) = select_read_key_for_name(&keys, name.as_bytes()) else {
            return Err(Error::Other(format!(
                "no active share covers {name:?} on tape {bucket}"
            )));
        };
        let meta = reader_sdk
            .head_private_object(read_key, name.as_bytes())
            .await
            .map_err(|e| Error::Sdk(format!("head_private_object: {e}")))?;
        return Ok(head_output(bucket, name, meta, true));
    }

    if is_private {
        return Err(Error::Other(format!(
            "no local cassette or active share for tape {bucket}; run `tape reader` to see your reader key"
        )));
    }

    Err(Error::Sdk(format!("head_object: {}", TapedriveError::NotFound)))
}

/// Describe an object under its plain name
///
/// The content type of a private object is encrypted inside the object, and
/// a head fetches no bytes.
fn head_output(bucket: Address, name: String, meta: ObjectMeta, is_private: bool) -> HeadOutput {
    let content_type = match is_private {
        true => ENCRYPTED_TYPE,
        false => meta.content_type.to_str(),
    };

    HeadOutput {
        bucket_address: bucket.to_string(),
        name,
        size: meta.size,
        etag: meta.etag.to_string(),
        content_type: content_type.to_string(),
        is_private,
        last_modified: meta.block_time,
        slot: meta.slot.0,
    }
}

fn option_i64(value: Option<i64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "-".to_string())
}

#[cfg(test)]
mod tests {
    use tape_core::types::{ContentType, SlotNumber};
    use tape_crypto::Hash;

    use super::*;

    /// The size of the plain file the private fixtures stand for
    const PLAIN_BYTES: u64 = 10_240;

    // a head of a private object shows the size the SDK gives and says its content type is encrypted
    #[test]
    fn private_head() {
        let meta = ObjectMeta {
            size: PLAIN_BYTES,
            etag: Hash::from([7u8; 32]),
            content_type: ContentType::Unknown,
            block_time: None,
            slot: SlotNumber(9),
        };

        let head = head_output(Address::default(), "notes/a.txt".to_string(), meta, true);

        assert_eq!(head.name, "notes/a.txt");
        assert_eq!(head.size, PLAIN_BYTES);
        assert_eq!(head.content_type, ENCRYPTED_TYPE);
        assert!(head.is_private);
    }

    // a head of any other object shows the stored size and the stored content type
    #[test]
    fn public_head() {
        let meta = ObjectMeta {
            size: PLAIN_BYTES,
            etag: Hash::from([7u8; 32]),
            content_type: ContentType::TextPlain,
            block_time: None,
            slot: SlotNumber(9),
        };

        let head = head_output(Address::default(), "notes/a.txt".to_string(), meta, false);

        assert_eq!(head.size, PLAIN_BYTES);
        assert_eq!(head.content_type, "text/plain");
        assert!(!head.is_private);
    }
}
