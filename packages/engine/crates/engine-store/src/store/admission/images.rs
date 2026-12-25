use serde::{Deserialize, Serialize};

use crate::store::{StoreError, valid_identifier};

/// SK-11 upload policy, applied to decoded image data only.
pub const MAX_USER_IMAGE_COUNT: usize = 10;
pub const MAX_USER_IMAGE_BYTES: u64 = 20 * 1024 * 1024;
pub const MAX_USER_IMAGE_TOTAL_BYTES: u64 = 50 * 1024 * 1024;
pub const USER_IMAGE_MIME_TYPES: &[&str] = &["image/png", "image/jpeg", "image/webp", "image/gif"];

/// Attachment produced after an authorized device confirms the materialization.
/// `path` must be the stable, content-addressed path on that device. The ordered
/// list of complete references participates in exact source-key replay (IB-03).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NormalizedImage {
    pub device_id: String,
    pub path: String,
    pub mime_type: String,
    pub filename: String,
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens_estimated: Option<u64>,
}

pub(crate) fn encode_images(images: &[NormalizedImage]) -> Result<Option<String>, StoreError> {
    if images.is_empty() {
        return Ok(None);
    }
    validate(images)?;
    serde_json::to_string(images)
        .map(Some)
        .map_err(|_| StoreError::InconsistentState)
}

pub(crate) fn decode_images(encoded: Option<&str>) -> Result<Vec<NormalizedImage>, StoreError> {
    let Some(encoded) = encoded else {
        return Ok(Vec::new());
    };
    let images: Vec<NormalizedImage> =
        serde_json::from_str(encoded).map_err(|_| StoreError::InconsistentState)?;
    validate(&images).map_err(|_| StoreError::InconsistentState)?;
    Ok(images)
}

fn validate(images: &[NormalizedImage]) -> Result<(), StoreError> {
    if images.len() > MAX_USER_IMAGE_COUNT {
        return Err(StoreError::InvalidIdentity);
    }
    let mut total = 0;
    for image in images {
        if !USER_IMAGE_MIME_TYPES.contains(&image.mime_type.as_str())
            || !valid_identifier(&image.device_id)
            || image.path.is_empty()
            || image.path.contains('\0')
            || image.path.starts_with("data:")
            || image.filename.is_empty()
            || image.filename.contains('\0')
            || !(1..=MAX_USER_IMAGE_BYTES).contains(&image.size)
        {
            return Err(StoreError::InvalidIdentity);
        }
        total += image.size;
        if total > MAX_USER_IMAGE_TOTAL_BYTES {
            return Err(StoreError::InvalidIdentity);
        }
    }
    Ok(())
}
