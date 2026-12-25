//! SK-11: validate a batch before materializing its bytes on the selected Device.

use std::future::Future;

use anywhere_engine_store::store::{
    MAX_USER_IMAGE_BYTES, MAX_USER_IMAGE_COUNT, MAX_USER_IMAGE_TOTAL_BYTES,
    NormalizedImage, USER_IMAGE_MIME_TYPES,
};
use base64::{Engine, alphabet, engine::general_purpose::{GeneralPurpose, PAD}};
use serde::Deserialize;
use serde_json::{Map, Value};

use super::SessionError;
use crate::{AppState, device_tools::MediaAdmission, engine_store::EngineStore};

const IMAGE_BASE64: GeneralPurpose =
    GeneralPurpose::new(&alphabet::STANDARD, PAD.with_decode_allow_trailing_bits(true));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UploadImage {
    media_type: String,
    data: String,
}

struct Image {
    media_type: String,
    bytes: Vec<u8>,
}

fn decode_images(uploads: Vec<UploadImage>) -> Result<Vec<Image>, SessionError> {
    if uploads.len() > MAX_USER_IMAGE_COUNT {
        return Err(SessionError::InvalidInput("Too many images in one message"));
    }
    let mut total = 0;
    let mut images = Vec::with_capacity(uploads.len());
    for UploadImage { media_type, data } in uploads {
        if !USER_IMAGE_MIME_TYPES.contains(&media_type.as_str()) {
            return Err(SessionError::InvalidInput("Unsupported image media type"));
        }
        if data.len() as u64 > MAX_USER_IMAGE_BYTES.div_ceil(3) * 4 {
            return Err(SessionError::InvalidInput("Image exceeds its byte limit"));
        }
        let bytes = IMAGE_BASE64.decode(data).map_err(|_| SessionError::InvalidInput("Invalid image base64"))?;
        let size = bytes.len() as u64;
        total += size;
        if !(1..=MAX_USER_IMAGE_BYTES).contains(&size) || total > MAX_USER_IMAGE_TOTAL_BYTES {
            return Err(SessionError::InvalidInput("Image batch exceeds its byte limits"));
        }
        images.push(Image { media_type, bytes });
    }
    Ok(images)
}

pub(super) async fn materialize_uploads<F: Future<Output = bool> + Send>(
    state: &AppState<impl EngineStore>,
    admission: MediaAdmission<'_>,
    config: &Map<String, Value>,
    uploads: Vec<UploadImage>,
    authorize: impl Fn() -> F + Send + Sync,
) -> Result<Vec<NormalizedImage>, SessionError> {
    if uploads.is_empty() {
        return Ok(Vec::new());
    }
    let permit = state.media_slots.clone().try_acquire_owned().map_err(|_| SessionError::Unavailable)?;
    let (_permit, prepared) = tokio::task::spawn_blocking(move || {
        let prepared = decode_images(uploads).and_then(|images| {
            if images.iter().any(|image| {
                anywhere_engine_core::image::image_size(&image.bytes, &image.media_type).is_none()
            }) {
                return Err(SessionError::InvalidInput("Image header does not match its media type"));
            }
            Ok(images)
        });
        (permit, prepared)
    })
        .await.map_err(|_| SessionError::Unavailable)?;
    let prepared = prepared?;
    let MediaAdmission { product, session_id, agent_id, request_id } = admission;
    let mut attachments = Vec::with_capacity(prepared.len());
    for (index, image) in prepared.into_iter().enumerate() {
        let admission = MediaAdmission { product, session_id, agent_id, request_id };
        let blob = state.device_tools.publish_user_image(
            config, admission, &image.media_type, &image.bytes, &state.secrets, &authorize,
        ).await.map_err(SessionError::Media)?;
        let extension = match image.media_type.as_str() {
            "image/png" => "png",
            "image/jpeg" => "jpg",
            "image/webp" => "webp",
            "image/gif" => "gif",
            _ => unreachable!("media types were validated before materialization"),
        };
        attachments.push(NormalizedImage {
            device_id: blob.device_id,
            path: blob.path,
            tokens_estimated: anywhere_engine_core::image::image_tokens(&image.bytes, &image.media_type),
            mime_type: image.media_type,
            filename: format!("user-image-{index}.{extension}"),
            size: image.bytes.len() as u64,
        });
    }
    Ok(attachments)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image(media_type: &str, data: &str) -> UploadImage {
        UploadImage { media_type: media_type.into(), data: data.into() }
    }

    #[test]
    fn the_upload_batch_is_decoded_before_device_admission() {
        let valid = decode_images(vec![image("image/png", "AP8="), image("image/gif", "aGVsbG8=")]).unwrap();
        assert_eq!(valid[0].bytes, [0, 255]);
        assert_eq!(valid[1].bytes, b"hello");
        assert!(decode_images(vec![image("image/png", "aGVsbG8="), image("image/gif", "?")]).is_err());
        assert!(decode_images(vec![image("image/png", "")]).is_err());
        assert!(decode_images(vec![image("image/svg+xml", "eA==")]).is_err());
        assert!(decode_images((0..=MAX_USER_IMAGE_COUNT).map(|_| image("image/png", "eA==")).collect()).is_err());
    }
}
