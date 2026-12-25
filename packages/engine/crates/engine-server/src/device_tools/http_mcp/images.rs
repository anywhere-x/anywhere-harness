//! TL-27: validate the entire MCP image batch before publishing on the workspace Device.

use anywhere_engine_core::{Attachment, ToolCall};
use anywhere_engine_runtime::execution::DispatchFence;
use anywhere_engine_store::store::{
    MAX_USER_IMAGE_BYTES, MAX_USER_IMAGE_COUNT, MAX_USER_IMAGE_TOTAL_BYTES,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{Fault, fixed::Authority};
use crate::device_tools::MediaError;
use crate::device_tools::http::DeviceError;

struct Image<'a> {
    mime: &'a str,
    extension: &'a str,
    bytes: Vec<u8>,
}

fn decode(content: &[Value]) -> Result<Vec<Image<'_>>, Fault> {
    let mut images = Vec::new();
    let mut total = 0_u64;
    for part in content.iter().filter(|part| part["type"] == "image") {
        if images.len() >= MAX_USER_IMAGE_COUNT {
            return Err(Fault::InvalidResult);
        }
        let mime = part["mimeType"].as_str().ok_or(Fault::InvalidResult)?;
        let extension = match mime {
            "image/png" => "png",
            "image/jpeg" => "jpg",
            "image/webp" => "webp",
            "image/gif" => "gif",
            _ => return Err(Fault::InvalidResult),
        };
        let encoded = part["data"].as_str().ok_or(Fault::InvalidResult)?;
        if encoded.len() as u64 > MAX_USER_IMAGE_BYTES.div_ceil(3) * 4 {
            return Err(Fault::InvalidResult);
        }
        let bytes = STANDARD.decode(encoded).map_err(|_| Fault::InvalidResult)?;
        let size = bytes.len() as u64;
        total += size;
        if !(1..=MAX_USER_IMAGE_BYTES).contains(&size) || total > MAX_USER_IMAGE_TOTAL_BYTES {
            return Err(Fault::InvalidResult);
        }
        images.push(Image {
            mime,
            extension,
            bytes,
        });
    }
    Ok(images)
}

pub(super) async fn materialize(
    content: &[Value],
    call: &ToolCall,
    authority: Authority<'_>,
    fence: &DispatchFence<'_>,
) -> Result<Vec<Attachment>, Fault> {
    let images = decode(content)?;
    let bound = authority.bound;
    let scope = bound.scope(authority.principal);
    let mut attachments = Vec::with_capacity(images.len());
    for (index, image) in images.into_iter().enumerate() {
        let digest = format!("{:x}", Sha256::digest(&image.bytes));
        let relative = format!("media/{digest}.{}", image.extension);
        let origin = bound.request_id(
            authority.config,
            call,
            &format!("mcp-image:{}:{digest}", fence.run_id()),
        );
        let blob = bound
            .tools
            .publish(
                &authority.config.value,
                &scope,
                &origin,
                &relative,
                &digest,
                &image.bytes,
                false,
                bound.secrets,
                || async { authority.check(fence).await.is_ok() },
            )
            .await
            .map_err(|error| match error {
                MediaError::Denied => Fault::Unauthorized,
                MediaError::Unavailable => Fault::Unreachable,
                MediaError::ResultUnknown => super::fixed::device_fault(
                    "mcp.image",
                    DeviceError::unconfirmed("RESULT_UNKNOWN"),
                ),
            })?;
        attachments.push(Attachment {
            uri: anywhere_engine_store::resource_locator::device_file_uri(&blob.device_id, &blob.path),
            device_id: blob.device_id,
            path: blob.path,
            mime_type: image.mime.into(),
            filename: format!("mcp-image-{index}.{}", image.extension),
            size: image.bytes.len() as u64,
            tokens_estimated: anywhere_engine_core::image::image_tokens(&image.bytes, image.mime),
        });
    }
    Ok(attachments)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn image(data: &str, mime: &str) -> Value {
        json!({"type":"image", "data":data, "mimeType":mime})
    }

    // @scenario mcp-image-attachments@013499e73997385f
    // @proves TL-27
    #[test]
    fn validates_the_entire_image_batch_before_publication() {
        let content = [image("AP8=", "image/png"), image("aGVsbG8=", "image/jpeg")];
        let images = decode(&content).unwrap();
        assert_eq!(images[0].bytes, [0, 255]);
        assert_eq!(images[1].bytes, b"hello");
        assert_eq!(images[1].extension, "jpg");
        for invalid in [
            image("", "image/png"),
            image("?", "image/png"),
            image("eA==", "image/svg+xml"),
        ] {
            assert!(matches!(
                decode(&[content[0].clone(), invalid]),
                Err(Fault::InvalidResult)
            ));
        }
        assert!(matches!(
            decode(&vec![image("eA==", "image/gif"); MAX_USER_IMAGE_COUNT + 1]),
            Err(Fault::InvalidResult)
        ));
    }

    // @scenario mcp-image-attachments@013499e73997385f
    // @proves TL-27
    #[test]
    fn rejects_per_image_and_batch_byte_limits() {
        let bytes = vec![0_u8; MAX_USER_IMAGE_BYTES as usize];
        let encoded = STANDARD.encode(&bytes);
        assert_eq!(
            decode(&[image(&encoded, "image/webp")]).unwrap()[0]
                .bytes
                .len(),
            bytes.len()
        );
        assert!(matches!(
            decode(&[
                image(&encoded, "image/png"),
                image(&encoded, "image/png"),
                image(&encoded, "image/png")
            ]),
            Err(Fault::InvalidResult)
        ));
        let oversized = STANDARD.encode(vec![0_u8; MAX_USER_IMAGE_BYTES as usize + 1]);
        assert!(matches!(
            decode(&[image(&oversized, "image/png")]),
            Err(Fault::InvalidResult)
        ));
    }
}
