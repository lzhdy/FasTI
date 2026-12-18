//! 各家用户消息的多模态内容块构造（照 pi `convertMessages` 中 image 分支）。
//!
//! 中立层只携带 [`ImagePart`]（base64 + MIME），各协议线格式集中在这里，避免七个网关
//! 各写一份。纯文本路径的输出与历史请求体保持一致：只有在确实带图片时才升级成块数组。

use serde_json::{json, Value};

use crate::types::ImagePart;

/// OpenAI Chat Completions / Mistral 通用 `content`：无图为字符串，有图为
/// `text` + `image_url`（data URL）块数组。
pub fn openai_chat_content(text: &str, images: &[ImagePart]) -> Value {
    if images.is_empty() {
        return json!(text);
    }
    let mut parts = Vec::with_capacity(images.len() + 1);
    if !text.is_empty() {
        parts.push(json!({"type": "text", "text": text}));
    }
    for image in images {
        parts.push(json!({
            "type": "image_url",
            "image_url": { "url": image.data_url() },
        }));
    }
    json!(parts)
}

/// OpenAI Responses 的 user `content` 块：`input_text` + `input_image`。
pub fn responses_content(text: &str, images: &[ImagePart]) -> Vec<Value> {
    let mut content = Vec::with_capacity(images.len() + 1);
    if !text.is_empty() || images.is_empty() {
        content.push(json!({"type": "input_text", "text": text}));
    }
    for image in images {
        content.push(json!({
            "type": "input_image",
            "image_url": image.data_url(),
        }));
    }
    content
}

/// 完整的 Responses user message item。
pub fn responses_user_message(text: &str, images: &[ImagePart]) -> Value {
    json!({
        "type": "message",
        "role": "user",
        "content": responses_content(text, images),
    })
}

/// Anthropic Messages 内容块：`text` + base64 `image.source`。
pub fn anthropic_blocks(text: &str, images: &[ImagePart]) -> Vec<Value> {
    let mut blocks = Vec::with_capacity(images.len() + 1);
    if !text.is_empty() || images.is_empty() {
        blocks.push(json!({"type": "text", "text": text}));
    }
    for image in images {
        blocks.push(json!({
            "type": "image",
            "source": {
                "type": "base64",
                "media_type": image.mime_type,
                "data": image.data_b64,
            },
        }));
    }
    blocks
}

/// Google Gemini `parts`：`text` + `inlineData`（camelCase 线格式）。
pub fn google_parts(text: &str, images: &[ImagePart]) -> Vec<Value> {
    let mut parts = Vec::with_capacity(images.len() + 1);
    if !text.is_empty() || images.is_empty() {
        parts.push(json!({"text": text}));
    }
    for image in images {
        parts.push(json!({
            "inlineData": {
                "mimeType": image.mime_type,
                "data": image.data_b64,
            },
        }));
    }
    parts
}

/// Google Interactions（`user_input.content`）块：pi 用私有简化形态
/// `{type:"image", mime_type, data}`。
pub fn interactions_blocks(text: &str, images: &[ImagePart]) -> Vec<Value> {
    let mut content = Vec::with_capacity(images.len() + 1);
    if !text.is_empty() {
        content.push(json!({"type": "text", "text": text}));
    }
    for image in images {
        content.push(json!({
            "type": "image",
            "mime_type": image.mime_type,
            "data": image.data_b64,
        }));
    }
    content
}

/// Bedrock Converse 支持的图片格式枚举（pi `createImageBlock`）。
fn bedrock_format(mime_type: &str) -> Option<&'static str> {
    let subtype = mime_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .rsplit('/')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    match subtype.as_str() {
        "jpg" | "jpeg" => Some("jpeg"),
        "png" => Some("png"),
        "gif" => Some("gif"),
        "webp" => Some("webp"),
        _ => None,
    }
}

/// Bedrock Converse `content` 块：`{text}` 与
/// `{image:{format, source:{bytes}}}`。不在白名单内的 MIME 无法作为 Bedrock 图片枚举，
/// 不臆造格式，改为在同一位置给模型一条省略说明。
pub fn bedrock_blocks(text: &str, images: &[ImagePart]) -> Vec<Value> {
    let mut blocks = Vec::with_capacity(images.len() + 1);
    if !text.is_empty() || images.is_empty() {
        blocks.push(json!({"text": text}));
    }
    for image in images {
        if let Some(format) = bedrock_format(&image.mime_type) {
            blocks.push(json!({
                "image": {
                    "format": format,
                    "source": { "bytes": image.data_b64 },
                },
            }));
        } else {
            blocks.push(json!({
                "text": format!(
                    "An image ({}) cannot be sent to Bedrock Converse and was left out.",
                    image.mime_type
                )
            }));
        }
    }
    blocks
}

#[cfg(test)]
mod tests {
    use super::*;

    fn img() -> ImagePart {
        ImagePart::new("QUJD", "image/png")
    }

    #[test]
    fn openai_and_mistral_share_image_url_shape() {
        assert_eq!(openai_chat_content("hi", &[]), json!("hi"));
        let v = openai_chat_content("看", &[img()]);
        assert_eq!(v[0], json!({"type": "text", "text": "看"}));
        assert_eq!(
            v[1],
            json!({"type": "image_url", "image_url": {"url": "data:image/png;base64,QUJD"}})
        );
    }

    #[test]
    fn responses_uses_input_image_with_data_url_string() {
        let msg = responses_user_message("看", &[img()]);
        assert_eq!(msg["type"], "message");
        assert_eq!(msg["role"], "user");
        assert_eq!(msg["content"][0]["type"], "input_text");
        assert_eq!(
            msg["content"][1],
            json!({"type": "input_image", "image_url": "data:image/png;base64,QUJD"})
        );
    }

    #[test]
    fn anthropic_uses_base64_source() {
        let blocks = anthropic_blocks("看", &[img()]);
        assert_eq!(blocks[0], json!({"type": "text", "text": "看"}));
        assert_eq!(
            blocks[1],
            json!({
                "type": "image",
                "source": {"type": "base64", "media_type": "image/png", "data": "QUJD"}
            })
        );
    }

    #[test]
    fn google_uses_camelcase_inline_data() {
        let parts = google_parts("看", &[img()]);
        assert_eq!(parts[0], json!({"text": "看"}));
        assert_eq!(
            parts[1],
            json!({"inlineData": {"mimeType": "image/png", "data": "QUJD"}})
        );
    }

    #[test]
    fn interactions_uses_simplified_image_shape() {
        let content = interactions_blocks("看", &[img()]);
        assert_eq!(content[0], json!({"type": "text", "text": "看"}));
        assert_eq!(
            content[1],
            json!({"type": "image", "mime_type": "image/png", "data": "QUJD"})
        );
        // 空文本无图时不产生空 text 块。
        assert!(interactions_blocks("", &[]).is_empty());
    }

    #[test]
    fn bedrock_maps_mime_to_format_and_bytes() {
        let blocks = bedrock_blocks("看", &[img(), ImagePart::new("AA", "image/jpeg")]);
        assert_eq!(blocks[0], json!({"text": "看"}));
        assert_eq!(
            blocks[1],
            json!({"image": {"format": "png", "source": {"bytes": "QUJD"}}})
        );
        assert_eq!(blocks[2]["image"]["format"], "jpeg");

        // 不支持的格式不生成 image 块，但必须明确告诉模型图片被省略。
        let only_unknown = bedrock_blocks("t", &[ImagePart::new("x", "image/bmp")]);
        assert_eq!(only_unknown.len(), 2);
        assert_eq!(
            only_unknown[1],
            json!({"text": "An image (image/bmp) cannot be sent to Bedrock Converse and was left out."})
        );

        let image_only_unknown = bedrock_blocks("", &[ImagePart::new("x", "image/bmp")]);
        assert_eq!(image_only_unknown.len(), 1);
        assert!(image_only_unknown[0]["text"]
            .as_str()
            .unwrap()
            .contains("image/bmp"));

        let parameterized =
            bedrock_blocks("", &[ImagePart::new("AA", "image/jpeg; charset=binary")]);
        assert_eq!(parameterized[0]["image"]["format"], "jpeg");
    }

    #[test]
    fn image_only_messages_omit_empty_text_blocks() {
        let image = img();
        assert_eq!(
            openai_chat_content("", std::slice::from_ref(&image))[0]["type"],
            "image_url"
        );
        assert_eq!(responses_content("", std::slice::from_ref(&image)).len(), 1);
        assert_eq!(anthropic_blocks("", std::slice::from_ref(&image)).len(), 1);
        assert_eq!(google_parts("", std::slice::from_ref(&image)).len(), 1);
        assert_eq!(
            interactions_blocks("", std::slice::from_ref(&image)).len(),
            1
        );
        assert_eq!(bedrock_blocks("", std::slice::from_ref(&image)).len(), 1);

        // 无图片的空文本路径保持原有单个文本块，避免把纯文本消息变成空 content。
        assert_eq!(responses_content("", &[]).len(), 1);
        assert_eq!(anthropic_blocks("", &[]).len(), 1);
        assert_eq!(google_parts("", &[]).len(), 1);
        assert_eq!(bedrock_blocks("", &[]).len(), 1);
    }
}
