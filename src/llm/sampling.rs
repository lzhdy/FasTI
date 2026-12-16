//! 采样参数到请求体的映射。
//!
//! 对齐 pi `api/simple-options.ts` 的 `resolveSamplingParams` 与各协议里的
//! `Object.assign(params, samplingParams)`：温度是内核唯一跨家族显式识别的数值。
//! pi 的模型级 / 思考档级默认值来自模型能力数据；本仓能力目录尚未抽取这两层默认，
//! 因此这里只承接请求级显式值（等价于 pi 前两层为 `undefined`），不编造模型默认。
//!
//! 各家族对采样字段的支持面不同，落点严格按 pi：
//! - OpenAI Chat / Mistral / Responses：温度在顶层，且 `samplingParams` 自由字典直接展开；
//! - Anthropic：顶层温度，但扩展思考开启或模型不支持温度时不发；
//! - Google Gemini：`generationConfig.temperature`；
//! - Bedrock Converse：`inferenceConfig.temperature`；
//! - Google Interactions 私有协议没有温度字段，不发送（pi 同样不发）。

use serde_json::{json, Value};

use crate::types::CallOptions;

/// OpenAI Chat Completions / Mistral / OpenAI Responses 共用的顶层采样落点。
///
/// 顺序与 pi `openai-completions.ts` 一致：先写一等 `temperature`，再展开透传字典，
/// 因此字典里若出现同名 `temperature`，以后展开的值为准（对应 pi 中 `samplingParams`
/// 在独立温度字段之后 `Object.assign` 的覆盖语义）。
pub fn apply_openai_top_level(body: &mut Value, options: &CallOptions) {
    if let Some(temperature) = options.temperature {
        body["temperature"] = json!(temperature);
    }
    if !options.sampling.is_empty() {
        if let Some(obj) = body.as_object_mut() {
            for (key, value) in &options.sampling {
                obj.insert(key.clone(), value.clone());
            }
        }
    }
}

/// Anthropic 顶层温度门控（对齐 pi `anthropic-messages.ts`）。
///
/// 扩展思考开启时温度与思考不兼容；`supports_temperature=false` 对应模型 compat
/// 显式不支持（pi `compat.supportsTemperature ?? true` 的关闭分支）。
///
/// 注：pi 还有 `!model.compat.supportsMidConvoEffort` 这一抑制条件；本仓能力表尚未
/// 抽取该标志，暂按“不因此抑制”处理，等能力数据补齐后再加，不臆造模型判定。
pub fn apply_anthropic(
    body: &mut Value,
    temperature: Option<f64>,
    thinking_enabled: bool,
    supports_temperature: bool,
) {
    if let Some(temperature) = temperature {
        if !thinking_enabled && supports_temperature {
            body["temperature"] = json!(temperature);
        }
    }
}

/// Google Gemini：温度落在 `generationConfig.temperature`，与 thinkingConfig 同级共存。
pub fn apply_google_generation_config(body: &mut Value, temperature: Option<f64>) {
    if let Some(temperature) = temperature {
        if let Some(root) = body.as_object_mut() {
            let cfg = root.entry("generationConfig").or_insert_with(|| json!({}));
            if let Some(cfg_obj) = cfg.as_object_mut() {
                cfg_obj.insert("temperature".into(), json!(temperature));
            }
        }
    }
}

/// Bedrock Converse：温度落在 `inferenceConfig.temperature`，与 `maxTokens` 同级。
pub fn apply_bedrock_inference_config(body: &mut Value, temperature: Option<f64>) {
    if let Some(temperature) = temperature {
        if let Some(root) = body.as_object_mut() {
            let cfg = root.entry("inferenceConfig").or_insert_with(|| json!({}));
            if let Some(cfg_obj) = cfg.as_object_mut() {
                cfg_obj.insert("temperature".into(), json!(temperature));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn openai_writes_temperature_and_passthrough_keys() {
        let mut body = json!({"model": "m"});
        let mut options = CallOptions {
            temperature: Some(0.2),
            ..Default::default()
        };
        options.sampling.insert("top_p".into(), json!(0.9));
        options
            .sampling
            .insert("frequency_penalty".into(), json!(0.1));

        apply_openai_top_level(&mut body, &options);

        assert_eq!(body["temperature"], json!(0.2));
        assert_eq!(body["top_p"], json!(0.9));
        assert_eq!(body["frequency_penalty"], json!(0.1));
        assert_eq!(body["model"], json!("m"));
    }

    #[test]
    fn openai_empty_options_leave_body_unchanged() {
        let mut body = json!({"model": "m", "stream": true});
        let before = body.clone();
        apply_openai_top_level(&mut body, &CallOptions::default());
        assert_eq!(body, before);
    }

    #[test]
    fn openai_dictionary_overrides_standalone_temperature() {
        let mut body = json!({});
        let mut options = CallOptions {
            temperature: Some(0.2),
            ..Default::default()
        };
        options.sampling.insert("temperature".into(), json!(0.7));

        apply_openai_top_level(&mut body, &options);

        assert_eq!(body["temperature"], json!(0.7));
    }

    #[test]
    fn anthropic_suppressed_while_thinking_or_unsupported() {
        let mut body = json!({});
        apply_anthropic(&mut body, Some(0.3), true, true);
        assert!(body.get("temperature").is_none());

        let mut body = json!({});
        apply_anthropic(&mut body, Some(0.3), false, false);
        assert!(body.get("temperature").is_none());

        let mut body = json!({});
        apply_anthropic(&mut body, Some(0.3), false, true);
        assert_eq!(body["temperature"], json!(0.3));

        let mut body = json!({});
        apply_anthropic(&mut body, None, false, true);
        assert!(body.get("temperature").is_none());
    }

    #[test]
    fn google_merges_with_existing_generation_config() {
        let mut body = json!({"generationConfig": {"thinkingConfig": {"thinkingBudget": 1024}}});
        apply_google_generation_config(&mut body, Some(0.4));
        assert_eq!(body["generationConfig"]["temperature"], json!(0.4));
        assert_eq!(
            body["generationConfig"]["thinkingConfig"]["thinkingBudget"],
            json!(1024)
        );

        let mut empty = json!({});
        apply_google_generation_config(&mut empty, Some(0.4));
        assert_eq!(empty["generationConfig"]["temperature"], json!(0.4));
    }

    #[test]
    fn bedrock_merges_with_existing_inference_config() {
        let mut body = json!({"inferenceConfig": {"maxTokens": 8192}});
        apply_bedrock_inference_config(&mut body, Some(0.5));
        assert_eq!(body["inferenceConfig"]["temperature"], json!(0.5));
        assert_eq!(body["inferenceConfig"]["maxTokens"], json!(8192));

        let mut empty = json!({});
        apply_bedrock_inference_config(&mut empty, Some(0.5));
        assert_eq!(empty["inferenceConfig"]["temperature"], json!(0.5));
    }
}
