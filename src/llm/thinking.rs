//! 思考强度的统一刻度、能力表与就近回退。
//!
//! 忠实对应 pi `packages/ai/src/models.ts` 的 `getSupportedThinkingLevels` /
//! `clampThinkingLevel` 与 `catalog/reasoning.ts`：
//! - 统一七档顺序 `off < minimal < low < medium < high < xhigh < max`；
//! - 能力表里某档有厂商值就发该值，显式 `null`（[`Slot::Unsupported`]）表示该模型明确不支持，
//!   `undefined`（空位）对 `xhigh/max` 同样视为不支持，对其余档表示“支持但用厂商默认/档位名”；
//! - 请求档不支持时，**先往更高档找，再往更低档找**，都没有才退回 `off`。
//!
//! 与 pi 的唯一有意差异：本仓 `Off` 统一翻译成“不发送思考参数”，因此 `off` 恒可表达，
//! 不依赖能力表是否给 `off` 映射（pi 个别模型会在 UI 隐藏 off，但不发参数在请求层等价关闭）。
//!
//! 各协议私有的参数形态（effort 字符串 / budget token / Google 枚举）仍由各自翻译器决定；
//! 本模块只负责“选哪一档、该档有没有厂商值”。

use crate::types::ThinkingLevel;

use ThinkingLevel::{High, Low, Max, Medium, Minimal, Off, XHigh};

/// 统一档位顺序（对齐 pi `EXTENDED_THINKING_LEVELS`）。
pub const ORDER: [ThinkingLevel; 7] = [Off, Minimal, Low, Medium, High, XHigh, Max];

/// 单个档位在某模型能力表中的映射状态。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Slot {
    /// pi 能力表里的显式 `null`：该档明确不支持。
    Unsupported,
    /// 映射到厂商私有取值（如 `"high"` / `"xhigh"`）。
    Wire(String),
}

/// 一个模型的思考能力表。
///
/// 空位（`None`）对应 pi 的 `undefined`：常规档视为支持但无覆盖值，`xhigh/max` 视为不支持。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ThinkingCapability {
    /// 模型是否具备推理/思考能力（pi `model.reasoning`）。
    pub reasoning: bool,
    slots: [Option<Slot>; 7],
}

impl ThinkingCapability {
    /// 无思考能力的模型（仅能表达关闭）。
    pub fn none() -> Self {
        Self::default()
    }

    /// 有思考能力、尚未填写逐档映射。
    pub fn reasoning() -> Self {
        Self {
            reasoning: true,
            ..Default::default()
        }
    }

    /// 显式标记某档不支持（pi 的 `thinkingLevelMap[level] = null`）。
    pub fn deny(mut self, level: ThinkingLevel) -> Self {
        self.slots[index(level)] = Some(Slot::Unsupported);
        self
    }

    /// 把某档映射到厂商取值。
    pub fn map(mut self, level: ThinkingLevel, wire: impl Into<String>) -> Self {
        self.slots[index(level)] = Some(Slot::Wire(wire.into()));
        self
    }

    /// 连续支持 `minimal` 到 `top`，厂商值直接用档位的小写名（多数 OpenAI 风格协议如此）。
    /// `xhigh/max` 等更高档保持空位，按规则视为不支持。
    pub fn continuous_named(top: ThinkingLevel) -> Self {
        let mut cap = Self::reasoning();
        for level in [Minimal, Low, Medium, High, XHigh, Max] {
            if index(level) <= index(top) {
                cap.slots[index(level)] = Some(Slot::Wire(wire_name(level).to_string()));
            }
        }
        cap
    }

    /// 该档是否可表达（含就近回退前的精确判定）。
    pub fn is_supported(&self, level: ThinkingLevel) -> bool {
        if level == Off {
            return true;
        }
        if !self.reasoning {
            return false;
        }
        match &self.slots[index(level)] {
            Some(Slot::Unsupported) => false,
            Some(Slot::Wire(_)) => true,
            // 空位：xhigh/max 必须有显式映射才算支持；其余常规档默认支持。
            None => !matches!(level, XHigh | Max),
        }
    }

    /// 所有可表达档位，按统一顺序。
    pub fn supported_levels(&self) -> Vec<ThinkingLevel> {
        ORDER
            .into_iter()
            .filter(|l| self.is_supported(*l))
            .collect()
    }

    /// 就近选档：先保持/向上找，再向下找，最后退回 `off`。
    pub fn clamp(&self, requested: ThinkingLevel) -> ThinkingLevel {
        let available = self.supported_levels();
        if available.contains(&requested) {
            return requested;
        }

        let i = index(requested);
        for candidate in &ORDER[i..] {
            if available.contains(candidate) {
                return *candidate;
            }
        }
        for j in (0..i).rev() {
            if available.contains(&ORDER[j]) {
                return ORDER[j];
            }
        }
        *available.first().unwrap_or(&Off)
    }

    /// 选档并取出厂商映射值；关闭/无覆盖值时返回 `None`（调用方据此省略思考参数）。
    pub fn resolve_wire(&self, requested: ThinkingLevel) -> Option<String> {
        let chosen = self.clamp(requested);
        match &self.slots[index(chosen)] {
            Some(Slot::Wire(value)) => Some(value.clone()),
            _ => None,
        }
    }
}

fn index(level: ThinkingLevel) -> usize {
    ORDER
        .iter()
        .position(|l| *l == level)
        .expect("ThinkingLevel 必在 ORDER 中")
}

/// 档位的标准小写线名（off/minimal/low/medium/high/xhigh/max）。
pub fn wire_name(level: ThinkingLevel) -> &'static str {
    match level {
        Off => "off",
        Minimal => "minimal",
        Low => "low",
        Medium => "medium",
        High => "high",
        XHigh => "xhigh",
        Max => "max",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_reasoning_model_only_accepts_off() {
        let cap = ThinkingCapability::none();
        assert_eq!(cap.supported_levels(), vec![Off]);
        assert_eq!(cap.clamp(High), Off);
        assert_eq!(cap.resolve_wire(High), None);
    }

    #[test]
    fn continuous_high_folds_xhigh_max_down_to_high() {
        let cap = ThinkingCapability::continuous_named(High);
        assert_eq!(cap.clamp(XHigh), High);
        assert_eq!(cap.clamp(Max), High);
        assert_eq!(cap.resolve_wire(Max).as_deref(), Some("high"));
        assert_eq!(cap.resolve_wire(Medium).as_deref(), Some("medium"));
        assert_eq!(cap.resolve_wire(Off), None);
    }

    #[test]
    fn continuous_xhigh_folds_max_to_xhigh_but_keeps_xhigh() {
        let cap = ThinkingCapability::continuous_named(XHigh);
        assert_eq!(cap.clamp(Max), XHigh);
        assert_eq!(cap.resolve_wire(Max).as_deref(), Some("xhigh"));
        assert_eq!(cap.resolve_wire(XHigh).as_deref(), Some("xhigh"));
    }

    #[test]
    fn prefers_higher_then_lower_across_a_gap() {
        // 只保留 low 与 xhigh，中间的 medium/high 显式标记不支持；请求 medium：
        // 先向上跳过被禁的 high，命中 xhigh，而不是向下 low。
        let cap = ThinkingCapability::reasoning()
            .map(Low, "low")
            .map(XHigh, "xhigh")
            .deny(Medium)
            .deny(High);
        assert_eq!(cap.clamp(Medium), XHigh);

        // 请求 max：向上无，再向下命中 xhigh。
        assert_eq!(cap.clamp(Max), XHigh);

        // 显式 null 的档位即使在中间也不选它。
        let cap2 = ThinkingCapability::continuous_named(High).deny(High);
        assert_eq!(cap2.clamp(XHigh), Medium);
    }

    #[test]
    fn high_tiers_require_explicit_mapping() {
        // 仅有 reasoning=true，常规档默认支持，xhigh/max 不支持。
        let cap = ThinkingCapability::reasoning();
        assert!(cap.is_supported(Medium));
        assert!(!cap.is_supported(XHigh));
        assert!(!cap.is_supported(Max));
        assert_eq!(cap.clamp(XHigh), High);
    }
}
