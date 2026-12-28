//! 共享值类型的兼容导入路径。

pub use crate::contracts::types::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_409_is_classified_conflict_and_retryable() {
        let code = ErrorCode::from_http(409);
        let error = ModelError::new(code, "conflict");
        assert_eq!(code, ErrorCode::Conflict);
        assert!(code.retryable());
        assert!(error.should_retry());
    }

    #[test]
    fn retryable_http_statuses_classify_to_retryable_codes() {
        // 对齐 pi provider-retry.ts 固定提交 cd55b23：408/409/429/≥500 可重试；
        // 本仓把 ≥500 细分到 Server/Timeout/Overloaded，三者都在可重试集合内。
        let cases: &[(u16, ErrorCode)] = &[
            (408, ErrorCode::Timeout),
            (409, ErrorCode::Conflict),
            (429, ErrorCode::RateLimit),
            (500, ErrorCode::Server),
            (503, ErrorCode::Server),
            (504, ErrorCode::Timeout),
            (529, ErrorCode::Overloaded),
            (501, ErrorCode::Server), // 未逐一枚举的 5xx 走兜底 Server
        ];
        for (status, expected) in cases {
            let code = ErrorCode::from_http(*status);
            assert_eq!(code, *expected, "HTTP {status} 归类不符");
            assert!(code.retryable(), "HTTP {status} 应可重试");
            assert!(
                ModelError::new(code, "status").should_retry(),
                "HTTP {status} 默认应进退避"
            );
        }
    }

    #[test]
    fn non_retryable_http_statuses_classify_to_non_retryable_codes() {
        let cases: &[(u16, ErrorCode)] = &[
            (401, ErrorCode::Auth),
            (402, ErrorCode::Quota),
            (403, ErrorCode::Quota),
            (400, ErrorCode::InvalidRequest),
            (413, ErrorCode::ContextTooLong),
            (422, ErrorCode::InvalidRequest),
            (404, ErrorCode::Unknown),
            (451, ErrorCode::Unknown),
        ];
        for (status, expected) in cases {
            let code = ErrorCode::from_http(*status);
            assert_eq!(code, *expected, "HTTP {status} 归类不符");
            assert!(!code.retryable(), "HTTP {status} 不应自动退避");
            assert!(
                !ModelError::new(code, "status").should_retry(),
                "HTTP {status} 默认不应重试"
            );
        }
    }

    #[test]
    fn context_tokens_sum_input_output_and_cache_without_reasoning() {
        // reasoning 通常已包含在 output 中，不重复相加；缓存读写都计入请求总量。
        let usage = Usage {
            input_tokens: 100,
            output_tokens: 10,
            reasoning_tokens: Some(999),
            cache_read_tokens: Some(20),
            cache_write_tokens: Some(30),
        };
        assert_eq!(usage.context_tokens(), 160);
    }

    #[test]
    fn context_tokens_treat_missing_cache_as_zero() {
        let usage = Usage {
            input_tokens: 50,
            output_tokens: 5,
            ..Usage::default()
        };
        assert_eq!(usage.context_tokens(), 55);
    }

    #[test]
    fn context_tokens_does_not_overflow_on_extreme_totals() {
        let usage = Usage {
            input_tokens: u64::MAX,
            output_tokens: 1,
            ..Usage::default()
        };
        assert_eq!(usage.context_tokens(), u64::MAX);
    }
}
