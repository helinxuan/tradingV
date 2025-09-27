"""风险拦截原因的规范化与中文映射工具。"""

from __future__ import annotations

from typing import Optional

# 已知风控拦截原因的中文映射
REASON_TRANSLATIONS = {
    "symbol_in_blacklist": "标的在黑名单",
    "symbol_not_in_whitelist": "标的不在白名单",
    "existing_pending_order": "已有挂单",
    "order_frequency_limit_exceeded_per_minute": "每分钟下单次数超限",
    "order_frequency_limit_exceeded_per_day": "每日下单次数超限",
    "exceeds_single_position_limit": "超过单票持仓上限",
    "exceeds_total_exposure_limit": "超过总敞口上限",
    "insufficient_capital": "资金不足",
    "drawdown_limit_exceeded": "超出回撤限制",
    "unknown": "未知原因",
}


def normalize_reason_code(reason: Optional[str]) -> str:
    """将风控拦截原因标准化为下划线形式。"""

    if not reason:
        return "unknown"

    normalized = reason.strip().lower()
    for char in (" ", "-", "(", ")", "/", ":", ","):
        normalized = normalized.replace(char, "_")

    while "__" in normalized:
        normalized = normalized.replace("__", "_")

    normalized = normalized.strip("_")
    return normalized or "unknown"


def translate_reason_code(
    reason_code: Optional[str],
    *,
    original_text: Optional[str] = None,
) -> str:
    """给定原因代码或原始描述，返回中文描述。"""

    normalized = normalize_reason_code(reason_code or original_text)
    translated = REASON_TRANSLATIONS.get(normalized)
    if translated:
        return translated

    if original_text:
        stripped = original_text.strip()
        if stripped:
            return stripped

    if normalized and normalized != "unknown":
        return normalized.replace("_", " ")

    return REASON_TRANSLATIONS.get("unknown", "未知原因")


__all__ = [
    "REASON_TRANSLATIONS",
    "normalize_reason_code",
    "translate_reason_code",
]
