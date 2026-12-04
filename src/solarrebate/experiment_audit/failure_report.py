"""回执反馈请求体的“核账失败上报”识别与结果码归一化。

同一 ``POST /api/v1/receipts/<id>/feedback`` 入口既承载既有通用确认反馈
（陈旧回执仍按四维世代拦截 409），也承载农户凭回执提交的核账失败上报
（走幂等分桶与覆盖率门控护栏，且不因世代漂移/熔断而拒收晚到样本）。
"""

from __future__ import annotations

from typing import Any, Dict, Optional

from solarrebate.bucket_health.feedback_buckets import SLR_RESULT_RECONCILE_FAILED

#: 显式“类型/事件”字段中表示核账失败的取值（统一小写、去空格后匹配）。
SLR_FAILURE_TYPE_TOKENS = frozenset(
    {
        "failure",
        "failed",
        "fail",
        "error",
        "reconcile_failed",
        "reconciliation_failed",
        "reconcile_failure",
        "settle_reconcile_failed",
        "settlement_reconcile_failed",
        "account_reconcile_failed",
        "account_check_failed",
        "settle_failed",
        "billing_check_failed",
        "核账失败",
        "核账失败上报",
        "结算核账失败",
        "余电结算核账失败",
        "失败上报",
    }
)

#: 结果/状态字段中表示失败的取值。
SLR_FAILURE_RESULT_TOKENS = frozenset(
    {
        "failure",
        "failed",
        "fail",
        "error",
        "errored",
        "reconcile_failed",
        "reconciliation_failed",
        "settle_reconcile_failed",
        "account_reconcile_failed",
        "settle_failed",
        "核账失败",
        "核对失败",
        "账单核对失败",
        "结算失败",
        "上报失败",
        "0",
    }
)

SLR_TYPE_KEYS = (
    "report_type",
    "feedback_type",
    "event_type",
    "kind",
    "type",
    "report_kind",
    "feedback_kind",
    "event",
    "category",
)

SLR_RESULT_KEYS = (
    "result",
    "status",
    "outcome",
    "report_result",
    "check_result",
    "reconcile_result",
    "verify_result",
    "settle_result",
    "bill_result",
)

SLR_BOOL_FAILURE_KEYS = (
    "failure",
    "is_failure",
    "failed",
    "is_failed",
    "reconcile_failed",
    "account_failed",
    "check_failed",
    "settle_failed",
    "has_failure",
)


def slr__norm_token(slr_value: Any) -> str:
    return str(slr_value).strip().lower().replace("-", "_").replace(" ", "_")


def slr_detect_failure_report(slr_body: Any) -> Optional[str]:
    """若请求体表达一次核账失败上报，返回归一化结果码；否则返回 None。"""
    if not isinstance(slr_body, dict):
        return None

    for slr_key in SLR_TYPE_KEYS:
        if slr_key in slr_body and slr_body[slr_key] is not None:
            slr_token = slr__norm_token(slr_body[slr_key])
            if slr_token in SLR_FAILURE_TYPE_TOKENS:
                return SLR_RESULT_RECONCILE_FAILED

    for slr_key in SLR_RESULT_KEYS:
        if slr_key in slr_body and slr_body[slr_key] is not None:
            slr_token = slr__norm_token(slr_body[slr_key])
            if slr_token in SLR_FAILURE_RESULT_TOKENS:
                return SLR_RESULT_RECONCILE_FAILED

    for slr_key in SLR_BOOL_FAILURE_KEYS:
        if slr_body.get(slr_key) is True or str(slr_body.get(slr_key)).strip().lower() in ("true", "1", "yes"):
            return SLR_RESULT_RECONCILE_FAILED

    if slr_body.get("success") is False or str(slr_body.get("success")).strip().lower() in ("false", "0", "no"):
        return SLR_RESULT_RECONCILE_FAILED

    return None


def slr_is_failure_report_body(slr_body: Any) -> bool:
    """布尔判定：该反馈请求是否应进入失败上报链路。"""
    return slr_detect_failure_report(slr_body) is not None


def slr_resolve_household_id(slr_values: Dict[str, Any]) -> str:
    """从路由请求参数/请求体中按别名链解析户号，缺失时回退分流主体/授权用户。"""
    slr_alias_keys = (
        "household_id",
        "household_no",
        "household_number",
        "household_code",
        "huhao",
        "hu_hao",
        "hu_no",
        "customer_id",
        "customer_no",
        "account_id",
        "account_no",
        "meter_id",
        "meter_no",
        "meter_number",
        "electric_meter_id",
    )
    for slr_key in slr_alias_keys:
        slr_val = slr_values.get(slr_key)
        if slr_val is not None and str(slr_val).strip():
            return str(slr_val).strip()
    for slr_key in ("subject_id", "user_id", "subject", "meter"):
        slr_val = slr_values.get(slr_key)
        if slr_val is not None and str(slr_val).strip():
            return str(slr_val).strip()
    return ""


def slr_resolve_batch_id(slr_values: Dict[str, Any]) -> str:
    """解析同批曝光批次号（未提供时为空串，桶按实验层聚合）。"""
    for slr_key in ("batch_id", "experiment_batch", "exposure_batch", "batch_no", "cohort_id"):
        slr_val = slr_values.get(slr_key)
        if slr_val is not None and str(slr_val).strip():
            return str(slr_val).strip()
    return ""
