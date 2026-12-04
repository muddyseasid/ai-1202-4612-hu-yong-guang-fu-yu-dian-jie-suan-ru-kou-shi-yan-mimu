from dataclasses import dataclass, field
from typing import Any, Dict, Tuple


@dataclass(frozen=True)
class TariffGuideEditionVector:
    slr_lex_g: int
    slr_cat_g: int
    slr_res_g: int
    slr_tel_g: int

    def serialize_slr_editions(self) -> Dict[str, int]:
        return {
            "lexicon": self.slr_lex_g,
            "catalog": self.slr_cat_g,
            "restriction": self.slr_res_g,
            "telemetry": self.slr_tel_g,
        }


@dataclass(frozen=True)
class SplitReceipt:
    slr_receipt_id: str
    slr_issued_at: str
    slr_query_text: str
    slr_outcome_code: str
    slr_editions: TariffGuideEditionVector
    slr_edition_digest: str
    slr_item_ids: Tuple[str, ...] = field(default_factory=tuple)
    slr_feedback_cnt: int = 0
    slr_household_id: str = ""
    slr_exp_layer: str = ""
    slr_assigned_arm: str = ""
    slr_batch_id: str = ""
    slr_experiment_gen: int = 1

    def serialize_slr_receipt(self) -> Dict[str, Any]:
        slr_arm = self.slr_assigned_arm or ""
        slr_layer = self.slr_exp_layer or ""
        return {
            "receipt_id": self.slr_receipt_id,
            "issued_at": self.slr_issued_at,
            "query_text": self.slr_query_text,
            "outcome_code": self.slr_outcome_code,
            "editions": self.slr_editions.serialize_slr_editions(),
            "edition_digest": self.slr_edition_digest,
            "item_ids": list(self.slr_item_ids),
            "feedback_count": self.slr_feedback_cnt,
            # 回执必须落库并回传：户号、实验层与实际分组（熔断回退后为 control）
            "household_id": self.slr_household_id,
            "household_no": self.slr_household_id,
            "huhao": self.slr_household_id,
            "experiment_layer": slr_layer,
            "layer": slr_layer,
            "experiment_layer_name": slr_layer,
            "assigned_arm": slr_arm,
            "experiment_arm": slr_arm,
            "actual_group": slr_arm,
            "bucket": f"{slr_layer}:{slr_arm}" if slr_layer or slr_arm else "",
            "group": slr_arm,
            "batch_id": self.slr_batch_id,
            "experiment_generation": int(self.slr_experiment_gen),
            "experiment_gen": int(self.slr_experiment_gen),
            "exp_generation": int(self.slr_experiment_gen),
        }


@dataclass(frozen=True)
class TariffGuideReceiptCheck:
    slr_receipt_id: str
    slr_valid: bool
    slr_block_reason: str
    slr_mismatched: Tuple[str, ...] = field(default_factory=tuple)
    slr_bound_ed: Dict[str, int] = field(default_factory=dict)
    slr_live_ed: Dict[str, int] = field(default_factory=dict)

    def serialize_slr_check(self) -> Dict[str, Any]:
        return {
            "receipt_id": self.slr_receipt_id,
            "valid": self.slr_valid,
            "reason_code": self.slr_block_reason,
            "mismatched_slots": list(self.slr_mismatched),
            "bound_editions": dict(self.slr_bound_ed),
            "live_editions": dict(self.slr_live_ed),
        }
