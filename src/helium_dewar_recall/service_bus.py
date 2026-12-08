from __future__ import annotations

import json
import math
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

from helium_dewar_recall.boiloff_ips_ranker import BoiloffIpsRankerService, RankCandidateInput
from helium_dewar_recall.cryo_depot_recall import CryoDepotRecallService, DewarVesselSpec
from helium_dewar_recall.db_wal import WalDatabase, utc_iso_now
from helium_dewar_recall.dewar_eval_suite import DewarEvalSuiteService
from helium_dewar_recall.dewar_req_lexer import DewarReqLexerService, ParsedDewarRequest
from helium_dewar_recall.hazmat_permit_gate import GatePolicyConfig, HazmatPermitGateService
from helium_dewar_recall.hazmat_policy_vault import HazmatPolicyVaultService, PolicyRulePayload
from helium_dewar_recall.helium_audit_ledger import HeliumAuditLedgerService
from helium_dewar_recall.vessel_quota_alloc import HospitalQuotaDemand, VesselQuotaAllocService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


DEFAULT_RECHECK_BUDGET_SECONDS = 8.0
MAX_RECHECK_BUDGET_SECONDS = 60.0
ROUND_RECHECK_TIME_CAP_SECONDS = 0.5
MAX_RECHECK_VESSELS = 64


@dataclass
class DispatchReceipt:
    """Per-request release receipt: usable vessels, blocked vessels, and re-check provenance."""

    request_id: str
    hospital_id: str
    emergency_tier: int
    requested_vessels: int
    usable_vessels: list[dict[str, Any]] = field(default_factory=list)
    blocked_vessels: list[dict[str, Any]] = field(default_factory=list)
    shortfall_vessels: int = 0
    recall_candidate_count: int = 0
    gated_candidate_count: int = 0
    total_fleet_count: int = 0
    recheck_rounds: int = 0
    recheck_triggered: bool = False
    recheck_scope: int = 0
    recheck_lookahead: int = 0
    deadline_hit: bool = False
    backfilled_vessels: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "hospital_id": self.hospital_id,
            "emergency_tier": self.emergency_tier,
            "requested_vessels": self.requested_vessels,
            "usable_vessels": list(self.usable_vessels),
            "usable_vessel_ids": [u["dewar_id"] for u in self.usable_vessels],
            "usable_count": len(self.usable_vessels),
            "blocked_vessels": list(self.blocked_vessels),
            "shortfall_vessels": self.shortfall_vessels,
            "fully_covered": self.shortfall_vessels == 0,
            "recall_candidate_count": self.recall_candidate_count,
            "gated_candidate_count": self.gated_candidate_count,
            "total_fleet_count": self.total_fleet_count,
            "recheck": {
                "triggered": self.recheck_triggered,
                "rounds": self.recheck_rounds,
                "scope_vessels": self.recheck_scope,
                "lookahead_vessels": self.recheck_lookahead,
                "deadline_hit": self.deadline_hit,
                "backfilled_vessels": list(self.backfilled_vessels),
            },
        }


def plan_recheck_scope(
    shortfall: int,
    remaining_seconds: float,
    seconds_per_vessel: float,
    demand_upper_bound: int,
    rejection_rate: float = 0.0,
) -> int:
    """Decide how many extra vessels to verify under the remaining time budget.

    The width is projected from the observed rejection rate: each compliant
    vessel costs ``1 / (1 - rejection_rate)`` checks on average, so a deficit of
    ``shortfall`` needs a scope of ``ceil(shortfall / compliance_rate)`` plus a
    one-vessel safety look-ahead. It is then capped by the remaining wall-clock
    budget, the distance to the fleet tail, and the demand's upper bound.
    """
    if shortfall <= 0 or remaining_seconds <= 0:
        return 0
    bound = max(0, int(demand_upper_bound))
    if bound <= 0:
        return 0
    per_vessel = max(1e-6, float(seconds_per_vessel))
    affordable = int(math.floor(remaining_seconds / per_vessel))
    compliance_rate = max(1e-3, 1.0 - max(0.0, min(0.999, float(rejection_rate))))
    projected = int(math.ceil(shortfall / compliance_rate)) + 1
    return max(0, min(affordable, bound, max(1, projected)))


class DewarRecallServiceBus:
    """Top-level orchestrator wiring all 8 independent domain modules over SQLite WAL."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        policy_path: str | Path | None = None,
        fleet_path: str | Path | None = None,
    ) -> None:
        root = _project_root()
        resolved_db = Path(db_path or os.environ.get("HELIUM_DB_PATH") or "/tmp/helium_dewar_recall.sqlite3")
        resolved_policy = Path(policy_path or os.environ.get("HELIUM_POLICY_PATH") or (root / "configs/hazmat_policy.json"))
        resolved_fleet = Path(fleet_path or os.environ.get("HELIUM_FLEET_PATH") or (root / "configs/dewar_fleet_seed.json"))

        self.db = WalDatabase(resolved_db)
        self.policy_path = resolved_policy
        self.fleet_path = resolved_fleet

        self.lexer = DewarReqLexerService()
        self.recall = CryoDepotRecallService()
        self.gate = HazmatPermitGateService()
        self.ranker = BoiloffIpsRankerService()
        self.allocator = VesselQuotaAllocService()
        self.vault = HazmatPolicyVaultService(self.db)
        self.ledger = HeliumAuditLedgerService(self.db)
        self.evaluator = DewarEvalSuiteService()

        self.vault.register_target("hazmat_permit_gate", self.gate)
        self.vault.register_target("boiloff_ips_ranker", self.ranker)
        self.vault.register_target("helium_audit_ledger", self.ledger)

        seed_policy = self._load_json(resolved_policy, default=PolicyRulePayload.from_mapping({}).to_dict())
        active = self.vault.bootstrap_seed(seed_policy)
        self.recall = CryoDepotRecallService(rrf_k=active.payload.rrf_k)
        self.lexer = DewarReqLexerService(min_mri_purity_pct=active.payload.min_purity_pct)

        self.default_fleet = self._load_json(resolved_fleet, default=[])
        for item in self.default_fleet:
            if isinstance(item, Mapping) and "dewar_id" in item:
                self.db.upsert_dewar_snapshot(str(item["dewar_id"]), dict(item))

    @staticmethod
    def _load_json(path: Path, default: Any) -> Any:
        if not path.is_file():
            return default
        with path.open("r", encoding="utf-8-sig") as handle:
            return json.load(handle)

    def execute_dispatch(
        self,
        raw_requests: Sequence[Mapping[str, Any]],
        raw_fleet: Sequence[Mapping[str, Any]] | None = None,
        check_utc: str | None = None,
        top_k: int = 8,
        fusion_mode: str = "rrf",
        total_supply: int | None = None,
        export_path: str | Path | None = None,
        recheck_budget_seconds: float | None = None,
    ) -> dict[str, Any]:
        start_clock = time.monotonic()
        eval_utc = check_utc or utc_iso_now()
        fleet_rows = list(raw_fleet) if raw_fleet is not None else list(self.default_fleet)
        fleet_specs = [DewarVesselSpec.from_mapping(row) for row in fleet_rows]
        active_policy = self.vault.get_active_policy()
        if recheck_budget_seconds is None:
            budget_seconds = DEFAULT_RECHECK_BUDGET_SECONDS
        else:
            budget_seconds = max(0.0, min(MAX_RECHECK_BUDGET_SECONDS, float(recheck_budget_seconds)))
        deadline = start_clock + budget_seconds

        lexed = self.lexer.parse_batch(raw_requests)
        for rej in lexed.rejected_requests:
            self.ledger.record_decision(
                request_id=rej.request_id,
                hospital_id=rej.hospital_code or "UNKNOWN",
                dewar_id="NONE",
                decision="QUARANTINED",
                reason_codes=rej.reason_codes,
                boiloff_pct=0.0,
                permit_id="",
                config_hash=active_policy.config_hash,
                metadata={"stage": "dewar_req_lexer", "details": rej.details},
            )

        dispatch_plans: list[dict[str, Any]] = []
        release_receipts: list[dict[str, Any]] = []
        demands_for_alloc: list[HospitalQuotaDemand] = []
        approved_pool_ids: set[str] = set()

        for req in lexed.valid_requests:
            initial_k = max(1, int(top_k))
            recall_res = self.recall.retrieve(req, fleet_specs, top_k=initial_k, fusion_mode=fusion_mode)
            surfaced: list[Any] = list(recall_res.candidates)
            gated_ids: set[str] = set()
            quarantined_by_id: dict[str, Any] = {}
            approved_by_id: dict[str, Any] = {}
            recheck_rounds = 0
            recheck_scope = 0
            recheck_lookahead = 0
            deadline_hit = False
            backfilled: list[str] = []

            def gate_surfaced(vessels: Sequence[Any]) -> Any:
                return self.gate.evaluate_fleet(
                    vessels,
                    check_utc=eval_utc,
                    target_connector=req.connector_std,
                    target_volume_liters=req.volume_liters,
                )

            gate_summary = gate_surfaced([c.vessel for c in surfaced])
            for cand in surfaced:
                gated_ids.add(cand.dewar_id)
            for dec in gate_summary.approved:
                approved_by_id[dec.dewar_id] = dec
            for dec in gate_summary.quarantined:
                quarantined_by_id[dec.dewar_id] = dec

            def build_rank_inputs() -> list[RankCandidateInput]:
                inputs: list[RankCandidateInput] = []
                for cand in surfaced:
                    if cand.dewar_id not in approved_by_id:
                        continue
                    transit_hrs = max(0.5, cand.vessel.distance_km / 55.0)
                    inputs.append(
                        RankCandidateInput(
                            dewar_id=cand.dewar_id,
                            fused_recall_score=cand.fused_score,
                            daily_boiloff_pct=cand.vessel.daily_boiloff_pct,
                            purity_pct=cand.vessel.purity_pct,
                            transit_hours=transit_hrs,
                            historical_position=cand.vessel.historical_position,
                            exposure_count=cand.vessel.exposure_count,
                            click_count=cand.vessel.click_count,
                            valid_mask=True,
                            fusion_mode=fusion_mode,
                            min_purity_pct=active_policy.payload.min_purity_pct,
                        )
                    )
                return inputs

            rank_out = self.ranker.score_batch(build_rank_inputs())
            ranked_candidates = [c for c in rank_out.ranked_items if not c.ood_flagged]
            ood_candidates = [c for c in rank_out.ranked_items if c.ood_flagged]

            # Gap-driven, deadline-bounded supplemental verification: only widen
            # the gate scope when the compliant pool cannot cover the demand.
            current_depth = len(surfaced)
            while (
                len(ranked_candidates) < req.requested_vessels
                and current_depth < len(fleet_specs)
            ):
                remaining_seconds = deadline - time.monotonic()
                if remaining_seconds <= 0:
                    deadline_hit = True
                    break
                if recheck_rounds >= 1:
                    remaining_seconds = min(remaining_seconds, ROUND_RECHECK_TIME_CAP_SECONDS)
                shortfall = req.requested_vessels - len(ranked_candidates)
                elapsed_round = time.monotonic() - start_clock
                seconds_per_vessel = max(
                    (elapsed_round / max(1, current_depth)) if current_depth else 0.001,
                    0.001,
                )
                checked = len(gated_ids)
                rejection_rate = (
                    len(quarantined_by_id) / checked if checked else 0.0
                )
                scope = plan_recheck_scope(
                    shortfall=shortfall,
                    remaining_seconds=remaining_seconds,
                    seconds_per_vessel=seconds_per_vessel,
                    demand_upper_bound=len(fleet_specs) - current_depth,
                    rejection_rate=rejection_rate,
                )
                scope = min(scope, MAX_RECHECK_VESSELS)
                if scope <= 0:
                    deadline_hit = True
                    break
                recheck_scope += scope
                recheck_lookahead = max(recheck_lookahead, scope)
                next_depth = min(len(fleet_specs), current_depth + scope)
                expanded = self.recall.retrieve(
                    req, fleet_specs, top_k=next_depth, fusion_mode=fusion_mode
                )
                new_candidates = [c for c in expanded.candidates if c.dewar_id not in gated_ids]
                if not new_candidates:
                    break
                recheck_rounds += 1
                expanded_gate = gate_surfaced([c.vessel for c in new_candidates])
                for cand in new_candidates:
                    gated_ids.add(cand.dewar_id)
                    surfaced.append(cand)
                for dec in expanded_gate.approved:
                    approved_by_id[dec.dewar_id] = dec
                    backfilled.append(dec.dewar_id)
                for dec in expanded_gate.quarantined:
                    quarantined_by_id[dec.dewar_id] = dec
                current_depth = next_depth
                recall_res = expanded
                rank_out = self.ranker.score_batch(build_rank_inputs())
                ranked_candidates = [c for c in rank_out.ranked_items if not c.ood_flagged]
                ood_candidates = [c for c in rank_out.ranked_items if c.ood_flagged]

            final_gate_summary = gate_surfaced([c.vessel for c in surfaced])

            for dec in quarantined_by_id.values():
                self.ledger.record_decision(
                    request_id=req.request_id,
                    hospital_id=req.hospital_code,
                    dewar_id=dec.dewar_id,
                    decision="QUARANTINED",
                    reason_codes=dec.isolation_reasons,
                    boiloff_pct=dec.effective_boiloff_pct,
                    permit_id=dec.active_permit_id,
                    config_hash=active_policy.config_hash,
                    metadata={"stage": "hazmat_permit_gate", "overlap_permits": list(dec.overlap_permit_ids)},
                )

            # Compliant inventory surfaced for this request feeds the shared pool.
            approved_pool_ids.update(approved_by_id)

            usable_ranked = ranked_candidates[: req.requested_vessels]
            for r_item in usable_ranked:
                dec = approved_by_id[r_item.dewar_id]
                approved_pool_ids.add(r_item.dewar_id)
                self.ledger.record_decision(
                    request_id=req.request_id,
                    hospital_id=req.hospital_code,
                    dewar_id=r_item.dewar_id,
                    decision="RELEASED",
                    reason_codes=("COMPLIANT_RELEASE",),
                    boiloff_pct=dec.effective_boiloff_pct,
                    permit_id=dec.active_permit_id,
                    config_hash=active_policy.config_hash,
                    metadata={
                        "stage": "boiloff_ips_ranker",
                        "rank_position": r_item.rank_position,
                        "debiased_score": round(r_item.debiased_score, 6),
                        "ips_weight": round(r_item.ips_weight, 4),
                    },
                )
            for r_item in ood_candidates:
                dec = approved_by_id[r_item.dewar_id]
                self.ledger.record_decision(
                    request_id=req.request_id,
                    hospital_id=req.hospital_code,
                    dewar_id=r_item.dewar_id,
                    decision="QUARANTINED",
                    reason_codes=("OOD_ANOMALY_EXCLUDED",),
                    boiloff_pct=dec.effective_boiloff_pct,
                    permit_id=dec.active_permit_id,
                    config_hash=active_policy.config_hash,
                    metadata={
                        "stage": "boiloff_ips_ranker",
                        "rank_position": r_item.rank_position,
                        "raw_logit": round(r_item.raw_logit, 6),
                    },
                )

            blocked_entries: list[dict[str, Any]] = []
            for dec in quarantined_by_id.values():
                blocked_entries.append(
                    {
                        "dewar_id": dec.dewar_id,
                        "stage": "hazmat_permit_gate",
                        "reason_codes": list(dec.isolation_reasons),
                    }
                )
            for r_item in ood_candidates:
                blocked_entries.append(
                    {
                        "dewar_id": r_item.dewar_id,
                        "stage": "boiloff_ips_ranker",
                        "reason_codes": ["OOD_ANOMALY_EXCLUDED"],
                    }
                )
            for r_item in [r for r in ranked_candidates if r not in usable_ranked]:
                blocked_entries.append(
                    {
                        "dewar_id": r_item.dewar_id,
                        "stage": "boiloff_ips_ranker",
                        "reason_codes": ["SUPERSEDED_BY_HIGHER_RANK"],
                    }
                )

            usable_ids = {r.dewar_id for r in usable_ranked}
            receipt = DispatchReceipt(
                request_id=req.request_id,
                hospital_id=req.hospital_code,
                emergency_tier=req.emergency_tier,
                requested_vessels=req.requested_vessels,
                usable_vessels=[
                    {
                        "dewar_id": r.dewar_id,
                        "rank_position": r.rank_position,
                        "debiased_score": round(r.debiased_score, 6),
                        "calibrated_prob": round(r.calibrated_prob, 6),
                        "daily_boiloff_pct": round(approved_by_id[r.dewar_id].effective_boiloff_pct, 4),
                        "permit_id": approved_by_id[r.dewar_id].active_permit_id,
                    }
                    for r in usable_ranked
                ],
                blocked_vessels=blocked_entries,
                shortfall_vessels=max(0, req.requested_vessels - len(usable_ranked)),
                recall_candidate_count=len(recall_res.candidates),
                gated_candidate_count=len(gated_ids),
                total_fleet_count=len(fleet_specs),
                recheck_rounds=recheck_rounds,
                recheck_triggered=recheck_rounds > 0,
                recheck_scope=recheck_scope,
                recheck_lookahead=recheck_lookahead,
                deadline_hit=deadline_hit,
                backfilled_vessels=[d for d in backfilled if d in usable_ids],
            )
            release_receipts.append(receipt.to_dict())

            affinity = 1.2 if any(c.vessel.depot_id == req.target_depot_id and c.dewar_id in approved_by_id for c in surfaced) else 0.85
            demands_for_alloc.append(
                HospitalQuotaDemand(
                    hospital_id=req.hospital_code,
                    hospital_name=req.hospital_name,
                    emergency_tier=req.emergency_tier,
                    requested_vessels=req.requested_vessels,
                    depot_affinity_score=affinity,
                )
            )
            dispatch_plans.append(
                {
                    "request": req.to_dict(),
                    "recall": recall_res.to_dict(),
                    "gate": final_gate_summary.to_dict(),
                    "ranking": rank_out.to_dict(),
                    "receipt": release_receipts[-1],
                }
            )

        supply_cap = len(approved_pool_ids) if total_supply is None else int(total_supply)
        quota_result = self.allocator.allocate(demands_for_alloc, total_supply=supply_cap)
        for row in quota_result.allocations:
            self.ledger.record_decision(
                request_id="QUOTA-ALLOC",
                hospital_id=row.hospital_id,
                dewar_id=f"POOL-{row.allocated_vessels}",
                decision="ALLOCATED",
                reason_codes=("QUOTA_CONSERVED",),
                boiloff_pct=0.0,
                permit_id="",
                config_hash=active_policy.config_hash,
                metadata=row.to_dict(),
            )

        export_info = self.ledger.export_atomic_json(export_path).to_dict() if export_path else None
        return {
            "policy_version": active_policy.version,
            "config_hash": active_policy.config_hash,
            "check_utc": eval_utc,
            "recheck_budget_seconds": budget_seconds,
            "elapsed_seconds": round(time.monotonic() - start_clock, 4),
            "lexer_summary": {
                "total_requests": lexed.total_count,
                "valid_requests": len(lexed.valid_requests),
                "rejected_requests": len(lexed.rejected_requests),
                "rejected_details": [r.to_dict() for r in lexed.rejected_requests],
            },
            "dispatch_plans": dispatch_plans,
            "release_receipts": release_receipts,
            "quota_allocation": quota_result.to_dict(),
            "ledger_summary": self.ledger.build_summary(),
            "hash_chain_verification": self.ledger.verify_hash_chain().to_dict(),
            "export_summary": export_info,
        }

    def _reconfigure_from_policy(self, payload: Any) -> None:
        self.recall = CryoDepotRecallService(rrf_k=payload.rrf_k)
        self.lexer = DewarReqLexerService(min_mri_purity_pct=payload.min_purity_pct)

    def publish_policy_update(
        self,
        expected_version: int,
        updates: Mapping[str, Any],
        created_by: str = "hazmat_officer",
        note: str = "policy update",
    ) -> dict[str, Any]:
        current = self.vault.get_active_policy()
        merged = current.payload.to_dict()
        merged.update(dict(updates))
        receipt = self.vault.publish_policy(
            expected_version=expected_version,
            new_rules=merged,
            created_by=created_by,
            note=note,
        )
        self._reconfigure_from_policy(receipt.record.payload)
        return receipt.to_dict()

    def rollback_policy_update(
        self,
        expected_version: int,
        target_version: int,
        created_by: str = "hazmat_officer",
        note: str = "",
    ) -> dict[str, Any]:
        """Roll the active policy back to historical rules and re-arm derived services."""
        receipt = self.vault.rollback_to_version(
            expected_version=expected_version,
            target_version=target_version,
            created_by=created_by,
            note=note,
        )
        self._reconfigure_from_policy(receipt.record.payload)
        return receipt.to_dict()

    def run_demo_scenario(
        self,
        export_path: str | Path | None = None,
        recheck_budget_seconds: float | None = None,
        fusion_mode: str = "rrf",
    ) -> dict[str, Any]:
        demo_requests = [
            {
                "request_id": "DEMO-REQ-01",
                "hospital_code": "00412",
                "hospital_name": "华东第一人民医院影像中心",
                "emergency_tier": 1,
                "region_code": "CN-EAST",
                "target_depot_id": "DEPOT-EAST-01",
                "volume_raw": "250 L",
                "connector_raw": "CGA-580",
                "purity_raw": "5.5N",
                "requested_vessels": 2,
            },
            {
                "request_id": "DEMO-REQ-02",
                "hospital_code": "00807",
                "hospital_name": "金陵中心医院核磁室",
                "emergency_tier": 2,
                "region_code": "CN-EAST",
                "target_depot_id": "DEPOT-EAST-02",
                "volume_raw": "0.5 m3",
                "connector_raw": "KF-40",
                "purity_raw": "6N",
                "requested_vessels": 1,
            },
        ]
        return self.execute_dispatch(
            raw_requests=demo_requests,
            raw_fleet=self.default_fleet,
            check_utc="2026-08-15T10:00:00Z",
            export_path=export_path,
            recheck_budget_seconds=recheck_budget_seconds,
            fusion_mode=fusion_mode,
        )

    def run_degraded_scenario(
        self,
        export_path: str | Path | None = None,
        fusion_mode: str = "rrf",
    ) -> dict[str, Any]:
        root = _project_root()
        dirty_req = self._load_json(root / "sample_data/hospital_requests_dirty.json", default=[])
        dirty_fleet = self._load_json(root / "sample_data/dewar_fleet_dirty.json", default=[])
        eval_cases = self._load_json(root / "sample_data/eval_queries_edge.json", default=[])

        combined_fleet = list(self.default_fleet) + list(dirty_fleet)
        dispatch_out = self.execute_dispatch(
            raw_requests=dirty_req,
            raw_fleet=combined_fleet,
            check_utc="2026-12-06T00:00:00Z",
            export_path=export_path,
            fusion_mode=fusion_mode,
        )
        eval_out = self.evaluator.evaluate_suite(eval_cases, k=5).to_dict()
        dispatch_out["offline_eval_edge"] = eval_out
        return dispatch_out
