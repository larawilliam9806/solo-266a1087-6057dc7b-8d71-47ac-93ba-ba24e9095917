from __future__ import annotations

import asyncio
import copy
import time
import uuid
from collections import defaultdict
from typing import Any

from .errors import (
    BatchNotFoundError,
    InvalidReportStateError,
    OperationNotFoundError,
    PlanNotFoundError,
)
from .normalization import normalize_schedule_request
from .scheduler import build_plan


class PlanService:
    def __init__(self) -> None:
        self._plans: dict[str, dict[str, Any]] = {}
        self._requests: dict[str, Any] = {}
        self._lock = asyncio.Lock()

    async def create_plan(self, payload: dict[str, Any]) -> dict[str, Any]:
        async with self._lock:
            request = normalize_schedule_request(payload)
            plan = build_plan(request)
            plan_id = str(payload.get("plan_id") or payload.get("request_id") or f"plan-{uuid.uuid4().hex[:12]}")
            plan["plan_id"] = plan_id
            plan["id"] = plan_id
            for batch in plan.get("batches", []):
                batch["id"] = batch["batch_id"]

            if plan["feasible"]:
                self._initialize_runtime(plan, request)

            self._plans[plan_id] = plan
            self._requests[plan_id] = request
            return self.snapshot(plan_id)

    def _initialize_runtime(self, plan: dict[str, Any], request: Any) -> None:
        from .scheduler import initialize_state

        pool, capacity, _sequence, _warnings = initialize_state(request)
        plan["node_state"] = {
            node_id: {
                "available_capacity": _round(capacity.get(node_id, node.available_capacity)),
                "initial_available_capacity": _round(node.available_capacity),
                "planned_capacity": 0,
                "reserved_capacity": 0,
                "committed_capacity": 0,
                "active_lease_capacity": 0,
                "allocatable_capacity": _round(capacity.get(node_id, node.available_capacity)),
                "inbound_bandwidth": node.inbound_bandwidth,
                "outbound_bandwidth": node.outbound_bandwidth,
            }
            for node_id, node in sorted(request.nodes.items())
        }
        for batch in plan.get("batches", []):
            for op in batch.get("operations", []):
                state = plan["node_state"].setdefault(
                    op["target_node"],
                    {
                        "available_capacity": 0,
                        "initial_available_capacity": 0,
                        "planned_capacity": 0,
                        "reserved_capacity": 0,
                        "committed_capacity": 0,
                        "active_lease_capacity": 0,
                    },
                )
                size = float(op["size"])
                state["planned_capacity"] = _round(float(state.get("planned_capacity", 0)) + size)
                state["reserved_capacity"] = _round(float(state.get("reserved_capacity", 0)) + size)
        for state in plan["node_state"].values():
            state["allocatable_capacity"] = _round(
                float(state["available_capacity"]) - float(state.get("reserved_capacity", 0))
            )
        plan["shard_pool"] = {
            stripe_id: [ref.to_dict() for ref in refs] for stripe_id, refs in sorted(pool.items())
        }
        plan["active_leases"] = {}
        plan["reports"] = []
        plan["idempotency_records"] = {}
        plan["lost_shards"] = {}
        plan["lost_shard_list"] = []
        plan["resource_ledger"] = {
            "capacity_charges": {},
            "shard_writes": {},
            "attempts": {},
        }
        plan["status"] = "ready"
        self._refresh_node_active_usage(plan)
        self._recompute_blocking(plan)

    async def get_plan(self, plan_id: str) -> dict[str, Any]:
        async with self._lock:
            return self.snapshot(plan_id)

    def snapshot(self, plan_id: str) -> dict[str, Any]:
        if plan_id not in self._plans:
            raise PlanNotFoundError(plan_id)
        self._recompute_blocking(self._plans[plan_id])
        return copy.deepcopy(self._plans[plan_id])

    async def list_plans(self) -> list[dict[str, Any]]:
        async with self._lock:
            summaries: list[dict[str, Any]] = []
            for plan in self._plans.values():
                self._recompute_blocking(plan)
                summaries.append(
                    {
                        "plan_id": plan["plan_id"],
                        "feasible": plan["feasible"],
                        "status": plan.get("status"),
                        "batch_count": plan.get("batch_count", 0),
                        "operation_count": plan.get("operation_count", 0),
                        "blocking_stripe": plan.get("blocking_stripe"),
                        "lost_shard_count": len(plan.get("lost_shards", [])),
                        "blocked_batch_count": sum(
                            1
                            for batch in plan.get("batches", [])
                            if batch.get("blocked")
                        ),
                    }
                )
            return summaries

    async def report_batch(
        self,
        plan_id: str,
        batch_id: str | None,
        body: dict[str, Any],
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        async with self._lock:
            plan = self._require_plan(plan_id)
            batch_id = batch_id or body.get("batch_id") or body.get("batch")
            if not batch_id:
                raise BatchNotFoundError("batch_id is required")
            batch = self._find_batch(plan, str(batch_id))

            key = idempotency_key or body.get("idempotency_key") or body.get("request_id")
            if key and key in plan["idempotency_records"]:
                stored = copy.deepcopy(plan["idempotency_records"][key])
                stored["idempotent_replay"] = True
                stored["plan"] = self.snapshot(plan_id)
                return stored

            outcome = _outcome(body)
            if outcome not in {"success", "failure"}:
                raise InvalidReportStateError(
                    "status/outcome must be one of success, succeeded, completed, failed, failure",
                    code="INVALID_REPORT",
                )

            self._check_batch_order(plan, batch)
            self._recompute_blocking(plan)
            previous_status = batch.get("status", "pending")

            if outcome == "success":
                # A blocked batch must hold a lease acquired before the loss was
                # registered; it cannot be reported successful without ever starting.
                if (
                    batch.get("blocked")
                    and batch["batch_id"] not in plan.get("active_leases", {})
                ):
                    raise InvalidReportStateError(
                        f"batch {batch['batch_id']} is blocked by lost source shard(s); "
                        "it cannot report success without an active lease",
                        code="BATCH_BLOCKED_BY_LOST_SHARD",
                        details={
                            "batch_id": batch["batch_id"],
                            "missing_shards": batch.get("missing_shards", []),
                        },
                    )
                if previous_status == "succeeded":
                    result = self._base_report_result(plan, batch, accepted=True, duplicate=True)
                    result["message"] = "batch was already successful; report applied idempotently"
                elif previous_status == "failed" and body.get("allow_state_change") is False:
                    raise InvalidReportStateError(
                        "batch already marked failed; retry it before reporting success",
                        code="BATCH_FAILED",
                    )
                else:
                    effects = self._commit_success(plan, batch, body)
                    batch["status"] = "succeeded"
                    batch["reported_at"] = _now()
                    batch["last_error"] = None
                    lease = plan["active_leases"].pop(batch["batch_id"], None)
                    self._mark_attempt(plan, batch, "succeeded", lease=lease)
                    # Re-judge downstream batches against the latest confirmed
                    # writes and the (immutable) lost-shard registry.
                    self._recompute_blocking(plan)
                    self._update_plan_status(plan)
                    result = self._base_report_result(plan, batch, accepted=True, duplicate=False)
                    result["resource_effects"] = effects
                    result["message"] = "batch success committed exactly once"
            else:
                if previous_status == "succeeded":
                    raise InvalidReportStateError(
                        "cannot mark an already succeeded batch as failed",
                        code="BATCH_ALREADY_SUCCEEDED",
                    )
                duplicate = previous_status == "failed"
                batch["status"] = "failed"
                batch["reported_at"] = _now()
                batch["last_error"] = body.get("error") or body.get("message") or body.get("reason")
                lease = plan["active_leases"].pop(batch["batch_id"], None)
                released = lease is not None
                if not duplicate:
                    self._mark_attempt(plan, batch, "failed", lease=lease)
                # Retry eligibility is judged against the current blocking state.
                self._recompute_blocking(plan)
                self._update_plan_status(plan)
                result = self._base_report_result(plan, batch, accepted=True, duplicate=duplicate)
                result["resource_effects"] = {
                    "active_lease_released": released,
                    "capacity_charged": [],
                    "shards_committed": [],
                }
                result["retry_hint"] = f"POST /plans/{plan_id}/batches/{batch['batch_id']}/retry"
                result["message"] = (
                    "failure recorded; active lease released and retry is safe"
                    if not duplicate
                    else "duplicate failure report did not release resources again"
                )

            report_record = {
                "at": _now(),
                "outcome": outcome,
                "idempotency_key": key,
                "duplicate": result.get("duplicate", False),
                "error": batch.get("last_error"),
            }
            batch.setdefault("reports", []).append(report_record)
            plan.setdefault("reports", []).append(
                {"batch_id": batch["batch_id"], **report_record}
            )

            if key:
                stored = copy.deepcopy(result)
                stored.pop("plan", None)
                plan["idempotency_records"][key] = stored

            result["plan"] = self.snapshot(plan_id)
            return result

    async def retry_batch(
        self,
        plan_id: str,
        batch_id: str | None,
        body: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        async with self._lock:
            body = body or {}
            plan = self._require_plan(plan_id)
            batch_id = batch_id or body.get("batch_id")
            if not batch_id:
                raise BatchNotFoundError("batch_id is required")
            batch = self._find_batch(plan, str(batch_id))

            key = idempotency_key or body.get("idempotency_key")
            if key and key in plan["idempotency_records"]:
                stored = copy.deepcopy(plan["idempotency_records"][key])
                stored["idempotent_replay"] = True
                stored["plan"] = self.snapshot(plan_id)
                return stored

            if batch.get("status") == "succeeded":
                raise InvalidReportStateError(
                    "cannot retry a succeeded batch",
                    code="BATCH_ALREADY_SUCCEEDED",
                )

            # A duplicate retry while running returns the existing lease instead
            # of creating a second attempt/resource occupation.
            if batch.get("status") == "running" and batch["batch_id"] in plan["active_leases"]:
                result = {
                    "plan_id": plan_id,
                    "batch_id": batch["batch_id"],
                    "status": "running",
                    "attempt": batch["attempt"],
                    "already_running": True,
                    "idempotent_replay": False,
                    "lease": copy.deepcopy(plan["active_leases"][batch["batch_id"]]),
                    "active_resource_totals": self._active_resource_totals(plan),
                    "batch": copy.deepcopy(batch),
                }
                result["plan"] = self.snapshot(plan_id)
                return result

            self._check_batch_order(plan, batch)
            self._recompute_blocking(plan)
            if batch.get("blocked"):
                raise InvalidReportStateError(
                    f"batch {batch['batch_id']} is blocked by lost source shard(s); "
                    "a new execution lease cannot be granted",
                    code="BATCH_BLOCKED_BY_LOST_SHARD",
                    details={
                        "batch_id": batch["batch_id"],
                        "missing_shards": batch.get("missing_shards", []),
                    },
                )

            attempt = int(batch.get("attempt", 0)) + 1
            batch["attempt"] = attempt
            batch["status"] = "running"
            lease = {
                "batch_id": batch["batch_id"],
                "attempt": attempt,
                "occupied_at": _now(),
                "resource_usage": copy.deepcopy(batch["resource_usage"]),
            }
            plan["active_leases"][batch["batch_id"]] = lease
            plan["resource_ledger"]["attempts"][f"{batch['batch_id']}:{attempt}"] = {
                "status": "occupied",
                "at": _now(),
            }
            self._update_plan_status(plan)

            result = {
                "plan_id": plan_id,
                "batch_id": batch["batch_id"],
                "status": "running",
                "attempt": attempt,
                "already_running": False,
                "idempotent_replay": False,
                "lease": copy.deepcopy(lease),
                "active_resource_totals": self._active_resource_totals(plan),
                "batch": copy.deepcopy(batch),
                "next_action": "execute transfers and report success or failure",
            }
            if key:
                plan["idempotency_records"][key] = copy.deepcopy(result)
            result["plan"] = self.snapshot(plan_id)
            return result

    async def register_lost_shard(
        self,
        plan_id: str,
        operation_id: str | None,
        body: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Register a previously committed shard write as lost on disk.

        The shard is removed from the usable source pool while the original
        success report and capacity ledger entries are preserved. A later
        (duplicate) success report can never put the shard back into the pool.
        """
        async with self._lock:
            body = body or {}
            plan = self._require_plan(plan_id)
            operation_id = (
                operation_id
                or body.get("operation_id")
                or body.get("operation")
                or body.get("write_operation_id")
            )
            if not operation_id:
                raise InvalidReportStateError(
                    "operation_id is required to register a lost shard",
                    code="OPERATION_ID_REQUIRED",
                )
            operation_id = str(operation_id)

            key = idempotency_key or body.get("idempotency_key") or body.get("request_id")
            if key and key in plan["idempotency_records"]:
                stored = copy.deepcopy(plan["idempotency_records"][key])
                stored["idempotent_replay"] = True
                stored["plan"] = self.snapshot(plan_id)
                return stored

            write = plan["resource_ledger"]["shard_writes"]
            record = next(
                (entry for entry in write.values() if entry.get("operation_id") == operation_id),
                None,
            )
            if record is None:
                raise OperationNotFoundError(operation_id)

            stripe_id = record["stripe_id"]
            shard_id = record["shard_id"]
            target_node = record["node_id"]
            if body.get("stripe_id") and str(body["stripe_id"]) != stripe_id:
                raise InvalidReportStateError(
                    f"operation {operation_id} belongs to stripe {stripe_id}, "
                    f"not {body['stripe_id']}",
                    code="OPERATION_STRIPE_MISMATCH",
                    details={"operation_id": operation_id, "stripe_id": stripe_id},
                )
            if body.get("shard_id") and str(body["shard_id"]) != shard_id:
                raise InvalidReportStateError(
                    f"operation {operation_id} wrote shard {shard_id}, not {body['shard_id']}",
                    code="OPERATION_SHARD_MISMATCH",
                    details={"operation_id": operation_id, "shard_id": shard_id},
                )

            loss_key = f"{stripe_id}:{shard_id}"
            duplicate = loss_key in plan["lost_shards"]
            if not duplicate:
                loss_record = {
                    "stripe_id": stripe_id,
                    "shard_id": shard_id,
                    "node_id": target_node,
                    "operation_id": operation_id,
                    "written_by_batch": record.get("written_by_batch"),
                    "reason": body.get("reason") or body.get("error") or body.get("message"),
                    "registered_at": _now(),
                }
                plan["lost_shards"][loss_key] = loss_record
                plan["lost_shard_list"].append(loss_record)
                plan["shard_pool"][stripe_id] = [
                    ref
                    for ref in plan["shard_pool"].get(stripe_id, [])
                    if ref["shard_id"] != shard_id
                ]
                write[loss_key]["lost"] = True
                write[loss_key]["lost_registered_at"] = loss_record["registered_at"]

            # Re-derive which unfinished batches are blocked by this gap.
            self._recompute_blocking(plan)
            self._update_plan_status(plan)

            result = {
                "plan_id": plan_id,
                "operation_id": operation_id,
                "stripe_id": stripe_id,
                "shard_id": shard_id,
                "node_id": target_node,
                "lost": True,
                "duplicate": duplicate,
                "idempotent_replay": False,
                "removed_from_source_pool": not duplicate,
                "capacity_ledger_preserved": True,
                "blocked_batch_ids": [
                    batch["batch_id"]
                    for batch in plan.get("batches", [])
                    if batch.get("blocked")
                ],
                "plan_status": plan.get("status"),
                "message": (
                    "lost shard registered; shard removed from usable source pool, "
                    "success report and capacity ledger preserved"
                    if not duplicate
                    else "shard was already registered as lost; registration is idempotent"
                ),
            }
            if key:
                plan["idempotency_records"][key] = copy.deepcopy(result)
            result["plan"] = self.snapshot(plan_id)
            return result

    async def list_lost_shards(self, plan_id: str) -> dict[str, Any]:
        async with self._lock:
            plan = self._require_plan(plan_id)
            self._recompute_blocking(plan)
            return {
                "plan_id": plan_id,
                "lost_shards": copy.deepcopy(plan.get("lost_shard_list", [])),
                "lost_shard_count": len(plan.get("lost_shard_list", [])),
                "blocked_batch_ids": [
                    batch["batch_id"]
                    for batch in plan.get("batches", [])
                    if batch.get("blocked")
                ],
                "loss_dependency_chains": copy.deepcopy(plan.get("loss_dependency_chains", [])),
            }

    def _recompute_blocking(self, plan: dict[str, Any]) -> None:
        """Re-derive blocked batches from the lost-shard registry.

        Unavailable shards are the registered losses plus every shard that would
        be written by a blocked batch. Starting from the lost shards, a
        fixed-point pass marks every unfinished batch whose originally planned
        sources contain an unavailable shard, then adds that batch's planned
        writes to the unavailable set. This propagates the gap along the exact
        source relationships chosen when the plan was built; shards confirmed
        written by successful batches remain usable unless explicitly lost.
        """
        if not plan.get("feasible"):
            return
        lost_keys = {
            tuple(loss_key.split(":", 1))
            for loss_key in plan.get("lost_shards", {}).keys()
        }
        batches = plan.get("batches", [])

        # Index where every planned (stripe, shard) write is produced.
        produced_by: dict[tuple[str, str], str] = {}
        planned_sources: dict[str, list[dict[str, Any]]] = {}
        for batch in batches:
            for op in batch.get("operations", []):
                produced_by[(op["stripe_id"], op["shard_id"])] = batch["batch_id"]
                for source in op.get("sources", []):
                    planned_sources.setdefault(batch["batch_id"], []).append(
                        {
                            "stripe_id": op["stripe_id"],
                            "shard_id": source["shard_id"],
                            "node_id": source["node_id"],
                            "written_by_batch": source.get("written_by_batch"),
                        }
                    )

        unavailable = set(lost_keys)
        blocked_ids: set[str] = set()
        changed = True
        while changed:
            changed = False
            for batch in batches:
                batch_id = batch["batch_id"]
                hits = [
                    (source["stripe_id"], source["shard_id"])
                    for source in planned_sources.get(batch_id, [])
                    if (source["stripe_id"], source["shard_id"]) in unavailable
                ]
                if not hits:
                    continue
                # A succeeded batch keeps its success state, but its writes are
                # still logically unavailable, so the gap reaches downstream.
                for op in batch.get("operations", []):
                    unavailable.add((op["stripe_id"], op["shard_id"]))
                if batch_id in blocked_ids or batch.get("status") == "succeeded":
                    continue
                blocked_ids.add(batch_id)
                changed = True

        all_chains: list[dict[str, Any]] = []
        for batch in batches:
            batch_id = batch["batch_id"]
            is_blocked = batch_id in blocked_ids and batch.get("status") != "succeeded"
            batch["blocked"] = is_blocked
            if not is_blocked:
                batch["blocked_reason"] = None
                batch["missing_shards"] = []
                batch["dependency_chains"] = []
                continue

            direct_hits = sorted(
                {
                    (source["stripe_id"], source["shard_id"])
                    for source in planned_sources.get(batch_id, [])
                    if (source["stripe_id"], source["shard_id"]) in lost_keys
                }
            )
            batch["blocked_reason"] = (
                "LOST_SOURCE_SHARD" if direct_hits else "BLOCKED_UPSTREAM_BATCH"
            )
            batch["missing_shards"] = [
                {"stripe_id": stripe_id, "shard_id": shard_id}
                for stripe_id, shard_id in direct_hits
            ]

            roots = self._trace_block_roots(
                batch_id, planned_sources, produced_by, lost_keys, unavailable
            )
            chains: list[dict[str, Any]] = []
            for stripe_id, shard_id, path in sorted(roots, key=lambda item: item[2]):
                loss = plan["lost_shards"].get(f"{stripe_id}:{shard_id}", {})
                chain: list[dict[str, Any]] = [
                    {
                        "kind": "lost_shard",
                        "stripe_id": stripe_id,
                        "shard_id": shard_id,
                        "node_id": loss.get("node_id"),
                        "operation_id": loss.get("operation_id"),
                        "written_by_batch": loss.get("written_by_batch"),
                    }
                ]
                for hop_batch_id in path:
                    chain.append({"kind": "batch", "batch_id": hop_batch_id})
                chains.append({"blocked_batch_id": batch_id, "chain": chain})
            unique_chains: list[dict[str, Any]] = []
            seen_chains: set[str] = set()
            for chain in chains:
                marker = str(chain["chain"])
                if marker not in seen_chains:
                    seen_chains.add(marker)
                    unique_chains.append(chain)
            batch["dependency_chains"] = unique_chains
            all_chains.extend(copy.deepcopy(unique_chains))

        plan["loss_dependency_chains"] = all_chains

    def _trace_block_roots(
        self,
        batch_id: str,
        planned_sources: dict[str, list[dict[str, Any]]],
        produced_by: dict[tuple[str, str], str],
        lost_keys: set[tuple[str, str]],
        unavailable: set[tuple[str, str]],
    ) -> set[tuple[str, str, tuple[str, ...]]]:
        """Walk unavailable source shards back to the lost shards that root them.

        Returned paths run downstream from the producer of each missing shard to
        the blocked batch, so chains read lost-shard -> intermediate batches ->
        blocked batch.
        """
        roots: set[tuple[str, str, tuple[str, ...]]] = set()

        def walk(
            stripe_id: str,
            shard_id: str,
            downstream: tuple[str, ...],
            visited_batches: frozenset[str],
        ) -> None:
            key = (stripe_id, shard_id)
            if key in lost_keys:
                roots.add((stripe_id, shard_id, downstream))
                return
            producer = produced_by.get(key)
            if producer and producer not in visited_batches:
                walk_batch(
                    producer,
                    (producer,) + downstream,
                    visited_batches | {producer},
                )

        def walk_batch(
            current_batch: str,
            downstream: tuple[str, ...],
            visited_batches: frozenset[str],
        ) -> None:
            for source in planned_sources.get(current_batch, []):
                key = (source["stripe_id"], source["shard_id"])
                if key in unavailable:
                    walk(
                        source["stripe_id"],
                        source["shard_id"],
                        downstream,
                        visited_batches,
                    )

        walk_batch(batch_id, (batch_id,), frozenset({batch_id}))
        return roots

    def _require_plan(self, plan_id: str) -> dict[str, Any]:
        if plan_id not in self._plans:
            raise PlanNotFoundError(plan_id)
        plan = self._plans[plan_id]
        if not plan.get("feasible"):
            raise InvalidReportStateError(
                "cannot report on an infeasible plan",
                code="PLAN_INFEASIBLE",
                details={"blocker": plan.get("blocker")},
            )
        return plan

    def _find_batch(self, plan: dict[str, Any], batch_id: str) -> dict[str, Any]:
        for batch in plan.get("batches", []):
            if batch["batch_id"] == batch_id or str(batch.get("sequence")) == batch_id:
                return batch
        raise BatchNotFoundError(batch_id)

    def _check_batch_order(self, plan: dict[str, Any], batch: dict[str, Any]) -> None:
        """Order guard shared by reporting and lease acquisition.

        Earlier succeeded batches are settled history. Blocked earlier batches may
        be skipped in plan order. Running earlier batches must settle first, and
        any other unfinished earlier batch still gates this one.
        """
        sequence = batch.get("sequence", 0)
        for earlier in plan.get("batches", []):
            if earlier.get("sequence", 0) >= sequence:
                break
            earlier_status = earlier.get("status", "pending")
            if earlier_status == "succeeded":
                continue
            if earlier.get("blocked"):
                continue
            if earlier_status == "running" or earlier["batch_id"] in plan.get(
                "active_leases", {}
            ):
                raise InvalidReportStateError(
                    f"batch {earlier['batch_id']} is still running; report it before starting another batch",
                    code="BATCH_ALREADY_RUNNING",
                    details={"active_batch_id": earlier["batch_id"]},
                )
            raise InvalidReportStateError(
                f"batch {earlier['batch_id']} must succeed before reporting {batch['batch_id']}",
                code="PREREQUISITE_BATCH_NOT_COMPLETED",
                details={"required_batch_id": earlier["batch_id"]},
            )

    def _commit_success(
        self, plan: dict[str, Any], batch: dict[str, Any], body: dict[str, Any]
    ) -> dict[str, Any]:
        charged: list[dict[str, Any]] = []
        committed_shards: list[dict[str, Any]] = []
        ledger = plan["resource_ledger"]
        node_state = plan["node_state"]
        shard_pool = plan["shard_pool"]

        for op in batch.get("operations", []):
            op_id = op["operation_id"]
            target = op["target_node"]
            size = float(op["size"])

            if op_id not in ledger["capacity_charges"]:
                node_state.setdefault(
                    target,
                    {
                        "available_capacity": 0,
                        "initial_available_capacity": 0,
                        "committed_capacity": 0,
                    },
                )
                node_state[target]["available_capacity"] = _round(
                    float(node_state[target]["available_capacity"]) - size
                )
                node_state[target]["committed_capacity"] = _round(
                    float(node_state[target].get("committed_capacity", 0)) + size
                )
                node_state[target]["reserved_capacity"] = _round(
                    max(0.0, float(node_state[target].get("reserved_capacity", 0)) - size)
                )
                node_state[target]["allocatable_capacity"] = _round(
                    float(node_state[target]["available_capacity"])
                    - float(node_state[target].get("reserved_capacity", 0))
                )
                charge = {
                    "batch_id": batch["batch_id"],
                    "operation_id": op_id,
                    "target_node": target,
                    "size": size,
                    "at": _now(),
                }
                ledger["capacity_charges"][op_id] = charge
                charged.append(charge)

            stripe_id = op["stripe_id"]
            shard_id = op["shard_id"]
            loss_key = f"{stripe_id}:{shard_id}"
            ledger["shard_writes"].setdefault(loss_key, {})
            ledger["shard_writes"][loss_key].update(
                {
                    "stripe_id": stripe_id,
                    "shard_id": shard_id,
                    "node_id": target,
                    "written_by_batch": batch["batch_id"],
                    "operation_id": op_id,
                }
            )
            pool = shard_pool.setdefault(stripe_id, [])
            # A shard registered as lost never re-enters the usable source pool,
            # even if its success report is replayed or retried later.
            if loss_key in plan.get("lost_shards", {}):
                continue
            if not any(ref["shard_id"] == shard_id for ref in pool):
                ref = {
                    "shard_id": shard_id,
                    "node_id": target,
                    "written_by_batch": batch["batch_id"],
                }
                pool.append(ref)
                committed_shards.append(ref)

        # Optional client-provided extra writes are accepted but must identify stripe/node.
        for write in body.get("additional_writes", []) or []:
            stripe_id = write.get("stripe_id")
            node_id = write.get("node_id") or write.get("target_node")
            shard_id = write.get("shard_id")
            if not stripe_id or not node_id or not shard_id:
                continue
            pool = shard_pool.setdefault(stripe_id, [])
            if f"{stripe_id}:{shard_id}" in plan.get("lost_shards", {}):
                continue
            if not any(ref["shard_id"] == shard_id for ref in pool):
                ref = {
                    "shard_id": shard_id,
                    "node_id": node_id,
                    "written_by_batch": batch["batch_id"],
                }
                pool.append(ref)
                committed_shards.append(ref)

        return {
            "capacity_charged": charged,
            "shards_committed": committed_shards,
            "active_lease_released": batch["batch_id"] in plan.get("active_leases", {}),
        }

    def _base_report_result(
        self,
        plan: dict[str, Any],
        batch: dict[str, Any],
        *,
        accepted: bool,
        duplicate: bool,
    ) -> dict[str, Any]:
        next_batch = None
        seen_current = False
        for candidate in plan.get("batches", []):
            if candidate["batch_id"] == batch["batch_id"]:
                seen_current = True
                continue
            if seen_current and candidate.get("status") != "succeeded":
                next_batch = copy.deepcopy(candidate)
                break
        return {
            "plan_id": plan["plan_id"],
            "batch_id": batch["batch_id"],
            "status": batch.get("status"),
            "accepted": accepted,
            "duplicate": duplicate,
            "idempotent_replay": False,
            "attempt": batch.get("attempt", 0),
            "next_batch": next_batch,
            "plan_status": plan.get("status"),
            "resource_ledger_summary": self._ledger_summary(plan),
        }

    def _mark_attempt(
        self,
        plan: dict[str, Any],
        batch: dict[str, Any],
        status: str,
        *,
        lease: dict[str, Any] | None = None,
    ) -> None:
        attempt = int(batch.get("attempt", 0) or 0)
        if lease is not None:
            attempt = int(lease.get("attempt", attempt))
        if attempt <= 0:
            return
        key = f"{batch['batch_id']}:{attempt}"
        record = plan["resource_ledger"]["attempts"].setdefault(key, {})
        record.update(
            {
                "status": status,
                "attempt": attempt,
                "batch_id": batch["batch_id"],
                "updated_at": _now(),
            }
        )

    def _ledger_summary(self, plan: dict[str, Any]) -> dict[str, Any]:
        charges = plan["resource_ledger"]["capacity_charges"]
        by_node: dict[str, float] = defaultdict(float)
        for charge in charges.values():
            by_node[charge["target_node"]] += float(charge["size"])
        return {
            "unique_capacity_charge_count": len(charges),
            "committed_capacity_by_node": {k: _round(v) for k, v in sorted(by_node.items())},
            "committed_shard_count": len(plan["resource_ledger"]["shard_writes"]),
            "active_lease_batch_ids": sorted(plan.get("active_leases", {}).keys()),
            "active_resource_totals": self._active_resource_totals(plan),
        }

    def _active_resource_totals(self, plan: dict[str, Any]) -> dict[str, Any]:
        inbound: dict[str, float] = defaultdict(float)
        outbound: dict[str, float] = defaultdict(float)
        links: dict[str, float] = defaultdict(float)
        pairs: dict[str, float] = defaultdict(float)
        capacity: dict[str, float] = defaultdict(float)
        for lease in plan.get("active_leases", {}).values():
            usage = lease.get("resource_usage", {})
            for key, value in usage.get("node_inbound_bandwidth", {}).items():
                inbound[key] += float(value)
            for key, value in usage.get("node_outbound_bandwidth", {}).items():
                outbound[key] += float(value)
            for key, value in usage.get("link_bandwidth", {}).items():
                links[key] += float(value)
            for key, value in usage.get("node_pair_bandwidth", {}).items():
                pairs[key] += float(value)
            for key, value in usage.get("target_capacity", {}).items():
                capacity[key] += float(value)
        return {
            "node_inbound_bandwidth": {k: _round(v) for k, v in sorted(inbound.items())},
            "node_outbound_bandwidth": {k: _round(v) for k, v in sorted(outbound.items())},
            "link_bandwidth": {k: _round(v) for k, v in sorted(links.items())},
            "node_pair_bandwidth": {k: _round(v) for k, v in sorted(pairs.items())},
            "target_capacity": {k: _round(v) for k, v in sorted(capacity.items())},
        }

    def _update_plan_status(self, plan: dict[str, Any]) -> None:
        statuses = [batch.get("status", "pending") for batch in plan.get("batches", [])]
        if statuses and all(status == "succeeded" for status in statuses):
            plan["status"] = "completed"
        elif any(batch.get("blocked") for batch in plan.get("batches", [])):
            plan["status"] = "blocked"
        elif any(status == "failed" for status in statuses):
            plan["status"] = "failed"
        elif any(status == "running" for status in statuses):
            plan["status"] = "running"
        elif any(status == "succeeded" for status in statuses):
            plan["status"] = "in_progress"
        else:
            plan["status"] = "ready"
        self._refresh_node_active_usage(plan)

    def _refresh_node_active_usage(self, plan: dict[str, Any]) -> None:
        totals = self._active_resource_totals(plan)
        for node_id, state in plan.get("node_state", {}).items():
            state["active_lease_capacity"] = totals["target_capacity"].get(node_id, 0)
            state["active_inbound_bandwidth"] = totals["node_inbound_bandwidth"].get(node_id, 0)
            state["active_outbound_bandwidth"] = totals["node_outbound_bandwidth"].get(node_id, 0)


def _outcome(body: dict[str, Any]) -> str:
    value = (
        body.get("status")
        or body.get("batch_status")
        or body.get("outcome")
        or body.get("result")
        or body.get("state")
    )
    if value is None and "success" in body:
        value = "success" if body["success"] else "failure"
    if value is None and "successful" in body:
        value = "success" if body["successful"] else "failure"
    if isinstance(value, bool):
        return "success" if value else "failure"
    text = str(value).strip().lower()
    if text in {"success", "succeeded", "successful", "completed", "complete", "ok", "done"}:
        return "success"
    if text in {"failed", "failure", "error", "errored", "unsuccessful"}:
        return "failure"
    return text


def _now() -> float:
    return round(time.time(), 6)


def _round(value: float) -> float | int:
    rounded = round(float(value), 9)
    if abs(rounded - round(rounded)) < 1e-9:
        return int(round(rounded))
    return rounded
