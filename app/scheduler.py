from __future__ import annotations

import math
from collections import defaultdict
from typing import Any

from .errors import ScheduleValidationError
from .models import LinkLimit, ScheduleRequest, ShardRef, Stripe

EPS = 1e-9


class SearchLimitReached(RuntimeError):
    pass


def pair_key(a: str, b: str) -> str:
    left, right = sorted((str(a), str(b)))
    return f"{left}<->{right}"


def directed_key(a: str, b: str) -> str:
    return f"{a}->{b}"


class NetworkIndex:
    def __init__(self, links: list[LinkLimit]):
        self.directed: dict[tuple[str, str], float] = {}
        self.pairs: dict[str, float] = {}
        for link in links:
            if link.kind == "pair" and link.pair_key:
                self.pairs[link.pair_key] = min(
                    self.pairs.get(link.pair_key, math.inf), link.bandwidth
                )
            else:
                key = (link.source, link.target)
                self.directed[key] = min(self.directed.get(key, math.inf), link.bandwidth)


class BatchUsage:
    def __init__(self) -> None:
        self.inbound: dict[str, float] = defaultdict(float)
        self.outbound: dict[str, float] = defaultdict(float)
        self.directed: dict[str, float] = defaultdict(float)
        self.pairs: dict[str, float] = defaultdict(float)
        self.transfer_count = 0
        self.total_amount = 0.0

    def check_transfer(
        self,
        source: str,
        target: str,
        amount: float,
        nodes: dict[str, Any],
        network: NetworkIndex,
    ) -> tuple[bool, dict[str, Any] | None]:
        if source == target or amount <= EPS:
            return True, None

        src_node = nodes.get(source)
        if src_node and src_node.outbound_bandwidth is not None:
            used = self.outbound[source]
            limit = src_node.outbound_bandwidth
            if used + amount > limit + EPS:
                return False, {
                    "code": "SOURCE_EGRESS_EXCEEDED",
                    "message": f"node {source} outbound bandwidth would exceed limit",
                    "source_node": source,
                    "used": _round(used),
                    "requested": _round(amount),
                    "projected": _round(used + amount),
                    "limit": _round(limit),
                }

        tgt_node = nodes.get(target)
        if tgt_node and tgt_node.inbound_bandwidth is not None:
            used = self.inbound[target]
            limit = tgt_node.inbound_bandwidth
            if used + amount > limit + EPS:
                return False, {
                    "code": "TARGET_INGRESS_EXCEEDED",
                    "message": f"node {target} inbound bandwidth would exceed limit",
                    "target_node": target,
                    "used": _round(used),
                    "requested": _round(amount),
                    "projected": _round(used + amount),
                    "limit": _round(limit),
                }

        dkey = (source, target)
        if dkey in network.directed:
            used = self.directed[directed_key(source, target)]
            limit = network.directed[dkey]
            if used + amount > limit + EPS:
                key = directed_key(source, target)
                return False, {
                    "code": "LINK_BANDWIDTH_EXCEEDED",
                    "message": f"link {key} would exceed its bandwidth limit",
                    "link": key,
                    "source_node": source,
                    "target_node": target,
                    "used": _round(used),
                    "requested": _round(amount),
                    "projected": _round(used + amount),
                    "limit": _round(limit),
                }

        pkey = pair_key(source, target)
        if pkey in network.pairs:
            used = self.pairs[pkey]
            limit = network.pairs[pkey]
            if used + amount > limit + EPS:
                return False, {
                    "code": "PEER_BANDWIDTH_EXCEEDED",
                    "message": f"node pair {pkey} would exceed its shared bandwidth limit",
                    "pair": pkey,
                    "source_node": source,
                    "target_node": target,
                    "used": _round(used),
                    "requested": _round(amount),
                    "projected": _round(used + amount),
                    "limit": _round(limit),
                }

        return True, None

    def add_transfer(self, source: str, target: str, amount: float) -> None:
        if source == target or amount <= EPS:
            return
        self.outbound[source] += amount
        self.inbound[target] += amount
        self.directed[directed_key(source, target)] += amount
        self.pairs[pair_key(source, target)] += amount
        self.transfer_count += 1
        self.total_amount += amount

    def remove_transfer(self, source: str, target: str, amount: float) -> None:
        if source == target or amount <= EPS:
            return
        self.outbound[source] -= amount
        self.inbound[target] -= amount
        dkey = directed_key(source, target)
        pkey = pair_key(source, target)
        self.directed[dkey] -= amount
        self.pairs[pkey] -= amount
        self.transfer_count -= 1
        self.total_amount -= amount

    def to_dict(self, target_capacity: dict[str, float] | None = None) -> dict[str, Any]:
        return {
            "node_inbound_bandwidth": _rounded_dict(self.inbound),
            "node_outbound_bandwidth": _rounded_dict(self.outbound),
            "link_bandwidth": _rounded_dict(self.directed),
            "node_pair_bandwidth": _rounded_dict(self.pairs),
            "target_capacity": _rounded_dict(target_capacity or {}),
            "transfer_count": self.transfer_count,
            "total_transfer_amount": _round(self.total_amount),
        }


def _round(value: float) -> float | int:
    rounded = round(float(value), 9)
    if abs(rounded - round(rounded)) < 1e-9:
        return int(round(rounded))
    return rounded


def _rounded_dict(values: dict[str, float]) -> dict[str, float | int]:
    return {key: _round(value) for key, value in sorted(values.items()) if abs(value) > EPS}


def initialize_state(
    request: ScheduleRequest,
) -> tuple[dict[str, list[ShardRef]], dict[str, float], int, list[str]]:
    warnings = list(request.warnings)
    pool: dict[str, list[ShardRef]] = {
        stripe.stripe_id: list(stripe.existing) for stripe in request.stripes
    }
    capacity = {node_id: node.available_capacity for node_id, node in request.nodes.items()}

    max_sequence = 0
    for batch in request.completed_batches:
        if batch.sequence is not None:
            max_sequence = max(max_sequence, batch.sequence)
        else:
            parsed = _trailing_int(batch.batch_id)
            if parsed is not None:
                max_sequence = max(max_sequence, parsed)

        if not batch.successful:
            continue

        if not batch.writes:
            warnings.append(
                f"completed batch {batch.batch_id} has no operation/write details; "
                "its repaired shards cannot be used as sources"
            )

        for write_index, write in enumerate(batch.writes):
            stripe_id = write.get("stripe_id")
            if stripe_id is None:
                if len(request.stripes) == 1:
                    stripe_id = request.stripes[0].stripe_id
                else:
                    warnings.append(
                        f"completed batch {batch.batch_id} write {write_index} skipped: missing stripe_id"
                    )
                    continue
            if stripe_id not in pool:
                warnings.append(f"completed batch write references unknown stripe {stripe_id}")
                continue
            node_id = write.get("node_id")
            if not node_id:
                warnings.append(f"completed batch write for stripe {stripe_id} skipped: missing node")
                continue

            shard_id = write.get("shard_id") or f"{stripe_id}-completed-{batch.batch_id}-{write_index}"
            if any(ref.shard_id == shard_id for ref in pool[stripe_id]):
                continue
            pool[stripe_id].append(
                ShardRef(shard_id=shard_id, node_id=node_id, written_by_batch=batch.batch_id)
            )

            if request.config.deduct_completed_capacity:
                size = write.get("size")
                if size is None:
                    stripe = next(s for s in request.stripes if s.stripe_id == stripe_id)
                    size = stripe.shard_size
                capacity[node_id] = capacity.get(node_id, 0.0) - float(size)

    next_sequence = max_sequence + 1 if max_sequence else 1
    return pool, capacity, next_sequence, warnings


def _trailing_int(value: str) -> int | None:
    digits = ""
    for char in reversed(value):
        if char.isdigit():
            digits = char + digits
        elif digits:
            break
    return int(digits) if digits else None


def select_sources(
    stripe: Stripe,
    target_node: str,
    shard_size: float,
    pool: dict[str, list[ShardRef]],
    usage: BatchUsage,
    nodes: dict[str, Any],
    network: NetworkIndex,
    *,
    distinct_source_nodes: bool = False,
    search_limit: int = 20_000,
) -> tuple[list[ShardRef] | None, dict[str, Any] | None]:
    candidates = list(pool.get(stripe.stripe_id, []))
    if len(candidates) < stripe.k:
        return None, {
            "code": "INSUFFICIENT_SHARDS",
            "message": (
                f"stripe {stripe.stripe_id} has {len(candidates)} available shard(s), "
                f"but k={stripe.k} is required"
            ),
            "stripe_id": stripe.stripe_id,
            "available_shards": len(candidates),
            "k": stripe.k,
        }

    selected: list[ShardRef] = []
    selected_nodes: set[str] = set()
    states = 0
    last_reason: dict[str, Any] | None = None

    def dfs(start: int, need: int) -> bool:
        nonlocal states, last_reason
        if need == 0:
            return True
        if start >= len(candidates) or len(candidates) - start < need:
            return False

        for index in range(start, len(candidates)):
            states += 1
            if states > search_limit:
                raise SearchLimitReached("source selection search limit exceeded")

            candidate = candidates[index]
            if distinct_source_nodes and candidate.node_id in selected_nodes:
                continue

            amount = 0.0 if candidate.node_id == target_node else shard_size
            ok, reason = usage.check_transfer(
                candidate.node_id, target_node, amount, nodes, network
            )
            if not ok:
                last_reason = reason
                continue

            usage.add_transfer(candidate.node_id, target_node, amount)
            selected.append(candidate)
            added_node = False
            if distinct_source_nodes:
                added_node = candidate.node_id not in selected_nodes
                selected_nodes.add(candidate.node_id)

            if dfs(index + 1, need - 1):
                return True

            selected.pop()
            if distinct_source_nodes and added_node:
                selected_nodes.discard(candidate.node_id)
            usage.remove_transfer(candidate.node_id, target_node, amount)

        return False

    try:
        feasible = dfs(0, stripe.k)
    except SearchLimitReached:
        feasible = False
        last_reason = {
            "code": "SCHEDULER_SEARCH_LIMIT",
            "message": "source selection search was too large; reduce stripe source count or narrow candidates",
            "stripe_id": stripe.stripe_id,
        }

    if not feasible:
        details = dict(last_reason or {})
        details.setdefault("code", "NO_FEASIBLE_SOURCE_SET")
        details.setdefault(
            "message",
            f"stripe {stripe.stripe_id} has no k={stripe.k} source set fitting bandwidth limits",
        )
        details["stripe_id"] = stripe.stripe_id
        details["available_shards"] = len(candidates)
        details["k"] = stripe.k
        return None, details

    return list(selected), None


def make_blocker(stripe: Stripe | None, reason: dict[str, Any]) -> dict[str, Any]:
    code = reason.get("code", "NO_FEASIBLE_PLAN")
    message = reason.get("message", "no feasible repair plan")
    blocker = {
        "stripe_id": stripe.stripe_id if stripe else reason.get("stripe_id"),
        "stripe": stripe.stripe_id if stripe else reason.get("stripe_id"),
        "reason_code": code,
        "reason": code,
        "message": message,
        "details": {k: v for k, v in reason.items() if k not in {"code", "message", "stripe_id"}},
    }
    return blocker


def infeasible_result(
    request: ScheduleRequest,
    blocker: dict[str, Any],
    *,
    pool: dict[str, list[ShardRef]] | None = None,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "feasible": False,
        "status": "infeasible",
        "plan_id": None,
        "batches": [],
        "batch_count": 0,
        "operation_count": 0,
        "blocking_stripe": blocker.get("stripe_id"),
        "blocked_stripe": blocker.get("stripe_id"),
        "first_blocking_stripe": blocker.get("stripe_id"),
        "blocker": blocker,
        "reason": blocker.get("reason_code"),
        "reason_code": blocker.get("reason_code"),
        "blocking_reason": blocker.get("reason_code"),
        "warnings": warnings or request.warnings,
        "source_counts": (
            {sid: len(refs) for sid, refs in pool.items()} if pool is not None else None
        ),
    }


def plan_from_dict(payload: dict[str, Any]) -> dict[str, Any]:
    from .normalization import normalize_schedule_request

    request = normalize_schedule_request(payload)
    return build_plan(request)


def build_plan(request: ScheduleRequest) -> dict[str, Any]:
    pool, initial_capacity, next_sequence, warnings = initialize_state(request)
    network = NetworkIndex(request.links)

    tasks: list[tuple[Stripe, Any]] = []
    for stripe in request.stripes:
        for pending in stripe.pending:
            tasks.append((stripe, pending))

    if not tasks:
        return {
            "feasible": True,
            "status": "ready",
            "plan_id": None,
            "batches": [],
            "batch_count": 0,
            "operation_count": 0,
            "blocking_stripe": None,
            "first_blocking_stripe": None,
            "blocker": None,
            "reason": None,
            "reason_code": None,
            "blocking_reason": None,
            "warnings": warnings,
            "warnings": warnings,
            "summary": {"total_capacity_required": 0},
        }

    # Incremental prefix search identifies the first stripe that cannot belong
    # to a feasible complete placement.
    global_assignment: dict[int, str] | None = None
    capacity_after_prefix = initial_capacity.copy()
    pool_after_prefix = _copy_pool(pool)
    task_offset = 0
    for stripe in request.stripes:
        stripe_task_count = len(stripe.pending)
        prefix_end = task_offset + stripe_task_count
        if stripe_task_count == 0:
            continue

        available_count = len(pool_after_prefix.get(stripe.stripe_id, pool.get(stripe.stripe_id, [])))
        if available_count < stripe.k:
            reason = {
                "code": "INSUFFICIENT_SHARDS",
                "message": (
                    f"stripe {stripe.stripe_id} retains {available_count} shard(s) "
                    f"after completed/earlier batches; at least k={stripe.k} are required before repair"
                ),
                "available_shards": available_count,
                "k": stripe.k,
                "pending_shards": stripe_task_count,
            }
            return infeasible_result(request, make_blocker(stripe, reason), pool=pool, warnings=warnings)

        prefix_tasks = tasks[:prefix_end]
        assignment, remaining_capacity, resulting_pool = search_sequential_placement(
            prefix_tasks,
            initial_capacity,
            request,
            pool,
            network,
        )
        if assignment is None:
            blocker = diagnose_placement_failure(
                stripe,
                tasks[task_offset:prefix_end],
                capacity_after_prefix,
                pool_after_prefix,
                request,
                network,
            )
            return infeasible_result(request, blocker, pool=pool, warnings=warnings)

        global_assignment = assignment
        capacity_after_prefix = remaining_capacity
        pool_after_prefix = resulting_pool or pool_after_prefix
        task_offset = prefix_end

    assert global_assignment is not None

    batches, pack_error = pack_batches(
        tasks,
        global_assignment,
        request,
        pool,
        network,
        initial_capacity,
        next_sequence,
    )
    if pack_error is not None:
        stripe = pack_error.get("_stripe_object")
        pack_error.pop("_stripe_object", None)
        return infeasible_result(
            request, make_blocker(stripe, pack_error), pool=pool, warnings=warnings
        )

    operation_count = sum(len(batch["operations"]) for batch in batches)
    total_capacity = sum(
        op["size"] for batch in batches for op in batch["operations"]
    )
    return {
        "feasible": True,
        "status": "ready",
        "plan_id": None,
        "batches": batches,
        "batch_count": len(batches),
        "operation_count": operation_count,
        "blocking_stripe": None,
        "first_blocking_stripe": None,
        "blocker": None,
        "reason": None,
        "reason_code": None,
        "blocking_reason": None,
        "warnings": warnings,
        "warnings": warnings,
        "summary": {
            "stripe_count": len(request.stripes),
            "pending_shard_count": len(tasks),
            "batch_count": len(batches),
            "operation_count": operation_count,
            "total_capacity_required": _round(total_capacity),
            "source_fragments_per_repair": "k",
        },
    }


def _copy_pool(pool: dict[str, list[ShardRef]]) -> dict[str, list[ShardRef]]:
    return {stripe_id: list(refs) for stripe_id, refs in pool.items()}


def ordered_targets(
    stripe: Stripe,
    pending: Any,
    request: ScheduleRequest,
    pool: dict[str, list[ShardRef]],
) -> list[str]:
    if pending.target_node is not None:
        return [pending.target_node]

    source_nodes = {ref.node_id for ref in pool.get(stripe.stripe_id, [])}
    ranked: list[tuple[int, int, str]] = []
    for order, target in enumerate(request.nodes.keys()):
        ranked.append((1 if target in source_nodes else 0, order, target))
    return [target for _, _, target in sorted(ranked)]


def search_sequential_placement(
    tasks: list[tuple[Stripe, Any]],
    initial_capacity: dict[str, float],
    request: ScheduleRequest,
    initial_pool: dict[str, list[ShardRef]],
    network: NetworkIndex,
) -> tuple[dict[int, str] | None, dict[str, float], dict[str, list[ShardRef]] | None]:
    """Search a feasible sequence of singleton repair batches.

    A repaired shard is added to the search pool before recursing, so later
    operations may use it as a source.  Actual packing may combine independent
    operations into larger bandwidth-aware batches.
    """

    capacity = initial_capacity.copy()
    pool = _copy_pool(initial_pool)
    assignment: dict[int, str] = {}
    states = 0

    def dfs(index: int) -> bool:
        nonlocal states
        if index == len(tasks):
            return True

        stripe, pending = tasks[index]
        size = pending.size
        if len(pool.get(stripe.stripe_id, [])) < stripe.k:
            return False

        for target in ordered_targets(stripe, pending, request, pool):
            states += 1
            if states > request.config.search_limit:
                return False

            node = request.nodes.get(target)
            if node is None:
                continue
            if capacity.get(target, 0.0) + EPS < size:
                continue

            usage = BatchUsage()
            sources, _ = select_sources(
                stripe,
                target,
                size,
                pool,
                usage,
                request.nodes,
                network,
                distinct_source_nodes=request.config.distinct_source_nodes,
                search_limit=request.config.search_limit,
            )
            if sources is None:
                continue

            capacity[target] -= size
            ref = ShardRef(
                shard_id=pending.shard_id,
                node_id=target,
                written_by_batch=f"search-step-{index}",
            )
            pool[stripe.stripe_id].append(ref)
            assignment[index] = target

            if dfs(index + 1):
                return True

            pool[stripe.stripe_id].pop()
            assignment.pop(index, None)
            capacity[target] += size

        return False

    ok = dfs(0)
    if not ok:
        return None, initial_capacity.copy(), None
    return dict(assignment), capacity, pool


def diagnose_placement_failure(
    stripe: Stripe,
    stripe_tasks: list[tuple[Stripe, Any]],
    capacity_after_previous: dict[str, float],
    pool_after_previous: dict[str, list[ShardRef]],
    request: ScheduleRequest,
    network: NetworkIndex,
) -> dict[str, Any]:
    capacity = capacity_after_previous.copy()
    pool = _copy_pool(pool_after_previous)

    if len(pool.get(stripe.stripe_id, [])) < stripe.k:
        return {
            "code": "INSUFFICIENT_SHARDS",
            "message": (
                f"stripe {stripe.stripe_id} has {len(pool.get(stripe.stripe_id, []))} "
                f"available shard(s) after earlier batches; k={stripe.k} is required"
            ),
            "available_shards": len(pool.get(stripe.stripe_id, [])),
            "k": stripe.k,
        }

    for _, pending in stripe_tasks:
        size = pending.size
        target_reasons: dict[str, dict[str, Any]] = {}
        viable_targets: list[str] = []
        had_capacity_candidate = False

        for target in ordered_targets(stripe, pending, request, pool):
            node = request.nodes.get(target)
            if node is None:
                target_reasons[target] = {
                    "code": "UNKNOWN_TARGET_NODE",
                    "message": "target node is absent from node resources",
                }
                continue

            if capacity.get(target, 0.0) + EPS < size:
                target_reasons[target] = {
                    "code": "TARGET_CAPACITY_EXCEEDED",
                    "message": f"node {target} does not have enough usable capacity",
                    "available": _round(capacity.get(target, 0.0)),
                    "required": _round(size),
                }
                continue

            had_capacity_candidate = True
            usage = BatchUsage()
            sources, reason = select_sources(
                stripe,
                target,
                size,
                pool,
                usage,
                request.nodes,
                network,
                distinct_source_nodes=request.config.distinct_source_nodes,
                search_limit=request.config.search_limit,
            )
            if sources is None:
                target_reasons[target] = reason or {"code": "NO_FEASIBLE_SOURCE_SET"}
            else:
                viable_targets.append(target)

        if not viable_targets:
            if pending.target_node and pending.target_node not in request.nodes:
                reason = target_reasons.get(
                    pending.target_node,
                    {"code": "UNKNOWN_TARGET_NODE", "message": "target node is absent"},
                )
                reason["shard_id"] = pending.shard_id
                return make_blocker(stripe, reason)

            if not had_capacity_candidate:
                # Pick the closest capacity diagnostic for the reason message.
                capacity_diagnostics = {
                    node_id: reason
                    for node_id, reason in target_reasons.items()
                    if reason.get("code") == "TARGET_CAPACITY_EXCEEDED"
                }
                first_node = next(iter(capacity_diagnostics), None)
                reason = capacity_diagnostics.get(first_node or "", {})
                reason = dict(reason)
                reason.setdefault("code", "INSUFFICIENT_CAPACITY")
                reason.setdefault(
                    "message",
                    f"stripe {stripe.stripe_id} has no target with enough capacity for shard {pending.shard_id}",
                )
                reason["shard_id"] = pending.shard_id
                reason["target_diagnostics"] = target_reasons
                return make_blocker(stripe, reason)

            source_diagnostics = {
                node_id: reason
                for node_id, reason in target_reasons.items()
                if reason.get("code") != "TARGET_CAPACITY_EXCEEDED"
            }
            first_node = next(iter(source_diagnostics), None)
            reason = dict(source_diagnostics.get(first_node or "", {}))
            reason.setdefault("code", "BANDWIDTH_EXCEEDED")
            reason.setdefault(
                "message",
                f"stripe {stripe.stripe_id} shard {pending.shard_id} cannot obtain k={stripe.k} sources within bandwidth limits",
            )
            reason["shard_id"] = pending.shard_id
            reason["target_diagnostics"] = target_reasons
            return make_blocker(stripe, reason)

        chosen = viable_targets[0]
        capacity[chosen] -= size
        pool[stripe.stripe_id].append(
            ShardRef(shard_id=pending.shard_id, node_id=chosen, written_by_batch="diagnostic")
        )

    # The greedy diagnostic succeeded even though backtracking reported failure.
    # Surface a retryable scheduler-limit diagnostic rather than claiming a domain blocker.
    return make_blocker(
        stripe,
        {
            "code": "SCHEDULER_SEARCH_LIMIT",
            "message": (
                f"stripe {stripe.stripe_id} appears locally feasible but exceeded the placement search limit"
            ),
            "search_limit": request.config.search_limit,
        },
    )


def pack_batches(
    tasks: list[tuple[Stripe, Any]],
    assignment: dict[int, str],
    request: ScheduleRequest,
    pool: dict[str, list[ShardRef]],
    network: NetworkIndex,
    initial_capacity: dict[str, float],
    next_sequence: int,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    batches: list[dict[str, Any]] = []
    usage = BatchUsage()
    operations: list[dict[str, Any]] = []
    capacity_used: dict[str, float] = defaultdict(float)
    batch_dependencies: set[str] = set()
    pack_capacity = initial_capacity.copy()
    max_ops = request.config.max_operations_per_batch

    # Write records are attached to the source pool only when their batch closes.
    pending_write_records: list[tuple[str, ShardRef]] = []

    def finalize() -> None:
        nonlocal usage, operations, capacity_used, batch_dependencies, pending_write_records
        if not operations:
            return
        sequence = next_sequence + len(batches)
        batch_id = f"batch-{sequence:03d}"
        for stripe_id, ref in pending_write_records:
            pool[stripe_id].append(ref)
        batches.append(
            {
                "batch_id": batch_id,
                "sequence": sequence,
                "status": "pending",
                "operation_ids": [op["operation_id"] for op in operations],
                "operations": operations,
                "depends_on_batch_ids": sorted(batch_dependencies),
                "resource_usage": usage.to_dict(dict(capacity_used)),
                "attempt": 0,
            }
        )
        usage = BatchUsage()
        operations = []
        capacity_used = defaultdict(float)
        batch_dependencies = set()
        pending_write_records = []

    for task_index, (stripe, pending) in enumerate(tasks):
        target = assignment[task_index]
        size = pending.size

        if operations and max_ops is not None and len(operations) >= max_ops:
            finalize()

        sources, error = select_sources(
            stripe,
            target,
            size,
            pool,
            usage,
            request.nodes,
            network,
            distinct_source_nodes=request.config.distinct_source_nodes,
            search_limit=request.config.search_limit,
        )
        if sources is None:
            if operations:
                finalize()
                sources, error = select_sources(
                    stripe,
                    target,
                    size,
                    pool,
                    usage,
                    request.nodes,
                    network,
                    distinct_source_nodes=request.config.distinct_source_nodes,
                    search_limit=request.config.search_limit,
                )
            if sources is None:
                if error:
                    error["_stripe_object"] = stripe
                return [], error or {
                    "code": "NO_FEASIBLE_SOURCE_SET",
                    "_stripe_object": stripe,
                }

        if pack_capacity.get(target, 0.0) + EPS < size:
            return [], {
                "code": "TARGET_CAPACITY_EXCEEDED",
                "message": f"target {target} capacity was exhausted while packing",
                "target_node": target,
                "_stripe_object": stripe,
            }
        pack_capacity[target] -= size
        capacity_used[target] += size

        transfers = []
        for source in sources:
            amount = 0.0 if source.node_id == target else size
            if source.written_by_batch:
                batch_dependencies.add(source.written_by_batch)
            if amount > EPS:
                transfers.append(
                    {
                        "source_node": source.node_id,
                        "target_node": target,
                        "amount": _round(amount),
                        "link": directed_key(source.node_id, target),
                        "pair": pair_key(source.node_id, target),
                    }
                )

        operation_id = f"op-{stripe.stripe_id}-{pending.shard_id}"
        operation = {
            "operation_id": operation_id,
            "stripe_id": stripe.stripe_id,
            "shard_id": pending.shard_id,
            "shard_index": pending.index,
            "target_node": target,
            "size": _round(size),
            "k": stripe.k,
            "sources": [
                {
                    "shard_id": source.shard_id,
                    "node_id": source.node_id,
                    "local": source.node_id == target,
                    "transfer_amount": _round(0.0 if source.node_id == target else size),
                    "written_by_batch": source.written_by_batch,
                }
                for source in sources
            ],
            "transfers": transfers,
            "depends_on_batch_ids": sorted(
                {
                    source.written_by_batch
                    for source in sources
                    if source.written_by_batch and source.written_by_batch.startswith("batch-")
                }
            ),
        }
        operations.append(operation)
        repaired_ref = ShardRef(
            shard_id=pending.shard_id,
            node_id=target,
            written_by_batch=f"batch-{next_sequence + len(batches):03d}",
        )
        pending_write_records.append((stripe.stripe_id, repaired_ref))

    finalize()
    return batches, None
