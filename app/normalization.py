from __future__ import annotations

import math
from typing import Any, Iterable

from .errors import ScheduleValidationError
from .models import (
    CompletedBatch,
    LinkLimit,
    NodeResources,
    PendingShard,
    ScheduleConfig,
    ScheduleRequest,
    ShardRef,
    Stripe,
)


_MISSING = object()


def pick(d: dict[str, Any], *keys: str, default: Any = _MISSING) -> Any:
    for key in keys:
        if key in d and d[key] is not None:
            return d[key]
    if default is not _MISSING:
        return default
    raise ScheduleValidationError(f"missing required field: one of {', '.join(keys)}")


def optional_number(value: Any, field_name: str, *, non_negative: bool = True) -> float | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ScheduleValidationError(f"{field_name} must be a number, got boolean")
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ScheduleValidationError(f"{field_name} must be a number, got {value!r}") from exc
    if not math.isfinite(number):
        raise ScheduleValidationError(f"{field_name} must be finite")
    if non_negative and number < 0:
        raise ScheduleValidationError(f"{field_name} must be non-negative")
    return number


def require_number(value: Any, field_name: str) -> float:
    number = optional_number(value, field_name)
    if number is None:
        raise ScheduleValidationError(f"{field_name} is required")
    return number


def require_int(value: Any, field_name: str, *, minimum: int | None = None) -> int:
    if isinstance(value, bool):
        raise ScheduleValidationError(f"{field_name} must be an integer")
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ScheduleValidationError(f"{field_name} must be an integer, got {value!r}") from exc
    if isinstance(value, float) and not value.is_integer():
        raise ScheduleValidationError(f"{field_name} must be an integer")
    if minimum is not None and number < minimum:
        raise ScheduleValidationError(f"{field_name} must be >= {minimum}")
    return number


def as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, tuple):
        return list(value)
    return [value]


def node_key(node: Any) -> str:
    if isinstance(node, str):
        return node
    if isinstance(node, dict):
        value = pick(node, "node_id", "id", "name", "node", "host", default=None)
        if value is not None:
            return str(value)
    raise ScheduleValidationError(f"cannot determine node id from {node!r}")


def _pair_key(a: str, b: str) -> str:
    left, right = sorted((str(a), str(b)))
    return f"{left}<->{right}"


def normalize_schedule_request(payload: Any) -> ScheduleRequest:
    if isinstance(payload, list):
        payload = {"stripes": payload}
    if not isinstance(payload, dict):
        raise ScheduleValidationError("request body must be a JSON object")

    warnings: list[str] = []
    config = _normalize_config(payload)

    raw_nodes = _collect_node_documents(payload)
    nodes = _normalize_nodes(raw_nodes)
    links = _normalize_links(payload)

    raw_stripes = pick(
        payload,
        "stripes",
        "stripe_list",
        "items",
        "repair_items",
        default=[],
    )
    if not isinstance(raw_stripes, list):
        raise ScheduleValidationError("stripes must be a list")
    stripes = [_normalize_stripe(item, config) for item in raw_stripes]

    completed = _normalize_completed_batches(payload)

    request_id = pick(payload, "request_id", "id", "plan_id", default=None)
    return ScheduleRequest(
        stripes=stripes,
        nodes=nodes,
        links=links,
        completed_batches=completed,
        config=config,
        warnings=warnings,
        request_id=str(request_id) if request_id is not None else None,
    )


def _normalize_config(payload: dict[str, Any]) -> ScheduleConfig:
    shard_size = optional_number(
        pick(payload, "default_shard_size", "shard_size", "fragment_size", default=1.0),
        "shard_size",
    ) or 1.0
    if shard_size <= 0:
        raise ScheduleValidationError("shard_size must be > 0")

    max_batch = pick(
        payload,
        "max_operations_per_batch",
        "max_batch_operations",
        "max_batch_size",
        "batch_size",
        default=None,
    )
    max_batch_int = None if max_batch is None else require_int(max_batch, "max_batch_size", minimum=1)

    distinct = pick(
        payload,
        "distinct_source_nodes",
        "require_distinct_source_nodes",
        "one_source_per_node",
        default=False,
    )
    deduct = pick(
        payload,
        "deduct_completed_capacity",
        "completed_batches_consume_capacity",
        "capacity_includes_completed",
        default=False,
    )
    search_limit = require_int(
        pick(payload, "search_limit", "max_search_states", default=20_000),
        "search_limit",
        minimum=100,
    )
    return ScheduleConfig(
        default_shard_size=shard_size,
        max_operations_per_batch=max_batch_int,
        distinct_source_nodes=bool(distinct),
        deduct_completed_capacity=bool(deduct),
        search_limit=search_limit,
    )


def _collect_node_documents(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    docs: dict[str, dict[str, Any]] = {}

    def ensure(node_id: str) -> dict[str, Any]:
        return docs.setdefault(node_id, {"node_id": node_id})

    nodes_value = pick(payload, "nodes", "node_list", "node_resources", default=[])
    if isinstance(nodes_value, dict):
        for node_id, resource in nodes_value.items():
            doc = ensure(str(node_id))
            if isinstance(resource, dict):
                doc.update(resource)
            else:
                doc.setdefault("available_capacity", resource)
        nodes_value = []
    for item in as_list(nodes_value):
        if isinstance(item, str):
            ensure(item)
        elif isinstance(item, (int, float)):
            raise ScheduleValidationError("node list entries must be ids or objects")
        elif isinstance(item, dict):
            node_id = str(pick(item, "node_id", "id", "name", "node", "host"))
            doc = ensure(node_id)
            doc.update({k: v for k, v in item.items() if v is not None})
        else:
            raise ScheduleValidationError(f"invalid node entry: {item!r}")

    # Common compact form: {"node_capacities": {"n1": 10}}
    for key in (
        "node_capacities",
        "node_capacity",
        "capacity_by_node",
        "capacities",
        "available_capacities",
        "node_available_capacity",
        "node_available_capacities",
        "capacity",
    ):
        value = payload.get(key)
        if isinstance(value, dict):
            for node_id, cap in value.items():
                doc = ensure(str(node_id))
                if isinstance(cap, dict):
                    doc.update(cap)
                else:
                    doc.setdefault("available_capacity", cap)
        elif isinstance(value, list):
            for item in value:
                if isinstance(item, dict):
                    node_id = str(pick(item, "node_id", "id", "name", "node"))
                    ensure(node_id).update(item)
                elif isinstance(item, str):
                    ensure(item)

    # Compact resource form can include capacity and bandwidth by node.
    for key in ("node_resources_map", "resources"):
        value = payload.get(key)
        if isinstance(value, dict):
            for node_id, resource in value.items():
                doc = ensure(str(node_id))
                if isinstance(resource, dict):
                    doc.update(resource)
                else:
                    doc.setdefault("available_capacity", resource)

    bandwidth_by_node = payload.get("node_bandwidth") or payload.get("node_bandwidth_limits")
    if isinstance(bandwidth_by_node, dict):
        for node_id, bw in bandwidth_by_node.items():
            doc = ensure(str(node_id))
            if isinstance(bw, dict):
                doc.update(bw)
            else:
                doc.setdefault("inbound_bandwidth", bw)
                doc.setdefault("outbound_bandwidth", bw)

    return docs


def _normalize_nodes(docs: dict[str, dict[str, Any]]) -> dict[str, NodeResources]:
    nodes: dict[str, NodeResources] = {}
    for node_id, doc in docs.items():
        capacity_value = pick(
            doc,
            "available_capacity",
            "free_capacity",
            "usable_capacity",
            "available_space",
            "available_storage",
            "disk_available",
            "available",
            "free",
            "capacity",
            default=0.0,
        )
        capacity = require_number(capacity_value, f"node {node_id}.available_capacity")

        inbound = optional_number(
            pick(
                doc,
                "inbound_bandwidth",
                "inbound_bandwidth_limit",
                "max_inbound_bandwidth",
                "node_inbound_bandwidth",
                "ingress_bandwidth",
                "write_bandwidth",
                "max_inbound",
                "in_bandwidth",
                "ingress",
                "download_bandwidth",
                default=None,
            ),
            f"node {node_id}.inbound_bandwidth",
        )
        outbound = optional_number(
            pick(
                doc,
                "outbound_bandwidth",
                "outbound_bandwidth_limit",
                "max_outbound_bandwidth",
                "node_outbound_bandwidth",
                "egress_bandwidth",
                "read_bandwidth",
                "max_outbound",
                "out_bandwidth",
                "egress",
                "upload_bandwidth",
                default=None,
            ),
            f"node {node_id}.outbound_bandwidth",
        )
        shared_bw = optional_number(
            pick(doc, "bandwidth", "bandwidth_limit", "total_bandwidth", default=None),
            f"node {node_id}.bandwidth",
        )
        if inbound is None:
            inbound = shared_bw
        if outbound is None:
            outbound = shared_bw

        nodes[node_id] = NodeResources(
            node_id=node_id,
            available_capacity=capacity,
            inbound_bandwidth=inbound,
            outbound_bandwidth=outbound,
        )
    return nodes


def _normalize_links(payload: dict[str, Any]) -> list[LinkLimit]:
    raw_containers: list[Any] = []
    for key in (
        "links",
        "link_limits",
        "bandwidth_links",
        "bandwidth_limits",
        "node_bandwidth_limits",
        "network_bandwidth",
        "node_links",
        "network_links",
        "peer_bandwidth",
        "link_bandwidth",
        "bandwidth_matrix",
        "bandwidth",
    ):
        if key in payload and payload[key] is not None:
            raw_containers.append(payload[key])

    links: list[LinkLimit] = []
    seen: set[tuple[str, str, str]] = set()

    def add_link(source: str, target: str, bw: Any, kind: str = "directed") -> None:
        bandwidth = require_number(bw, f"link {source}->{target} bandwidth")
        if bandwidth < 0:
            raise ScheduleValidationError("link bandwidth must be non-negative")
        pair = _pair_key(source, target) if kind == "pair" else None
        identity = (kind, source if kind == "directed" else pair or "", target if kind == "directed" else "")
        if identity in seen:
            return
        seen.add(identity)
        links.append(
            LinkLimit(
                source=str(source),
                target=str(target),
                bandwidth=bandwidth,
                kind=kind,
                pair_key=pair,
            )
        )

    for container in raw_containers:
        if isinstance(container, dict):
            # Matrix form: {"n1": {"n2": 10}, "n1->n3": 2}
            for key, value in container.items():
                if isinstance(value, dict):
                    source = value.get("source") or value.get("from") or value.get("src") or key
                    target = value.get("target") or value.get("to") or value.get("dst")
                    bw = pick(value, "bandwidth", "limit", "max_bandwidth", "capacity", "value", default=None)
                    if target is None or bw is None:
                        continue
                    add_link(str(source), str(target), bw, _link_kind(value))
                elif isinstance(value, (int, float)):
                    if "->" in key:
                        source, target = key.split("->", 1)
                        add_link(source.strip(), target.strip(), value)
                    elif "<->" in key:
                        a, b = key.split("<->", 1)
                        add_link(a.strip(), b.strip(), value, "pair")
                    elif "-" in key:
                        a, b = key.split("-", 1)
                        add_link(a.strip(), b.strip(), value, "pair")
                    elif ":" in key:
                        a, b = key.split(":", 1)
                        add_link(a.strip(), b.strip(), value, "pair")
        elif isinstance(container, list):
            for item in container:
                if isinstance(item, dict):
                    endpoints = (
                        item.get("nodes")
                        or item.get("node_ids")
                        or item.get("hosts")
                        or item.get("endpoints")
                        or item.get("pair")
                        or item.get("peers")
                    )
                    bw = pick(
                        item,
                        "bandwidth",
                        "bandwidth_limit",
                        "max_bandwidth",
                        "limit",
                        "capacity",
                        "value",
                        default=None,
                    )
                    kind = _link_kind(item)
                    if endpoints and isinstance(endpoints, (list, tuple)) and len(endpoints) >= 2:
                        if kind == "directed" and (item.get("directed") is False or item.get("bidirectional") is True):
                            add_link(str(endpoints[0]), str(endpoints[1]), bw, "pair")
                        else:
                            add_link(str(endpoints[0]), str(endpoints[1]), bw, kind if kind != "directed" else "pair")
                    else:
                        source = pick(item, "source", "from_node", "from", "src", "source_node", default=None)
                        target = pick(item, "target", "to_node", "to", "dst", "target_node", default=None)
                        if source is None or target is None or bw is None:
                            raise ScheduleValidationError(f"invalid bandwidth link: {item!r}")
                        add_link(str(source), str(target), bw, kind)
                elif isinstance(item, str):
                    parsed = _parse_string_link(item)
                    if parsed:
                        add_link(*parsed[:3], parsed[3])
                else:
                    raise ScheduleValidationError(f"invalid bandwidth link: {item!r}")
    return links


def _link_kind(item: dict[str, Any]) -> str:
    mode = item.get("mode") or item.get("type") or item.get("link_type")
    if isinstance(mode, str):
        mode = mode.lower()
        if mode in {"pair", "shared", "undirected", "bidirectional_shared"}:
            return "pair"
    if item.get("shared") is True or item.get("undirected") is True:
        return "pair"
    if item.get("bidirectional") is True and item.get("shared_total") is True:
        return "pair"
    return "directed"


def _parse_string_link(item: str) -> tuple[str, str, float, str] | None:
    text = item.strip()
    for sep, kind in (("->", "directed"), ("→", "directed"), ("<->", "pair"), ("-", "pair"), (":", "pair")):
        if sep in text:
            left, right = text.split(sep, 1)
            left = left.strip()
            parts = right.rsplit(":", 1)
            if len(parts) == 2:
                target, bw_text = parts
                try:
                    return left, target.strip(), float(bw_text), kind
                except ValueError:
                    return None
    return None


def _normalize_stripe(raw: Any, config: ScheduleConfig) -> Stripe:
    if not isinstance(raw, dict):
        raise ScheduleValidationError(f"stripe entry must be an object, got {raw!r}")
    stripe_id = str(pick(raw, "stripe_id", "id", "name", "stripe"))
    k = require_int(pick(raw, "k", "k_value", "threshold", "required_shards"), f"stripe {stripe_id}.k", minimum=1)
    shard_size = optional_number(
        pick(raw, "shard_size", "fragment_size", "size", default=config.default_shard_size),
        f"stripe {stripe_id}.shard_size",
    ) or config.default_shard_size
    if shard_size <= 0:
        raise ScheduleValidationError(f"stripe {stripe_id}.shard_size must be > 0")

    existing_raw = pick(
        raw,
        "existing_shards",
        "available_shards",
        "alive_shards",
        "current_shards",
        "shard_nodes",
        "existing_shard_nodes",
        "shards",
        "existing_nodes",
        "available_nodes",
        "alive_nodes",
        "live_nodes",
        "online_nodes",
        "current_nodes",
        "nodes",
        default=[],
    )
    existing = _normalize_existing_shards(stripe_id, existing_raw)

    pending_raw = pick(
        raw,
        "pending_shards",
        "missing_shards",
        "broken_shards",
        "failed_shards",
        "pending_shard_ids",
        "missing_shard_ids",
        "broken_shard_ids",
        "failed_shard_ids",
        "repair_shard_ids",
        "to_repair",
        "repair_shards",
        "pending",
        "missing",
        default=[],
    )
    pending = _normalize_pending_shards(stripe_id, pending_raw, shard_size)

    return Stripe(
        stripe_id=stripe_id,
        k=k,
        existing=existing,
        pending=pending,
        shard_size=shard_size,
    )


def _normalize_existing_shards(stripe_id: str, raw: Any) -> list[ShardRef]:
    result: list[ShardRef] = []
    for pos, item in enumerate(as_list(raw)):
        if isinstance(item, str):
            # Strings may be node ids or "shard_id@node_id".
            if "@" in item:
                shard_id, node_id = item.split("@", 1)
            elif ":" in item and not item[0].isdigit():
                maybe_shard, maybe_node = item.split(":", 1)
                shard_id, node_id = maybe_shard, maybe_node
            else:
                node_id = item
                shard_id = f"{stripe_id}-existing-{pos}"
            result.append(ShardRef(shard_id=str(shard_id), node_id=str(node_id)))
        elif isinstance(item, int):
            result.append(ShardRef(shard_id=f"{stripe_id}-{item}", node_id=str(item)))
        elif isinstance(item, dict):
            node_id = str(pick(item, "node_id", "node", "target_node", "host", "id"))
            shard_id = pick(item, "shard_id", "id", "index", "shard", default=f"{stripe_id}-existing-{pos}")
            result.append(ShardRef(shard_id=str(shard_id), node_id=node_id))
        else:
            raise ScheduleValidationError(f"invalid existing shard in stripe {stripe_id}: {item!r}")
    return result


def _normalize_pending_shards(stripe_id: str, raw: Any, stripe_size: float) -> list[PendingShard]:
    result: list[PendingShard] = []
    for pos, item in enumerate(as_list(raw)):
        if isinstance(item, (str, int, float)) and not isinstance(item, dict):
            if isinstance(item, float) and not float(item).is_integer():
                raise ScheduleValidationError(f"pending shard id must be string or integer: {item!r}")
            shard_id = f"{stripe_id}-{item}" if not isinstance(item, str) else item
            index = int(item) if isinstance(item, int) else None
            result.append(PendingShard(shard_id=str(shard_id), index=index, target_node=None, size=stripe_size))
        elif isinstance(item, dict):
            shard_id = str(pick(item, "shard_id", "id", "index", "name", default=f"{stripe_id}-pending-{pos}"))
            index_value = pick(item, "index", "shard_index", default=None)
            index = None if index_value is None else require_int(index_value, f"pending shard {shard_id}.index")
            target = pick(item, "target_node", "node_id", "node", "target", "destination_node", default=None)
            size = optional_number(
                pick(item, "size", "shard_size", default=stripe_size),
                f"pending shard {shard_id}.size",
            ) or stripe_size
            if size <= 0:
                raise ScheduleValidationError(f"pending shard {shard_id}.size must be > 0")
            result.append(
                PendingShard(
                    shard_id=shard_id,
                    index=index,
                    target_node=None if target is None else str(target),
                    size=size,
                )
            )
        else:
            raise ScheduleValidationError(f"invalid pending shard in stripe {stripe_id}: {item!r}")
    return result


def _normalize_completed_batches(payload: dict[str, Any]) -> list[CompletedBatch]:
    raw = pick(
        payload,
        "completed_batches",
        "finished_batches",
        "applied_batches",
        "completed",
        default=[],
    )
    result: list[CompletedBatch] = []
    for pos, item in enumerate(as_list(raw)):
        if isinstance(item, str):
            result.append(CompletedBatch(batch_id=item, sequence=None, successful=True, writes=[]))
            continue
        if not isinstance(item, dict):
            raise ScheduleValidationError(f"invalid completed batch: {item!r}")
        batch_id = str(pick(item, "batch_id", "id", "batch", default=f"completed-{pos + 1}"))
        sequence_value = pick(item, "sequence", "batch_sequence", "order", default=None)
        sequence = None if sequence_value is None else require_int(sequence_value, "batch.sequence", minimum=1)
        status_value = pick(item, "status", "outcome", "result", "state", default="success")
        successful = _is_success_status(status_value)
        writes = _extract_writes(item)
        result.append(
            CompletedBatch(
                batch_id=batch_id,
                sequence=sequence,
                successful=successful,
                writes=writes,
                raw=item,
            )
        )
    return result


def _is_success_status(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"success", "succeeded", "successful", "completed", "complete", "ok", "done", "healthy"}:
        return True
    if text in {"failed", "failure", "error", "errored", "unsuccessful"}:
        return False
    # If it is under completed_batches, assume completion unless explicitly failed.
    return True


def _extract_writes(batch: dict[str, Any]) -> list[dict[str, Any]]:
    writes: list[Any] = []
    for key in ("writes", "written_shards", "repaired_shards", "successful_shards", "shards"):
        if key in batch and batch[key]:
            writes.extend(as_list(batch[key]))
    operations = batch.get("operations") or batch.get("completed_operations")
    if operations:
        for op in as_list(operations):
            if isinstance(op, dict):
                writes.append(op)

    normalized: list[dict[str, Any]] = []
    for item in writes:
        if isinstance(item, str):
            normalized.append({"shard_id": item})
        elif isinstance(item, dict):
            stripe_id = pick(item, "stripe_id", "stripe", default=None)
            shard_id = pick(item, "shard_id", "id", default=None)
            node = pick(item, "target_node", "node_id", "node", "target", default=None)
            if shard_id is None and node is None:
                continue
            normalized.append(
                {
                    "stripe_id": None if stripe_id is None else str(stripe_id),
                    "shard_id": None if shard_id is None else str(shard_id),
                    "node_id": None if node is None else str(node),
                    "size": optional_number(pick(item, "size", "shard_size", default=None), "write.size"),
                }
            )
    return normalized
