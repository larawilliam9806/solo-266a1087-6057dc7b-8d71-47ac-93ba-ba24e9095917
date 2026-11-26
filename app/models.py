from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ShardRef:
    shard_id: str
    node_id: str
    written_by_batch: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "node_id": self.node_id,
            "written_by_batch": self.written_by_batch,
        }


@dataclass
class PendingShard:
    shard_id: str
    index: int | None
    target_node: str | None
    size: float


@dataclass
class Stripe:
    stripe_id: str
    k: int
    existing: list[ShardRef]
    pending: list[PendingShard]
    shard_size: float


@dataclass
class NodeResources:
    node_id: str
    available_capacity: float
    inbound_bandwidth: float | None = None
    outbound_bandwidth: float | None = None
    known: bool = True


@dataclass(frozen=True)
class LinkLimit:
    source: str
    target: str
    bandwidth: float
    kind: str = "directed"  # directed or pair
    pair_key: str | None = None


@dataclass
class CompletedBatch:
    batch_id: str
    sequence: int | None
    successful: bool
    writes: list[dict[str, Any]] = field(default_factory=list)
    raw: dict[str, Any] | None = None


@dataclass
class ScheduleConfig:
    default_shard_size: float = 1.0
    max_operations_per_batch: int | None = None
    distinct_source_nodes: bool = False
    deduct_completed_capacity: bool = False
    search_limit: int = 20_000


@dataclass
class ScheduleRequest:
    stripes: list[Stripe]
    nodes: dict[str, NodeResources]
    links: list[LinkLimit]
    completed_batches: list[CompletedBatch]
    config: ScheduleConfig
    warnings: list[str] = field(default_factory=list)
    request_id: str | None = None
