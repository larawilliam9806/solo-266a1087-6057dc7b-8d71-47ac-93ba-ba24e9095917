from __future__ import annotations

from copy import deepcopy

from app.scheduler import EPS, plan_from_dict


def base_payload() -> dict:
    return {
        "stripes": [
            {
                "stripe_id": "s1",
                "k": 2,
                "existing_shards": ["n1", "n2", "n3"],
                "pending_shards": ["p1", "p2"],
            }
        ],
        "nodes": [
            {"node_id": "n1", "available_capacity": 10, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
            {"node_id": "n2", "available_capacity": 10, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
            {"node_id": "n3", "available_capacity": 10, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
            {"node_id": "n4", "available_capacity": 10, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
        ],
        "links": [
            {"source": "n1", "target": "n4", "bandwidth": 10},
            {"source": "n2", "target": "n4", "bandwidth": 10},
            {"source": "n3", "target": "n4", "bandwidth": 10},
        ],
    }


def assert_plan_resources(payload: dict, plan: dict) -> None:
    nodes = {n["node_id"]: n for n in payload["nodes"]}
    directed = {
        (l.get("source") or l.get("from"), l.get("target") or l.get("to")): l.get("bandwidth", l.get("limit"))
        for l in payload.get("links", [])
        if isinstance(l, dict) and (l.get("source") or l.get("from")) and (l.get("target") or l.get("to"))
    }

    available_nodes = {
        node for stripe in payload["stripes"] for node in stripe["existing_shards"]
    }
    for batch in plan["batches"]:
        in_used: dict[str, float] = {}
        out_used: dict[str, float] = {}
        link_used: dict[tuple[str, str], float] = {}
        for op in batch["operations"]:
            stripe_id = op["stripe_id"]
            assert len([n for n in available_nodes]) >= op["k"]
            assert len(op["sources"]) == op["k"]
            target = op["target_node"]
            for source in op["sources"]:
                assert source["node_id"] in available_nodes

            for transfer in op["transfers"]:
                src = transfer["source_node"]
                amount = transfer["amount"]
                out_used[src] = out_used.get(src, 0) + amount
                in_used[target] = in_used.get(target, 0) + amount
                key = (src, target)
                link_used[key] = link_used.get(key, 0) + amount
                if key in directed:
                    assert link_used[key] <= directed[key] + EPS

            available_nodes.add(target)

        for node_id, used in in_used.items():
            limit = nodes[node_id]["inbound_bandwidth"]
            assert used <= limit + EPS
        for node_id, used in out_used.items():
            limit = nodes[node_id]["outbound_bandwidth"]
            assert used <= limit + EPS


def test_basic_plan_selects_k_sources_and_respects_limits():
    payload = base_payload()
    plan = plan_from_dict(payload)

    assert plan["feasible"] is True
    assert plan["blocking_stripe"] is None
    assert plan["operation_count"] == 2
    assert plan["batch_count"] >= 1
    for batch in plan["batches"]:
        for op in batch["operations"]:
            assert len(op["sources"]) == 2
    assert_plan_resources(payload, plan)


def test_insufficient_shards_returns_first_blocking_stripe():
    payload = base_payload()
    payload["stripes"] = [
        {"stripe_id": "s0", "k": 5, "existing_shards": ["n1"], "pending_shards": ["x"]},
        payload["stripes"][0],
    ]
    plan = plan_from_dict(payload)

    assert plan["feasible"] is False
    assert plan["blocking_stripe"] == "s0"
    assert plan["reason"] == "INSUFFICIENT_SHARDS"
    assert plan["blocker"]["details"]["available_shards"] == 1
    assert plan["blocker"]["details"]["k"] == 5


def test_bandwidth_limit_splits_work_into_separate_batches():
    payload = base_payload()
    # Pin both repairs to n4 so the target/node link limits determine batching.
    payload["stripes"][0]["pending_shards"] = [
        {"shard_id": "p1", "target_node": "n4"},
        {"shard_id": "p2", "target_node": "n4"},
    ]
    # Each repair needs k=2 streams of size 1; target n4 can take one repair per batch.
    for node in payload["nodes"]:
        if node["node_id"] == "n4":
            node["inbound_bandwidth"] = 2
    payload["links"] = [
        {"source": "n1", "target": "n4", "bandwidth": 1},
        {"source": "n2", "target": "n4", "bandwidth": 1},
    ]

    plan = plan_from_dict(payload)
    assert plan["feasible"] is True
    assert plan["batch_count"] == 2
    for batch in plan["batches"]:
        assert len(batch["operations"]) == 1
        assert batch["resource_usage"]["node_inbound_bandwidth"]["n4"] <= 2
    assert_plan_resources(payload, plan)


def test_capacity_blocker_identifies_stripe():
    payload = base_payload()
    payload["stripes"] = [
        {
            "stripe_id": "full",
            "k": 2,
            "existing_shards": ["n1", "n2"],
            "pending_shards": [
                {"shard_id": "p1", "target_node": "n4", "size": 6},
                {"shard_id": "p2", "target_node": "n4", "size": 6},
            ],
        }
    ]
    payload["nodes"] = [
        {"node_id": "n1", "available_capacity": 10},
        {"node_id": "n2", "available_capacity": 10},
        {"node_id": "n4", "available_capacity": 10},
    ]

    plan = plan_from_dict(payload)
    assert plan["feasible"] is False
    assert plan["blocking_stripe"] == "full"
    assert "CAPACITY" in plan["reason"]


def test_completed_batch_shard_can_be_used_as_source():
    payload = {
        "stripes": [
            {"stripe_id": "s1", "k": 2, "existing_shards": ["n1", "n2"], "pending_shards": ["p2"]}
        ],
        "nodes": [
            {"node_id": "n1", "available_capacity": 0},
            {"node_id": "n2", "available_capacity": 0},
            {"node_id": "n3", "available_capacity": 1},
            {"node_id": "n4", "available_capacity": 1},
        ],
        "links": [
            {"source": "n1", "target": "n4", "bandwidth": 1},
            {"source": "n2", "target": "n4", "bandwidth": 0},
            {"source": "n3", "target": "n4", "bandwidth": 1},
        ],
        "completed_batches": [
            {
                "batch_id": "batch-001",
                "status": "success",
                "operations": [
                    {"stripe_id": "s1", "shard_id": "p1", "target_node": "n3", "size": 1}
                ],
            }
        ],
    }

    plan = plan_from_dict(payload)
    assert plan["feasible"] is True, plan.get("blocker")
    op = plan["batches"][0]["operations"][0]
    assert op["target_node"] == "n4"
    assert {s["node_id"] for s in op["sources"]} == {"n1", "n3"}
    assert any(s["written_by_batch"] == "batch-001" for s in op["sources"])


def test_later_planned_batch_can_use_previous_repair():
    payload = {
        "stripes": [
            {"stripe_id": "s1", "k": 2, "existing_shards": ["n1", "n2"], "pending_shards": ["p1", "p2"]}
        ],
        "nodes": [
            {"node_id": "n1", "available_capacity": 0},
            {"node_id": "n2", "available_capacity": 0},
            {"node_id": "n4", "available_capacity": 1},
            {"node_id": "n5", "available_capacity": 1},
        ],
        "links": [
            {"source": "n1", "target": "n4", "bandwidth": 1},
            {"source": "n2", "target": "n4", "bandwidth": 1},
            {"source": "n1", "target": "n5", "bandwidth": 1},
            {"source": "n2", "target": "n5", "bandwidth": 0},
            {"source": "n4", "target": "n5", "bandwidth": 1},
        ],
    }

    plan = plan_from_dict(payload)
    assert plan["feasible"] is True
    assert plan["batch_count"] == 2
    second = plan["batches"][1]
    op = second["operations"][0]
    assert op["target_node"] == "n5"
    assert {s["node_id"] for s in op["sources"]} == {"n1", "n4"}
    assert "batch-001" in second["depends_on_batch_ids"]


def test_pair_bandwidth_is_enforced_when_present():
    payload = base_payload()
    payload["nodes"] = [
        {"node_id": "n1", "available_capacity": 10, "outbound_bandwidth": 100},
        {"node_id": "n2", "available_capacity": 10, "outbound_bandwidth": 100},
        {"node_id": "n4", "available_capacity": 10, "inbound_bandwidth": 100},
    ]
    payload["stripes"][0]["existing_shards"] = ["n1", "n2"]
    payload["stripes"][0]["pending_shards"] = [
        {"shard_id": "p1", "target_node": "n4"},
        {"shard_id": "p2", "target_node": "n4"},
    ]
    payload["links"] = [{"nodes": ["n1", "n4"], "bandwidth": 1}]

    plan = plan_from_dict(payload)
    assert plan["feasible"] is True
    # Shared n1-n4 pair cap allows only one unit per batch, so each op is isolated.
    assert plan["batch_count"] == 2
    for batch in plan["batches"]:
        usage = batch["resource_usage"]["node_pair_bandwidth"]
        assert all(value <= 1 + EPS for value in usage.values())


def test_request_aliases_are_normalized():
    payload = {
        "stripe_list": [
            {
                "id": "alias",
                "k_value": 1,
                "nodes": ["n1"],
                "broken_shards": ["x"],
            }
        ],
        "node_capacities": {"n1": 0, "n2": 5},
    }
    plan = plan_from_dict(payload)
    assert plan["feasible"] is True
    assert plan["batches"][0]["operations"][0]["target_node"] == "n2"
