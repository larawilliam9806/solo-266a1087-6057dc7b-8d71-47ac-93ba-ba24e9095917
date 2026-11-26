from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def chain_payload(plan_id: str) -> dict:
    """Plan topology (k=2, three planned batches):

    batch-001 writes p1 on n4 from e1/e2
    batch-002 writes p2 on n5 (e2+p1) and p3 on n6 (e1+p1)
    batch-003 writes p4 on n7 from p2/p3
    """
    return {
        "plan_id": plan_id,
        "stripes": [
            {
                "stripe_id": "s1",
                "k": 2,
                "existing_shards": [
                    {"shard_id": "e1", "node_id": "n1"},
                    {"shard_id": "e2", "node_id": "n2"},
                ],
                "pending_shards": [
                    {"shard_id": "p1", "target_node": "n4"},
                    {"shard_id": "p2", "target_node": "n5"},
                    {"shard_id": "p3", "target_node": "n6"},
                    {"shard_id": "p4", "target_node": "n7"},
                ],
            }
        ],
        "nodes": [
            {"node_id": "n1", "available_capacity": 0, "outbound_bandwidth": 1},
            {"node_id": "n2", "available_capacity": 0, "outbound_bandwidth": 1},
            {"node_id": "n4", "available_capacity": 10, "inbound_bandwidth": 2, "outbound_bandwidth": 100},
            {"node_id": "n5", "available_capacity": 10, "inbound_bandwidth": 2, "outbound_bandwidth": 100},
            {"node_id": "n6", "available_capacity": 10, "inbound_bandwidth": 2, "outbound_bandwidth": 100},
            {"node_id": "n7", "available_capacity": 10, "inbound_bandwidth": 2, "outbound_bandwidth": 100},
        ],
        "links": [
            {"source": "n1", "target": "n4", "bandwidth": 1},
            {"source": "n2", "target": "n4", "bandwidth": 1},
            {"source": "n4", "target": "n5", "bandwidth": 1},
            {"source": "n1", "target": "n5", "bandwidth": 0},
            {"source": "n2", "target": "n5", "bandwidth": 1},
            {"source": "n1", "target": "n6", "bandwidth": 1},
            {"source": "n2", "target": "n6", "bandwidth": 1},
            {"source": "n5", "target": "n7", "bandwidth": 1},
            {"source": "n6", "target": "n7", "bandwidth": 1},
            {"source": "n1", "target": "n7", "bandwidth": 0},
            {"source": "n2", "target": "n7", "bandwidth": 0},
            {"source": "n4", "target": "n7", "bandwidth": 0},
        ],
    }


def create(plan_id: str) -> dict:
    response = client.post("/api/v1/plans", json=chain_payload(plan_id))
    assert response.status_code == 200
    return response.json()


def succeed(plan_id: str, batch_id: str) -> None:
    response = client.post(
        f"/api/v1/plans/{plan_id}/batches/{batch_id}/report",
        json={"status": "success"},
    )
    assert response.status_code == 200, response.text


def register_loss(plan_id: str, operation_id: str, **extra) -> dict:
    body = {"operation_id": operation_id, **extra}
    response = client.post(f"/api/v1/plans/{plan_id}/lost-shards", json=body)
    assert response.status_code == 200, response.text
    return response.json()


def get_plan(plan_id: str) -> dict:
    return client.get(f"/api/v1/plans/{plan_id}").json()


def test_plan_has_expected_chain_topology():
    plan = create("topology")
    batches = {b["batch_id"]: b for b in plan["batches"]}
    assert list(batches) == ["batch-001", "batch-002", "batch-003"]
    b2_shards = {op["shard_id"] for op in batches["batch-002"]["operations"]}
    assert b2_shards == {"p2", "p3"}
    b3 = batches["batch-003"]["operations"][0]
    assert b3["shard_id"] == "p4"
    assert {s["shard_id"] for s in b3["sources"]} == {"p2", "p3"}


def test_loss_registration_removes_shard_but_keeps_reports_and_capacity():
    plan_id = "loss-ledger"
    create(plan_id)
    succeed(plan_id, "batch-001")
    before = get_plan(plan_id)
    capacity_before = before["node_state"]["n4"]["available_capacity"]
    charges_before = len(before["resource_ledger"]["capacity_charges"])

    result = register_loss(plan_id, "op-s1-p1", reason="disk failed")
    assert result["lost"] is True
    assert result["duplicate"] is False
    assert result["removed_from_source_pool"] is True
    assert result["capacity_ledger_preserved"] is True
    assert result["operation_id"] == "op-s1-p1"

    after = get_plan(plan_id)
    pool_shards = {ref["shard_id"] for ref in after["shard_pool"]["s1"]}
    assert "p1" not in pool_shards
    # Original success report and capacity accounts stay intact.
    assert after["node_state"]["n4"]["available_capacity"] == capacity_before
    assert len(after["resource_ledger"]["capacity_charges"]) == charges_before
    write = after["resource_ledger"]["shard_writes"]["s1:p1"]
    assert write["lost"] is True
    assert write["operation_id"] == "op-s1-p1"
    assert after["lost_shards"]["s1:p1"]["shard_id"] == "p1"
    b1 = next(b for b in after["batches"] if b["batch_id"] == "batch-001")
    assert b1["status"] == "succeeded"


def test_loss_registration_is_idempotent():
    plan_id = "loss-idempotent"
    create(plan_id)
    succeed(plan_id, "batch-001")
    first = register_loss(plan_id, "op-s1-p1")
    second = register_loss(plan_id, "op-s1-p1")
    assert first["duplicate"] is False
    assert second["duplicate"] is True

    keyed = client.post(
        f"/api/v1/plans/{plan_id}/lost-shards",
        headers={"Idempotency-Key": "loss-key-1"},
        json={"operation_id": "op-s1-p1"},
    )
    replay = client.post(
        f"/api/v1/plans/{plan_id}/lost-shards",
        headers={"Idempotency-Key": "loss-key-1"},
        json={"operation_id": "op-s1-p1"},
    )
    assert keyed.status_code == 200
    assert replay.status_code == 200
    assert replay.json()["idempotent_replay"] is True


def test_uncommitted_operation_cannot_be_registered():
    plan_id = "loss-uncommitted"
    create(plan_id)
    response = client.post(
        f"/api/v1/plans/{plan_id}/lost-shards",
        json={"operation_id": "op-s1-p1"},
    )
    assert response.status_code == 404
    assert response.json()["error"] == "OPERATION_NOT_FOUND"

    response = client.post(f"/api/v1/plans/{plan_id}/lost-shards", json={})
    assert response.status_code == 409
    assert response.json()["error"] == "OPERATION_ID_REQUIRED"


def test_direct_and_transitive_blocking_with_dependency_chains():
    plan_id = "blocking-chain"
    create(plan_id)
    succeed(plan_id, "batch-001")
    succeed(plan_id, "batch-002")
    result = register_loss(plan_id, "op-s1-p1")
    # batch-002 already succeeded; batch-003 is blocked transitively.
    assert result["blocked_batch_ids"] == ["batch-003"]

    plan = get_plan(plan_id)
    assert plan["status"] == "blocked"
    b3 = next(b for b in plan["batches"] if b["batch_id"] == "batch-003")
    assert b3["blocked"] is True
    assert b3["blocked_reason"] == "BLOCKED_UPSTREAM_BATCH"
    chain = b3["dependency_chains"][0]["chain"]
    nodes = [node.get("shard_id") or node.get("batch_id") for node in chain]
    assert nodes == ["p1", "batch-002", "batch-003"]
    assert chain[0]["kind"] == "lost_shard"
    assert all(node["kind"] == "batch" for node in chain[1:])
    assert plan["loss_dependency_chains"][0]["blocked_batch_id"] == "batch-003"


def test_direct_loss_marks_lost_source_reason():
    plan_id = "direct-loss"
    create(plan_id)
    succeed(plan_id, "batch-001")
    succeed(plan_id, "batch-002")
    register_loss(plan_id, "op-s1-p2")
    plan = get_plan(plan_id)
    b3 = next(b for b in plan["batches"] if b["batch_id"] == "batch-003")
    assert b3["blocked"] is True
    assert b3["blocked_reason"] == "LOST_SOURCE_SHARD"
    assert b3["missing_shards"] == [{"stripe_id": "s1", "shard_id": "p2"}]
    chain_nodes = [
        node.get("shard_id") or node.get("batch_id")
        for node in b3["dependency_chains"][0]["chain"]
    ]
    assert chain_nodes == ["p2", "batch-003"]


def test_blocked_batch_cannot_get_lease_or_report_success_without_starting():
    plan_id = "blocked-gates"
    create(plan_id)
    succeed(plan_id, "batch-001")
    succeed(plan_id, "batch-002")
    register_loss(plan_id, "op-s1-p2")

    retry = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-003/retry", json={}
    )
    assert retry.status_code == 409
    assert retry.json()["error"] == "BATCH_BLOCKED_BY_LOST_SHARD"

    success = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-003/report",
        json={"status": "success"},
    )
    assert success.status_code == 409
    assert success.json()["error"] == "BATCH_BLOCKED_BY_LOST_SHARD"

    # A failure report is still accepted and simply leaves the batch blocked.
    failure = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-003/report",
        json={"status": "failed", "error": "cannot start"},
    )
    assert failure.status_code == 200
    assert get_plan(plan_id)["batches"][2]["blocked"] is True


def test_lease_acquired_before_loss_registration_still_settles():
    plan_id = "lease-before-loss"
    create(plan_id)
    succeed(plan_id, "batch-001")
    lease = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-002/retry", json={}
    )
    assert lease.status_code == 200
    register_loss(plan_id, "op-s1-p1")
    plan = get_plan(plan_id)
    b2 = next(b for b in plan["batches"] if b["batch_id"] == "batch-002")
    assert b2["blocked"] is True

    # The outstanding lease is still honoured: settlement succeeds.
    settled = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-002/report",
        json={"status": "success"},
    )
    assert settled.status_code == 200
    assert settled.json()["status"] == "succeeded"

    # Downstream stays blocked because the gap propagates through batch-002.
    plan = get_plan(plan_id)
    b3 = next(b for b in plan["batches"] if b["batch_id"] == "batch-003")
    assert b3["blocked"] is True
    assert client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-003/retry", json={}
    ).status_code == 409


def test_failure_retry_is_judged_by_current_blocking_state():
    plan_id = "retry-current-state"
    create(plan_id)
    succeed(plan_id, "batch-001")
    client.post(f"/api/v1/plans/{plan_id}/batches/batch-002/retry", json={})
    failed = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-002/report",
        json={"status": "failed", "error": "timeout"},
    )
    assert failed.status_code == 200
    register_loss(plan_id, "op-s1-p1")
    retry = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-002/retry", json={}
    )
    assert retry.status_code == 409
    assert retry.json()["error"] == "BATCH_BLOCKED_BY_LOST_SHARD"


def test_replayed_success_report_never_restores_lost_shard():
    plan_id = "no-restore"
    create(plan_id)
    succeed(plan_id, "batch-001")
    register_loss(plan_id, "op-s1-p1")
    replay = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-001/report",
        json={"status": "success"},
    )
    assert replay.status_code == 200
    assert replay.json()["duplicate"] is True
    pool = {ref["shard_id"] for ref in get_plan(plan_id)["shard_pool"]["s1"]}
    assert "p1" not in pool


def test_confirmed_writes_remain_usable_sources_for_unaffected_batches():
    plan_id = "other-shards-usable"
    create(plan_id)
    succeed(plan_id, "batch-001")
    succeed(plan_id, "batch-002")
    register_loss(plan_id, "op-s1-p2")
    plan = get_plan(plan_id)
    pool = {ref["shard_id"] for ref in plan["shard_pool"]["s1"]}
    # p3 is another confirmed write and stays in the usable pool.
    assert "p3" in pool
    assert "e1" in pool and "e2" in pool


def test_unaffected_batch_skips_blocked_item_but_waits_for_running_batch():
    plan_id = "skip-blocked"
    payload = chain_payload(plan_id)
    # One operation per batch gives every repair its own sequence position.
    payload["max_operations_per_batch"] = 1
    # An independent stripe listed first; its batch never depends on s1.
    independent_stripe = {
        "stripe_id": "s2",
        "k": 1,
        "existing_shards": [{"shard_id": "x1", "node_id": "n9"}],
        "pending_shards": [{"shard_id": "q1", "target_node": "n8"}],
    }
    payload["stripes"] = [independent_stripe] + payload["stripes"]
    payload["nodes"].extend(
        [
            {"node_id": "n9", "available_capacity": 0, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
            {"node_id": "n8", "available_capacity": 10, "inbound_bandwidth": 100, "outbound_bandwidth": 100},
        ]
    )
    payload["links"].append({"source": "n9", "target": "n8", "bandwidth": 100})
    created = client.post("/api/v1/plans", json=payload)
    assert created.status_code == 200
    plan = created.json()

    def batch_writing(shard_id: str) -> dict:
        return next(
            b for b in plan["batches"] if b["operations"][0]["shard_id"] == shard_id
        )

    s2_batch = next(
        b for b in plan["batches"] if b["operations"][0]["stripe_id"] == "s2"
    )
    p1_batch = batch_writing("p1")
    p2_batch = batch_writing("p2")
    p4_batch = batch_writing("p4")

    # Settle the independent stripe and the first two s1 batches in order.
    for batch_id in (s2_batch["batch_id"], p1_batch["batch_id"], p2_batch["batch_id"]):
        client.post(f"/api/v1/plans/{plan_id}/batches/{batch_id}/retry", json={})
        response = client.post(
            f"/api/v1/plans/{plan_id}/batches/{batch_id}/report",
            json={"status": "success"},
        )
        assert response.status_code == 200

    # Losing p2 blocks the p4 batch (it reads p2) but nothing in s2 changes.
    register_loss(plan_id, "op-s1-p2")
    blocked = get_plan(plan_id)
    p4_now = next(b for b in blocked["batches"] if b["batch_id"] == p4_batch["batch_id"])
    assert p4_now["blocked"] is True
    s2_now = next(b for b in blocked["batches"] if b["batch_id"] == s2_batch["batch_id"])
    assert s2_now["blocked"] is False
    assert s2_now["status"] == "succeeded"

    # An unaffected, not-yet-started s1 batch (p3) can skip the blocked p4 item.
    p3_batch = batch_writing("p3")
    p3_lease = client.post(
        f"/api/v1/plans/{plan_id}/batches/{p3_batch['batch_id']}/retry", json={}
    )
    assert p3_lease.status_code == 200

    # While p3 runs, another lease request returns the existing lease instead of
    # stacking a second occupation.
    duplicate_lease = client.post(
        f"/api/v1/plans/{plan_id}/batches/{p3_batch['batch_id']}/retry", json={}
    )
    assert duplicate_lease.status_code == 200
    assert duplicate_lease.json()["already_running"] is True

    # The blocked p4 batch cannot obtain a new lease; its prerequisite p3 is
    # running, and the block is visible in the returned conflict.
    blocked_retry = client.post(
        f"/api/v1/plans/{plan_id}/batches/{p4_batch['batch_id']}/retry", json={}
    )
    assert blocked_retry.status_code == 409
    assert blocked_retry.json()["error"] in {
        "BATCH_BLOCKED_BY_LOST_SHARD",
        "BATCH_ALREADY_RUNNING",
    }

    # The running batch must settle before the plan can progress further.
    settle = client.post(
        f"/api/v1/plans/{plan_id}/batches/{p3_batch['batch_id']}/report",
        json={"status": "success"},
    )
    assert settle.status_code == 200

    # With p3 settled, the p4 block is now reported directly.
    blocked_retry_after = client.post(
        f"/api/v1/plans/{plan_id}/batches/{p4_batch['batch_id']}/retry", json={}
    )
    assert blocked_retry_after.status_code == 409
    assert blocked_retry_after.json()["error"] == "BATCH_BLOCKED_BY_LOST_SHARD"

    # p4 remains blocked because p2 is still lost.
    after = get_plan(plan_id)
    p4_after = next(b for b in after["batches"] if b["batch_id"] == p4_batch["batch_id"])
    assert p4_after["blocked"] is True


def test_downstream_is_rejudged_after_successful_write():
    plan_id = "rejudge-on-success"
    create(plan_id)
    succeed(plan_id, "batch-001")
    # Acquire the batch-002 lease, then lose p1 while it is running.
    client.post(f"/api/v1/plans/{plan_id}/batches/batch-002/retry", json={})
    register_loss(plan_id, "op-s1-p1")
    assert get_plan(plan_id)["batches"][1]["blocked"] is True

    # Settling the leased batch recomputes downstream against the new state.
    settled = client.post(
        f"/api/v1/plans/{plan_id}/batches/batch-002/report",
        json={"status": "success"},
    )
    assert settled.status_code == 200
    plan = get_plan(plan_id)
    b2 = next(b for b in plan["batches"] if b["batch_id"] == "batch-002")
    assert b2["status"] == "succeeded"
    b3 = next(b for b in plan["batches"] if b["batch_id"] == "batch-003")
    # p1 is still lost, so b3 remains blocked; the recomputation is consistent.
    assert b3["blocked"] is True


def test_list_lost_shards_endpoint_and_plan_summary():
    plan_id = "list-losses"
    create(plan_id)
    succeed(plan_id, "batch-001")
    register_loss(plan_id, "op-s1-p1")
    listing = client.get(f"/api/v1/plans/{plan_id}/lost-shards")
    assert listing.status_code == 200
    body = listing.json()
    assert body["lost_shard_count"] == 1
    assert body["lost_shards"][0]["operation_id"] == "op-s1-p1"
    assert body["blocked_batch_ids"]

    summaries = client.get("/api/v1/plans").json()
    summary = next(item for item in summaries if item["plan_id"] == plan_id)
    assert summary["lost_shard_count"] == 1
    assert summary["blocked_batch_count"] >= 1
    assert summary["status"] == "blocked"


def test_flat_loss_endpoint_accepts_plan_id_in_body():
    plan_id = "flat-loss"
    create(plan_id)
    succeed(plan_id, "batch-001")
    response = client.post(
        "/api/lost-shards",
        json={"plan_id": plan_id, "operation_id": "op-s1-p1"},
    )
    assert response.status_code == 200
    assert response.json()["lost"] is True

    missing = client.post("/api/lost-shards", json={"operation_id": "op-s1-p1"})
    assert missing.status_code == 422
