from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def payload() -> dict:
    return {
        "plan_id": "plan-test",
        "stripes": [
            {
                "stripe_id": "s1",
                "k": 2,
                "existing_shards": ["n1", "n2"],
                "pending_shards": ["p1", "p2"],
            }
        ],
        "nodes": [
            {"node_id": "n1", "available_capacity": 0, "outbound_bandwidth": 100},
            {"node_id": "n2", "available_capacity": 0, "outbound_bandwidth": 100},
            {"node_id": "n3", "available_capacity": 10, "inbound_bandwidth": 100},
        ],
    }


def test_health_and_root():
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert client.get("/").status_code == 200


def test_stateless_schedule_returns_plan():
    response = client.post("/api/schedule", json=payload())
    assert response.status_code == 200
    body = response.json()
    assert body["feasible"] is True
    assert body["batch_count"] >= 1


def test_success_report_is_idempotent_and_commits_capacity_once():
    p = payload()
    p["plan_id"] = "plan-success"
    created = client.post("/api/v1/plans", json=p)
    assert created.status_code == 200
    plan = created.json()
    batch_id = plan["batches"][0]["batch_id"]

    first = client.post(
        f"/api/v1/plans/plan-success/batches/{batch_id}/report",
        json={"status": "success", "idempotency_key": "report-1"},
    )
    assert first.status_code == 200
    assert first.json()["status"] == "succeeded"

    repeated = client.post(
        f"/api/v1/plans/plan-success/batches/{batch_id}/report",
        headers={"Idempotency-Key": "report-1"},
        json={"status": "success"},
    )
    assert repeated.status_code == 200
    assert repeated.json()["idempotent_replay"] is True

    plan_response = client.get("/api/v1/plans/plan-success")
    updated = plan_response.json()
    # Two shards of size 1 were charged exactly once.
    assert updated["node_state"]["n3"]["available_capacity"] == 8
    assert len(updated["resource_ledger"]["capacity_charges"]) == 2
    shard_ids = {ref["shard_id"] for ref in updated["shard_pool"]["s1"]}
    assert {"p1", "p2"} <= shard_ids
    assert updated["status"] == "completed"


def test_failure_then_retry_does_not_duplicate_resources():
    p = payload()
    p["plan_id"] = "plan-retry"
    plan = client.post("/api/v1/plans", json=p).json()
    batch_id = plan["batches"][0]["batch_id"]

    retry1 = client.post(f"/api/v1/plans/plan-retry/batches/{batch_id}/retry", json={})
    assert retry1.status_code == 200
    assert retry1.json()["attempt"] == 1
    assert retry1.json()["lease"]["resource_usage"]["target_capacity"]["n3"] == 2

    retry_duplicate = client.post(
        f"/api/v1/plans/plan-retry/batches/{batch_id}/retry", json={}
    )
    assert retry_duplicate.status_code == 200
    assert retry_duplicate.json()["already_running"] is True
    assert retry_duplicate.json()["attempt"] == 1

    failed = client.post(
        f"/api/v1/plans/plan-retry/batches/{batch_id}/report",
        json={"status": "failed", "error": "simulated transfer error"},
    )
    assert failed.status_code == 200
    assert failed.json()["resource_effects"]["active_lease_released"] is True

    repeated_failure = client.post(
        f"/api/v1/plans/plan-retry/batches/{batch_id}/report",
        json={"status": "failed"},
    )
    assert repeated_failure.status_code == 200
    assert repeated_failure.json()["duplicate"] is True

    retry2 = client.post(f"/api/v1/plans/plan-retry/batches/{batch_id}/retry", json={})
    assert retry2.status_code == 200
    assert retry2.json()["attempt"] == 2

    success = client.post(
        f"/api/v1/plans/plan-retry/batches/{batch_id}/report",
        json={"status": "success"},
    )
    assert success.status_code == 200

    updated = client.get("/api/v1/plans/plan-retry").json()
    assert updated["active_leases"] == {}
    assert updated["node_state"]["n3"]["available_capacity"] == 8
    assert len(updated["resource_ledger"]["capacity_charges"]) == 2
    assert set(updated["resource_ledger"]["attempts"]) == {
        f"{batch_id}:1",
        f"{batch_id}:2",
    }


def test_infeasible_plan_returns_first_blocker():
    p = payload()
    p["plan_id"] = "plan-blocked"
    p["stripes"][0]["k"] = 9
    response = client.post("/api/v1/plans", json=p)
    assert response.status_code == 200
    body = response.json()
    assert body["feasible"] is False
    assert body["blocking_stripe"] == "s1"
    assert body["blocker"]["reason_code"] == "INSUFFICIENT_SHARDS"


def test_flat_report_endpoint():
    p = payload()
    p["plan_id"] = "plan-flat"
    plan = client.post("/api/v1/plans", json=p).json()
    batch_id = plan["batches"][0]["batch_id"]
    response = client.post(
        "/api/reports",
        json={"plan_id": "plan-flat", "batch_id": batch_id, "status": "completed"},
    )
    assert response.status_code == 200
    assert response.json()["status"] == "succeeded"
