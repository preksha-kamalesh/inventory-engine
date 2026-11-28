import random

import httpx
import pytest

from harness.load_runner import (
    RequestRecord,
    SKU_IDS,
    _post,
    build_cases,
    select_replay_records,
)


def test_generated_carts_use_unique_skus_from_the_seeded_catalog() -> None:
    cases = build_cases(
        100,
        seed=7,
        abandoned_fraction=0.1,
        reserved_checkout_fraction=0.4,
    )

    assert len(cases) == 100
    assert all(1 <= len(case.cart["items"]) <= 3 for case in cases)
    assert all(
        item["sku_id"] in SKU_IDS
        for case in cases
        for item in case.cart["items"]
    )
    assert all(
        len({item["sku_id"] for item in case.cart["items"]})
        == len(case.cart["items"])
        for case in cases
    )
    assert {case.kind for case in cases} == {
        "abandoned",
        "reserved_checkout",
        "direct_checkout",
    }


def test_replay_sample_includes_each_observed_deterministic_status() -> None:
    records = [
        RequestRecord(
            kind="workload",
            path="/checkout",
            key=f"key-{status}-{index}",
            body=b"{}",
            status=status,
            response=f"response-{status}-{index}".encode(),
            latency_ms=1.0,
            transport_errors=(),
        )
        for status in (201, 202, 402, 409)
        for index in range(200)
    ]

    selected = select_replay_records(records, 500, random.Random(5))

    assert len(selected) == 500
    assert {record.status for record in selected} == {201, 202, 402, 409}
    assert len({record.key for record in selected}) == 500


def test_replay_sample_rejects_insufficient_eligible_records() -> None:
    record = RequestRecord(
        kind="workload",
        path="/checkout",
        key="key",
        body=b"{}",
        status=500,
        response=b"error",
        latency_ms=1.0,
        transport_errors=(),
    )

    with pytest.raises(ValueError, match="only 0 deterministic responses"):
        select_replay_records([record], 1, random.Random(1))


@pytest.mark.asyncio
async def test_post_retries_haproxy_502_with_the_same_key_and_body() -> None:
    requests: list[tuple[str, bytes]] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        requests.append(
            (request.headers["Idempotency-Key"], request.content)
        )
        if len(requests) == 1:
            return httpx.Response(
                502,
                content=b"<html><body><h1>502 Bad Gateway</h1></body></html>",
                request=request,
            )
        return httpx.Response(201, content=b'{"status":"CONFIRMED"}', request=request)

    body = b'{"customer_id":"retry","items":[]}'
    async with httpx.AsyncClient(
        base_url="http://test",
        transport=httpx.MockTransport(respond),
    ) as client:
        record = await _post(
            client,
            "/checkout",
            "same-key",
            body,
            kind="workload",
            retries=1,
        )

    assert requests == [("same-key", body), ("same-key", body)]
    assert (record.status, record.response) == (201, b'{"status":"CONFIRMED"}')
    assert record.transport_errors[0]["type"] == "Gateway502"
