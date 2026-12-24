from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from typing import Any

import httpx
import pytest

from fastprophetx import (
    AuthenticationError,
    OrderIntent,
    PreSubmitError,
    PriceFormat,
    ProphetXAPIError,
    RateLimitPolicy,
    RequestScheduler,
    ResponseError,
    TransportError,
)


def _login(token: str = "access-1") -> dict[str, Any]:
    return {
        "data": {
            "access_token": token,
            "refresh_token": "refresh-1",
            "access_expire_time": 61,
        }
    }


def test_explicit_environment_and_from_env() -> None:
    from fastprophetx import Environment, ProphetXClient

    with pytest.raises(ValueError):
        ProphetXClient("a", "b", environment="staging")
    client = ProphetXClient.from_env(
        "production",
        environ={
            "PROPHETX_ACCESS_KEY": "a",
            "PROPHETX_SECRET_KEY": "b",
        },
    )
    assert client.environment is Environment.PRODUCTION
    client.close()


def test_auth_header_and_thread_safe_refresh(make_client: Any) -> None:
    now = [100.0]
    refreshes = 0
    authorization: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal refreshes
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/auth/refresh"):
            refreshes += 1
            return httpx.Response(
                200,
                json={"data": {"access_token": "access-2", "access_expire_time": 61}},
                request=request,
            )
        authorization.append(request.headers["Authorization"])
        return httpx.Response(200, json={"data": {"balance": 1}}, request=request)

    client = make_client(
        handler,
        clock=lambda: now[0],
        wall_clock=lambda: 1_700_000_000.0,
    )
    client.authenticate()
    now[0] += 2
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: client.get_balance(), range(2)))
    assert results == [{"balance": 1}, {"balance": 1}]
    assert refreshes == 1
    assert authorization == ["Bearer access-2", "Bearer access-2"]


def test_balance_requests_use_spaced_endpoint_limit(make_client: Any) -> None:
    now = [0.0]
    sleeps: list[float] = []

    def sleep(delay: float) -> None:
        sleeps.append(delay)
        now[0] += delay

    scheduler = RequestScheduler(
        RateLimitPolicy(
            requests_per_second=1_000_000,
            market_path_spacing=1.05,
        ),
        clock=lambda: now[0],
        sleep=sleep,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        return httpx.Response(200, json={"data": {"balance": 1}}, request=request)

    client = make_client(
        handler,
        scheduler=scheduler,
        clock=lambda: now[0],
        sleep=sleep,
    )
    client.get_balance()
    client.get_balance()

    assert sum(sleeps) >= 1.05


def test_definitive_401_refreshes_once(make_client: Any) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/auth/refresh"):
            return httpx.Response(
                200,
                json={"data": {"access_token": "access-2", "access_expire_time": 600}},
                request=request,
            )
        calls += 1
        if calls == 1:
            return httpx.Response(401, json={"error": "expired"}, request=request)
        return httpx.Response(200, json={"data": {"balance": 5}}, request=request)

    client = make_client(handler)
    assert client.get_balance()["balance"] == 5
    assert calls == 2


def test_expired_refresh_token_falls_back_to_login(make_client: Any) -> None:
    logins = 0
    refreshes = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal logins, refreshes
        if request.url.path.endswith("/auth/login"):
            logins += 1
            return httpx.Response(
                200,
                json=_login(f"access-{logins}"),
                request=request,
            )
        if request.url.path.endswith("/auth/refresh"):
            refreshes += 1
            return httpx.Response(401, json={"error": "expired"}, request=request)
        if request.headers["Authorization"] != "Bearer access-2":
            return httpx.Response(401, json={"error": "expired"}, request=request)
        return httpx.Response(200, json={"data": {"balance": 5}}, request=request)

    client = make_client(handler)
    client.authenticate()
    assert client.get_balance()["balance"] == 5
    assert logins == 2
    assert refreshes == 1


def test_429_read_retry_and_cooldown(make_client: Any) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        calls += 1
        if calls == 1:
            return httpx.Response(
                429,
                json={"details": {"next_allow_at": 1_700_000_000_000}},
                headers={"Retry-After": "0"},
                request=request,
            )
        return httpx.Response(200, json={"data": {"tournaments": []}}, request=request)

    client = make_client(handler)
    assert client.get_tournaments() == []
    assert calls == 2
    assert client.scheduler.diagnostics()["cooldowns"] == 1


def test_multiple_markets_normalizes_live_null_event_to_empty(
    make_client: Any,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        return httpx.Response(200, json={"data": {"1": None}}, request=request)

    assert make_client(handler).get_multiple_markets([1]) == {"1": []}


def test_mutation_429_cools_down_next_independent_request(make_client: Any) -> None:
    now = [0.0]
    sleeps: list[float] = []
    submissions = 0

    def sleep(delay: float) -> None:
        sleeps.append(delay)
        now[0] += delay

    scheduler = RequestScheduler(
        RateLimitPolicy(
            requests_per_second=1_000_000,
            market_path_spacing=0,
            max_429_retries=0,
        ),
        clock=lambda: now[0],
        sleep=sleep,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal submissions
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": [-110]}, request=request)
        if request.url.path.endswith("/submit_multiple_orders"):
            submissions += 1
            return httpx.Response(
                429,
                json={"error": "rate_limit_reached"},
                headers={"Retry-After": "2"},
                request=request,
            )
        return httpx.Response(200, json={"data": {"balance": 1}}, request=request)

    client = make_client(
        handler,
        scheduler=scheduler,
        clock=lambda: now[0],
        sleep=sleep,
    )
    with pytest.raises(ProphetXAPIError) as caught:
        client.submit_multiple_orders([OrderIntent("x", "strike", -110, 1)])
    assert caught.value.outcome_unknown is False
    assert submissions == 1

    assert client.get_balance() == {"balance": 1}
    assert sum(sleeps) >= 2.0


def test_mutation_transport_is_not_retried_and_unknown(make_client: Any) -> None:
    submissions = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal submissions
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": [-110]}, request=request)
        if request.url.path.endswith("/submit_multiple_orders"):
            submissions += 1
            raise httpx.ConnectError("connection lost", request=request)
        raise AssertionError(request.url)

    client = make_client(handler)
    with pytest.raises(TransportError) as caught:
        client.submit_multiple_orders([OrderIntent("x", "strike", -110, 1)])
    assert caught.value.outcome_unknown is True
    assert submissions == 1


def test_duplicate_external_ids_are_rejected_before_network(
    make_client: Any,
) -> None:
    requests = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        raise AssertionError(request.url)

    client = make_client(handler)
    with pytest.raises(ValueError, match="external_id values must be unique"):
        client.submit_multiple_orders(
            [
                OrderIntent("duplicate", "strike-1", -110, 1),
                OrderIntent("duplicate", "strike-2", 120, 1),
            ]
        )
    assert requests == 0


def test_normal_order_omits_strategy_and_explicit_strategy_is_preserved(
    make_client: Any,
) -> None:
    submitted: list[list[dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": [-110]}, request=request)
        body = json.loads(request.content)
        submitted.append(body["data"])
        return httpx.Response(
            200,
            json={
                "data": {
                    "succeed_orders": [
                        {
                            "external_id": order["external_id"],
                            "order_id": f"id-{index}",
                        }
                        for index, order in enumerate(body["data"])
                    ],
                    "failed_orders": [],
                }
            },
            request=request,
        )

    client = make_client(handler)
    client.submit_multiple_orders(
        [
            OrderIntent("normal", "strike", -110, 1),
            OrderIntent("post-only", "strike", -110, 1, "ALO"),
            OrderIntent("ioc", "strike", -110, 1, "immediateOrCancel"),
        ]
    )

    assert "order_strategy" not in submitted[0][0]
    assert submitted[0][1]["order_strategy"] == "ALO"
    assert submitted[0][2]["order_strategy"] == "immediateOrCancel"


def test_submit_order_returns_typed_result(make_client: Any) -> None:
    submitted: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": [-110]}, request=request)
        submitted.update(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "data": {
                    "success": True,
                    "order": {
                        "external_id": "single",
                        "order_id": "order-1",
                        "status": "open",
                    },
                }
            },
            request=request,
        )

    result = make_client(handler).submit_order(OrderIntent("single", "strike", -110, 2))

    assert "order_strategy" not in submitted
    assert result.external_id == "single"
    assert result.order_id == "order-1"
    assert result.status == "open"


def test_get_strikes_uses_documented_batch_shape(make_client: Any) -> None:
    seen_query = ""

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal seen_query
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        seen_query = request.url.params["strike_ids"]
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "event_id": 1,
                        "market_id": "market",
                        "strike_id": "strike-a",
                        "type": "moneyline",
                        "sub_type": None,
                    }
                ]
            },
            request=request,
        )

    strikes = make_client(handler).get_strikes(["strike-a", "strike-a"])

    assert seen_query == "strike-a"
    assert strikes[0]["strike_id"] == "strike-a"


def test_focused_v4_history_endpoints_keep_cursor_and_sync_metadata(
    make_client: Any,
) -> None:
    queries: dict[str, dict[str, str]] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        name = request.url.path.rsplit("/", 1)[-1]
        queries[name] = dict(request.url.params)
        if name == "get_order_matched_detail":
            data = {"matching_details": [{"order_id": "order-1"}], "next_cursor": "a"}
        elif name == "get_trades":
            data = {"trades": [{"id": "trade-1"}], "next_cursor": "b"}
        else:
            data = {"transactions": [{"trade_id": "trade-1"}], "next_cursor": "c"}
        return httpx.Response(
            200,
            json={"data": data, "last_synced_at": 123},
            request=request,
        )

    client = make_client(handler)
    matched = client.get_order_matched_detail_page(
        order_ids=["order-1", "order-2"],
        from_timestamp=10,
        to_timestamp=20,
    )
    trades = client.get_trades_page(from_timestamp=10, to_timestamp=20)
    transactions = client.get_transactions_page(
        transaction_type="TRADE",
        trade_id="trade-1",
    )

    assert queries["get_order_matched_detail"]["order_ids"] == "order-1,order-2"
    assert matched["last_synced_at"] == 123
    assert trades["next_cursor"] == "b"
    assert queries["get_transactions"]["transaction_type"] == "TRADE"
    assert transactions["transactions"][0]["trade_id"] == "trade-1"


def test_bulk_and_scoped_cancellations_use_documented_bodies(
    make_client: Any,
) -> None:
    requests: list[tuple[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        body = json.loads(request.content) if request.content else None
        requests.append((request.url.path.rsplit("/", 1)[-1], body))
        if request.url.path.endswith("/cancel_multiple_orders"):
            return httpx.Response(
                200,
                json={"data": [{"success": True, "order": {"order_id": "order-1"}}]},
                request=request,
            )
        return httpx.Response(
            200,
            json={"data": {"success": True}},
            request=request,
        )

    client = make_client(handler)
    client.cancel_multiple_orders([("order-1", "external-1")])
    client.cancel_all_orders()
    client.cancel_orders_by_event(12)
    client.cancel_orders_by_market(12, "market-1", "strike-1")

    assert requests == [
        (
            "cancel_multiple_orders",
            {"data": [{"order_id": "order-1", "external_id": "external-1"}]},
        ),
        ("cancel_all_orders", None),
        ("cancel_orders_by_event", {"event_id": 12}),
        (
            "cancel_orders_by_market",
            {
                "event_id": 12,
                "market_id": "market-1",
                "strike_id": "strike-1",
            },
        ),
    ]


@pytest.mark.parametrize(
    "data",
    [
        {"succeed_orders": [{"external_id": "a"}], "failed_orders": []},
        {
            "succeed_orders": [
                {"external_id": "a", "order_id": "1"},
                {"external_id": "a", "order_id": "2"},
            ],
            "failed_orders": [],
        },
        {
            "succeed_orders": [{"external_id": "a", "order_id": "1"}],
            "failed_orders": [
                {
                    "index": 0,
                    "request": {"external_id": "a"},
                    "error": "rejected",
                }
            ],
        },
        {
            "succeed_orders": [{"external_id": "unknown", "order_id": "1"}],
            "failed_orders": [],
        },
        {
            "succeed_orders": [],
            "failed_orders": [
                {
                    "index": 0,
                    "request": {"external_id": "b"},
                    "error": "rejected",
                }
            ],
        },
    ],
)
def test_conflicting_batch_responses_are_outcome_unknown(
    make_client: Any,
    data: dict[str, Any],
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": [-110, 120]}, request=request)
        return httpx.Response(200, json={"data": data}, request=request)

    client = make_client(handler)
    with pytest.raises(ResponseError) as caught:
        client.submit_multiple_orders(
            [
                OrderIntent("a", "strike-a", -110, 1),
                OrderIntent("b", "strike-b", 120, 1),
            ]
        )
    assert caught.value.outcome_unknown is True


@pytest.mark.parametrize("status", [408, 500, 503])
def test_mutation_server_failure_is_unknown(make_client: Any, status: int) -> None:
    submissions = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal submissions
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": [-110]}, request=request)
        submissions += 1
        return httpx.Response(status, json={"error": "server"}, request=request)

    client = make_client(handler)
    with pytest.raises(ProphetXAPIError) as caught:
        client.submit_multiple_orders([OrderIntent("x", "strike", -110, 1)])
    assert caught.value.outcome_unknown is True
    assert submissions == 1


def test_malformed_mutation_success_is_unknown(make_client: Any) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": [-110]}, request=request)
        return httpx.Response(200, content=b"not-json", request=request)

    client = make_client(handler)
    with pytest.raises(ResponseError) as caught:
        client.submit_multiple_orders([OrderIntent("x", "strike", -110, 1)])
    assert caught.value.outcome_unknown is True


def test_error_payload_is_structured_and_redacted(make_client: Any) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(
                401,
                json={
                    "error": "bad_auth",
                    "message": {"access_token": "must-not-leak"},
                },
                request=request,
            )
        raise AssertionError

    client = make_client(handler)
    with pytest.raises(AuthenticationError) as caught:
        client.authenticate()
    assert caught.value.status == 401
    assert caught.value.code == "bad_auth"
    assert caught.value.details == {"access_token": "<redacted>"}


def test_requests_move_to_a_new_connection_every_n_requests(monkeypatch: Any) -> None:
    from fastprophetx import ProphetXClient

    clients: list[Any] = []

    class Recording(httpx.Client):
        def __init__(self, **kwargs: Any) -> None:
            kwargs["transport"] = httpx.MockTransport(
                lambda _request: httpx.Response(200, json={"data": {}})
            )
            super().__init__(**kwargs)
            self.sent = 0
            clients.append(self)

        def request(self, *args: Any, **kwargs: Any) -> httpx.Response:
            self.sent += 1
            return super().request(*args, **kwargs)

    monkeypatch.setattr("fastprophetx.client.httpx.Client", Recording)
    client = ProphetXClient(
        "public-test-key",
        "private-test-key",
        environment="sandbox",
        max_requests_per_connection=2,
        scheduler=RequestScheduler(
            RateLimitPolicy(requests_per_second=1_000_000, market_path_spacing=0)
        ),
    )
    for _ in range(5):
        client._request("GET", "v1/ping", authenticated=False)
    assert [c.sent for c in clients] == [2, 2, 1]
    # The replaced client stays open one rotation, for requests still running.
    assert clients[0].is_closed and not clients[1].is_closed
    client.close()
    assert all(c.is_closed for c in clients)


def test_a_response_is_freed_without_the_garbage_collector() -> None:
    import gc
    import weakref

    from fastprophetx import ProphetXClient

    seen: list[Any] = []

    def answer(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"data": {}})

    client = ProphetXClient(
        "public-test-key",
        "private-test-key",
        environment="sandbox",
        transport=httpx.MockTransport(answer),
    )
    http = client._http()
    http.event_hooks["response"].append(lambda r: seen.append(weakref.ref(r)))
    gc.collect()
    gc.disable()
    try:
        client._request("GET", "v1/ping", authenticated=False)
        assert [ref() for ref in seen] == [None]
    finally:
        gc.enable()
        client.close()


_AMERICAN_LADDER = [-150, -110, 100, 150]
_PROBABILITY_LADDER = [0.001, 0.37, 0.3725, 0.5, 0.515, 0.999]

# An accepted order as the API returns it once prices are probabilities.
_ACCEPTED_PROBABILITY_ORDER = {
    "external_id": "single",
    "filled_quantity": 1,
    "market_id": 11,
    "matching_status": "fully_matched",
    "open_quantity": 0,
    "order_id": "order-1",
    "outcome_id": 4,
    "price": 0.37,
    "profit": 1.7,
    "quantity": 1,
    "sport_event_id": 1,
    "status": "open",
    "strike": 0,
    "strike_id": "strike",
    "winning_status": "tbd",
}


class _OrderApi:
    """A handler serving ``ladder`` and accepting single orders; it records
    request paths and submitted bodies."""

    def __init__(self, ladder: Any, order: dict[str, Any] | None = None) -> None:
        self.ladder = ladder
        self.order = order
        self.paths: list[str] = []
        self.bodies: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.paths.append(request.url.path.rsplit("/", 1)[-1])
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": self.ladder}, request=request)
        body = json.loads(request.content)
        self.bodies.append(body)
        accepted = self.order or {
            "external_id": body.get("external_id"),
            "order_id": "o-1",
        }
        return httpx.Response(
            200, json={"data": {"success": True, "order": accepted}}, request=request
        )


@pytest.mark.parametrize(
    ("ladder", "price_format"),
    [
        (_AMERICAN_LADDER, PriceFormat.AMERICAN),
        (_PROBABILITY_LADDER, PriceFormat.PROBABILITY),
    ],
)
def test_price_format_is_learned_from_the_ladder_and_cached(
    make_client: Any, ladder: list[Any], price_format: PriceFormat
) -> None:
    handler = _OrderApi(list(reversed(ladder)))
    client = make_client(handler)

    assert client.price_format is None  # not fetched yet
    assert client.get_price_format() is price_format
    assert client.price_format is price_format
    assert client.get_price_ladder() == ladder
    assert handler.paths.count("get_price_ladder") == 1
    client.get_price_ladder(refresh=True)
    assert handler.paths.count("get_price_ladder") == 2


@pytest.mark.parametrize(
    "ladder",
    [[], [0.5, -110], [1.0], [0.0, 0.5], [50], ["0.5"], [True], [110.0], None],
)
def test_a_ladder_in_neither_format_is_a_response_error(
    make_client: Any, ladder: Any
) -> None:
    client = make_client(_OrderApi(ladder))
    with pytest.raises(ResponseError):
        client.get_price_ladder()
    assert client.price_format is None


@pytest.mark.parametrize("price", [Decimal("0.37"), 0.37, Decimal("0.3700")])
def test_probability_order_is_sent_as_the_ladder_rung(
    make_client: Any, price: Any
) -> None:
    handler = _OrderApi(_PROBABILITY_LADDER, _ACCEPTED_PROBABILITY_ORDER)
    result = make_client(handler).submit_order(
        OrderIntent("single", "strike", price, 1, "immediateOrCancel")
    )

    assert handler.bodies == [
        {
            "external_id": "single",
            "strike_id": "strike",
            "price": 0.37,
            "quantity": 1.0,
            "order_strategy": "immediateOrCancel",
        }
    ]
    assert (result.outcome, result.order_id, result.status) == (
        "accepted",
        "order-1",
        "open",
    )
    # What the accept response says about the fill is on the result.
    assert (result.price, result.filled_quantity, result.open_quantity) == (0.37, 1, 0)
    assert result.matching_status == "fully_matched"
    assert result.payload == _ACCEPTED_PROBABILITY_ORDER


def test_accept_response_without_fill_fields_leaves_them_unset(
    make_client: Any,
) -> None:
    result = make_client(_OrderApi(_AMERICAN_LADDER)).submit_order(
        OrderIntent("single", "strike", -110, 1)
    )
    assert (result.outcome, result.order_id, result.status) == (
        "accepted",
        "o-1",
        "submitted",
    )
    assert (
        result.price,
        result.filled_quantity,
        result.open_quantity,
        result.matching_status,
    ) == (None, None, None, None)


@pytest.mark.parametrize(
    ("ladder", "price", "message"),
    [
        # The price is in the other format than the API's ladder.
        (_PROBABILITY_LADDER, -110, "American odds, but .* probabilities"),
        (_AMERICAN_LADDER, Decimal("0.37"), "probability, but .* American odds"),
        (_AMERICAN_LADDER, 0.37, "probability, but .* American odds"),
        # Right format, not a rung.
        (_PROBABILITY_LADDER, Decimal("0.37005"), "nearest rungs are 0.37 and 0.3725"),
        (_PROBABILITY_LADDER, 0.1 + 0.2, "not on the price ladder"),
        (_PROBABILITY_LADDER, Decimal("1.5"), "not on the price ladder"),
        (_PROBABILITY_LADDER, Decimal("NaN"), "finite"),
        (_AMERICAN_LADDER, -120, "nearest rungs are -150 and -110"),
        (_AMERICAN_LADDER, 50, "not on the price ladder"),
        # Not a price at all.
        (_PROBABILITY_LADDER, "0.37", "must be an int .* or a Decimal"),
        (_AMERICAN_LADDER, True, "must be an int .* or a Decimal"),
    ],
)
@pytest.mark.parametrize("batch", [False, True])
def test_a_price_off_the_ladder_or_in_the_wrong_format_is_never_sent(
    make_client: Any, ladder: list[Any], price: Any, message: str, batch: bool
) -> None:
    handler = _OrderApi(ladder)
    client = make_client(handler)
    intent = OrderIntent("x", "strike", price, 1)

    with pytest.raises(PreSubmitError, match=message) as caught:
        if batch:
            client.submit_multiple_orders([intent])
        else:
            client.submit_order(intent)

    assert caught.value.outcome_unknown is False
    assert handler.bodies == []


def test_probability_batch_reports_accepted_and_refused_orders(
    make_client: Any,
) -> None:
    bodies: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(
                200, json={"data": _PROBABILITY_LADDER}, request=request
            )
        orders = json.loads(request.content)["data"]
        bodies.append(orders)
        accepted = {
            **_ACCEPTED_PROBABILITY_ORDER,
            "external_id": "rests",
            "filled_quantity": 0,
            "open_quantity": 1,
            "matching_status": "unmatched",
            "price": 0.5,
        }
        refused = {
            "error": "invalid_price",
            "index": 1,
            "message": "the price must be between 0 and 1 on the $0.0001 grid",
            "request": orders[1],
        }
        return httpx.Response(
            200,
            json={"data": {"succeed_orders": [accepted], "failed_orders": [refused]}},
            request=request,
        )

    results = make_client(handler).submit_multiple_orders(
        [
            OrderIntent("rests", "strike", Decimal("0.5"), 1, "ALO"),
            OrderIntent("refused", "strike", Decimal("0.515"), 1),
        ]
    )

    assert [order["price"] for order in bodies[0]] == [0.5, 0.515]
    rests, refused = results["rests"], results["refused"]
    assert (rests.outcome, rests.price, rests.matching_status) == (
        "accepted",
        0.5,
        "unmatched",
    )
    assert (rests.filled_quantity, rests.open_quantity) == (0, 1)
    assert (refused.outcome, refused.error_code) == ("rejected", "invalid_price")
    assert refused.filled_quantity is None


def test_order_lookups_return_probability_orders_unchanged(make_client: Any) -> None:
    order = {
        **_ACCEPTED_PROBABILITY_ORDER,
        "created_at": "2027-01-01T00:00:00Z",
        "fee": 0.01,
        "original_quantity": 1,
        "settled_at": None,
    }
    fill = {
        "fee": 0.01,
        "id": 1,
        "matched_at": "2027-01-01T00:00:00.1Z",
        "order_id": "order-1",
        "price": 0.37,
        "profit": 1.7,
        "quantity": 1,
        "status": "open",
    }
    data = {
        "order-1": order,
        "get_order_history": {"orders": [order], "next_cursor": None},
        "get_order_matched_detail": {"matching_details": [fill]},
        "get_trades": {"trades": [{**fill, "strike_id": "strike"}]},
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        name = request.url.path.rsplit("/", 1)[-1]
        return httpx.Response(
            200, json={"data": data[name], "last_synced_at": "t"}, request=request
        )

    client = make_client(handler)
    assert client.get_order("order-1") == {**order, "last_synced_at": "t"}
    assert client.get_order_history(from_timestamp=1, to_timestamp=2) == [order]
    assert client.find_order_by_external_id("single", from_timestamp=1) == order
    matched = client.get_order_matched_detail_page(order_id="order-1")
    assert matched["matching_details"] == [fill]
    assert client.get_trades_page()["trades"][0]["price"] == 0.37


@pytest.mark.parametrize(
    ("status", "headers", "outcome_unknown", "retryable", "retry_after"),
    [
        # Nothing was done: the same request can be sent again.
        (503, {"Retry-After": "1"}, False, True, 1.0),
        (429, {"Retry-After": "2"}, False, True, 2.0),
        (429, {}, False, True, None),
        # No verdict: the order may have been placed.
        (500, {}, True, False, None),
        (503, {}, True, False, None),
        (502, {"Retry-After": "1"}, True, False, 1.0),
        # Refused.
        (400, {}, False, False, None),
    ],
)
def test_order_error_says_whether_the_order_may_exist_and_is_not_retried(
    make_client: Any,
    status: int,
    headers: dict[str, str],
    outcome_unknown: bool,
    retryable: bool,
    retry_after: float | None,
) -> None:
    submissions = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal submissions
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(
                200, json={"data": _PROBABILITY_LADDER}, request=request
            )
        submissions += 1
        return httpx.Response(
            status, json={"error": "e"}, headers=headers, request=request
        )

    client = make_client(handler)
    with pytest.raises(ProphetXAPIError) as caught:
        client.submit_order(OrderIntent("x", "strike", Decimal("0.5"), 1))

    error = caught.value
    assert (error.outcome_unknown, error.retryable, error.retry_after) == (
        outcome_unknown,
        retryable,
        retry_after,
    )
    assert submissions == 1


def test_read_answered_503_is_raised_as_retryable_without_waiting(
    make_client: Any,
) -> None:
    responses = [
        httpx.Response(
            503, json={"error": "service_unavailable"}, headers={"Retry-After": "1"}
        ),
        httpx.Response(200, json={"data": {"markets": [{"id": 11}]}}),
    ]
    sleeps: list[float] = []
    now = [0.0]

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        response = responses.pop(0)
        response.request = request
        return response

    client = make_client(
        handler,
        scheduler=RequestScheduler(
            RateLimitPolicy(requests_per_second=1_000_000, market_path_spacing=0),
            clock=lambda: now[0],
            sleep=sleep,
        ),
    )
    # Raised at once, so a caller on a deadline decides whether to wait.
    with pytest.raises(ProphetXAPIError) as caught:
        client.get_markets(1)
    assert (caught.value.retryable, caught.value.retry_after) == (True, 1.0)
    assert sum(sleeps) < 0.01
    assert client.get_markets(1) == [{"id": 11}]
    assert responses == []

    # A 503 without Retry-After is an ordinary failure, not retried.
    responses.append(httpx.Response(503, json={"error": "unavailable"}))
    with pytest.raises(ProphetXAPIError) as caught:
        client.get_markets(1)
    assert (caught.value.status, caught.value.retryable) == (503, False)


@pytest.mark.parametrize("batch", [False, True])
def test_ladder_is_read_again_after_the_api_changes_price_format(
    make_client: Any, batch: bool
) -> None:
    ladders = [_AMERICAN_LADDER, _PROBABILITY_LADDER]
    refusal = {"error": "invalid_price", "message": "the price must be between 0 and 1"}
    sent: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": ladders.pop(0)}, request=request)
        body = json.loads(request.content)
        orders = body["data"] if batch else [body]
        sent.extend(order["price"] for order in orders)
        if isinstance(orders[0]["price"], int):  # the API no longer takes odds
            if batch:
                failed = [{**refusal, "index": 0, "request": orders[0]}]
                data = {"succeed_orders": [], "failed_orders": failed}
                return httpx.Response(200, json={"data": data}, request=request)
            return httpx.Response(400, json=refusal, request=request)
        accepted = {"external_id": orders[0]["external_id"], "order_id": "o-1"}
        data = (
            {"succeed_orders": [accepted], "failed_orders": []}
            if batch
            else {"success": True, "order": accepted}
        )
        return httpx.Response(200, json={"data": data}, request=request)

    client = make_client(handler)

    def submit(external_id: str, price: Any) -> Any:
        intent = OrderIntent(external_id, "strike", price, 1)
        if batch:
            return client.submit_multiple_orders([intent])[external_id]
        return client.submit_order(intent)

    assert client.get_price_format() is PriceFormat.AMERICAN
    if batch:
        assert submit("a", -110).error_code == "invalid_price"
    else:
        with pytest.raises(ProphetXAPIError) as caught:
            submit("a", -110)
        assert caught.value.code == "invalid_price"

    # The next order is checked against the new ladder: odds are refused
    # locally and a probability goes through.
    with pytest.raises(PreSubmitError, match="American odds, but"):
        submit("b", -110)
    assert submit("c", Decimal("0.5")).outcome == "accepted"
    assert client.price_format is PriceFormat.PROBABILITY
    assert sent == [-110, 0.5]


def test_write_answered_503_under_american_odds_may_still_have_been_placed(
    make_client: Any,
) -> None:
    # "Nothing was done" is documented only where prices are probabilities.
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": _AMERICAN_LADDER}, request=request)
        return httpx.Response(
            503, json={"error": "e"}, headers={"Retry-After": "1"}, request=request
        )

    client = make_client(handler)
    with pytest.raises(ProphetXAPIError) as caught:
        client.submit_order(OrderIntent("x", "strike", -110, 1))
    assert (caught.value.outcome_unknown, caught.value.retryable) == (True, True)


@pytest.mark.parametrize("batch", [False, True])
def test_price_in_the_other_format_makes_the_client_read_the_ladder_again(
    make_client: Any, batch: bool
) -> None:
    # A client that cached the ladder before the API changed format: market
    # data now quotes probabilities, so that is what the caller sends.
    ladders = [_AMERICAN_LADDER, _PROBABILITY_LADDER]
    sent: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/auth/login"):
            return httpx.Response(200, json=_login(), request=request)
        if request.url.path.endswith("/get_price_ladder"):
            return httpx.Response(200, json={"data": ladders.pop(0)}, request=request)
        body = json.loads(request.content)
        orders = body["data"] if batch else [body]
        sent.extend(order["price"] for order in orders)
        accepted = {"external_id": orders[0]["external_id"], "order_id": "o-1"}
        data = (
            {"succeed_orders": [accepted], "failed_orders": []}
            if batch
            else {"success": True, "order": accepted}
        )
        return httpx.Response(200, json={"data": data}, request=request)

    client = make_client(handler)
    assert client.get_price_format() is PriceFormat.AMERICAN
    client._ladder_read_at -= 3600  # cached an hour ago
    intent = OrderIntent("a", "strike", Decimal("0.5"), 1)
    result = (
        client.submit_multiple_orders([intent])["a"]
        if batch
        else client.submit_order(intent)
    )
    assert result.outcome == "accepted"
    assert client.price_format is PriceFormat.PROBABILITY
    assert sent == [0.5]
    # The ladder was read once more, not on every order.
    with pytest.raises(PreSubmitError, match="American odds, but"):
        client.submit_order(OrderIntent("b", "strike", -110, 1))
    assert ladders == [] and sent == [0.5]
