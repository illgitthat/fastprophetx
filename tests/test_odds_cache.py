from __future__ import annotations

import threading
from collections.abc import Iterable
from decimal import Decimal
from typing import Any

import pytest

from fastprophetx import (
    MarketCache,
    PriceFormat,
    american_from_decimal_odds,
    american_odds,
    decimal_odds,
    implied_probability,
    normalize_selection_levels,
    price_format_of,
    probability_from_decimal_odds,
    profit_to_stake,
    stake_to_profit,
    validate_american_odds,
)


@pytest.mark.parametrize("odds", [-99, -1, 0, 1, 99])
def test_invalid_american_odds(odds: int) -> None:
    with pytest.raises(ValueError):
        validate_american_odds(odds)


def test_odds_math() -> None:
    assert implied_probability(-110) == pytest.approx(110 / 210)
    assert implied_probability(200) == pytest.approx(1 / 3)
    assert stake_to_profit(110, -110) == pytest.approx(100)
    assert profit_to_stake(100, -110) == pytest.approx(110)
    assert stake_to_profit(50, 200) == pytest.approx(100)
    assert profit_to_stake(100, 200) == pytest.approx(50)


def test_a_price_is_american_odds_or_a_probability() -> None:
    assert price_format_of(-110) is PriceFormat.AMERICAN
    assert price_format_of(0.525) is PriceFormat.PROBABILITY
    assert price_format_of(Decimal("0.525")) is PriceFormat.PROBABILITY
    for invalid in (0.0, 1.0, 110.0, -0.4, float("nan"), Decimal("1"), 50):
        with pytest.raises(ValueError):
            price_format_of(invalid)
    with pytest.raises(TypeError):
        price_format_of(True)


@pytest.mark.parametrize(
    ("american", "probability", "decimal"),
    [(150, 0.4, 2.5), (-150, 0.6, 1 / 0.6), (100, 0.5, 2.0), (-400, 0.8, 1.25)],
)
def test_the_same_price_converts_between_all_three_forms(
    american: int, probability: float, decimal: float
) -> None:
    assert implied_probability(american) == pytest.approx(probability)
    assert implied_probability(probability) == probability
    assert decimal_odds(american) == pytest.approx(decimal)
    assert decimal_odds(probability) == pytest.approx(decimal)
    assert american_odds(probability) == pytest.approx(american)
    assert american_odds(Decimal(str(probability))) == pytest.approx(american)
    assert american_odds(american) == american
    assert probability_from_decimal_odds(decimal) == pytest.approx(probability)
    assert american_from_decimal_odds(decimal) == pytest.approx(american)
    # Money converts the same whichever form the price is in.
    assert stake_to_profit(10, probability) == pytest.approx(
        stake_to_profit(10, american)
    )
    assert profit_to_stake(10, probability) == pytest.approx(
        profit_to_stake(10, american)
    )


@pytest.mark.parametrize(
    ("price", "quantity", "value", "available"),
    [
        # Untouched levels: value is quantity converted at the price.
        (-680, 30, 204, 204),
        (425, 8.1, 1.91, 1.91),
        # The API's documented example: part of the level has filled.
        (-132, 1536.62, 1387.08, 1387.08),
        # No value on the level: converted from quantity.
        (-680, 30, None, 204),
        (260, 30, None, 30 * 100 / 260),
        # Probability prices: an untouched level, a partly filled one, and
        # one without a value (quantity x price / (1 - price)).
        (0.515, 75.85, 80.54, 80.54),
        (0.535, 81.16, 69.11, 69.11),
        (0.95, 1, None, 19),
        (0.53, 33.15, None, 33.15 * 0.53 / 0.47),
    ],
)
def test_depth_level_available_is_the_amount_that_can_be_staked(
    price, quantity, value, available
) -> None:
    raw = {"price": price, "quantity": quantity, "extra": "kept"}
    if value is not None:
        raw["value"] = value
    level = normalize_selection_levels([raw], strict=True)[0]
    assert (level.quantity, level.value, level.raw) == (quantity, value, raw)
    assert level.inconsistent is False
    assert level.available == pytest.approx(available)


@pytest.mark.parametrize("price", [-110, 0.5])  # 4 converts to 4.40 and to 4
def test_value_above_what_quantity_converts_to_is_inconsistent(price: Any) -> None:
    raw = {"price": price, "quantity": 4, "value": 5}
    assert normalize_selection_levels([raw])[0].inconsistent is True
    with pytest.raises(ValueError, match="inconsistent"):
        normalize_selection_levels([raw], strict=True)


def test_level_price_keeps_the_format_the_api_sent() -> None:
    american, probability = normalize_selection_levels(
        [{"price": -110, "quantity": 1}, {"price": 0.525, "quantity": 1}]
    )
    assert (american.price, type(american.price)) == (-110, int)
    assert (probability.price, type(probability.price)) == (0.525, float)
    assert american.probability == pytest.approx(110 / 210)
    assert probability.probability == 0.525
    # Neither whole American odds nor a probability: dropped, or refused.
    for invalid in (0, 1, 50, 1.5, 100.5):
        raw = {"price": invalid, "quantity": 1}
        assert normalize_selection_levels([raw]) == ()
        with pytest.raises(ValueError):
            normalize_selection_levels([raw], strict=True)


def _depth_update(prices: list[Any], sequence: int = 1) -> dict[str, Any]:
    return {
        "market_id": 10,
        "info": {
            "id": 10,
            "sequence_number": sequence,
            "selections": [
                [
                    {"strike_id": "s", "outcome_id": 8, "price": price, "quantity": 5}
                    for price in prices
                ]
            ],
        },
    }


@pytest.mark.parametrize(
    ("unordered", "best_first"),
    [
        # A taker's best price is the highest American odds ...
        ([-120, 150, -105, 110], [150, 110, -105, -120]),
        # ... and the lowest probability.
        ([0.53, 0.515, 0.95, 0.54], [0.515, 0.53, 0.54, 0.95]),
    ],
)
def test_levels_are_ordered_best_price_for_a_taker_first(
    unordered: list[Any], best_first: list[Any]
) -> None:
    cache = MarketCache()
    key = (1, "10", "s", "8")
    cache.apply_update(1, _depth_update(unordered))
    assert [level.price for level in cache.current_levels(key)] == best_first
    best = cache.best_level(key)
    assert best is not None and best.price == best_first[0]

    # The same order after an authoritative REST snapshot.
    request = cache.begin_reconcile((1,))
    cache.apply_authoritative_snapshot(
        1,
        {"markets": [{"id": 10, **_depth_update(unordered)["info"]}]},
        request=request,
    )
    assert [level.price for level in cache.current_levels(key)] == best_first


def test_probability_level_is_updated_and_deleted_by_its_price() -> None:
    cache = MarketCache()
    key = (1, "10", "s", "8")

    def delta(price: float, quantity: float, sequence: int) -> dict[str, Any]:
        level = {"strike_id": "s", "outcome_id": 8, "price": price}
        return {
            "market_id": 10,
            "sequence_number": sequence,
            "market_selections": [{**level, "quantity": quantity}],
        }

    cache.apply_update(1, _depth_update([0.515, 0.53]))
    cache.apply_update(1, delta(0.53, 9, sequence=2))
    assert [(lv.price, lv.quantity) for lv in cache.current_levels(key)] == [
        (0.515, 5),
        (0.53, 9),
    ]
    cache.apply_update(1, delta(0.515, 0, sequence=3))
    assert [level.price for level in cache.current_levels(key)] == [0.53]


def test_strict_update_failure_is_transactional_and_sequence_retryable() -> None:
    cache = MarketCache(strict_depth=True)
    payload = {
        "sequence": 5,
        "market_selections": [
            {
                "market_id": 10,
                "strike_id": "s1",
                "outcome_id": 1,
                "price": 105,
                "quantity": 2,
                "value": 1.9,
            },
            {
                "market_id": 10,
                "strike_id": "s2",
                "outcome_id": 2,
                "price": 120,
                "quantity": 3,
                "value": 4.0,
            },
        ],
    }
    with pytest.raises(ValueError, match="inconsistent"):
        cache.apply_update(1, payload)
    assert cache.event_snapshot(1).known_keys == frozenset()

    payload["market_selections"][1]["value"] = 2.5
    assert cache.apply_update(1, payload) is True
    assert len(cache.event_snapshot(1).known_keys) == 2


@pytest.mark.parametrize("invalid_price", [100.5, float("nan"), float("inf")])
def test_invalid_deletion_does_not_advance_sequence_or_change_depth(
    invalid_price: float,
) -> None:
    cache = MarketCache()
    key = (1, "10", "s", "1")
    cache.apply_update(
        1,
        {
            "sequence": 1,
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 1,
                    "price": 100,
                    "quantity": 2,
                }
            ],
        },
    )
    with pytest.raises(ValueError, match="deletion price"):
        cache.apply_update(
            1,
            {
                "sequence": 2,
                "market_selections": [
                    {
                        "market_id": 10,
                        "strike_id": "s",
                        "outcome_id": 1,
                        "price": invalid_price,
                        "quantity": 0,
                    }
                ],
            },
        )
    assert cache.current_levels(key)[0].quantity == 2
    assert cache.apply_update(
        1,
        {
            "sequence": 2,
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 1,
                    "price": 100,
                    "quantity": 0,
                }
            ],
        },
    )
    assert cache.current_levels(key) == ()


def test_nested_v4_depth_stale_sequence_and_delete() -> None:
    cache = MarketCache()
    payload = {
        "sequence": 5,
        "markets": [
            {
                "id": 10,
                "sub_type": "moneyline",
                "selections": [
                    [
                        {
                            "strike_id": "s1",
                            "outcome_id": 7,
                            "price": -110,
                            "quantity": 5,
                            "value": 4,
                        },
                        {
                            "strike_id": "s1",
                            "outcome_id": 7,
                            "price": 105,
                            "quantity": 2,
                            "value": 2,
                        },
                    ]
                ],
            }
        ],
    }
    assert cache.apply_update(1, payload) is True
    key = (1, "10", "s1", "7")
    assert [level.price for level in cache.current_levels(key)] == [105, -110]
    assert cache.apply_update(1, {**payload, "sequence": 5}) is False
    assert (
        cache.apply_update(
            1,
            {
                "sequence": 6,
                "market_selections": [
                    {
                        "market_id": 10,
                        "strike_id": "s1",
                        "outcome_id": 7,
                        "price": 105,
                        "quantity": 0,
                    }
                ],
            },
        )
        is True
    )
    assert [level.price for level in cache.current_levels(key)] == [-110]
    cache.apply_update(
        1,
        {
            "sequence": 7,
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s1",
                    "outcome_id": 7,
                    "price": -110,
                    "quantity": 0,
                }
            ],
        },
    )
    assert cache.snapshot(key) is None
    assert cache.has_key(key) is True
    assert key in cache.known_keys(event_id=1)


def test_empty_selection_container_deletes_liquidity() -> None:
    cache = MarketCache()
    cache.apply_update(
        1,
        {
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 2,
                    "price": 100,
                    "quantity": 3,
                }
            ]
        },
    )
    key = (1, "10", "s", "2")
    assert cache.snapshot(key) is not None
    assert cache.apply_update(
        1,
        {
            "market_id": 10,
            "strike_id": "s",
            "outcome_id": 2,
            "selections": [],
        },
    )
    assert cache.snapshot(key) is None


def test_event_snapshot_captures_depth_and_tombstones_atomically() -> None:
    cache = MarketCache()
    live_key = (1, "10", "s", "1")
    empty_key = (1, "10", "s", "2")
    cache.apply_update(
        1,
        {
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 1,
                    "price": 105,
                    "quantity": 2,
                }
            ],
            "updates": [
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 2,
                    "selections": [],
                }
            ],
        },
    )

    snapshot = cache.event_snapshot(1)

    assert snapshot.known_keys == frozenset({live_key, empty_key})
    assert snapshot.snapshots[live_key].levels[0].price == 105
    assert empty_key not in snapshot.snapshots


def test_authoritative_rest_repairs_old_state_but_preserves_newer_ws() -> None:
    now = [10.0]
    cache = MarketCache(
        monotonic=lambda: now[0],
        wall_clock=lambda: 1_700_000_000.0 + now[0],
    )
    key = (1, "10", "s", "2")
    cache.apply_update(
        1,
        {
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 2,
                    "price": -110,
                    "quantity": 3,
                },
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 2,
                    "price": 100,
                    "quantity": 2,
                },
            ]
        },
    )
    now[0] = 20.0
    request = cache.begin_reconcile([1])
    now[0] = 30.0
    cache.apply_update(
        1,
        {
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 2,
                    "price": 100,
                    "quantity": 7,
                }
            ]
        },
    )
    now[0] = 40.0
    cache.apply_authoritative_snapshot(
        1,
        {
            "markets": [
                {
                    "id": 10,
                    "selections": [
                        [
                            {
                                "strike_id": "s",
                                "outcome_id": 2,
                                "price": 105,
                                "quantity": 4,
                            }
                        ]
                    ],
                }
            ]
        },
        request=request,
    )
    levels = cache.current_levels(key)
    assert [level.price for level in levels] == [105, 100]
    assert {level.price: level.quantity for level in levels} == {
        105: 4,
        100: 7,
    }

    assert cache.clear_event(1) == 1
    assert cache.has_key(key) is False
    assert cache.current_levels(key) == ()


def test_replacing_one_selection_keeps_the_newer_changes_of_the_others() -> None:
    now = [10.0]
    cache = MarketCache(monotonic=lambda: now[0], wall_clock=lambda: now[0])

    def level(outcome: int, price: int, quantity: int) -> dict[str, Any]:
        return {
            "market_id": 10,
            "strike_id": "s",
            "outcome_id": outcome,
            "price": price,
            "quantity": quantity,
        }

    def quantities(event_id: int, outcome: int) -> dict[int | float, float]:
        levels = cache.current_levels((event_id, "10", "s", str(outcome)))
        return {item.price: item.quantity for item in levels}

    for event_id in (1, 2):
        cache.apply_update(event_id, {"market_selections": [level(2, 120, 1)]})
    now[0] = 20.0
    request = cache.begin_reconcile([1])
    now[0] = 30.0
    # Newer than the request: a change to outcome 2 of both events, and two to
    # outcome 3, the second of which replaces that selection at the same time.
    for event_id in (1, 2):
        cache.apply_update(event_id, {"market_selections": [level(2, 100, 7)]})
    cache.apply_update(1, {"market_selections": [level(3, 130, 5)]})
    cache.apply_update(1, {"id": 10, "selections": [[level(3, 140, 6)]]})
    now[0] = 40.0
    rest = [[level(2, 105, 4)], [level(3, 110, 4)]]
    cache.apply_authoritative_snapshot(
        1, {"markets": [{"id": 10, "selections": rest}]}, request=request
    )

    assert quantities(1, 2) == {105: 4, 100: 7}
    assert quantities(1, 3) == {140: 6}
    assert quantities(2, 2) == {120: 1, 100: 7}


@pytest.mark.parametrize("omit_before_request", [False, True])
def test_newer_replace_omission_survives_older_rest_response(
    omit_before_request: bool,
) -> None:
    now = [1.0]
    cache = MarketCache(monotonic=lambda: now[0])
    key = (1, "10", "s", "1")
    cache.apply_update(
        1,
        {
            "markets": [
                {
                    "id": 10,
                    "selections": [
                        [
                            {
                                "strike_id": "s",
                                "outcome_id": 1,
                                "price": 105,
                                "quantity": 2,
                            }
                        ]
                    ],
                }
            ]
        },
        replace=True,
    )
    now[0] = 2.0
    if omit_before_request:
        assert cache.apply_update(1, {"markets": []}, replace=True) is True
        assert cache.has_key(key) is False
    now[0] = 3.0
    request = cache.begin_reconcile([1])
    now[0] = 3.5
    assert cache.apply_update(
        1,
        {
            "market_id": 10,
            "strike_id": "s",
            "outcome_id": 1,
            "selections": [],
        },
    )
    assert cache.has_key(key) is True
    now[0] = 4.0
    assert cache.apply_update(1, {"markets": []}, replace=True) is True
    now[0] = 5.0
    cache.apply_authoritative_snapshot(
        1,
        {
            "markets": [
                {
                    "id": 10,
                    "selections": [
                        [
                            {
                                "strike_id": "s",
                                "outcome_id": 1,
                                "price": 120,
                                "quantity": 9,
                            },
                            {
                                "strike_id": "new",
                                "outcome_id": 2,
                                "price": -110,
                                "quantity": 5,
                            },
                        ]
                    ],
                }
            ]
        },
        request=request,
    )
    assert cache.has_key(key) is False
    assert cache.current_levels(key) == ()
    assert cache.current_levels((1, "10", "new", "2")) == ()
    assert cache.wait_for_update(
        after_monotonic=request.started_at_monotonic,
        timeout=0,
        event_id=1,
    )


def test_post_request_selection_layout_survives_older_empty_rest() -> None:
    now = [1.0]
    cache = MarketCache(monotonic=lambda: now[0])
    key = (1, "10", "s", "1")
    request = cache.begin_reconcile([1])
    now[0] = 2.0
    cache.apply_update(
        1,
        {
            "sport_event_id": 1,
            "market_id": 10,
            "info": {
                "sequence_number": 1,
                "selections": [
                    [
                        {
                            "strike_id": "s",
                            "outcome_id": 1,
                            "price": 105,
                            "quantity": 2,
                        }
                    ]
                ],
            },
        },
    )
    now[0] = 3.0
    cache.apply_authoritative_snapshot(
        1,
        {"markets": []},
        request=request,
    )
    assert cache.current_levels(key)[0].price == 105

    now[0] = 4.0
    cache.apply_update(
        1,
        {
            "sport_event_id": 1,
            "market_id": 10,
            "info": {
                "sequence_number": 2,
                "selections": [[]],
            },
        },
    )
    assert cache.current_levels(key) == ()


def test_reconcile_clears_requested_event_omitted_from_response() -> None:
    now = [1.0]
    cache = MarketCache(monotonic=lambda: now[0])
    key = (1, "10", "s", "2")
    cache.apply_update(
        1,
        {
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s",
                    "outcome_id": 2,
                    "price": 100,
                    "quantity": 3,
                }
            ]
        },
    )

    class Client:
        def get_multiple_markets(self, _event_ids: object) -> dict[str, object]:
            now[0] = 2.0
            return {}

    assert cache.reconcile(Client(), [1]) == 1
    assert cache.has_key(key) is False
    assert cache.current_levels(key) == ()


def test_overlapping_reconcile_does_not_resurrect_newer_omission() -> None:
    old_started = threading.Event()
    release_old = threading.Event()
    cache = MarketCache()
    event_one_key = (1, "10", "s1", "1")
    event_two_key = (2, "20", "s2", "1")
    cache.apply_update(
        1,
        {
            "market_selections": [
                {
                    "market_id": 10,
                    "strike_id": "s1",
                    "outcome_id": 1,
                    "price": -110,
                    "quantity": 1,
                }
            ]
        },
    )

    def markets(event_id: int, price: int) -> list[dict[str, object]]:
        return [
            {
                "id": event_id * 10,
                "selections": [
                    [
                        {
                            "strike_id": f"s{event_id}",
                            "outcome_id": 1,
                            "price": price,
                            "quantity": 2,
                        }
                    ]
                ],
            }
        ]

    class Client:
        def get_multiple_markets(
            self,
            event_ids: Iterable[int],
        ) -> dict[str, list[dict[str, object]]]:
            ids = tuple(event_ids)
            if ids == (1, 2):
                old_started.set()
                assert release_old.wait(5)
                return {"1": markets(1, -120), "2": markets(2, 105)}
            assert ids == (1,)
            return {}

    client = Client()
    older = threading.Thread(target=cache.reconcile, args=(client, (1, 2)))
    newer = threading.Thread(target=cache.reconcile, args=(client, (1,)))
    older.start()
    assert old_started.wait(5)
    newer.start()
    newer.join(5)
    assert not newer.is_alive()
    release_old.set()
    older.join(5)
    assert not older.is_alive()

    assert cache.has_key(event_one_key) is False
    assert cache.current_levels(event_one_key) == ()
    assert [level.price for level in cache.current_levels(event_two_key)] == [105]


def test_cache_callbacks_wait_and_seed_once() -> None:
    cache = MarketCache()
    callbacks = []
    cache.add_callback(callbacks.append)

    class Client:
        calls = 0

        def get_multiple_markets(self, event_ids: object) -> dict[str, object]:
            self.calls += 1
            return {
                "1": [
                    {
                        "id": 10,
                        "selections": [
                            [
                                {
                                    "strike_id": "s",
                                    "name": "home",
                                    "price": 100,
                                    "quantity": 1,
                                }
                            ]
                        ],
                    }
                ]
            }

    client = Client()
    assert cache.seed(client, [1]) is True
    assert cache.seed(client, [1]) is False
    assert client.calls == 1
    assert len(callbacks) == 1
    assert cache.wait_for_update(after_monotonic=0, timeout=0) is True


def _line_update(market_id: int, strike_id: str, price: int, sequence: int) -> dict:
    return {
        "sport_event_id": 1,
        "market_id": market_id,
        "info": {
            "id": market_id,
            "sequence_number": sequence,
            "selections": [
                [
                    {
                        "strike_id": strike_id,
                        "outcome_id": 1,
                        "price": price,
                        "quantity": 5,
                    }
                ]
            ],
        },
    }


def test_sequence_numbers_are_compared_per_market_line() -> None:
    cache = MarketCache()
    first, second = (1, "10", "a", "1"), (1, "11", "b", "1")
    cache.apply_update(1, _line_update(10, "a", 110, sequence=2_000))
    # Another line with a lower sequence is not stale: each line counts its own.
    assert cache.apply_update(1, _line_update(11, "b", 130, sequence=1_000))
    assert cache.current_levels(second)[0].price == 130
    # An older update for the same line is.
    assert not cache.apply_update(1, _line_update(10, "a", 105, sequence=1_500))
    assert cache.current_levels(first)[0].price == 110
    # Several updates of one line can share a sequence number.
    assert cache.apply_update(1, _line_update(10, "a", 120, sequence=2_000))
    assert cache.current_levels(first)[0].price == 120


def test_full_state_probability_updates_are_ordered_within_their_market() -> None:
    # Shape of a v2.market_selections message that carries a market's whole
    # state: every level of both selections, and a per-market sequence number.
    def message(market_id: int, sequence: int, yes: list[float]) -> dict[str, Any]:
        return {
            "sport_event_id": 1,
            "market_id": market_id,
            "info": {
                "id": market_id,
                "name": "Moneyline (2 Way)",
                "sequence_number": sequence,
                "status": "active",
                "strike": 0,
                "type": "moneyline",
                "selections": [
                    [
                        {
                            "display_price": str(price),
                            "name": "Home",
                            "outcome_id": 4,
                            "price": price,
                            "quantity": 75.85,
                            "strike": 0,
                            "strike_id": f"home-{market_id}",
                            "value": 80.54,
                        }
                        for price in yes
                    ],
                    [
                        {
                            "name": "Away",
                            "outcome_id": 5,
                            "price": 0.535,
                            "quantity": 81.16,
                            "strike": 0,
                            "strike_id": f"away-{market_id}",
                            "value": 69.11,
                        }
                    ],
                ],
            },
        }

    cache = MarketCache()
    home_11, home_12 = (1, "11", "home-11", "4"), (1, "12", "home-12", "4")
    assert cache.apply_update(1, message(11, 1_797_449_753_573, [0.515, 0.53, 0.54]))
    # Another market counts its own sequence: a lower number is not stale.
    assert cache.apply_update(1, message(12, 1_797_449_000_000, [0.4]))
    assert cache.current_levels(home_12)[0].price == 0.4
    # A message replaces the market's levels: 0.53 and 0.54 are gone.
    assert cache.apply_update(1, message(11, 1_797_449_755_772, [0.515]))
    assert [level.price for level in cache.current_levels(home_11)] == [0.515]
    assert cache.current_levels((1, "11", "away-11", "5"))[0].available == 69.11
    # An older message for the same market is dropped; numbers may skip.
    assert not cache.apply_update(1, message(11, 1_797_449_748_272, [0.6]))
    assert cache.apply_update(1, message(11, 1_797_449_999_999, [0.52]))
    assert [level.price for level in cache.current_levels(home_11)] == [0.52]
