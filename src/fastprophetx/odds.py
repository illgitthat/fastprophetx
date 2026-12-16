"""Price conversion and v4 depth helpers.

A price is either whole American odds (an ``int``) or a probability strictly
between 0 and 1 (a ``float`` or ``decimal.Decimal``). The helpers that take a
``price`` accept both.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from decimal import Decimal
from typing import Any

from .models import DepthLevel, PriceFormat

Price = int | float | Decimal


def validate_american_odds(odds: int) -> int:
    if isinstance(odds, bool) or not isinstance(odds, int):
        raise TypeError("American odds must be an integer")
    if -99 <= odds <= 99:
        raise ValueError("American odds must be <= -100 or >= 100")
    return odds


def price_format_of(price: Price) -> PriceFormat:
    """Return the format of one price, or raise if it is valid in neither."""

    if isinstance(price, float | Decimal):
        if math.isfinite(price) and 0 < price < 1:
            return PriceFormat.PROBABILITY
        raise ValueError(
            "a float or Decimal price must be a probability strictly between "
            "0 and 1; American odds must be an integer"
        )
    validate_american_odds(price)
    return PriceFormat.AMERICAN


def _split(price: Price) -> tuple[float | None, int]:
    """``(probability, 0)`` for a probability, ``(None, odds)`` for American
    odds; raise if the price is valid in neither format."""

    if isinstance(price, float | Decimal):
        price_format_of(price)
        return float(price), 0
    return None, validate_american_odds(price)


def implied_probability(price: Price) -> float:
    """The probability a price implies: the cost of a contract paying 1."""

    probability, odds = _split(price)
    if probability is not None:
        return probability
    if odds > 0:
        return 100.0 / (odds + 100.0)
    absolute = float(abs(odds))
    return absolute / (absolute + 100.0)


def decimal_odds(price: Price) -> float:
    """Decimal odds of a price: the payout, stake included, per 1 staked."""

    probability, odds = _split(price)
    if probability is not None:
        return 1.0 / probability
    return 1.0 + (odds / 100.0 if odds > 0 else 100.0 / -odds)


def american_odds(price: Price) -> float:
    """American odds of a price, not rounded (``round()`` for whole odds)."""

    probability, odds = _split(price)
    if probability is None:
        return float(odds)
    if probability > 0.5:
        return -100.0 * probability / (1.0 - probability)
    return 100.0 * (1.0 - probability) / probability


def probability_from_decimal_odds(odds: float) -> float:
    if not math.isfinite(odds) or odds <= 1:
        raise ValueError("decimal odds must be finite and greater than 1")
    return 1.0 / odds


def american_from_decimal_odds(odds: float) -> float:
    """American odds of decimal odds, not rounded."""

    if not math.isfinite(odds) or odds <= 1:
        raise ValueError("decimal odds must be finite and greater than 1")
    return (odds - 1.0) * 100.0 if odds >= 2 else -100.0 / (odds - 1.0)


def normalized_cost(price: Price) -> float:
    """Return the normalized unit cost implied by one price."""

    return implied_probability(price)


def stake_to_profit(stake: float, price: Price) -> float:
    probability, odds = _split(price)
    if not math.isfinite(stake) or stake < 0:
        raise ValueError("stake must be finite and non-negative")
    if probability is not None:
        return stake * (1.0 - probability) / probability
    return stake * odds / 100.0 if odds > 0 else stake * 100.0 / abs(odds)


def profit_to_stake(profit: float, price: Price) -> float:
    probability, odds = _split(price)
    if not math.isfinite(profit) or profit < 0:
        raise ValueError("profit must be finite and non-negative")
    if probability is not None:
        return profit * probability / (1.0 - probability)
    return profit * 100.0 / odds if odds > 0 else profit * abs(odds) / 100.0


def parse_level_price(price: Any) -> int | float:
    """Return a level's price as the API sent it: ``int`` American odds or a
    ``float`` probability. Raise if it is neither."""

    if isinstance(price, bool) or not isinstance(price, int | float):
        raise TypeError("selection price must be numeric")
    if isinstance(price, float):
        if 0.0 < price < 1.0:
            return price
        if not math.isfinite(price) or not price.is_integer():
            raise ValueError(
                "selection price must be whole American odds or a probability "
                "between 0 and 1"
            )
        price = int(price)
    return validate_american_odds(price)


def normalize_selection_levels(
    levels: Iterable[dict[str, Any]],
    *,
    strict: bool = False,
) -> tuple[DepthLevel, ...]:
    """Normalize v4 levels, keeping the raw data.

    A level needs a ``price`` (whole American odds or a probability between 0
    and 1) and a positive ``quantity``. ``value`` (the amount that can be
    staked) is kept when numeric; it is at most ``quantity`` converted at
    ``price`` and lower once part of the level has filled, so the two fields
    normally differ. A level whose ``value`` exceeds that conversion is marked
    ``inconsistent`` and, with ``strict``, raises.
    """

    normalized: list[DepthLevel] = []
    for level in levels:
        if not isinstance(level, dict):
            if strict:
                raise TypeError("selection level must be a dictionary")
            continue
        quantity = level.get("quantity")
        if isinstance(quantity, bool) or not isinstance(quantity, int | float):
            if strict:
                raise ValueError("selection level requires numeric price and quantity")
            continue
        try:
            price = parse_level_price(level.get("price"))
        except TypeError:
            if strict:
                raise ValueError(
                    "selection level requires numeric price and quantity"
                ) from None
            continue
        except ValueError:
            if strict:
                raise
            continue
        float_quantity = float(quantity)
        if not math.isfinite(float_quantity) or float_quantity <= 0:
            continue
        raw_value = level.get("value")
        value = (
            float(raw_value)
            if isinstance(raw_value, int | float) and not isinstance(raw_value, bool)
            else None
        )
        inconsistent = False
        if value is not None:
            ceiling = profit_to_stake(float_quantity, price)
            inconsistent = not math.isfinite(value) or value > ceiling + 0.01
        if strict and inconsistent:
            raise ValueError("selection quantity and value are inconsistent")
        normalized.append(
            DepthLevel(
                price=price,
                quantity=float_quantity,
                value=value,
                inconsistent=inconsistent,
                raw=dict(level),
            )
        )
    return tuple(normalized)
