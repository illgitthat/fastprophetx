"""Small public value objects."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Any


class PriceFormat(StrEnum):
    """How the API expresses prices.

    ``AMERICAN``: whole American odds (``-150``, ``150``), always an ``int``.
    ``PROBABILITY``: the dollars one contract paying $1 costs (``0.6``,
    ``0.4``), strictly between 0 and 1. A better price for a taker is higher
    American odds but a lower probability.
    """

    AMERICAN = "american"
    PROBABILITY = "probability"


@dataclass(frozen=True, slots=True)
class OrderIntent:
    """One order to submit.

    ``price`` must be in the format of the API's price ladder
    (``ProphetXClient.price_format``): an ``int`` for American odds, a
    ``decimal.Decimal`` for a probability. A ``float`` probability is accepted
    and read at its shortest decimal form (``0.37`` is ``Decimal("0.37")``),
    so a price copied from a level is exact while the result of float
    arithmetic (``0.1 + 0.2``) is off the ladder and refused before sending.
    """

    external_id: str
    strike_id: str
    price: int | Decimal | float
    quantity: float
    order_strategy: str | None = None


@dataclass(frozen=True, slots=True)
class OrderResult:
    """The API's answer for one submitted order.

    ``price``, ``filled_quantity``, ``open_quantity`` and ``matching_status``
    are what the accept response reported, or None when it did not carry
    them. They describe the order at the moment of the response. Sending an
    ``external_id`` again returns the order already placed, and that answer
    has been seen to repeat the order as first accepted, without its fills:
    look the order up for its current state.
    """

    external_id: str
    outcome: str
    status: str
    payload: dict[str, Any] | None = None
    order_id: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    price: int | float | None = None
    filled_quantity: float | None = None
    open_quantity: float | None = None
    matching_status: str | None = None


@dataclass(frozen=True, slots=True)
class DepthLevel:
    """One price level of a selection.

    ``value`` is the amount that can be staked at ``price`` now. ``quantity``
    is the API's legacy field: the original stake of the orders resting on the
    other side, in their own terms. It is what a taker would win, not what a
    taker can stake, and it still counts stake that has already filled.
    Untouched level at -680: ``quantity`` 30, ``value`` 204. Use ``available``
    for sizing.

    ``price`` is as the API sent it: an ``int`` for American odds, a ``float``
    for a probability. ``probability`` is the same price in either format.

    ``inconsistent`` is True when ``value`` is more than ``quantity`` converts
    to at ``price``, which the API's definitions do not allow.
    """

    price: int | float
    quantity: float
    value: float | None
    inconsistent: bool
    raw: dict[str, Any]

    @property
    def available(self) -> float:
        """The amount that can be staked at this level: ``value`` when the
        level carries one, else ``quantity`` converted at ``price``, an upper
        bound (it ignores stake already filled)."""
        if self.value is not None:
            return self.value
        price = self.price
        if isinstance(price, float):
            return self.quantity * price / (1.0 - price)
        if price > 0:
            return self.quantity * 100.0 / price
        return self.quantity * -price / 100.0

    @property
    def probability(self) -> float:
        """The price as an implied probability; lower is better for a taker."""
        price = self.price
        if isinstance(price, float):
            return price
        if price > 0:
            return 100.0 / (price + 100.0)
        return -price / (100.0 - price)


@dataclass(frozen=True, slots=True)
class MarketSnapshot:
    event_id: int
    market_id: str
    strike_id: str
    outcome: str
    levels: tuple[DepthLevel, ...]
    received_at_monotonic: float
    received_at_wall: float
    exchange_timestamp: int | float | None
    sequence: int | None
    subtype: str | None = None


ProphetXOrderIntent = OrderIntent
ProphetXOrderResult = OrderResult
