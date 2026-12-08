"""Small public value objects."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class OrderIntent:
    external_id: str
    strike_id: str
    price: int
    quantity: float
    order_strategy: str | None = None


@dataclass(frozen=True, slots=True)
class OrderResult:
    external_id: str
    outcome: str
    status: str
    payload: dict[str, Any] | None = None
    order_id: str | None = None
    error_code: str | None = None
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class DepthLevel:
    """One price level of a selection.

    ``value`` is the amount that can be staked at ``price`` now. ``quantity``
    is the API's legacy field: the original stake of the orders resting on the
    other side, in their own terms. It is what a taker would win, not what a
    taker can stake, and it still counts stake that has already filled.
    Untouched level at -680: ``quantity`` 30, ``value`` 204. Use ``available``
    for sizing.

    ``inconsistent`` is True when ``value`` is more than ``quantity`` converts
    to at ``price``, which the API's definitions do not allow.
    """

    price: int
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
        if self.price > 0:
            return self.quantity * 100.0 / self.price
        return self.quantity * -self.price / 100.0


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
