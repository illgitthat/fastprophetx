# fastprophetx

`fastprophetx` is an unofficial Python client for the ProphetX Trading API. It
provides synchronous REST access, live market state, private order updates, and
safe reconciliation primitives.

The package exists to keep exchange mechanics out of trading strategies. It
centralizes authentication, HTTP connections, rate limits, WebSocket lifecycle,
market-cache validity, and uncertain-order handling.

ProphetX owns the API contract and trading semantics. Use its official
documentation for endpoint fields, order states, and exchange rules:

- [ProphetX API documentation](https://docs.prophetx.co/)
- [Trading API integration](https://docs.prophetx.co/docs/integration)
- [WebSocket events](https://docs.prophetx.co/docs/websocket-events)
- [WebSocket use cases](https://docs.prophetx.co/docs/various-websocket-use-cases)

## What it provides

- Sandbox and production clients
- Reusable HTTP/2 connections and automatic token refresh
- Read-only retries and shared rate-limit scheduling
- One WebSocket for event, sub-market, and private order updates
- Sequence-aware market depth with reconnect invalidation
- Focused order submission, reconciliation, fill-detail, and cancellation calls
- Typed errors and small order and market value objects
- Prices as American odds or as probabilities, whichever the API serves, with
  conversion helpers

ProphetX response payloads remain ordinary dictionaries. The package does not
duplicate the complete ProphetX schema as Python models.

## Installation

Python 3.14 or newer is required.

```bash
uv add "fastprophetx @ git+https://github.com/illgitthat/fastprophetx.git"
```

## Quick start

Set credentials for the selected environment:

| Environment | Variables |
|---|---|
| Production | `PROPHETX_ACCESS_KEY`, `PROPHETX_SECRET_KEY` |
| Sandbox | `PROPHETX_SANDBOX_ACCESS_KEY`, `PROPHETX_SANDBOX_SECRET_KEY` |

`fastprophetx` does not load `.env` files. Load application configuration before
creating the client.

```python
from fastprophetx import Environment, ProphetXClient

with ProphetXClient.from_env(Environment.SANDBOX) as client:
    client.authenticate()

    tournaments = client.get_tournaments(active_only=True)
    events = client.get_sport_events(tournament_id=109)
    event_ids = [event["event_id"] for event in events[:2]]
    markets = client.get_multiple_markets(event_ids)
```

Use `ProphetXClient.from_credentials()` when credentials come from a secret
manager instead of environment variables.

## Prices

ProphetX is moving from American odds to probabilities (the dollars a contract
paying $1 costs); see its
[Core 2.0 migration guide](https://docs.prophetx.co/v3.0/docs/core-2-0-migration-guide).
The client works with either and learns which one the API serves from the
price ladder:

```python
from fastprophetx import PriceFormat

client.get_price_format()  # PriceFormat.AMERICAN or PriceFormat.PROBABILITY
client.get_price_ladder()  # [-99900, ..., 99900] or [0.001, ..., 0.999]
```

The ladder and its format are cached on the client; `client.price_format`
reads the cached format (None before the first fetch) and
`get_price_ladder(refresh=True)` fetches again. A client that was running
when the API changed format picks up the new one by itself: a submit whose
price is in the other format than the cached ladder reads the ladder again
first (at most once a minute), and a submit the API answers with
`invalid_price` drops the cached ladder. Market
data needs no ladder: each level's format is read from its price.

| | American odds | Probability |
|---|---|---|
| `OrderIntent.price` | `int` (`-110`) | `decimal.Decimal` (`Decimal("0.525")`) |
| `DepthLevel.price`, raw `price` fields | `int` | `float` |
| Better price for a taker | higher | lower |

Levels are ordered best price for a taker first in both formats, and
`DepthLevel.probability` gives a level's price as a probability in both.
`implied_probability`, `decimal_odds`, `american_odds`, `stake_to_profit` and
`profit_to_stake` accept a price in either format;
`probability_from_decimal_odds` and `american_from_decimal_odds` convert from
decimal odds.

## Live market state

`MarketStore` combines authoritative REST structure with WebSocket depth.
The feed sends no snapshot on subscribe and replays nothing, so
`ProphetXWebSocket` marks every subscribed book invalid when a connection
drops, when subscriptions change, and again when the subscriptions of a new
connection are live. The next `MarketStore.markets()` or `refresh()` then
resyncs from the REST snapshot and applies the feed messages received since
the request on top. Message order is judged by `sequence_number` within one
market line only.

`MarketStore.markets()` reuses each event's materialized markets until its
books or structure change, so repeated reads are cheap. Each call returns new
lists, but the market dictionaries are shared between reads; treat them as
read-only.

```python
from fastprophetx import MarketStore, ProphetXWebSocket

store = MarketStore(client)
stream = ProphetXWebSocket(client, cache=store.cache)

try:
    stream.start(event_ids)
    if not stream.wait_ready(15):
        raise RuntimeError(stream.cache.last_error or "WebSocket was not ready")

    markets = store.refresh(event_ids)
    if not stream.books_ready(event_ids):
        raise RuntimeError("Market books were not ready")
finally:
    stream.close()
```

Each price level is a `DepthLevel`. Its `value` is the amount that can be
staked at that price now; `quantity` is the API's legacy field, the resting
orders' original stake in their own terms (what a taker would win, and it still
counts stake already filled). Size from `DepthLevel.available`, which returns
`value` and falls back to converting `quantity` when a level has none.

Pass exact `(event_id, subtype)` pairs to subscribe to player-prop channels.

## Private order updates

ProphetX includes authenticated order messages in the same registered WebSocket
connection. `on_order_update` exposes their decoded payload and timing metadata
without requiring a second socket.

Keep the callback nonblocking because it runs on the WebSocket receive thread:

```python
from queue import SimpleQueue

order_updates = SimpleQueue()

stream = ProphetXWebSocket(
    client,
    cache=store.cache,
    on_order_update=lambda payload, exchange_timestamp, received_at, generation: (
        order_updates.put((payload, exchange_timestamp, received_at, generation))
    ),
)
```

See ProphetX's
[WebSocket event reference](https://docs.prophetx.co/docs/websocket-events) for
the order payload and lifecycle fields.

## Orders and reconciliation

Every order needs a unique external ID. A successful submission response means
that ProphetX accepted the request; it does not prove that the order filled.
When the response reports the fill, `OrderResult` carries it in
`filled_quantity`, `open_quantity`, `matching_status` and `price` (None when
the response does not). Two things seen in the API's sandbox with probability
prices: `get_order` can answer 404 for a few seconds after an order is
accepted, and sending an external ID again returns the order already placed
as it was first accepted, without its fills.

The price must be a rung of the price ladder in the ladder's format: an `int`
for American odds, a `Decimal` for a probability. A `float` probability is
read at its shortest decimal form, so `0.37` is accepted and `0.1 + 0.2` is
not. A price in the other format or off the ladder raises `PreSubmitError`
before anything is sent.

```python
from fastprophetx import OrderIntent

result = client.submit_order(
    OrderIntent(
        external_id="my-unique-order-id",
        strike_id="prophetx-strike-id",
        price=-110,
        quantity=10.0,
        order_strategy="immediateOrCancel",
    )
)
```

Mutating requests are never automatically retried. An error on one says what
is known:

| `ProphetXAPIError` | Meaning |
|---|---|
| `outcome_unknown` | No verdict (a transport failure, HTTP 408 or 5xx): the order may exist. Reconcile, or send it again with the same external ID |
| `retryable` | HTTP 429, or 503 with `Retry-After`: the same request can be sent again, after `retry_after` seconds if set. The API documents such a 503 as "nothing was done" where prices are probabilities; on a write under American odds it is also `outcome_unknown` |
| neither | The request was refused |

Reconcile with the original external ID before submitting a replacement:

```python
order = client.find_order_by_external_id(
    "my-unique-order-id",
    from_timestamp=submitted_at_unix,
)
```

The client also provides focused methods for order lookup, matched details,
trade and transaction history, and single, batch, event, market, or global
cancellation. Refer to the official ProphetX API documentation for their
request and response contracts.

## Operational behavior

- Environments and base URLs are explicit.
- Access tokens refresh before expiry and once after an authenticated 401.
- Eligible read-only requests use bounded retries on HTTP 429 and
  server-directed cooldowns (HTTP 429, and 503 with `Retry-After`); a 503 is
  raised at once, marked `retryable`.
- Mutations return uncertainty errors instead of success-shaped fallbacks.
- WebSocket reconnects invalidate affected market books until they are
  resynced from REST.
- Callbacks include local monotonic receipt time and connection generation.
- `client.scheduler.diagnostics()` reports local waits and cooldowns.

## Read-only live check

The smoke script verifies credentials, market reads, and WebSocket readiness. It
does not submit or cancel orders.

```bash
uv run python scripts/live_smoke.py \
  --environment sandbox \
  --env-file /path/to/prophetx.env
```

## Development

```bash
uv sync
uv run pytest
uv run pytest -m schema
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv build
```

The optional schema check compares the required surface with the current
ProphetX Swagger document. Local fixtures cover wire-format behavior.

## Status

`fastprophetx` is alpha software and intentionally covers a focused Trading API
surface. Validate order reconciliation in sandbox before unattended use.

## License

MIT
