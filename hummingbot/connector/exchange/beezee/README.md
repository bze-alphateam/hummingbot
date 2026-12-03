# Beezee Connector

This connector integrates Beezee DEX spot markets through the Beezee chain `tradebin` module.

## v1 support

- Pair discovery from `/bze/tradebin/all_markets` and `/bze/tradebin/all_liquidity_pools`: a pair has an order-book
  market, a liquidity pool, or both (the two are unrelated on chain)
- Readable denom labels as on the BeeZee dapps: the `denom_labels` config override, then the chain-registry asset
  list (`beezee_denom_labels.py`), then the bank metadata; labels are unique per chain (see `README_BZE.md`, "Denom
  labels")
- Trading rule synthesis from those labels' decimals and `tradebin` params
- Order book snapshots
- Block-driven polling diffs and public trade updates
- Bank balances and Beezee dust balances
- Limit buy and sell order creation with Cosmos tx signing
- Order cancellation with Cosmos tx signing
- Exact order tracking from the chain's order events (order ids from the tx, chain v8.3.0 or later)

## Validated state

Validated on Beezee testnet:

- connector startup in standalone Hummingbot
- market discovery and trading pair mapping
- bank balance retrieval
- order book initialization
- signed order submission
- signed order cancellation

Validated wallet modes:

- `account_type=wallet`
- `account_type=wallet_mnemonic` (BIP39 to BIP44 derivation checked against `bzed` with the public BIP39 test mnemonic)

## Configuration model

The Beezee connector is configured through Hummingbot connector settings under `conf/connectors/beezee.yml`.

Important:

- secure fields such as `private_key`, `mnemonic`, and `passphrase` should be entered through `connect beezee`
- let Hummingbot write and encrypt those values
- do not hand-edit encrypted secrets into the file unless you know Hummingbot's secure config format

The connector supports these network modes:

- `network=mainnet` to use Beezee mainnet defaults
- `network=testnet` to use Beezee testnet chain defaults with user-supplied testnet endpoints
- `network=custom` to point at a local/dev Beezee REST, RPC, and websocket endpoint

The connector supports these account modes:

- `account_type=read_only` for market data and balances only
- `account_type=wallet` for signed order placement and cancellation from a raw private key
- `account_type=wallet_mnemonic` for signed order placement and cancellation from a BIP39 mnemonic

## Recommended setup

For the currently validated path, use:

- `network=testnet`
- `account_type=wallet`

Wallet mode requires:

- a 32-byte secp256k1 private key in hex
- an explicit Beezee address

Gas is not configured per tx type: every create and cancel is simulated first (see "Gas and fees" below).

Recommended Beezee testnet values:

- `chain_id=bzetestnet-3`
- `address_prefix=bze`
- `native_denom=ubze`
- `gas_price=0.01`
- `gas_adjustment=1.3`

The current Beezee testnet endpoints used during validation were:

- REST: `https://testnet-api.bze.chaintools.tech:443`
- RPC: `https://testnet-rpc.bze.chaintools.tech:443`
- websocket: `wss://testnet-rpc.bze.chaintools.tech:443/websocket`

## Example config shape

The effective config shape Hummingbot expects is flattened by selected mode.

Example `wallet` mode:

```yaml
connector: beezee
receive_connector_configuration: true

network:
  rest_endpoint: "https://testnet-api.bze.chaintools.tech:443"
  rpc_endpoint: "https://testnet-rpc.bze.chaintools.tech:443"
  websocket_endpoint: "wss://testnet-rpc.bze.chaintools.tech:443/websocket"
  chain_id: "bzetestnet-3"
  address_prefix: "bze"
  native_denom: "ubze"
  gas_price: "0.01"
  gas_adjustment: "1.3"

account_type:
  name: "wallet"
  private_key: "replace-with-32-byte-hex-private-key"
  address: "bze1..."
```

Example `read_only` mode:

```yaml
connector: beezee
receive_connector_configuration: true

network:
  rest_endpoint: "https://testnet-api.bze.chaintools.tech:443"
  rpc_endpoint: "https://testnet-rpc.bze.chaintools.tech:443"
  websocket_endpoint: "wss://testnet-rpc.bze.chaintools.tech:443/websocket"
  chain_id: "bzetestnet-3"
  address_prefix: "bze"
  native_denom: "ubze"
  gas_price: "0.01"
  gas_adjustment: "1.3"

account_type:
  name: "read_only"
  address: "bze1..."
```

Example `wallet_mnemonic` mode:

```yaml
connector: beezee
receive_connector_configuration: true

network:
  rest_endpoint: "https://testnet-api.bze.chaintools.tech:443"
  rpc_endpoint: "https://testnet-rpc.bze.chaintools.tech:443"
  websocket_endpoint: "wss://testnet-rpc.bze.chaintools.tech:443/websocket"
  chain_id: "bzetestnet-3"
  address_prefix: "bze"
  native_denom: "ubze"
  gas_price: "0.01"
  gas_adjustment: "1.3"

account_type:
  name: "wallet_mnemonic"
  mnemonic: "replace with your 12 or 24 word mnemonic"
  passphrase: ""
  hd_path: "m/44'/118'/0'/0/0"
  address: "bze1..."
```

Notes:

- The mnemonic mode derives the wallet key using the Cosmos-standard default path `m/44'/118'/0'/0/0`.
- The built-in testnet preset currently only hardcodes the Beezee testnet chain settings confirmed from the upstream Beezee repo, especially `chain_id=bzetestnet-3`. REST/RPC/WS endpoints still need to be provided explicitly because no stable public testnet endpoints were confirmed in the local Beezee sources.

## Limitations

- Beezee does not expose a dedicated private stream, so v1 is polling-based for balances and order state.
- `HistoryOrder` objects do not include order ids, so the connector does not use them for its own fills (see "Order tracking").
- Chain v8.3.0 or later only. The last image for chain v8.2.0 is `ghcr.io/bze-alphateam/hummingbot:4a77cfe5`.
- Tick size and minimum order size are not explicit per-market fields on-chain. v1 derives them from denom exponents and the chain's `CalculateMinAmount(price)` logic.
- Maker/taker fees are fixed amounts on-chain, not percentages. The connector models them as flat fees (see "Gas and fees"). Gas remains an external tx cost.
- Bank balances and `all_user_dust` are available, but no dedicated reserved-balance endpoint was found for open orders.
- Some token metadata may be unavailable from public testnet endpoints. The connector falls back to raw or synthesized metadata when required, especially for the native `ubze` denom.

## Gas and fees

- Before every broadcast the connector simulates the tx (`/cosmos/tx/v1beta1/simulate`). The gas limit is
  `ceil(gas_used * gas_adjustment)` plus a fixed 30,000 for the fee deduction, and the fee is
  `ceil(gas_limit * gas_price)` in the native denom. The simulation runs with a zero fee, so the chain skips the fee
  deduction there (a bank transfer, plus the feegrant use in delegated mode); it costs about 18,000 gas in the real tx.
- Matching runs inside the tx and is part of the simulated gas (crowded price levels and `fillOrdersExtraGas`
  included). There is no order queue and no extra for it.
- A tx whose simulation fails is never broadcast; the order fails with the chain's message. An account sequence
  mismatch resets the cached sequence and retries once. Txs are sent one at a time from sequence reservation to
  broadcast, so orders placed together (a bid and an ask) get consecutive sequences.
- `gas_price` defaults to `0.01` (ubze per gas unit), `gas_adjustment` to `1.3`. Raise `gas_price` if your node
  requires a higher minimum.
- The old `create_order_gas_limit` / `cancel_order_gas_limit` settings are gone; saved configs that still have them load
  and ignore them.
- Tradebin maker/taker fees come from `/bze/tradebin/params` (Coin objects, or `"1000ubze"` strings on older chains)
  and are converted with the fee denom's metadata exponent.
- The chain charges the tradebin fee once per order, when the create runs in its tx (taker fee if an opposite order
  rests at that exact price, also one placed earlier in the same tx, else maker fee; cancels are free). The connector
  books it on the order's first fill only: taker fee for a fill in the create's own tx, else maker fee. An order that
  rests and never fills still paid the maker fee, which Hummingbot cannot record without a fill.

## Halted markets

Governance can halt a denom on the DEX. A market is halted when its base or quote denom is halted: cancels still work,
new orders do not.

- The connector reads `/bze/tradebin/halted_denoms` at start and every 60 s.
- An order on a halted market is refused before signing.
- When a tracked market becomes halted, one warning is logged and its open orders are cancelled. While the market
  stays halted, every status poll re-issues the cancel for orders that are still open and have no cancel in flight
  (an order whose id was not known yet, a cancel that failed, or a create sent just before the halt that rested).
- A tx refused with tradebin code 4017 (`denom is halted`) marks the market halted at once.
- When the denom is no longer halted, the connector logs it once and trades again.

## Order tracking

Chain v8.3.0 and later execute every `MsgCreateOrder`, every `MsgFillOrders` entry and every `MsgCancelOrder` inside
its tx. Every create and fill entry gets a 24-digit order id before it executes, from one counter, so the ids of one
tx increase in message order.

- After a broadcast the connector polls `GET /cosmos/tx/v1beta1/txs/{hash}` (1 s, 2 s, 3 s, then every 3 s, at most
  60 s), once per tx. Only the node's "not found" answer counts toward the 60 s; a failed request is retried on the
  next status poll without failing anything. A cancel tx not found in time leaves the order open. A create tx not
  found in time takes an order of the account on the book with the same market, side and price that no tracked order
  claims (the account has one order per side and price; one with the same amount is preferred), else it fails.
- The tx result settles all of its messages. The k-th distinct id among the account's order events (as taker:
  `OrderExecutedEvent.order_id`, `OrderSavedEvent`, `OrderAmendedEvent.id`, `OrderMessageRefundedEvent`) belongs to
  the k-th create or fill entry of the account. Its `OrderExecutedEvent`s are its taker fills; then it rests
  (`OrderSavedEvent`, or `OrderAmendedEvent` when it merged into an order of the account at the same price) → `OPEN` /
  `PARTIALLY_FILLED`, the rest is refunded (`OrderMessageRefundedEvent`, reason logged) → `CANCELED` with its fills, or
  it filled in full → `FILLED`. A cancel ends with its `OrderCanceledEvent`. A failed tx placed and cancelled nothing.
- Trade ids are `{taker order id}-{maker order id}-taker|maker`, the same from the tx and from the blocks.
- Every block (websocket `NewBlock`, with the status poll as fallback) is read once in order, missed heights included,
  for the resting orders: an `OrderExecutedEvent` whose `id` is one of them is a maker fill, an `OrderCanceledEvent` of
  one with no cancel of the bot pending was made outside the bot, and an `OrderAmendedEvent` whose `previous_id` is one
  of them merged it away (`CANCELED`). When a create rests after the block of its tx was read, that block is read
  again for maker fills.
- One order per side and price (chain v8.3.0): a create at a chain price where a tracked, not-ended order of the same
  pair and side rests or is on its way, with no cancel of it pending, is refused before signing (`FAILED`), since the
  chain would merge the two. A create of the bot merged into a tracked order closes that order (`CANCELED`); merged
  into an untracked one, it keeps the amount the bot placed, and maker fills beyond it are not booked.
- A cancel refused with tradebin 4008 (`order not found`) names an order already gone: the blocks are read up to the
  latest height, then the order ends `FILLED` or `CANCELED`. In a batch, the other messages are sent again in one tx.
- A block that fails to load 3 times in a row (pruned or refused by the node) is skipped with a warning; resting
  orders take their fills through that block from the chain state at that height.
- The block cursor and the txs not read yet are saved with the order states. After a restart the connector looks
  those txs up again, checks resting orders against `user_market_orders` and reads back missed fills, up to 1000
  blocks. It never reads further back. A resting order still on the book gets the amount it lost as one fill at the
  order price. An order gone from the book has an unknown history, so it is closed as `CANCELED` without a fill. Each
  case logs a warning.

## Safe/dev workflow

Use `network=custom` to point the connector at a local or dev Beezee node. Wallet mode signs standard Cosmos protobuf transactions directly against the configured REST endpoint.
