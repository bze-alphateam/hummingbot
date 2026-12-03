import asyncio
import json
import logging
import re
import unittest
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional

from aioresponses import CallbackResult, aioresponses
from yarl import URL

from hummingbot.connector.exchange.beezee import beezee_constants as CONSTANTS
from hummingbot.connector.exchange.beezee.beezee_exchange import BeezeeExchange
from hummingbot.connector.exchange.beezee.beezee_utils import (
    BeezeeConfigMap,
    BeezeeCustomNetworkMode,
    BeezeeMnemonicWalletAccountMode,
)
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState
from hummingbot.core.data_type.trade_fee import TokenAmount
from hummingbot.core.event.event_logger import EventLogger
from hummingbot.core.event.events import MarketEvent

FIXTURES = Path(__file__).parent / "fixtures"
TEST_MNEMONIC = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about"
ADDRESS = "bze19rl4cm2hmr8afy4kldpxz3fka4jguq0apypkdz"
OTHER_ADDRESS = "bze1k8py7ynzrrnmzqwk2mkz3a6znatmqshdnnsehy"

REST_URL = "https://rest.test"
RPC_URL = "https://rpc.test"
USDC = "ibc/81DA528F4C5546208D1D50F84C2D0B388B45D37AA36FCA622A3CB2D8EF014838"  # noqa: mock
TKN = "ibc/ED07A3391A112B175915CD8FAF43A2DA8E4790EDE12566649D0C2F97716B8518"  # noqa: mock
BZE_USDC = f"ubze/{USDC}"
TKN_BZE = f"{TKN}/ubze"

# The synthetic chain v8.3.0 fixtures (fixtures/*_v830.json) use these tx hashes and this height.
RESTED_TX = "7B" * 32
CREATE_BATCH_TX = "C9" * 32
CANCEL_BATCH_TX = "66" * 32
H = 4514462
# The fees of the harness's tradebin params, in BZE.
MAKER_FEE = [TokenAmount("BZE", Decimal("0.001"))]
TAKER_FEE = [TokenAmount("BZE", Decimal("0.1"))]


def oid(number: int) -> str:
    """A 24-digit chain order id."""
    return f"{number:024d}"


def load_fixture(name: str) -> Dict[str, Any]:
    return json.loads((FIXTURES / name).read_text())


def typed_event(event_type: str, attributes: Dict[str, str], msg_index: int = 0) -> Dict[str, Any]:
    """A typed event shaped like the chain's (as recorded on testnet, chain v8.3.0): its attributes sorted by key with
    JSON-encoded values, then the sdk's plain `msg_index`."""
    raw = [{"key": key, "value": json.dumps(value), "index": True} for key, value in sorted(attributes.items())]
    raw.append({"key": "msg_index", "value": str(msg_index), "index": True})
    return {"type": f"bze.tradebin.{event_type}", "attributes": raw}


def tx_event(event_type: str, msg_index: int = 0, **attributes) -> Dict[str, Any]:
    return typed_event(event_type, attributes, msg_index)


def executed(maker_order_id: str, taker_order_id: str, maker_side: str, amount: str, price: str, maker: str = OTHER_ADDRESS,
             taker: str = ADDRESS, market_id: str = BZE_USDC, msg_index: int = 0) -> Dict[str, Any]:
    """`taker_order_id` crossed the resting `maker_order_id` (whose side is `maker_side`)."""
    return tx_event("OrderExecutedEvent", msg_index, id=maker_order_id, market_id=market_id, order_type=maker_side,
                    amount=amount, price=price, maker=maker, taker=taker, order_id=taker_order_id)


def saved(order_id: str, side: str, amount: str, price: str, owner: str = ADDRESS, market_id: str = BZE_USDC,
          msg_index: int = 0) -> Dict[str, Any]:
    return tx_event("OrderSavedEvent", msg_index, id=order_id, market_id=market_id, order_type=side, amount=amount,
                    price=price, owner=owner, order_id=order_id)


def amended(order_id: str, previous_id: str, side: str, price: str, added_amount: str, amount: str,
            owner: str = ADDRESS, market_id: str = BZE_USDC, msg_index: int = 0) -> Dict[str, Any]:
    return tx_event("OrderAmendedEvent", msg_index, id=order_id, market_id=market_id, order_type=side, price=price,
                    owner=owner, added_amount=added_amount, amount=amount, previous_id=previous_id)


def canceled(order_id: str, side: str = "buy", amount: str = "10000000", price: str = "0.0003", owner: str = ADDRESS,
             market_id: str = BZE_USDC, msg_index: int = 0) -> Dict[str, Any]:
    return tx_event("OrderCanceledEvent", msg_index, id=order_id, market_id=market_id, order_type=side, amount=amount,
                    price=price, owner=owner, order_id=order_id)


def refunded(order_id: str, side: str, amount: str, reason: str, owner: str = ADDRESS, market_id: str = BZE_USDC,
             msg_index: int = 0, refund: Optional[str] = None) -> Dict[str, Any]:
    """`refund` is the coin given back: the base of a sell, the quote of a buy (amount x price)."""
    return tx_event("OrderMessageRefundedEvent", msg_index, order_id=order_id, market_id=market_id, order_type=side,
                    owner=owner, amount=amount, refund=f"{amount}ubze" if refund is None else refund, reason=reason)


def block_results(height: int, *txs: List[Dict[str, Any]], finalize_events: List[Dict[str, Any]] = ()) -> Dict[str, Any]:
    """An RPC `/block_results` answer: one tx result per list of events, in block order."""
    return {"jsonrpc": "2.0", "id": -1, "result": {
        "height": str(height), "txs_results": [{"code": 0, "events": list(events)} for events in txs] or None,
        "finalize_block_events": list(finalize_events),
    }}


def tx(tx_hash: str, height: int, events: List[Dict[str, Any]], code: int = 0, codespace: str = "",
       raw_log: str = "") -> Dict[str, Any]:
    """A tx answer shaped like the fixture's, with `events` as its tradebin events."""
    response = load_fixture("tx_create_rested_v830.json")
    tx_response = response["tx_response"]
    tx_response.update({"txhash": tx_hash, "height": str(height), "code": code, "codespace": codespace, "raw_log": raw_log})
    tx_response["events"] = [event for event in tx_response["events"] if not event["type"].startswith("bze.")] + events
    return response


METADATA = {
    "ubze": {"symbol": "BZE", "display": "bze", "denom_units": [{"denom": "ubze", "exponent": 0}, {"denom": "bze", "exponent": 6}]},
    USDC: {"symbol": "USDC", "display": "usdc", "denom_units": [{"denom": USDC, "exponent": 0}, {"denom": "usdc", "exponent": 6}]},
    TKN: {"symbol": "TKN", "display": "tkn", "denom_units": [{"denom": TKN, "exponent": 0}, {"denom": "tkn", "exponent": 6}]},
}


class BeezeeChainTestCase(unittest.IsolatedAsyncioTestCase):
    """Harness: the connector against mocked REST and RPC, driven through buy/sell/cancel and the status update loop."""

    level = 0
    # Connector settings beyond the network and the wallet.
    config_overrides: Dict[str, Any] = {}
    # The pairs the connector is started with, i.e. the pairs the strategy trades.
    trading_pairs: List[str] = ["BZE-USDC", "TKN-BZE"]
    # The account the txs are signed with: ADDRESS itself in the wallet modes, the bot key in the delegated modes.
    signer_address: str = ADDRESS
    # The traded account (the fixtures' order owner), the markets `all_markets` lists, the denom metadata and the labels.
    account_address: str = ADDRESS
    markets: List[Dict[str, str]] = [{"base": "ubze", "quote": USDC}, {"base": TKN, "quote": "ubze"}]
    metadata: Dict[str, Dict[str, Any]] = METADATA
    denom_labels: Dict[str, str] = {USDC: "USDC", TKN: "TKN"}

    def _account_type(self):
        """The connector's account type. The traded account is always ADDRESS, the fixtures' order owner."""
        return BeezeeMnemonicWalletAccountMode(mnemonic=TEST_MNEMONIC)

    def handle(self, record):
        self.log_records.append(record)

    def _logged(self, level: int, fragment: str) -> bool:
        return any(record.levelno == level and fragment in record.getMessage() for record in self.log_records)

    async def asyncSetUp(self) -> None:
        self.log_records = []
        self.mock_api = aioresponses()
        self.mock_api.start()
        self.addCleanup(self.mock_api.stop)
        config = BeezeeConfigMap(
            connector="beezee",
            network=BeezeeCustomNetworkMode(rest_endpoint=REST_URL, rpc_endpoint=RPC_URL, chain_id="beezee-1"),
            account_type=self._account_type(),
            # The harness names its test tokens USDC and TKN; on beezee-1 the asset list would call them USDC.INJ and OSMO.
            denom_labels=self.denom_labels,
            **self.config_overrides,
        )
        self.exchange = BeezeeExchange(connector_configuration=config, trading_pairs=self.trading_pairs)
        self.assertEqual(self.account_address, self.exchange._account_address)
        self.exchange._set_current_timestamp(1640780000)

        async def no_wait(_delay: float):
            await asyncio.sleep(0)

        self.exchange._sleep = no_wait
        self.exchange.logger().setLevel(1)
        self.exchange.logger().addHandler(self)
        self.addCleanup(self.exchange.logger().removeHandler, self)
        self.events: Dict[MarketEvent, EventLogger] = {}
        for event in (
            MarketEvent.BuyOrderCreated, MarketEvent.SellOrderCreated, MarketEvent.OrderFilled,
            MarketEvent.OrderCancelled, MarketEvent.OrderFailure, MarketEvent.BuyOrderCompleted,
            MarketEvent.SellOrderCompleted,
        ):
            self.events[event] = EventLogger()
            self.exchange.add_listener(event, self.events[event])
        self._mock_chain_state()
        await self.exchange._update_trading_rules()
        self.broadcasts: List[str] = []

    async def asyncTearDown(self) -> None:
        # Nothing the connector started may outlive the test.
        await self.exchange.stop_network()
        for _ in range(5):
            await asyncio.sleep(0)
        leftover = [task for task in asyncio.all_tasks() if task is not asyncio.current_task() and not task.done()]
        for task in leftover:
            task.cancel()
        self.assertEqual([], [task.get_coro() for task in leftover])

    def _liquidity_pools(self) -> List[Dict[str, Any]]:
        """The pools `all_liquidity_pools` lists: none here."""
        return []

    def _mock_chain_state(self):
        api = self.mock_api
        api.get(re.compile(rf"^{re.escape(REST_URL + CONSTANTS.TRADING_PAIRS_PATH_URL)}(\?.*)?$"), repeat=True, payload={
            "market": self.markets, "pagination": {"next_key": None},
        })
        for denom, metadata in self.metadata.items():
            api.get(
                f"{REST_URL}{CONSTANTS.DENOM_METADATA_PATH_URL}/{denom.replace('/', '%2F')}",
                repeat=True, payload={"metadata": metadata},
            )
        # The pairs come from the pools too. The first matching mock answers, so a subclass changes the pools through
        # _liquidity_pools rather than by registering the URL again.
        api.get(re.compile(rf"^{re.escape(REST_URL + CONSTANTS.ALL_LIQUIDITY_POOLS_PATH_URL)}(\?.*)?$"), repeat=True, payload={
            "list": self._liquidity_pools(), "pagination": {"next_key": None},
        })
        api.get(f"{REST_URL}{CONSTANTS.TRADEBIN_PARAMS_PATH_URL}", repeat=True, payload={"params": {
            "marketMakerFee": {"denom": "ubze", "amount": "1000"},
            "marketTakerFee": {"denom": "ubze", "amount": "100000"},
        }})
        api.get(re.compile(rf"^{re.escape(REST_URL + CONSTANTS.HALTED_DENOMS_PATH_URL)}(\?.*)?$"), repeat=True, payload={
            "denoms": [], "pagination": {"next_key": None},
        })
        api.get(f"{REST_URL}{CONSTANTS.ACCOUNT_INFO_PATH_URL}/{self.signer_address}", repeat=True, payload={
            "account": {"account_number": "7", "sequence": "3"},
        })
        self._mock_simulate()
        api.get(f"{REST_URL}{CONSTANTS.BALANCES_PATH_URL}/{self.account_address}", repeat=True, payload={"balances": []})
        api.get(re.compile(rf"^{re.escape(REST_URL + CONSTANTS.ALL_USER_DUST_PATH_URL)}(\?.*)?$"), repeat=True, payload={"list": []})

    def _mock_simulate(self):
        self.mock_api.post(f"{REST_URL}{CONSTANTS.SIMULATE_TX_PATH_URL}", repeat=True, payload={"gas_info": {"gas_used": "200000"}})

    def _mock_broadcast(self, tx_hash: str):
        self.mock_api.post(f"{REST_URL}{CONSTANTS.BROADCAST_TX_PATH_URL}", payload={"tx_response": {"code": 0, "txhash": tx_hash}})

    def _mock_tx(self, tx_hash: str, response: Dict[str, Any]):
        self.mock_api.get(f"{REST_URL}{CONSTANTS.GET_TX_PATH_URL}/{tx_hash}", payload=response)

    def _set_height(self, height: int):
        """The node's latest height from now on, answered to every `/status` read."""
        self.chain_height = height
        if not getattr(self, "_height_mocked", False):
            self._height_mocked = True
            self.mock_api.get(f"{RPC_URL}{CONSTANTS.RPC_STATUS_PATH_URL}", repeat=True, callback=lambda url, **kwargs: CallbackResult(
                payload={"jsonrpc": "2.0", "id": -1, "result": {"sync_info": {"latest_block_height": str(self.chain_height)}}},
            ))

    def _mock_latest_height(self, height: int, repeat: bool = False):
        self.mock_api.get(f"{RPC_URL}{CONSTANTS.RPC_STATUS_PATH_URL}", repeat=repeat, payload={
            "jsonrpc": "2.0", "id": -1, "result": {"sync_info": {"latest_block_height": str(height)}},
        })

    def _block_url(self, height: int) -> str:
        return f"{RPC_URL}{CONSTANTS.BLOCK_RESULTS_PATH_URL}?height={height}"

    def _mock_market_order(self, order_id: str, amount: Optional[str], price: str = "0.0003"):
        url = re.compile(rf"^{re.escape(REST_URL + CONSTANTS.MARKET_ORDER_PATH_URL)}\?.*order_id={order_id}.*$")
        if amount is None:
            self.mock_api.get(url, repeat=True, status=404, payload={"code": 5, "message": "not found", "details": []})
        else:
            self.mock_api.get(url, repeat=True, payload={"order": {"id": order_id, "amount": amount, "price": price}})

    def _market_order_heights(self) -> List[Optional[str]]:
        heights = []
        for (method, url), calls in self.mock_api.requests.items():
            if method == "GET" and url.path == CONSTANTS.MARKET_ORDER_PATH_URL:
                heights += [(call.kwargs.get("headers") or {}).get("x-cosmos-block-height") for call in calls]
        return heights

    async def _drain(self):
        for _ in range(50):
            await asyncio.sleep(0)

    def _mock_blocks(self, blocks: Dict[int, Dict[str, Any]], empty_up_to: Optional[int] = None):
        for height in range(min(blocks), (empty_up_to or max(blocks)) + 1):
            self.mock_api.get(
                f"{RPC_URL}{CONSTANTS.BLOCK_RESULTS_PATH_URL}?height={height}", repeat=True,
                payload=blocks.get(height) or block_results(height),
            )

    def _user_orders_url(self) -> re.Pattern:
        return re.compile(rf"^{re.escape(REST_URL)}/bze/tradebin/user_market_orders/{self.account_address}(\?.*)?$")

    def _mock_live_book(self, order_ids: List[str]):
        """`user_market_orders` answers whatever `self.book` holds at the time of the request."""
        self.book = list(order_ids)
        self.mock_api.get(self._user_orders_url(), repeat=True, callback=lambda url, **kwargs: CallbackResult(payload={
            "list": [{"id": order_id, "market_id": BZE_USDC} for order_id in self.book], "pagination": {"next_key": None},
        }))

    def _mock_user_orders(self, market_id: str, order_ids: List[str], repeat: bool = False):
        self.mock_api.get(
            self._user_orders_url(),
            repeat=repeat,
            payload={"list": [{"id": order_id, "market_id": market_id} for order_id in order_ids], "pagination": {"next_key": None}},
        )

    def _requested_heights(self) -> List[int]:
        heights = []
        for (method, url) in self.mock_api.requests:
            if method == "GET" and url.path == CONSTANTS.BLOCK_RESULTS_PATH_URL:
                heights.append(int(URL(url).query["height"]))
        return heights

    async def _run_until(self, condition, message: str):
        for _ in range(500):
            if condition():
                return
            await asyncio.sleep(0)
        self.fail(message)

    async def _status_update(self):
        await self.exchange._status_polling_loop_fetch_updates()

    def _order(self, client_order_id: str) -> Optional[InFlightOrder]:
        return self.exchange.in_flight_orders.get(client_order_id)

    def _exchange_id(self, client_order_id: str) -> Optional[str]:
        order = self._order(client_order_id)
        return order.exchange_order_id if order is not None else None

    def _state(self, client_order_id: str) -> Optional[OrderState]:
        order = self._order(client_order_id)
        return order.current_state if order is not None else None

    def _assert_fills(self, expected: List[tuple]):
        """(amount, price, flat fees) of every OrderFilled event, in order."""
        self.assertEqual(expected, [
            (fill.amount, fill.price, fill.trade_fee.flat_fees) for fill in self.events[MarketEvent.OrderFilled].event_log
        ])

    def _event_ids(self, event: MarketEvent) -> List[str]:
        return [logged.order_id for logged in self.events[event].event_log]

    def _restore(self, orders: List[InFlightOrder], block_state: Optional[Dict[str, Any]] = None):
        states = {order.client_order_id: order.to_json() for order in orders}
        if block_state is not None:
            states[CONSTANTS.TRACKING_STATE_KEY] = block_state
        self.exchange.restore_tracking_states(states)

    def _resting_buy(
        self, client_order_id="OID-REST", exchange_order_id="000000000000000006810887", amount: Decimal = Decimal("10")
    ) -> InFlightOrder:
        return InFlightOrder(
            client_order_id=client_order_id, trading_pair="BZE-USDC", order_type=OrderType.LIMIT, trade_type=TradeType.BUY,
            amount=amount, price=Decimal("0.0003"), creation_timestamp=1.0, exchange_order_id=exchange_order_id,
            initial_state=OrderState.OPEN,
        )


class BeezeeOrderTrackingTests(BeezeeChainTestCase):
    """Order lifecycle on chain v8.3.0 against mocked REST and RPC, driven through buy/sell/cancel and the status
    update loop: every create, fill entry and cancel settles from its tx, resting orders follow the blocks."""

    def _new_order(self, client_order_id: str, trade_type: TradeType, amount: str, price: str, exchange_order_id: str,
                   state: OrderState = OrderState.OPEN) -> InFlightOrder:
        return InFlightOrder(
            client_order_id=client_order_id, trading_pair="BZE-USDC", order_type=OrderType.LIMIT, trade_type=trade_type,
            amount=Decimal(amount), price=Decimal(price), creation_timestamp=1.0, exchange_order_id=exchange_order_id,
            initial_state=state,
        )

    @staticmethod
    def _pending(client_order_id: str, tx_hash: str, msg_index: int) -> Dict[str, Any]:
        return {"client_order_id": client_order_id, "tx_hash": tx_hash, "msg_index": msg_index}

    def _fill_log(self) -> List[tuple]:
        """(client order id, amount, price, flat fees, trade id) of every OrderFilled event, in order."""
        return [
            (fill.order_id, fill.amount, fill.price, fill.trade_fee.flat_fees, fill.exchange_trade_id)
            for fill in self.events[MarketEvent.OrderFilled].event_log
        ]

    def _tracked(self, client_order_id: str) -> Optional[InFlightOrder]:
        """The order, also once it is done."""
        return self.exchange._order_tracker.fetch_order(client_order_id)

    def _saved_state(self) -> Dict[str, Any]:
        return self.exchange.tracking_states[CONSTANTS.TRACKING_STATE_KEY]

    def _broadcasts(self) -> int:
        return len(self.mock_api.requests.get(("POST", URL(f"{REST_URL}{CONSTANTS.BROADCAST_TX_PATH_URL}")), []))

    async def _resting_at(self, height: int, *orders: InFlightOrder):
        """Restores resting orders, still on the book, with the blocks read up to `height`."""
        orders = orders or (self._resting_buy(),)
        self._restore(list(orders), {"last_processed_height": height, "creates": {}, "cancels": {}})
        self._set_height(height)
        self._mock_user_orders(BZE_USDC, [order.exchange_order_id for order in orders], repeat=True)
        await self._status_update()
        await self._run_until(
            lambda: all(self._state(order.client_order_id) == OrderState.OPEN for order in orders), "not open"
        )

    # --- fixtures ---

    def test_event_helpers_match_the_fixture_shape(self):
        events = load_fixture("tx_create_batch_v830.json")["tx_response"]["events"]

        self.assertEqual([
            saved(oid(6820010), "sell", "1200000000", "0.0005"),
            executed(oid(6810001), oid(6820011), "sell", "10000000", "0.0003", msg_index=1),
            executed(oid(6810002), oid(6820012), "sell", "5000000", "0.00031", msg_index=2),
            saved(oid(6820012), "buy", "15000000", "0.00031", msg_index=2),
        ], [event for event in events if event["type"].startswith("bze.")])

    # --- creates ---

    async def test_create_rests_with_the_order_id_from_its_tx(self):
        self._mock_broadcast(RESTED_TX)
        self._mock_tx(RESTED_TX, load_fixture("tx_create_rested_v830.json"))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})

        order_id = self.exchange.sell("BZE-USDC", Decimal("1200"), OrderType.LIMIT, Decimal("0.0005"))
        await self._run_until(lambda: self._exchange_id(order_id) == oid(6820001), "the order did not get its chain id")
        await self._run_until(lambda: self._state(order_id) == OrderState.OPEN, "the order is not open")

        self.assertEqual([], self._event_ids(MarketEvent.OrderFilled))
        self.assertTrue(self._logged(logging.INFO, f"Beezee order {order_id} settled in tx {RESTED_TX} at height {H}"))
        self.assertEqual({}, self._saved_state()["creates"])

    async def test_batch_of_three_creates_gets_each_its_id_fills_and_fee_from_the_tx(self):
        # One rests, one fills in full against another account, one partly fills then rests.
        orders = [
            self._new_order("OID-A", TradeType.SELL, "1200", "0.0005", CREATE_BATCH_TX),
            self._new_order("OID-B", TradeType.BUY, "10", "0.0003", CREATE_BATCH_TX),
            self._new_order("OID-C", TradeType.BUY, "20", "0.00031", CREATE_BATCH_TX),
        ]
        self._restore(orders, {"last_processed_height": H - 1, "cancels": {}, "creates": {
            order.client_order_id: self._pending(order.client_order_id, CREATE_BATCH_TX, index)
            for index, order in enumerate(orders)
        }})
        batch = load_fixture("tx_create_batch_v830.json")
        self._mock_tx(CREATE_BATCH_TX, batch)
        self._set_height(H)
        # The block holds the same tx: its taker fills are never booked from the block.
        self._mock_blocks({H: block_results(H, batch["tx_response"]["events"])})

        await self._status_update()
        await self._run_until(
            lambda: "OID-B" in self._event_ids(MarketEvent.BuyOrderCompleted)
            and self._state("OID-C") == OrderState.PARTIALLY_FILLED and self._state("OID-A") == OrderState.OPEN,
            "the batch was not settled",
        )
        await self._drain()

        self.assertEqual(
            [oid(6820010), oid(6820011), oid(6820012)],
            [self._tracked(client_order_id).exchange_order_id for client_order_id in ("OID-A", "OID-B", "OID-C")],
        )
        self.assertEqual([
            ("OID-B", Decimal("10"), Decimal("0.0003"), TAKER_FEE, f"{oid(6820011)}-{oid(6810001)}-taker"),
            ("OID-C", Decimal("5"), Decimal("0.00031"), TAKER_FEE, f"{oid(6820012)}-{oid(6810002)}-taker"),
        ], self._fill_log())
        self.assertEqual({}, self._saved_state()["creates"])

    async def test_create_partly_filled_with_the_rest_refunded_ends_canceled_with_its_fill(self):
        tx_hash = "11" * 32
        self._mock_broadcast(tx_hash)
        self._mock_tx(tx_hash, tx(tx_hash, H, [
            executed(oid(6810001), oid(6820020), "sell", "5000000", "0.0003"),
            refunded(oid(6820020), "buy", "15000000", "max_fills_reached"),
        ]))

        order_id = self.exchange.buy("BZE-USDC", Decimal("20"), OrderType.LIMIT, Decimal("0.0003"))
        await self._run_until(lambda: order_id in self._event_ids(MarketEvent.OrderCancelled), "the order did not end")

        self.assertEqual(
            [(order_id, Decimal("5"), Decimal("0.0003"), TAKER_FEE, f"{oid(6820020)}-{oid(6810001)}-taker")],
            self._fill_log(),
        )
        self.assertEqual(oid(6820020), self._tracked(order_id).exchange_order_id)
        self.assertTrue(self._logged(
            logging.INFO, f"Beezee order {order_id}: the chain refunded 15000000 base units (max_fills_reached)"
        ))

    async def test_create_refunded_in_full_ends_canceled_without_a_fill(self):
        tx_hash = "13" * 32
        self._mock_broadcast(tx_hash)
        self._mock_tx(tx_hash, tx(tx_hash, H, [refunded(oid(6820021), "sell", "1200000000", "below_min_amount")]))

        order_id = self.exchange.sell("BZE-USDC", Decimal("1200"), OrderType.LIMIT, Decimal("0.0005"))
        await self._run_until(lambda: order_id in self._event_ids(MarketEvent.OrderCancelled), "the order did not end")

        self.assertEqual([], self._fill_log())
        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))
        self.assertTrue(self._logged(logging.INFO, "refunded 1200000000 base units (below_min_amount)"))

    async def test_buy_and_sell_at_one_price_in_one_tx_pay_maker_then_taker_and_book_the_trade_once(self):
        orders = [
            self._new_order("OID-SELL", TradeType.SELL, "20", "0.0003", CREATE_BATCH_TX),
            self._new_order("OID-BUY", TradeType.BUY, "20", "0.0003", CREATE_BATCH_TX),
        ]
        self._restore(orders, {"last_processed_height": H - 1, "cancels": {}, "creates": {
            order.client_order_id: self._pending(order.client_order_id, CREATE_BATCH_TX, index)
            for index, order in enumerate(orders)
        }})
        # The sell rests, then the buy crosses it in the same tx: the account is maker and taker of one trade.
        events = [
            saved(oid(6820001), "sell", "20000000", "0.0003"),
            executed(oid(6820001), oid(6820002), "sell", "20000000", "0.0003", maker=ADDRESS, msg_index=1),
        ]
        self._mock_tx(CREATE_BATCH_TX, tx(CREATE_BATCH_TX, H, events))
        self._set_height(H)
        self._mock_blocks({H: block_results(H, events)})

        await self._status_update()
        await self._run_until(
            lambda: "OID-SELL" in self._event_ids(MarketEvent.SellOrderCompleted)
            and "OID-BUY" in self._event_ids(MarketEvent.BuyOrderCompleted),
            "the self-fill did not complete both legs",
        )
        await self._status_update()
        await self._drain()

        self.assertEqual(sorted([
            ("OID-BUY", Decimal("20"), Decimal("0.0003"), TAKER_FEE, f"{oid(6820002)}-{oid(6820001)}-taker"),
            ("OID-SELL", Decimal("20"), Decimal("0.0003"), MAKER_FEE, f"{oid(6820002)}-{oid(6820001)}-maker"),
        ]), sorted(self._fill_log()))

    async def test_create_merged_into_an_untracked_order_keeps_its_own_amount_and_books_fills_up_to_it(self):
        # Order 6820030 (sell 1200 @ 0.0005) was placed from the dapp on the same wallet: the create merges into it.
        tx_hash = "12" * 32
        self._mock_broadcast(tx_hash)
        self._mock_tx(tx_hash, tx(tx_hash, H, [
            amended(oid(6820031), oid(6820030), "sell", "0.0005", "1200000000", "2400000000"),
        ]))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})

        order_id = self.exchange.sell("BZE-USDC", Decimal("1200"), OrderType.LIMIT, Decimal("0.0005"))
        await self._run_until(lambda: self._exchange_id(order_id) == oid(6820031), "the order did not take the new id")
        await self._run_until(lambda: self._state(order_id) == OrderState.OPEN, "the order is not open")

        self.assertTrue(self._logged(
            logging.WARNING, f"was merged with order {oid(6820030)} of this account, which the bot does not track"
        ))
        self.assertEqual(Decimal("1200"), self._order(order_id).amount)

        # Other accounts take 1000, then 900, then 300 of the merged order (2400): the bot's 1200 fill first.
        self._set_height(H + 3)
        self._mock_blocks({
            H + 1: block_results(H + 1, [executed(oid(6820031), oid(6830001), "sell", "1000000000", "0.0005", maker=ADDRESS,
                                                  taker=OTHER_ADDRESS)]),
            H + 2: block_results(H + 2, [executed(oid(6820031), oid(6830002), "sell", "900000000", "0.0005", maker=ADDRESS,
                                                  taker=OTHER_ADDRESS)]),
            H + 3: block_results(H + 3, [executed(oid(6820031), oid(6830003), "sell", "300000000", "0.0005", maker=ADDRESS,
                                                  taker=OTHER_ADDRESS)]),
        })
        await self._status_update()
        await self._run_until(lambda: order_id in self._event_ids(MarketEvent.SellOrderCompleted), "the order did not fill")
        await self._drain()

        self.assertEqual([
            (order_id, Decimal("1000"), Decimal("0.0005"), MAKER_FEE, f"{oid(6830001)}-{oid(6820031)}-maker"),
            (order_id, Decimal("200"), Decimal("0.0005"), [], f"{oid(6830002)}-{oid(6820031)}-maker"),
        ], self._fill_log())
        self.assertEqual(Decimal("1200"), self._tracked(order_id).executed_amount_base)

    async def test_create_merged_into_a_tracked_order_closes_that_order(self):
        # A resting buy of the bot, and a create at its price whose tx merged it (e.g. sent before a restart).
        new = self._new_order("OID-NEW", TradeType.BUY, "5", "0.0003", RESTED_TX)
        self._restore([self._resting_buy(), new], {"last_processed_height": H, "cancels": {}, "creates": {
            "OID-NEW": self._pending("OID-NEW", RESTED_TX, 0),
        }})
        self._mock_tx(RESTED_TX, tx(RESTED_TX, H + 1, [
            amended(oid(6820040), oid(6810887), "buy", "0.0003", "5000000", "15000000"),
        ]))
        self._set_height(H + 1)
        # The blocks hold nothing about it: the tx result alone closes the merged order.
        self._mock_blocks({H + 1: block_results(H + 1)})
        # A book read before the tx was settled still lists the old order.
        self._mock_user_orders(BZE_USDC, [oid(6810887), oid(6820040)], repeat=True)

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the merged order was not closed")
        await self._run_until(lambda: self._state("OID-NEW") == OrderState.OPEN, "the new order is not open")

        self.assertEqual(oid(6820040), self._exchange_id("OID-NEW"))
        self.assertEqual(OrderState.CANCELED, self._tracked("OID-REST").current_state)
        self.assertEqual(["OID-REST"], self._event_ids(MarketEvent.OrderCancelled))
        self.assertTrue(self._logged(
            logging.INFO, f"Beezee order OID-REST ({oid(6810887)}) merged into order {oid(6820040)} (client order OID-NEW)"
        ))
        self.assertEqual([], self._fill_log())

    async def test_a_tx_with_fewer_order_ids_than_creates_settles_the_rest_from_the_book(self):
        orders = [
            self._new_order("OID-A", TradeType.SELL, "1200", "0.0005", RESTED_TX),
            self._new_order("OID-B", TradeType.BUY, "10", "0.0003", RESTED_TX),
        ]
        self._restore(orders, {"last_processed_height": H - 1, "cancels": {}, "creates": {
            "OID-A": self._pending("OID-A", RESTED_TX, 0), "OID-B": self._pending("OID-B", RESTED_TX, 1),
        }})
        self._mock_tx(RESTED_TX, load_fixture("tx_create_rested_v830.json"))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})
        self._mock_user_orders(BZE_USDC, [oid(6820001), oid(6810900)], repeat=True)
        self._mock_market_order(oid(6810900), "10000000", price="0.0003")

        await self._status_update()
        await self._run_until(
            lambda: self._exchange_id("OID-A") == oid(6820001) and self._exchange_id("OID-B") == oid(6810900),
            "the creates were not settled",
        )

        self.assertTrue(self._logged(logging.ERROR, f"Beezee tx {RESTED_TX} holds 1 order id(s) of this account"))
        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))

    async def test_delivered_create_tx_with_code_4017_fails_and_halts_the_market(self):
        self._mock_broadcast(RESTED_TX)
        self._mock_tx(RESTED_TX, tx(RESTED_TX, H, [], code=4017, codespace="tradebin", raw_log="market is halted: denom is halted"))

        first = self.exchange.sell("BZE-USDC", Decimal("1200"), OrderType.LIMIT, Decimal("0.0005"))
        await self._run_until(lambda: first in self._event_ids(MarketEvent.OrderFailure), "the order did not fail")
        second = self.exchange.sell("BZE-USDC", Decimal("1200"), OrderType.LIMIT, Decimal("0.0005"))
        await self._run_until(lambda: second in self._event_ids(MarketEvent.OrderFailure), "the second order was placed")

        self.assertEqual(1, self._broadcasts())

    async def test_rest_errors_never_fail_a_create(self):
        attempts = len(CONSTANTS.TX_LOOKUP_DELAYS) + 1
        self._mock_broadcast(RESTED_TX)
        for _ in range(attempts):
            self.mock_api.get(f"{REST_URL}{CONSTANTS.GET_TX_PATH_URL}/{RESTED_TX}", status=503, body="upstream timed out")
        self._mock_tx(RESTED_TX, load_fixture("tx_create_rested_v830.json"))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})

        order_id = self.exchange.sell("BZE-USDC", Decimal("1200"), OrderType.LIMIT, Decimal("0.0005"))
        await self._run_until(lambda: self._exchange_id(order_id) == RESTED_TX, "the order was not placed")
        for _ in range(attempts):
            await self._drain()
            await self._status_update()
        await self._run_until(lambda: self._exchange_id(order_id) == oid(6820001), "the order did not resolve")

        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))

    async def test_create_tx_not_found_takes_a_matching_order_from_the_book(self):
        self._mock_broadcast(RESTED_TX)
        self.mock_api.get(
            f"{REST_URL}{CONSTANTS.GET_TX_PATH_URL}/{RESTED_TX}", repeat=True, status=404,
            payload={"code": 5, "message": f"tx not found: {RESTED_TX}", "details": []},
        )
        self._mock_user_orders(BZE_USDC, [oid(6810895)])
        self._mock_market_order(oid(6810895), "1200000000", price="0.0005")

        order_id = self.exchange.sell("BZE-USDC", Decimal("1200"), OrderType.LIMIT, Decimal("0.0005"))
        await self._run_until(lambda: self._exchange_id(order_id) == oid(6810895), "the order on the book was not taken")

        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))
        self.assertTrue(self._logged(logging.WARNING, "its tx was not found within 60 s, but a matching order"))

    async def test_trading_fee_is_booked_once_per_order(self):
        tx_hash = "44" * 32
        self._mock_broadcast(tx_hash)
        self._mock_tx(tx_hash, tx(tx_hash, H, [
            executed(oid(6810001), oid(6820040), "sell", "5000000", "0.0003"),
            saved(oid(6820040), "buy", "15000000", "0.0003"),
        ]))
        self._set_height(H)
        self._mock_blocks({H: block_results(H), H + 1: block_results(H + 1, [
            executed(oid(6820040), oid(6830040), "buy", "15000000", "0.0003", maker=ADDRESS, taker=OTHER_ADDRESS),
        ])})

        order_id = self.exchange.buy("BZE-USDC", Decimal("20"), OrderType.LIMIT, Decimal("0.0003"))
        await self._run_until(lambda: self._state(order_id) == OrderState.PARTIALLY_FILLED, "the order did not rest")
        self._set_height(H + 1)
        await self._status_update()
        await self._run_until(lambda: order_id in self._event_ids(MarketEvent.BuyOrderCompleted), "the order did not fill")

        self.assertEqual([TAKER_FEE, []], [fill.trade_fee.flat_fees for fill in self.events[MarketEvent.OrderFilled].event_log])

    async def test_a_book_read_error_while_settling_keeps_the_create_for_the_next_lookup(self):
        orders = [
            self._new_order("OID-A", TradeType.SELL, "1200", "0.0005", RESTED_TX),
            self._new_order("OID-B", TradeType.BUY, "10", "0.0003", RESTED_TX),
        ]
        self._restore(orders, {"last_processed_height": H - 1, "cancels": {}, "creates": {
            "OID-A": self._pending("OID-A", RESTED_TX, 0), "OID-B": self._pending("OID-B", RESTED_TX, 1),
        }})
        # The tx holds an id for A only, so B is settled from the book, whose first read fails.
        self.mock_api.get(f"{REST_URL}{CONSTANTS.GET_TX_PATH_URL}/{RESTED_TX}", repeat=True, payload=tx(RESTED_TX, H, [
            executed(oid(6810001), oid(6820001), "buy", "400000000", "0.0005"),
            saved(oid(6820001), "sell", "800000000", "0.0005"),
        ]))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})
        self.mock_api.get(self._user_orders_url(), status=500, body="upstream timed out")
        self._mock_user_orders(BZE_USDC, [oid(6820001), oid(6810900)], repeat=True)
        self._mock_market_order(oid(6810900), "10000000", price="0.0003")

        await self._status_update()
        await self._run_until(lambda: self._logged(logging.WARNING, f"Failed to follow Beezee tx {RESTED_TX}"), "no read error")
        await self._drain()
        self.assertEqual(RESTED_TX, self._exchange_id("OID-B"))
        self.assertEqual(["OID-B"], list(self._saved_state()["creates"]))

        await self._status_update()
        await self._run_until(lambda: self._exchange_id("OID-B") == oid(6810900), "B was not settled on the retry")
        await self._drain()

        self.assertEqual(oid(6820001), self._exchange_id("OID-A"))
        self.assertEqual(
            [("OID-A", Decimal("400"), Decimal("0.0005"), TAKER_FEE, f"{oid(6820001)}-{oid(6810001)}-taker")],
            self._fill_log(),
        )
        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))

    async def test_msg_exec_tx_attributes_a_create_and_a_fill_to_the_granter(self):
        # Delegated mode: the bot key signs one MsgExec holding a create and a two-entry fill of the granter.
        exec_tx = "E1" * 32
        orders = [
            self._new_order("OID-BID", TradeType.BUY, "10", "0.0002", exec_tx),
            self._new_order("OID-F1", TradeType.BUY, "20", "0.0003", exec_tx),
            self._new_order("OID-F2", TradeType.BUY, "10", "0.00031", exec_tx),
        ]
        pending = {
            order.client_order_id: dict(
                self._pending(order.client_order_id, exec_tx, index),
                fill_group="OID-F1" if order.client_order_id.startswith("OID-F") else None,
            )
            for index, order in enumerate(orders)
        }
        self._restore(orders, {
            "last_processed_height": H - 1, "creates": pending, "cancels": {}, "fills": {"OID-F1": "OID-F1", "OID-F2": "OID-F1"},
        })
        self._mock_tx(exec_tx, load_fixture("tx_exec_create_fill_v830.json"))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})

        await self._status_update()
        await self._run_until(
            lambda: self._exchange_id("OID-BID") == oid(6820201) and self._state("OID-BID") == OrderState.OPEN
            and "OID-F1" in self._event_ids(MarketEvent.BuyOrderCompleted)
            and "OID-F2" in self._event_ids(MarketEvent.OrderCancelled),
            "the MsgExec tx was not settled",
        )

        self.assertEqual(
            [("OID-F1", Decimal("20"), Decimal("0.0003"), TAKER_FEE, f"{oid(6820202)}-{oid(6810600)}-taker")],
            self._fill_log(),
        )
        self.assertEqual(oid(6820203), self._tracked("OID-F2").exchange_order_id)

    # --- resting orders, from the blocks ---

    async def test_maker_fill_comes_from_another_accounts_tx_in_the_block(self):
        await self._resting_at(H + 2)
        self._set_height(H + 3)
        self._mock_blocks({H + 3: load_fixture("block_results_maker_fill_v830.json")})

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.BuyOrderCompleted), "no maker fill")

        self.assertEqual(
            [("OID-REST", Decimal("10"), Decimal("0.0003"), MAKER_FEE, f"{oid(6830000)}-{oid(6810887)}-maker")],
            self._fill_log(),
        )

    async def test_order_events_outside_the_tx_results_are_ignored(self):
        await self._resting_at(H + 2)
        self._set_height(H + 3)
        self._mock_blocks({H + 3: block_results(H + 3, finalize_events=[
            executed(oid(6810887), oid(6830000), "buy", "10000000", "0.0003", maker=ADDRESS, taker=OTHER_ADDRESS),
            canceled(oid(6810887)),
        ])})

        await self._status_update()
        await self._drain()

        self.assertEqual([H + 3], self._requested_heights())
        self.assertEqual([], self._fill_log())
        self.assertEqual(OrderState.OPEN, self._state("OID-REST"))

    async def test_missed_blocks_are_caught_up_in_order(self):
        self._restore([self._resting_buy()], {"last_processed_height": H - 1, "creates": {}, "cancels": {}})
        self._set_height(H + 3)
        self._mock_blocks({H: block_results(H), H + 3: load_fixture("block_results_maker_fill_v830.json")})
        self._mock_user_orders(BZE_USDC, [])

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.BuyOrderCompleted), "no maker fill")

        self.assertEqual([H, H + 1, H + 2, H + 3], self._requested_heights())
        self._assert_fills([(Decimal("10"), Decimal("0.0003"), MAKER_FEE)])

    async def test_fill_of_another_makers_order_with_the_same_id_is_ignored(self):
        await self._resting_at(H + 2)
        self._set_height(H + 3)
        self._mock_blocks({H + 3: block_results(H + 3, [
            executed(oid(6810887), oid(6830000), "buy", "10000000", "0.0003", maker=OTHER_ADDRESS, taker=OTHER_ADDRESS),
        ])})

        await self._status_update()
        await self._drain()

        self.assertEqual([H + 3], self._requested_heights())
        self.assertEqual([], self._fill_log())
        self.assertEqual(OrderState.OPEN, self._state("OID-REST"))

    async def test_order_cancelled_outside_the_bot_ends_canceled(self):
        await self._resting_at(H + 2)
        self._set_height(H + 3)
        self._mock_blocks({H + 3: block_results(H + 3, [canceled(oid(6810887))])})

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the cancel was missed")

        self.assertEqual([H + 3], self._requested_heights())
        self.assertEqual([], self._fill_log())

    async def test_partly_filled_order_cancelled_outside_the_bot_keeps_its_fills(self):
        await self._resting_at(H + 2, self._resting_buy(amount=Decimal("20")))
        self._set_height(H + 4)
        self._mock_blocks({
            H + 3: load_fixture("block_results_maker_fill_v830.json"),
            H + 4: block_results(H + 4, [canceled(oid(6810887))]),
        })

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the cancel was missed")

        self.assertEqual([H + 3, H + 4], self._requested_heights())
        self._assert_fills([(Decimal("10"), Decimal("0.0003"), MAKER_FEE)])
        self.assertEqual([], self._event_ids(MarketEvent.BuyOrderCompleted))

    async def test_cancel_event_of_another_owner_is_ignored(self):
        await self._resting_at(H + 2)
        self._set_height(H + 3)
        self._mock_blocks({H + 3: block_results(H + 3, [canceled(oid(6810887), owner=OTHER_ADDRESS)])})

        await self._status_update()
        await self._drain()

        self.assertEqual([H + 3], self._requested_heights())
        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual(OrderState.OPEN, self._state("OID-REST"))

    async def test_order_merged_by_a_create_outside_the_bot_ends_canceled(self):
        await self._resting_at(H + 2)
        self._set_height(H + 3)
        self._mock_blocks({H + 3: block_results(H + 3, [
            amended(oid(6830001), oid(6810887), "buy", "0.0003", "5000000", "15000000"),
        ])})

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the merge was missed")

        self.assertTrue(self._logged(
            logging.WARNING, f"was merged into order {oid(6830001)} by a create outside the bot at height {H + 3}"
        ))
        self.assertEqual([], self._fill_log())

    async def test_merge_by_a_create_of_the_bot_closes_the_merged_order_from_the_blocks(self):
        await self._resting_at(H + 2, self._resting_buy(), self._resting_buy("OID-NEW", oid(6830001)))
        self._set_height(H + 3)
        self._mock_blocks({H + 3: block_results(H + 3, [
            amended(oid(6830001), oid(6810887), "buy", "0.0003", "10000000", "20000000"),
        ])})

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the merged order stayed open")
        await self._drain()

        self.assertEqual([H + 3], self._requested_heights())
        self.assertEqual(["OID-REST"], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual(OrderState.OPEN, self._state("OID-NEW"))
        self.assertTrue(self._logged(logging.INFO, f"merged into order {oid(6830001)} (client order OID-NEW)"))
        self.assertFalse(self._logged(logging.WARNING, "by a create outside the bot"))

    async def test_create_settled_after_its_block_was_read_reads_it_again_for_a_maker_fill(self):
        tx_readable = asyncio.Event()

        async def tx_once_readable(url, **kwargs):
            await tx_readable.wait()
            return CallbackResult(payload=tx(RESTED_TX, H, [saved(oid(6820001), "sell", "10000000", "0.0003")]))

        self._restore(
            [self._new_order("OID-NEW", TradeType.SELL, "10", "0.0003", RESTED_TX)],
            {"last_processed_height": H - 1, "cancels": {}, "creates": {"OID-NEW": self._pending("OID-NEW", RESTED_TX, 0)}},
        )
        self.mock_api.get(f"{REST_URL}{CONSTANTS.GET_TX_PATH_URL}/{RESTED_TX}", callback=tx_once_readable)
        self._set_height(H + 1)
        # Another account takes 4 of the new order later in its own block.
        self._mock_blocks({H: block_results(
            H,
            [saved(oid(6820001), "sell", "10000000", "0.0003")],
            [executed(oid(6820001), oid(6830001), "sell", "4000000", "0.0003", maker=ADDRESS, taker=OTHER_ADDRESS)],
        ), H + 1: block_results(H + 1)})

        await self._status_update()
        self.assertEqual([H, H + 1], self._requested_heights())
        self.assertEqual([], self._fill_log())
        tx_readable.set()
        await self._run_until(lambda: self._state("OID-NEW") == OrderState.PARTIALLY_FILLED, "the maker fill was missed")
        await self._status_update()
        await self._drain()

        self.assertEqual(oid(6820001), self._exchange_id("OID-NEW"))
        self.assertEqual(
            [("OID-NEW", Decimal("4"), Decimal("0.0003"), MAKER_FEE, f"{oid(6830001)}-{oid(6820001)}-maker")],
            self._fill_log(),
        )
        self.assertEqual([H, H + 1], self._requested_heights())

    # --- cancels ---

    async def test_cancel_is_settled_from_its_tx(self):
        await self._resting_at(H + 3)
        cancel_tx = "33" * 32
        self._mock_broadcast(cancel_tx)
        self._mock_tx(cancel_tx, tx(cancel_tx, H + 4, [canceled(oid(6810887))]))
        self._set_height(H + 4)
        # The block holds the cancel too: a cancel of the bot is settled from its tx, not from the block.
        self._mock_blocks({H + 4: block_results(H + 4, [canceled(oid(6810887))])})

        self.exchange.cancel("BZE-USDC", "OID-REST")
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the cancel was not confirmed")
        await self._drain()

        self.assertEqual(["OID-REST"], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual([], self._fill_log())
        self.assertTrue(self._logged(logging.INFO, f"Beezee order OID-REST cancelled in tx {cancel_tx} at height {H + 4}"))

    async def test_cancel_batch_tx_cancels_each_of_its_orders(self):
        orders = [self._resting_buy("OID-X", oid(6810887)), self._resting_buy("OID-Y", oid(6810888))]
        self._restore(orders, {"last_processed_height": H + 3, "creates": {}, "cancels": {
            order.client_order_id: {"client_order_id": order.client_order_id, "tx_hash": CANCEL_BATCH_TX,
                                    "order_id": order.exchange_order_id}
            for order in orders
        }})
        self._mock_tx(CANCEL_BATCH_TX, load_fixture("tx_cancel_batch_v830.json"))
        self._set_height(H + 4)
        self._mock_blocks({H + 4: block_results(H + 4)})
        self._mock_user_orders(BZE_USDC, [oid(6810887), oid(6810888)], repeat=True)

        await self._status_update()
        await self._run_until(
            lambda: {"OID-X", "OID-Y"} <= set(self._event_ids(MarketEvent.OrderCancelled)), "the cancels were not confirmed"
        )

        self.assertEqual({}, self._saved_state()["cancels"])

    async def test_cancel_after_an_unread_partial_fill_keeps_the_fill(self):
        await self._resting_at(H + 2, self._resting_buy(amount=Decimal("20")))
        cancel_tx = "34" * 32
        self._mock_broadcast(cancel_tx)
        self._mock_tx(cancel_tx, tx(cancel_tx, H + 4, [canceled(oid(6810887))]))
        self._set_height(H + 4)
        self._mock_blocks({
            H + 3: load_fixture("block_results_maker_fill_v830.json"), H + 4: block_results(H + 4, [canceled(oid(6810887))]),
        })

        self.exchange.cancel("BZE-USDC", "OID-REST")
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the cancel was not confirmed")

        self.assertEqual(Decimal("10"), self._tracked("OID-REST").executed_amount_base)
        self._assert_fills([(Decimal("10"), Decimal("0.0003"), MAKER_FEE)])

    async def test_cancel_tx_without_its_canceled_event_settles_from_the_book(self):
        await self._resting_at(H + 3)
        cancel_tx = "35" * 32
        self._mock_broadcast(cancel_tx)
        self._mock_tx(cancel_tx, tx(cancel_tx, H + 4, []))
        self._set_height(H + 4)
        self._mock_blocks({H + 4: block_results(H + 4)})

        self.exchange.cancel("BZE-USDC", "OID-REST")
        await self._run_until(lambda: self._logged(logging.WARNING, "did not take effect"), "the cancel was not settled")
        await self._run_until(lambda: self._state("OID-REST") == OrderState.OPEN, "the order is not open again")

        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual({}, self._saved_state()["cancels"])

    async def test_failed_cancel_tx_leaves_the_order_open(self):
        await self._resting_at(H + 3)
        cancel_tx = "36" * 32
        self._mock_broadcast(cancel_tx)
        self._mock_tx(cancel_tx, tx(cancel_tx, H + 4, [], code=11, codespace="sdk", raw_log="out of gas"))

        self.exchange.cancel("BZE-USDC", "OID-REST")
        await self._run_until(lambda: self._logged(logging.WARNING, f"Beezee cancel tx {cancel_tx} failed with code 11"),
                              "the failure was not read")
        await self._run_until(lambda: self._state("OID-REST") == OrderState.OPEN, "the order is not open again")

        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))

    async def test_cancel_tx_failed_with_4008_after_an_unread_fill_ends_filled(self):
        # The order filled between the cancel's simulation and its inclusion: the tx failed with "order not found".
        await self._resting_at(H + 2)
        cancel_tx = "37" * 32
        self._mock_broadcast(cancel_tx)
        self._mock_tx(cancel_tx, tx(cancel_tx, H + 4, [], code=4008, codespace="tradebin", raw_log="order not found"))
        self._set_height(H + 4)
        self._mock_blocks({H + 3: load_fixture("block_results_maker_fill_v830.json"), H + 4: block_results(H + 4)})

        self.exchange.cancel("BZE-USDC", "OID-REST")
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.BuyOrderCompleted), "the order did not fill")

        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))
        self._assert_fills([(Decimal("10"), Decimal("0.0003"), MAKER_FEE)])

    async def _cancel_while_blocks_cannot_be_read(self, cancel_tx_response: Dict[str, Any]):
        """OID-REST rests; once its cancel is sent the book no longer lists it, and block H + 3 cannot be read."""
        self._mock_live_book([oid(6810887)])
        self._restore([self._resting_buy()], {"last_processed_height": H + 2, "creates": {}, "cancels": {}})
        self._set_height(H + 2)
        await self._status_update()
        await self._run_until(lambda: self._state("OID-REST") == OrderState.OPEN, "not open")
        self.book = []
        cancel_tx = cancel_tx_response["tx_response"]["txhash"]
        self._mock_broadcast(cancel_tx)
        self._mock_tx(cancel_tx, cancel_tx_response)
        self._set_height(H + 4)
        self.mock_api.get(self._block_url(H + 3), status=500, repeat=True, body="block results unavailable")

        self.exchange.cancel("BZE-USDC", "OID-REST")
        await self._run_until(lambda: self._logged(logging.WARNING, "Failed to read Beezee order events"), "no read error")
        await self._drain()

    async def test_cancel_tx_failed_with_4008_settles_nothing_while_the_blocks_cannot_be_read(self):
        cancel_tx = "38" * 32
        await self._cancel_while_blocks_cannot_be_read(
            tx(cancel_tx, H + 4, [], code=4008, codespace="tradebin", raw_log="order not found")
        )

        # The order's fills may still be unread: it is not closed, and its cancel waits for the next lookup.
        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual([], self._event_ids(MarketEvent.BuyOrderCompleted))
        self.assertEqual(["OID-REST"], list(self._saved_state()["cancels"]))

    async def test_cancel_tx_settles_nothing_while_the_blocks_cannot_be_read(self):
        cancel_tx = "39" * 32
        await self._cancel_while_blocks_cannot_be_read(tx(cancel_tx, H + 4, [canceled(oid(6810887))]))

        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual(["OID-REST"], list(self._saved_state()["cancels"]))

    # --- restart ---

    async def test_restart_resumes_a_create_from_its_saved_tx(self):
        pending = self._new_order("OID-RESUME", TradeType.SELL, "1200", "0.0005", RESTED_TX)
        self._restore([pending, self._resting_buy()], {"last_processed_height": H - 1, "cancels": {}, "creates": {
            "OID-RESUME": self._pending("OID-RESUME", RESTED_TX, 0),
        }})
        self._mock_tx(RESTED_TX, load_fixture("tx_create_rested_v830.json"))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})
        self._mock_user_orders(BZE_USDC, [oid(6810887)], repeat=True)

        await self._status_update()
        await self._run_until(lambda: self._exchange_id("OID-RESUME") == oid(6820001), "the create was not resumed")
        await self._drain()

        self.assertEqual(OrderState.OPEN, self._state("OID-REST"))
        self.assertEqual(H, self._saved_state()["last_processed_height"])
        self.assertEqual({}, self._saved_state()["creates"])

    async def test_restart_with_only_the_tx_hash_matches_each_create_by_market_side_and_price(self):
        # Two of the batch's three creates, saved without their position in the tx.
        self._restore([
            self._new_order("OID-A", TradeType.SELL, "1200", "0.0005", CREATE_BATCH_TX),
            self._new_order("OID-C", TradeType.BUY, "20", "0.00031", CREATE_BATCH_TX),
        ])
        self._mock_tx(CREATE_BATCH_TX, load_fixture("tx_create_batch_v830.json"))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})

        await self._status_update()
        await self._run_until(
            lambda: self._exchange_id("OID-A") == oid(6820010) and self._exchange_id("OID-C") == oid(6820012),
            "the creates were not matched",
        )

        self.assertEqual([("OID-C", Decimal("5"), Decimal("0.00031"), TAKER_FEE, f"{oid(6820012)}-{oid(6810002)}-taker")],
                         self._fill_log())

    async def test_restart_with_a_tracking_state_of_a_pre_v830_image_settles_its_create_from_the_book(self):
        self._restore(
            [self._new_order("OID-OLD", TradeType.SELL, "1200", "0.0005", RESTED_TX)],
            load_fixture("tracking_state_pre_v830.json"),
        )
        # The old state's queue fields are dropped on load.
        self.assertEqual({
            "client_order_id": "OID-OLD", "tx_hash": RESTED_TX, "msg_index": 0, "order_id": None, "tx_height": H,
            "fill_group": None,
        }, self._saved_state()["creates"]["OID-OLD"])
        # A tx of chain v8.2.0 holds no order id.
        self._mock_tx(RESTED_TX, tx(RESTED_TX, H, []))
        self._set_height(H)
        self._mock_blocks({H: block_results(H)})
        self._mock_user_orders(BZE_USDC, [oid(6810895)], repeat=True)
        self._mock_market_order(oid(6810895), "1200000000", price="0.0005")

        await self._status_update()
        await self._run_until(lambda: self._exchange_id("OID-OLD") == oid(6810895), "the create was not settled")

        self.assertTrue(self._logged(logging.ERROR, f"Beezee tx {RESTED_TX} holds 0 order id(s) of this account"))
        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))
        self.assertEqual({}, self._saved_state()["creates"])

    async def test_restart_closes_a_resting_order_that_left_the_book(self):
        self._restore([self._resting_buy()], {"last_processed_height": H, "creates": {}, "cancels": {}})
        self._set_height(H)
        self._mock_user_orders(BZE_USDC, [])

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the order was not closed")

        self.assertEqual([], self._event_ids(MarketEvent.OrderFilled))

    async def test_restored_create_cancelled_before_the_restart_ends_canceled(self):
        # The state saved at create time; the previous stop cancelled the order, and that cancel was never saved.
        self._restore(
            [self._new_order("OID-GHOST", TradeType.SELL, "1200", "0.0005", RESTED_TX)],
            {"last_processed_height": H - 1, "cancels": {}, "creates": {"OID-GHOST": self._pending("OID-GHOST", RESTED_TX, 0)}},
        )
        self._mock_tx(RESTED_TX, load_fixture("tx_create_rested_v830.json"))
        self._set_height(H + 2)
        self._mock_user_orders(BZE_USDC, [], repeat=True)
        self._mock_blocks({H: block_results(H), H + 2: block_results(H + 2, [
            canceled(oid(6820001), "sell", "1200000000", "0.0005"),
        ])})

        await self._status_update()
        await self._run_until(lambda: "OID-GHOST" in self._event_ids(MarketEvent.OrderCancelled), "the ghost stayed open")
        await self.exchange.cancel_all(timeout_seconds=1)

        self.assertEqual([H, H + 1, H + 2], self._requested_heights())
        self.assertNotIn("OID-GHOST", self.exchange.in_flight_orders)
        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))
        self.assertEqual(0, self._broadcasts())

    # --- blocks that cannot be read, long downtime ---

    async def test_an_unreadable_block_is_skipped_and_tracking_continues(self):
        self._restore([self._resting_buy()], {"last_processed_height": H + 1, "creates": {}, "cancels": {}})
        self._mock_latest_height(H + 3, repeat=True)
        for _ in range(CONSTANTS.MAX_BLOCK_READ_ATTEMPTS):
            self.mock_api.get(self._block_url(H + 2), status=500, body="block results pruned")
        self.mock_api.get(self._block_url(H + 3), payload=load_fixture("block_results_maker_fill_v830.json"))
        self._mock_market_order(oid(6810887), "10000000")
        self._mock_user_orders(BZE_USDC, [], repeat=True)

        for _ in range(CONSTANTS.MAX_BLOCK_READ_ATTEMPTS):
            await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.BuyOrderCompleted), "tracking stalled")

        self.assertTrue(self._logged(logging.WARNING, f"Beezee block {H + 2} could not be read 3 times"))
        self.assertEqual([f"{oid(6830000)}-{oid(6810887)}-maker"], [fill[4] for fill in self._fill_log()])
        self.assertEqual([str(H + 2)], self._market_order_heights())

    async def _skip_block_with_pruned_state(self, amount: Decimal, latest_order_amount: Optional[str]):
        """Block H+2 cannot be read and the state at H+2 is gone too, so the resting order is reconciled at H+3,
        the block holding its real 10 BZE maker fill."""
        self._restore([self._resting_buy(amount=amount)], {"last_processed_height": H + 1, "creates": {}, "cancels": {}})
        self._mock_latest_height(H + 3, repeat=True)
        for _ in range(CONSTANTS.MAX_BLOCK_READ_ATTEMPTS):
            self.mock_api.get(self._block_url(H + 2), status=500, body="block results pruned")
        self.mock_api.get(self._block_url(H + 3), payload=load_fixture("block_results_maker_fill_v830.json"))
        url = re.compile(rf"^{re.escape(REST_URL + CONSTANTS.MARKET_ORDER_PATH_URL)}\?.*$")

        def market_order_at(url, headers=None, **kwargs):
            if (headers or {}).get("x-cosmos-block-height") == str(H + 2):
                return CallbackResult(status=500, body="state pruned")
            if latest_order_amount is None:
                return CallbackResult(status=404, payload={"code": 5, "message": "not found", "details": []})
            return CallbackResult(payload={"order": {"id": oid(6810887), "amount": latest_order_amount, "price": "0.0003"}})

        self.mock_api.get(url, repeat=True, callback=market_order_at)
        self._mock_user_orders(BZE_USDC, [oid(6810887)] if latest_order_amount else [], repeat=True)
        for _ in range(CONSTANTS.MAX_BLOCK_READ_ATTEMPTS):
            await self._status_update()
        await self._drain()

    async def test_fills_reconciled_at_the_latest_height_are_not_counted_again(self):
        await self._skip_block_with_pruned_state(Decimal("20"), latest_order_amount="10000000")

        self.assertEqual([str(H + 2), str(H + 3)], self._market_order_heights())
        self.assertEqual([f"reconcile-{H + 3}"], [fill[4] for fill in self._fill_log()])
        self.assertEqual(Decimal("10"), self._order("OID-REST").executed_amount_base)
        self.assertEqual(OrderState.PARTIALLY_FILLED, self._state("OID-REST"))

    async def test_order_gone_at_the_fallback_height_keeps_its_block_fills(self):
        await self._skip_block_with_pruned_state(Decimal("10"), latest_order_amount=None)
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.BuyOrderCompleted), "the block fill was dropped")

        self.assertEqual([f"{oid(6830000)}-{oid(6810887)}-maker"], [fill[4] for fill in self._fill_log()])
        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))

    LATEST = H + 5000

    async def test_long_downtime_settles_from_the_book_without_reading_old_blocks(self):
        pending = self._new_order("OID-OLD", TradeType.SELL, "1200", "0.0005", RESTED_TX)
        self._restore([pending, self._resting_buy()], {"last_processed_height": H, "cancels": {}, "creates": {
            "OID-OLD": self._pending("OID-OLD", RESTED_TX, 0),
        }})
        self._mock_tx(RESTED_TX, load_fixture("tx_create_rested_v830.json"))
        self._set_height(self.LATEST)
        self._mock_market_order(oid(6810887), "4000000")
        self._mock_market_order(oid(6820001), "1200000000", price="0.0005")
        self._mock_user_orders(BZE_USDC, [oid(6810887), oid(6820001)], repeat=True)

        await self._status_update()
        await self._run_until(lambda: self._exchange_id("OID-OLD") == oid(6820001), "the create was not settled")
        await self._drain()

        self.assertEqual([], self._requested_heights())
        self.assertEqual([("OID-REST", f"reconcile-{self.LATEST}")], [(fill[0], fill[4]) for fill in self._fill_log()])
        self.assertEqual(Decimal("6"), self._order("OID-REST").executed_amount_base)
        self.assertEqual(OrderState.PARTIALLY_FILLED, self._state("OID-REST"))
        self.assertEqual(OrderState.OPEN, self._state("OID-OLD"))

    async def _restart_with_create_partly_filled_while_down(self, others: Optional[Dict[str, tuple]] = None):
        """Killed right after the create tx; while down past the catch-up limit, another wallet took 500 of its 1200."""
        orders = [self._new_order("OID-OLD", TradeType.SELL, "1200", "0.0005", RESTED_TX, OrderState.PENDING_CREATE)]
        creates = {"OID-OLD": self._pending("OID-OLD", RESTED_TX, 0)}
        book = [oid(6820001)]
        for order, response, order_id in (others or {}).values():
            orders.append(order)
            creates[order.client_order_id] = self._pending(order.client_order_id, order.exchange_order_id, 0)
            self._mock_tx(order.exchange_order_id, response)
            book.append(order_id)
        self._restore(orders, {"last_processed_height": H, "cancels": {}, "creates": creates})
        self._mock_tx(RESTED_TX, load_fixture("tx_create_rested_v830.json"))
        self._set_height(self.LATEST)
        self._mock_market_order(oid(6820001), "700000000", price="0.0005")
        self._mock_user_orders(BZE_USDC, book, repeat=True)

        await self._status_update()
        await self._run_until(lambda: self._state("OID-OLD") == OrderState.PARTIALLY_FILLED, "not partly filled")
        await self._drain()

    async def test_create_partly_filled_during_long_downtime_gets_the_missed_fill_from_the_book(self):
        await self._restart_with_create_partly_filled_while_down()

        self.assertEqual(oid(6820001), self._exchange_id("OID-OLD"))
        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))
        self.assertEqual([("OID-OLD", Decimal("500"), Decimal("0.0005"), f"reconcile-{self.LATEST}")],
                         [(fill[0], fill[1], fill[2], fill[4]) for fill in self._fill_log()])

    async def test_fill_already_in_the_book_amount_is_not_counted_again_when_its_block_is_read(self):
        # A recent create makes the pass read the last blocks, which hold the 500 fill the book amount already shows.
        recent_tx = "A4" * 32
        recent = self._new_order("OID-NEW", TradeType.BUY, "10", "0.0003", recent_tx, OrderState.PENDING_CREATE)
        self._mock_market_order(oid(6820050), "10000000")
        self._mock_blocks({
            self.LATEST - 2: block_results(self.LATEST - 2),
            self.LATEST - 1: block_results(self.LATEST - 1, [
                executed(oid(6820001), oid(6830002), "sell", "500000000", "0.0005", maker=ADDRESS, taker=OTHER_ADDRESS),
            ]),
        }, empty_up_to=self.LATEST)
        await self._restart_with_create_partly_filled_while_down({"OID-NEW": (
            recent, tx(recent_tx, self.LATEST - 2, [saved(oid(6820050), "buy", "10000000", "0.0003")]), oid(6820050),
        )})
        await self._run_until(lambda: self._exchange_id("OID-NEW") == oid(6820050), "the recent create was not settled")
        await self._drain()

        self.assertEqual([self.LATEST - 2, self.LATEST - 1, self.LATEST], self._requested_heights())
        self.assertEqual(Decimal("500"), self._order("OID-OLD").executed_amount_base)
        self.assertEqual([f"reconcile-{self.LATEST}"], [fill[4] for fill in self._fill_log()])

    async def test_order_gone_after_long_downtime_is_canceled_without_a_fill(self):
        self._restore([self._resting_buy()], {"last_processed_height": H, "creates": {}, "cancels": {}})
        self._set_height(H + 5000)
        self._mock_market_order(oid(6810887), None)
        self._mock_user_orders(BZE_USDC, [], repeat=True)

        await self._status_update()
        await self._run_until(lambda: "OID-REST" in self._event_ids(MarketEvent.OrderCancelled), "the order was not closed")

        self.assertEqual([], self._event_ids(MarketEvent.OrderFilled))
        self.assertTrue(self._logged(logging.WARNING, "left the book while its fills were not read"))
