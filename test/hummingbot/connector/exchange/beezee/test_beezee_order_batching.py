import asyncio
import base64
import json
import logging
import re
from dataclasses import dataclass, field
from decimal import Decimal
from test.hummingbot.connector.exchange.beezee.test_beezee_order_tracking import (
    ADDRESS,
    BZE_USDC,
    MAKER_FEE,
    OTHER_ADDRESS,
    REST_URL,
    RPC_URL,
    TKN_BZE,
    BeezeeChainTestCase,
    H,
    block_results,
    canceled,
    executed,
    oid,
    refunded,
    saved,
    tx,
    tx_event,
)
from typing import Any, Callable, Dict, List, Optional, Tuple

from aioresponses import CallbackResult
from yarl import URL

from hummingbot.connector.exchange.beezee import beezee_constants as CONSTANTS
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState
from hummingbot.core.data_type.limit_order import LimitOrder
from hummingbot.core.event.events import MarketEvent

WINDOW_MS = 250
TKN_HALTED_REFUSAL = f"failed to execute message; message index: 2: market {TKN_BZE} is halted: denom is halted"


# --- protobuf decoding of the txs the connector sends ---

def _fields(data: bytes) -> List[Tuple[int, Any]]:
    fields, position = [], 0

    def varint() -> int:
        nonlocal position
        value, shift = 0, 0
        while True:
            byte = data[position]
            position += 1
            value |= (byte & 0x7F) << shift
            shift += 7
            if not byte & 0x80:
                return value

    while position < len(data):
        key = varint()
        if key & 7 == 0:
            fields.append((key >> 3, varint()))
        else:
            length = varint()
            fields.append((key >> 3, data[position:position + length]))
            position += length
    return fields


def _first(fields: List[Tuple[int, Any]], number: int, default: Any = None) -> Any:
    return next((value for field_number, value in fields if field_number == number), default)


@dataclass
class SentMessage:
    kind: str  # "create", "cancel", "swap" or "fill"
    market_id: str  # the pool id for a swap
    order_type: str
    amount: Optional[str] = None
    price: Optional[str] = None
    order_id: Optional[str] = None
    # Swaps: the routes, the input denom (`amount` is the input amount) and the minimum output.
    routes: Optional[List[str]] = None
    input_denom: Optional[str] = None
    min_output_denom: Optional[str] = None
    min_output: Optional[str] = None
    # Fills: the (price, amount) entries; `order_type` is the side of the resting orders taken.
    entries: Optional[List[Tuple[str, str]]] = None


@dataclass
class SentTx:
    messages: List[SentMessage]
    memo: str
    sequence: int
    gas_limit: int = 0
    # The type urls of the tx body's own messages, the MsgExec grantee (delegated mode) and the fee granter.
    outer_types: List[str] = field(default_factory=list)
    exec_grantee: Optional[str] = None
    fee_granter: str = ""

    @property
    def kinds(self) -> List[str]:
        return [message.kind for message in self.messages]


def decode_tx(request_kwargs: Dict[str, Any]) -> SentTx:
    tx_raw = _fields(base64.b64decode(json.loads(request_kwargs["data"])["tx_bytes"]))
    body, auth_info = _fields(_first(tx_raw, 1)), _fields(_first(tx_raw, 2))
    messages = []
    outer_types, exec_grantee, inner = [], None, []
    for number, any_bytes in body:
        if number != 1:
            continue
        any_fields = _fields(any_bytes)
        type_url = _first(any_fields, 1).decode()
        outer_types.append(type_url)
        if type_url == "/cosmos.authz.v1beta1.MsgExec":
            # Delegated mode: the tradebin messages are the MsgExec's msgs, in order.
            exec_fields = _fields(_first(any_fields, 2))
            exec_grantee = _first(exec_fields, 1).decode()
            inner += [_fields(value) for number, value in exec_fields if number == 2]
        else:
            inner.append(any_fields)
    for any_fields in inner:
        type_url, payload = _first(any_fields, 1).decode(), _fields(_first(any_fields, 2))
        if type_url == "/bze.tradebin.MsgMultiSwap":
            assert _first(payload, 1).decode() == ADDRESS
            routes = [value.decode() for number, value in payload if number == 2]
            coin_in = {number: value.decode() for number, value in _fields(_first(payload, 3))}
            min_out = {number: value.decode() for number, value in _fields(_first(payload, 4))}
            messages.append(SentMessage(
                "swap", routes[0], "", amount=coin_in[2], routes=routes, input_denom=coin_in[1],
                min_output_denom=min_out[1], min_output=min_out[2],
            ))
            continue
        if type_url == "/bze.tradebin.MsgFillOrders":
            assert _first(payload, 1).decode() == ADDRESS
            entries = []
            for number, value in payload:
                if number == 4:
                    item = {item_number: item_value.decode() for item_number, item_value in _fields(value)}
                    entries.append((item[1], item[2]))
            messages.append(SentMessage("fill", _first(payload, 2).decode(), _first(payload, 3).decode(), entries=entries))
            continue
        text = {number: value.decode() for number, value in payload}
        if type_url == "/bze.tradebin.MsgCreateOrder":
            assert text[1] == ADDRESS
            messages.append(SentMessage("create", text[5], text[2], amount=text[3], price=text[4]))
        else:
            assert type_url == "/bze.tradebin.MsgCancelOrder" and text[1] == ADDRESS
            messages.append(SentMessage("cancel", text[2], text[4], order_id=text[3]))
    signer_info = _fields(_first(auth_info, 1))
    fee = _fields(_first(auth_info, 2, b""))
    return SentTx(
        messages, _first(body, 2, b"").decode(), _first(signer_info, 3, 0), _first(fee, 2, 0),
        outer_types=outer_types, exec_grantee=exec_grantee, fee_granter=_first(fee, 4, b"").decode(),
    )


@dataclass
class FakeNode:
    """A BZE node on chain v8.3.0 for the connector's tx path: simulation, CheckTx and in-tx execution.

    Each broadcast tx lands in its own block and executes inside the tx, its events in the tx result: a create rests
    with the next order id (ids from 6820000 on, one per create and per fill entry, in message order); a cancel
    cancels its order; a swap pays exactly its minimum output. A fill entry takes what `taker_book` (other makers'
    resting orders) holds at exactly its price, and the rest is refunded. Like the chain, the simulation refuses a
    cancel of an order that is not resting with tradebin 4008 "order not found".
    """

    sequence: int = 3
    refuse_simulation: Callable[[SentTx], Optional[str]] = lambda sent: None
    # (code, raw_log) answers for the next broadcasts; afterwards every broadcast passes CheckTx.
    check_tx_answers: List[Tuple[int, str]] = field(default_factory=list)
    # A landed tx this answers (code, codespace, raw_log) for fails as a whole: it changes nothing and emits nothing.
    fail_delivery: Callable[[SentTx], Optional[Tuple[int, str, str]]] = lambda sent: None
    simulated: List[SentTx] = field(default_factory=list)
    broadcast: List[SentTx] = field(default_factory=list)
    landed: List[Tuple[str, SentTx]] = field(default_factory=list)
    blocks: Dict[int, Dict[str, Any]] = field(default_factory=dict)
    txs: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    resting: Dict[str, SentMessage] = field(default_factory=dict)
    next_order_id: int = 6820000
    # (market id, resting side, price) -> base amount other makers rest there, for fills.
    taker_book: Dict[Tuple[str, str, Decimal], int] = field(default_factory=dict)
    # Blocks of other accounts' txs added before the next landed tx.
    other_blocks: int = 0
    # While set, every block read is refused (e.g. pruned or a node down).
    fail_block_reads: bool = False
    # While set, a broadcast reaches the node but its answer waits for this future.
    check_tx_gate: Optional[asyncio.Future] = None
    # While set, a simulation reaches the node but its answer waits for this future.
    simulate_gate: Optional[asyncio.Future] = None
    # While set, landed txs are not in a block yet: tx queries wait for this future.
    block_gate: Optional[asyncio.Future] = None

    @property
    def height(self) -> int:
        return H + len(self.landed) + self.other_blocks

    def add_block(self, events: List[Dict[str, Any]]):
        """A block holding one tx of another account with these events."""
        self.other_blocks += 1
        self.blocks[self.height] = block_results(self.height, events)

    def saved_order_id(self, market_id: str, order_type: str, amount: str, price: Decimal) -> str:
        return next(
            order_id for order_id, message in self.resting.items()
            if (message.market_id, message.order_type, message.amount) == (market_id, order_type, amount)
            and Decimal(message.price) == price
        )

    async def simulate(self, url, **kwargs) -> CallbackResult:
        sent = decode_tx(kwargs)
        self.simulated.append(sent)
        if self.simulate_gate is not None:
            await self.simulate_gate
        if sent.sequence != self.sequence:
            return CallbackResult(status=400, payload={
                "code": 32, "message": f"account sequence mismatch, expected {self.sequence}, got {sent.sequence}",
            })
        refusal = self.refuse_simulation(sent)
        status = 400
        if refusal is None:
            status = 500
            # As the testnet node answered it (chain v8.3.0, fixtures/simulate_cancel_4008_v830_testnet.json): HTTP 500,
            # gRPC code 2, and neither the tradebin codespace nor the code 4008.
            refusal = next((
                f"failed to execute message; message index: {index}: order not found "
                f"[cosmos/cosmos-sdk@v0.53.8/baseapp/baseapp.go:1052] with gas used: '53890'"
                for index, message in enumerate(sent.messages)
                if message.kind == "cancel" and message.order_id not in self.resting
            ), None)
        if refusal is not None:
            return CallbackResult(status=status, payload={"code": 2, "message": refusal, "details": []})
        return CallbackResult(payload={"gas_info": {"gas_used": str(80000 * len(sent.messages))}})

    async def check_tx(self, url, **kwargs) -> CallbackResult:
        sent = decode_tx(kwargs)
        self.broadcast.append(sent)
        if self.check_tx_gate is not None:
            await self.check_tx_gate
        if self.check_tx_answers:
            code, raw_log = self.check_tx_answers.pop(0)
            if "account sequence mismatch" in raw_log:
                self.sequence += 1  # another client's tx took the sequence
            return CallbackResult(payload={"tx_response": {"code": code, "raw_log": raw_log, "txhash": ""}})
        self.sequence += 1
        tx_hash = f"{len(self.landed) + 1:02X}" * 32
        # Decided before the tx lands, so blocks it adds come before the tx's own block.
        failure = self.fail_delivery(sent)
        self.landed.append((tx_hash, sent))
        if failure is not None:
            code, codespace, raw_log = failure
            self.txs[tx_hash] = tx(tx_hash, self.height, [], code=code, codespace=codespace, raw_log=raw_log)
            self.blocks[self.height] = block_results(self.height)
        else:
            self._execute(tx_hash, sent)
        return CallbackResult(payload={"tx_response": {"code": 0, "txhash": tx_hash}})

    def _new_order_id(self) -> str:
        order_id = oid(self.next_order_id)
        self.next_order_id += 1
        return order_id

    def _execute(self, tx_hash: str, sent: SentTx):
        height = self.height
        events = []
        for msg_index, message in enumerate(sent.messages):
            if sent.exec_grantee is not None:
                msg_index = 0  # inside a MsgExec every event carries the MsgExec's index
            if message.kind == "fill":
                our_side = "buy" if message.order_type == "sell" else "sell"
                for price, amount in message.entries:
                    entry_id = self._new_order_id()
                    key = (message.market_id, message.order_type, Decimal(price))
                    taken = min(int(amount), self.taker_book.get(key, 0))
                    if taken:
                        self.taker_book[key] -= taken
                        events.append(executed(
                            oid(9000000 + len(events)), entry_id, message.order_type, str(taken), price, maker="bze1maker",
                            market_id=message.market_id, msg_index=msg_index,
                        ))
                    if taken < int(amount):
                        events.append(refunded(
                            entry_id, our_side, str(int(amount) - taken), "unfilled_remainder" if taken else "no_match",
                            market_id=message.market_id, msg_index=msg_index,
                        ))
            elif message.kind == "swap":
                events.append(tx_event("SwapEvent", msg_index, **{
                    "creator": ADDRESS, "pool_id": message.market_id,
                    "in": {"denom": message.input_denom, "amount": message.amount},
                    "out": {"denom": message.min_output_denom, "amount": message.min_output},
                }))
            elif message.kind == "create":
                order_id = self._new_order_id()
                self.resting[order_id] = message
                events.append(saved(
                    order_id, message.order_type, message.amount, message.price, market_id=message.market_id,
                    msg_index=msg_index,
                ))
            else:
                cancelled = self.resting.pop(message.order_id)
                events.append(canceled(
                    message.order_id, message.order_type, cancelled.amount, cancelled.price, market_id=message.market_id,
                    msg_index=msg_index,
                ))
        self.txs[tx_hash] = tx(tx_hash, height, events)
        self.blocks[height] = block_results(height, events)

    def block_results_answer(self, url, **kwargs) -> CallbackResult:
        if self.fail_block_reads:
            return CallbackResult(status=500, body="block results unavailable")
        height = int(URL(url).query["height"])
        return CallbackResult(payload=self.blocks.get(height) or block_results(height))

    async def get_tx(self, url, **kwargs) -> CallbackResult:
        if self.block_gate is not None:
            await self.block_gate
        response = self.txs.get(URL(url).path.rsplit("/", 1)[-1])
        if response is None:
            return CallbackResult(status=404, payload={"code": 5, "message": "tx not found"})
        return CallbackResult(payload=response)

    def status(self, url, **kwargs) -> CallbackResult:
        return CallbackResult(payload={
            "jsonrpc": "2.0", "id": -1, "result": {"sync_info": {"latest_block_height": str(self.height)}},
        })

    def account(self, url, **kwargs) -> CallbackResult:
        return CallbackResult(payload={"account": {"account_number": "7", "sequence": str(self.sequence)}})

    def user_market_orders(self, url, **kwargs) -> CallbackResult:
        return CallbackResult(payload={"list": [
            {"id": order_id, "market_id": message.market_id} for order_id, message in self.resting.items()
        ], "pagination": {"next_key": None}})


class BeezeeBatchingTestCase(BeezeeChainTestCase):
    """Harness: the connector against a FakeNode, with a batch window that passes only when the test lets it."""

    config_overrides = {"batch_window_ms": WINDOW_MS}

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.windows: List[asyncio.Future] = []
        self.id_waits: List[asyncio.Future] = []

        async def sleep(delay: float):
            # The batch window and a cancel's wait for its order id pass only when the test lets them; the tx lookup
            # delays pass at once.
            gates = {WINDOW_MS / 1000: self.windows, CONSTANTS.CANCEL_WAIT_FOR_ORDER_ID: self.id_waits}.get(delay)
            if gates is not None:
                gate = asyncio.get_event_loop().create_future()
                gates.append(gate)
                await gate
            else:
                await asyncio.sleep(0)

        self.exchange._sleep = sleep

    def _mock_simulate(self):
        self.node = FakeNode()
        api = self.mock_api
        api.post(f"{REST_URL}{CONSTANTS.SIMULATE_TX_PATH_URL}", repeat=True, callback=self.node.simulate)
        api.post(f"{REST_URL}{CONSTANTS.BROADCAST_TX_PATH_URL}", repeat=True, callback=self.node.check_tx)
        api.get(re.compile(rf"^{re.escape(REST_URL + CONSTANTS.GET_TX_PATH_URL)}/.*$"), repeat=True, callback=self.node.get_tx)
        api.get(f"{RPC_URL}{CONSTANTS.RPC_STATUS_PATH_URL}", repeat=True, callback=self.node.status)
        api.get(re.compile(rf"^{re.escape(RPC_URL + CONSTANTS.BLOCK_RESULTS_PATH_URL)}\?.*$"), repeat=True, callback=self.node.block_results_answer)
        api.get(
            re.compile(rf"^{re.escape(REST_URL)}/bze/tradebin/user_market_orders/{ADDRESS}(\?.*)?$"),
            repeat=True, callback=self.node.user_market_orders,
        )

    def _mock_chain_state(self):
        # The node answers the account query (registered first, so it wins over the harness's fixed sequence).
        self.mock_api.get(
            f"{REST_URL}{CONSTANTS.ACCOUNT_INFO_PATH_URL}/{self.signer_address}", repeat=True,
            callback=lambda url, **kwargs: self.node.account(url, **kwargs),
        )
        super()._mock_chain_state()

    # --- helpers ---

    def _limit_order(self, trading_pair: str, is_buy: bool, amount: str, price: str) -> LimitOrder:
        base, quote = trading_pair.split("-")
        return LimitOrder("", trading_pair, is_buy, base, quote, Decimal(price), Decimal(amount))

    def _ladder(self, count: int) -> List[LimitOrder]:
        """`count` BZE-USDC orders, bids and asks alternating, each with its own amount and price."""
        return [
            self._limit_order("BZE-USDC", index % 2 == 0, str(10 + index), str(Decimal("0.0003") + Decimal(index) / 100000))
            for index in range(count)
        ]

    def _requests(self, method: str, path: str) -> int:
        return sum(len(calls) for (request_method, url), calls in self.mock_api.requests.items()
                   if request_method == method and url.path.startswith(path))

    async def _settle(self):
        for _ in range(300):
            await asyncio.sleep(0)

    def _assert_rests_as_sent(self, client_order_id: str):
        """The order rests with the id the chain gave the message that carried its own side, amount and price."""
        order = self._order(client_order_id)
        market_id = BZE_USDC if order.trading_pair == "BZE-USDC" else TKN_BZE
        expected = self.node.saved_order_id(
            market_id, "buy" if order.trade_type is TradeType.BUY else "sell", str(int(order.amount * 1000000)), order.price,
        )
        self.assertEqual((expected, OrderState.OPEN), (order.exchange_order_id, order.current_state), client_order_id)

    def _resting(self, client_order_id: str, trading_pair: str, order_id: str, amount: str, price: str) -> InFlightOrder:
        market_id = BZE_USDC if trading_pair == "BZE-USDC" else TKN_BZE
        self.node.resting[order_id] = SentMessage("create", market_id, "sell", amount=amount, price=price)
        return InFlightOrder(
            client_order_id=client_order_id, trading_pair=trading_pair, order_type=OrderType.LIMIT,
            trade_type=TradeType.SELL, amount=Decimal(amount) / 1000000, price=Decimal(price), creation_timestamp=1.0,
            exchange_order_id=order_id, initial_state=OrderState.OPEN,
        )

    async def _restore_resting(self, orders: List[InFlightOrder]):
        self._restore(orders, {"last_processed_height": H, "creates": {}, "cancels": {}})
        await self._status_update()
        await self._run_until(lambda: all(self._state(order.client_order_id) == OrderState.OPEN for order in orders), "not open")

    def _failure_messages(self) -> Dict[str, str]:
        return {event.order_id: event.error_message for event in self.events[MarketEvent.OrderFailure].event_log}


class BeezeeOrderBatchingTests(BeezeeBatchingTestCase):
    """Batched create/cancel txs, driven through buy/sell/cancel, batch_order_create and batch_order_cancel."""

    # --- one tx per batch ---

    async def test_twenty_creates_go_out_in_one_tx_and_each_rests_with_its_own_order_id(self):
        created = self.exchange.batch_order_create(self._ladder(20))
        await self._settle()

        self.assertEqual(20, len({order.client_order_id for order in created}))
        self.assertTrue(all(order.client_order_id for order in created))
        self.assertEqual(1, len(self.node.landed))
        sent = self.node.landed[0][1]
        self.assertEqual(["create"] * 20, sent.kinds)
        self.assertEqual(CONSTANTS.BATCH_MEMO, sent.memo)
        self.assertEqual(
            [(order.is_buy, str(int(order.quantity * 1000000)), order.price) for order in created],
            [(message.order_type == "buy", message.amount, Decimal(message.price)) for message in sent.messages],
        )
        await self._run_until(
            lambda: all(self._state(order.client_order_id) == OrderState.OPEN
                        and len(self._exchange_id(order.client_order_id)) == 24 for order in created),
            "the orders did not rest",
        )
        for order in created:
            self._assert_rests_as_sent(order.client_order_id)
        self.assertEqual(20, len({self._exchange_id(order.client_order_id) for order in created}))
        # One simulation, one broadcast and one tx lookup for the whole batch; no window was waited for.
        self.assertEqual((1, 1), (len(self.node.simulated), len(self.node.broadcast)))
        self.assertEqual(1, self._requests("GET", CONSTANTS.GET_TX_PATH_URL))

    async def test_cancels_and_creates_share_one_tx_with_the_cancels_first(self):
        stale = [
            self._resting("OID-OLD-1", "BZE-USDC", "000000000000000006810001", "10000000", "0.0004"),
            self._resting("OID-OLD-2", "BZE-USDC", "000000000000000006810002", "11000000", "0.0005"),
        ]
        await self._restore_resting(stale)

        created = self.exchange.batch_order_create(self._ladder(2))
        self.exchange.batch_order_cancel([
            LimitOrder(order.client_order_id, "BZE-USDC", False, "BZE", "USDC", order.price, order.amount) for order in stale
        ])
        await self._settle()

        self.assertEqual(1, len(self.node.landed))
        sent = self.node.landed[0][1]
        self.assertEqual(["cancel", "cancel", "create", "create"], sent.kinds)
        self.assertEqual(["000000000000000006810001", "000000000000000006810002"], [m.order_id for m in sent.messages[:2]])
        await self._run_until(
            lambda: {"OID-OLD-1", "OID-OLD-2"} <= set(self._event_ids(MarketEvent.OrderCancelled)), "not cancelled"
        )
        await self._run_until(
            lambda: all(len(self._exchange_id(order.client_order_id) or "") == 24 for order in created), "not rested"
        )
        for order in created:
            self._assert_rests_as_sent(order.client_order_id)

    # --- coalescing of single calls ---

    async def test_single_calls_within_the_window_share_a_tx_and_later_ones_get_the_next(self):
        resting = [self._resting("OID-OLD", "BZE-USDC", "000000000000000006810009", "12000000", "0.0006")]
        await self._restore_resting(resting)

        bid = self.exchange.buy("BZE-USDC", Decimal("10"), OrderType.LIMIT, Decimal("0.0003"))
        self.exchange.cancel("BZE-USDC", "OID-OLD")
        ask = self.exchange.sell("BZE-USDC", Decimal("11"), OrderType.LIMIT, Decimal("0.0007"))
        await self._settle()

        self.assertEqual([], self.node.broadcast, "sent before the window passed")
        self.assertEqual(1, len(self.windows))
        self.windows[0].set_result(None)
        await self._settle()

        self.assertEqual([["cancel", "create", "create"]], [sent.kinds for _, sent in self.node.landed])
        await self._run_until(lambda: "OID-OLD" in self._event_ids(MarketEvent.OrderCancelled), "not cancelled")
        await self._run_until(lambda: len(self._exchange_id(ask) or "") == 24, "not rested")
        for client_order_id in (bid, ask):
            self._assert_rests_as_sent(client_order_id)

        late = self.exchange.buy("BZE-USDC", Decimal("12"), OrderType.LIMIT, Decimal("0.0002"))
        await self._settle()
        self.assertEqual(1, len(self.node.landed), "a call after the window went into the earlier tx")
        self.assertEqual(2, len(self.windows))
        self.windows[1].set_result(None)
        await self._settle()

        self.assertEqual(2, len(self.node.landed))
        self.assertEqual(["create"], self.node.landed[1][1].kinds)
        # A lone message keeps its own memo.
        self.assertEqual(f"hbot:{late}", self.node.landed[1][1].memo)
        await self._run_until(lambda: len(self._exchange_id(late) or "") == 24, "not rested")
        self._assert_rests_as_sent(late)

    async def test_a_second_cancel_of_the_same_order_in_the_window_sends_one_message(self):
        await self._restore_resting([self._resting("OID-OLD", "BZE-USDC", "000000000000000006810011", "12000000", "0.0006")])

        self.exchange.cancel("BZE-USDC", "OID-OLD")
        # cancel_all waits for its own cancel of the order, which shares the queued message.
        cancel_all = asyncio.ensure_future(self.exchange.cancel_all(timeout_seconds=1))
        await self._settle()
        self.windows[0].set_result(None)
        await self._settle()

        self.assertEqual([("OID-OLD", True)], [(result.order_id, result.success) for result in await cancel_all])
        self.assertEqual([["cancel"]], [sent.kinds for _, sent in self.node.landed])
        await self._run_until(lambda: "OID-OLD" in self._event_ids(MarketEvent.OrderCancelled), "not cancelled")
        self.assertEqual(["OID-OLD"], self._event_ids(MarketEvent.OrderCancelled))

    # --- one order per side and price ---

    async def test_a_second_buy_at_the_same_chain_price_is_refused_and_never_sent(self):
        first = self.exchange.buy("BZE-USDC", Decimal("10"), OrderType.LIMIT, Decimal("0.0003"))
        await self._settle()
        # Another display form of the same price: the chain normalises both to one price and would merge the orders.
        second = self.exchange.buy("BZE-USDC", Decimal("11"), OrderType.LIMIT, Decimal("0.000300000"))
        # The other side at that price is a separate order.
        ask = self.exchange.sell("BZE-USDC", Decimal("12"), OrderType.LIMIT, Decimal("0.0003"))
        await self._settle()
        self.windows[0].set_result(None)
        await self._settle()

        self.assertEqual([["create", "create"]], [sent.kinds for _, sent in self.node.landed])
        self.assertEqual(
            [("buy", "10000000"), ("sell", "12000000")],
            [(message.order_type, message.amount) for message in self.node.landed[0][1].messages],
        )
        self.assertEqual([second], list(self._failure_messages()))
        self.assertIn(
            f"buy not sent: order {first} already rests there and the chain would merge them",
            self._failure_messages()[second],
        )
        await self._run_until(lambda: len(self._exchange_id(first) or "") == 24, "not rested")
        self._assert_rests_as_sent(first)
        self._assert_rests_as_sent(ask)

        # Resting with its chain id, the first order still holds the price.
        third = self.exchange.buy("BZE-USDC", Decimal("13"), OrderType.LIMIT, Decimal("0.0003"))
        await self._settle()

        self.assertEqual(1, len(self.node.landed))
        self.assertIn(third, self._failure_messages())
        self.assertEqual(OrderState.OPEN, self._state(first))

    async def test_two_creates_at_one_price_in_one_explicit_batch_send_only_the_first(self):
        created = self.exchange.batch_order_create([
            self._limit_order("BZE-USDC", True, "10", "0.0003"), self._limit_order("BZE-USDC", True, "11", "0.0003"),
        ])
        await self._settle()

        self.assertEqual([["create"]], [sent.kinds for _, sent in self.node.landed])
        self.assertEqual(1, len(self._failure_messages()))
        sent_id = next(order.client_order_id for order in created if order.client_order_id not in self._failure_messages())
        await self._run_until(lambda: len(self._exchange_id(sent_id) or "") == 24, "not rested")
        self._assert_rests_as_sent(sent_id)

    async def test_a_create_at_the_price_of_an_order_whose_cancel_is_in_the_same_batch_is_sent(self):
        await self._restore_resting([self._resting("OID-OLD", "BZE-USDC", "000000000000000006810012", "12000000", "0.0006")])

        self.exchange.cancel("BZE-USDC", "OID-OLD")
        await self._settle()
        replacement = self.exchange.sell("BZE-USDC", Decimal("13"), OrderType.LIMIT, Decimal("0.0006"))
        await self._settle()
        self.windows[0].set_result(None)
        await self._settle()

        self.assertEqual({}, self._failure_messages())
        self.assertEqual([["cancel", "create"]], [sent.kinds for _, sent in self.node.landed])
        await self._run_until(lambda: "OID-OLD" in self._event_ids(MarketEvent.OrderCancelled), "not cancelled")
        await self._run_until(lambda: len(self._exchange_id(replacement) or "") == 24, "not rested")
        self._assert_rests_as_sent(replacement)

    async def test_a_create_at_the_price_of_an_order_whose_cancel_tx_is_not_settled_yet_is_sent(self):
        await self._restore_resting([self._resting("OID-OLD", "BZE-USDC", "000000000000000006810013", "12000000", "0.0006")])
        # The cancel tx is broadcast, but its result cannot be read yet.
        self.node.block_gate = asyncio.get_event_loop().create_future()
        self.exchange.cancel("BZE-USDC", "OID-OLD")
        await self._settle()
        self.windows[0].set_result(None)
        await self._settle()
        self.assertEqual([["cancel"]], [sent.kinds for _, sent in self.node.landed])

        replacement = self.exchange.sell("BZE-USDC", Decimal("13"), OrderType.LIMIT, Decimal("0.0006"))
        await self._settle()
        self.windows[1].set_result(None)
        await self._settle()

        self.assertEqual({}, self._failure_messages())
        self.assertEqual([["cancel"], ["create"]], [sent.kinds for _, sent in self.node.landed])
        self.node.block_gate.set_result(None)
        await self._run_until(lambda: "OID-OLD" in self._event_ids(MarketEvent.OrderCancelled), "not cancelled")
        await self._run_until(lambda: len(self._exchange_id(replacement) or "") == 24, "not rested")
        self._assert_rests_as_sent(replacement)

    async def test_a_create_at_the_price_of_an_order_whose_cancel_batch_is_being_sent_is_sent(self):
        await self._restore_resting([self._resting("OID-OLD", "BZE-USDC", "000000000000000006810014", "12000000", "0.0006")])
        # The batch with the cancel is taken from the queue and waits in its simulation.
        self.node.simulate_gate = asyncio.get_event_loop().create_future()
        self.exchange.cancel("BZE-USDC", "OID-OLD")
        await self._settle()
        self.windows[0].set_result(None)
        await self._settle()
        self.assertEqual((1, []), (len(self.node.simulated), self.node.landed))

        replacement = self.exchange.sell("BZE-USDC", Decimal("13"), OrderType.LIMIT, Decimal("0.0006"))
        await self._settle()
        self.assertEqual({}, self._failure_messages())

        self.node.simulate_gate.set_result(None)
        await self._settle()

        # The create waited for the batch being sent and went out right after it, in the next tx.
        self.assertEqual([["cancel"], ["create"]], [sent.kinds for _, sent in self.node.landed])
        self.assertEqual({}, self._failure_messages())
        await self._run_until(lambda: "OID-OLD" in self._event_ids(MarketEvent.OrderCancelled), "not cancelled")
        await self._run_until(lambda: len(self._exchange_id(replacement) or "") == 24, "not rested")
        self._assert_rests_as_sent(replacement)

    async def test_orders_an_explicit_batch_never_submits_do_not_hold_back_its_tx(self):
        resting = self._resting("OID-OLD", "BZE-USDC", "000000000000000006810010", "12000000", "0.0006")
        unsaved = InFlightOrder(
            client_order_id="OID-UNSAVED", trading_pair="BZE-USDC", order_type=OrderType.LIMIT, trade_type=TradeType.BUY,
            amount=Decimal("5"), price=Decimal("0.0002"), creation_timestamp=1.0, exchange_order_id="AA" * 32,
            initial_state=OrderState.OPEN,
        )
        self._restore([unsaved], {"last_processed_height": H, "creates": {
            "OID-UNSAVED": {"client_order_id": "OID-UNSAVED", "tx_hash": "AA" * 32, "msg_index": 0},
        }, "cancels": {}})
        await self._restore_resting([resting])

        # The cancel of an order the chain has not saved yet is deferred, and a dust order is refused before signing.
        self.exchange.batch_order_cancel([
            LimitOrder("OID-OLD", "BZE-USDC", False, "BZE", "USDC", Decimal("0.0006"), Decimal("12")),
            LimitOrder("OID-UNSAVED", "BZE-USDC", True, "BZE", "USDC", Decimal("0.0002"), Decimal("5")),
        ])
        created = self.exchange.batch_order_create([
            self._limit_order("BZE-USDC", True, "10", "0.0003"), self._limit_order("BZE-USDC", True, "0.0000001", "0.0003"),
        ])
        await self._settle()

        self.assertEqual([["cancel", "create"]], [sent.kinds for _, sent in self.node.landed])
        self.assertEqual("000000000000000006810010", self.node.landed[0][1].messages[0].order_id)
        self.assertEqual(OrderState.FAILED, self.exchange._order_tracker.all_orders[created[1].client_order_id].current_state)

    # --- failures ---

    async def test_batch_refused_for_a_halted_market_is_resent_without_that_markets_orders(self):
        # Cancels stay possible on a halted market; only its creates make the chain refuse the tx.
        resting = self._resting("OID-TKN", "TKN-BZE", "000000000000000006810020", "803126", "229")
        await self._restore_resting([resting])
        self.node.refuse_simulation = lambda sent: TKN_HALTED_REFUSAL if any(
            message.market_id == TKN_BZE and message.kind == "create" for message in sent.messages
        ) else None
        self.exchange.batch_order_cancel([LimitOrder("OID-TKN", "TKN-BZE", False, "TKN", "BZE", Decimal("229"), Decimal("0.803126"))])
        created = self.exchange.batch_order_create([
            self._limit_order("BZE-USDC", True, "10", "0.0003"),
            self._limit_order("BZE-USDC", False, "11", "0.0007"),
            self._limit_order("TKN-BZE", True, "0.38125", "133"),
            self._limit_order("TKN-BZE", False, "0.947706", "230"),
        ])
        await self._settle()

        # The batch, then the batch without the halted market's orders; nothing was sent alone.
        self.assertEqual([5, 3], [len(sent.messages) for sent in self.node.simulated])
        self.assertEqual(
            [[("cancel", TKN_BZE), ("create", BZE_USDC), ("create", BZE_USDC)]],
            [[(m.kind, m.market_id) for m in sent.messages] for _, sent in self.node.landed],
        )
        await self._run_until(lambda: "OID-TKN" in self._event_ids(MarketEvent.OrderCancelled), "not cancelled")
        failures = self._failure_messages()
        self.assertEqual({created[2].client_order_id, created[3].client_order_id}, set(failures))
        self.assertTrue(all("is halted: denom is halted" in message for message in failures.values()))
        await self._run_until(
            lambda: all(len(self._exchange_id(order.client_order_id) or "") == 24 for order in created[:2]), "not rested"
        )
        for order in created[:2]:
            self._assert_rests_as_sent(order.client_order_id)
        # The market stays halted: a new order on it is refused before signing.
        refused = self.exchange.sell("TKN-BZE", Decimal("0.5"), OrderType.LIMIT, Decimal("231"))
        await self._settle()
        self.assertIn("is halted", self._failure_messages()[refused])
        self.assertEqual(2, len(self.node.simulated))

    async def test_resent_batch_refused_again_is_sent_alone_and_logs_the_second_refusal(self):
        amount_refusal = "failed to execute message; message index: 1: amount should be bigger than: 50000000: invalid order amount"

        def refuse(sent: SentTx) -> Optional[str]:
            if any(message.market_id == TKN_BZE for message in sent.messages):
                return TKN_HALTED_REFUSAL
            return amount_refusal if any(message.amount == "11000000" for message in sent.messages) else None

        self.node.refuse_simulation = refuse
        created = self.exchange.batch_order_create(self._ladder(2) + [self._limit_order("TKN-BZE", True, "0.38125", "133")])
        await self._settle()

        self.assertEqual([3, 2, 1, 1], [len(sent.messages) for sent in self.node.simulated])
        self.assertEqual([f"hbot:{created[0].client_order_id}"], [sent.memo for _, sent in self.node.landed])
        self.assertTrue(self._logged(logging.WARNING, f"Beezee batch of 2 messages was refused in simulation ({amount_refusal})"))
        self.assertFalse(self._logged(logging.WARNING, f"refused in simulation ({TKN_HALTED_REFUSAL})"))
        self.assertEqual({created[1].client_order_id, created[2].client_order_id}, set(self._failure_messages()))

    async def test_batch_refused_for_another_reason_sends_each_order_alone_and_fails_only_the_bad_one(self):
        refusal = "failed to execute message; message index: 1: amount should be bigger than: 50000000: invalid order amount"
        self.node.refuse_simulation = (
            lambda sent: refusal if any(message.amount == "11000000" for message in sent.messages) else None
        )
        created = self.exchange.batch_order_create(self._ladder(3))
        await self._settle()

        self.assertEqual([3, 1, 1, 1], [len(sent.messages) for sent in self.node.simulated])
        self.assertEqual(
            [f"hbot:{created[0].client_order_id}", f"hbot:{created[2].client_order_id}"],
            [sent.memo for _, sent in self.node.landed],
        )
        self.assertEqual({created[1].client_order_id: f"Beezee order create failed: {refusal}"}, self._failure_messages())
        await self._run_until(
            lambda: all(len(self._exchange_id(created[index].client_order_id) or "") == 24 for index in (0, 2)), "not rested"
        )
        for index in (0, 2):
            self._assert_rests_as_sent(created[index].client_order_id)

    async def test_sequence_mismatch_at_broadcast_retries_the_whole_batch_once(self):
        self.node.check_tx_answers = [(32, "account sequence mismatch, expected 4, got 3: incorrect account sequence")]
        created = self.exchange.batch_order_create(self._ladder(4))
        await self._settle()

        self.assertEqual([4, 4], [len(sent.messages) for sent in self.node.broadcast])
        # The retry was signed again with the sequence read back from the node.
        self.assertEqual([3, 4], [sent.sequence for sent in self.node.broadcast])
        self.assertEqual(1, len(self.node.landed))
        self.assertEqual({}, self._failure_messages())
        await self._run_until(
            lambda: all(len(self._exchange_id(order.client_order_id) or "") == 24 for order in created), "not rested"
        )
        for order in created:
            self._assert_rests_as_sent(order.client_order_id)

    async def test_a_second_sequence_mismatch_fails_the_batch_without_sending_orders_alone(self):
        mismatch = "account sequence mismatch, expected 4, got 3: incorrect account sequence"
        self.node.check_tx_answers = [(32, mismatch), (32, mismatch)]
        created = self.exchange.batch_order_create(self._ladder(3))
        await self._settle()

        self.assertEqual([3, 3], [len(sent.messages) for sent in self.node.broadcast])
        self.assertEqual([], self.node.landed)
        self.assertEqual(
            {order.client_order_id: f"Beezee order create failed: {mismatch}" for order in created}, self._failure_messages()
        )

    # --- cancels of orders whose create is not on chain yet ---

    async def test_cancel_of_a_create_waiting_for_its_window_sends_nothing_and_cancels_the_order(self):
        kept = self.exchange.buy("BZE-USDC", Decimal("10"), OrderType.LIMIT, Decimal("0.0003"))
        dropped = self.exchange.sell("BZE-USDC", Decimal("11"), OrderType.LIMIT, Decimal("0.0007"))
        await self._settle()

        self.exchange.cancel("BZE-USDC", dropped)
        await self._settle()
        self.windows[0].set_result(None)
        await self._settle()

        self.assertEqual([[("create", "buy")]], [[(m.kind, m.order_type) for m in sent.messages] for sent in self.node.simulated])
        self.assertEqual([dropped], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual({}, self._failure_messages())
        self.assertEqual(OrderState.CANCELED, self.exchange._order_tracker.all_orders[dropped].current_state)
        await self._run_until(lambda: len(self._exchange_id(kept) or "") == 24, "not rested")
        self._assert_rests_as_sent(kept)

    async def test_cancel_all_at_stop_with_creates_in_the_window_sends_nothing(self):
        # The strategy stop: cancel_all while the refresh's creates still wait for their window.
        orders = [
            self.exchange.buy("BZE-USDC", Decimal(10 + index), OrderType.LIMIT, Decimal("0.0003") - Decimal(index) / 100000)
            for index in range(4)
        ]
        await self._settle()

        results = await self.exchange.cancel_all(timeout_seconds=1)
        for window in self.windows:
            if not window.done():
                window.set_result(None)
        await self._settle()

        self.assertEqual(sorted((order, True) for order in orders), sorted((r.order_id, r.success) for r in results))
        self.assertEqual(([], []), (self.node.simulated, self.node.broadcast))
        self.assertEqual(sorted(orders), sorted(self._event_ids(MarketEvent.OrderCancelled)))
        self.assertEqual({}, self._failure_messages())

    async def test_cancel_all_while_a_create_is_broadcast_waits_for_its_id_and_cancels_it(self):
        # The stop: cancel_all right after a refresh tx was broadcast, before its block is read.
        self.node.check_tx_gate = asyncio.get_event_loop().create_future()
        created = self.exchange.batch_order_create(self._ladder(2))
        await self._run_until(lambda: len(self.node.broadcast) == 1, "the batch was not broadcast")

        cancel_all = asyncio.ensure_future(self.exchange.cancel_all(timeout_seconds=5))
        await self._settle()
        self.assertFalse(cancel_all.done(), "cancel_all gave up before the orders had their ids")
        self.node.check_tx_gate.set_result(None)
        self.node.check_tx_gate = None
        await self._run_until(lambda: self.windows and not self.windows[-1].done(), "the cancels were not queued")
        self.windows[-1].set_result(None)
        results = await cancel_all

        self.assertEqual(
            sorted((order.client_order_id, True) for order in created), sorted((r.order_id, r.success) for r in results)
        )
        # One cancel tx for both chain ids, sent before cancel_all returned; no wait ran into its timeout.
        self.assertEqual(2, len(self.node.landed))
        self.assertEqual(
            sorted([f"{6820000:024d}", f"{6820001:024d}"]), sorted(m.order_id for m in self.node.landed[1][1].messages)
        )
        self.assertTrue(self.id_waits and all(gate.cancelled() for gate in self.id_waits))
        await self._run_until(
            lambda: sorted(self._event_ids(MarketEvent.OrderCancelled)) == sorted(o.client_order_id for o in created),
            "not cancelled",
        )

    async def test_cancel_that_got_its_id_while_waiting_is_sent_once_even_if_a_poll_runs_mid_send(self):
        self.node.check_tx_gate = asyncio.get_event_loop().create_future()
        created = self.exchange.batch_order_create(self._ladder(1))
        await self._run_until(lambda: len(self.node.broadcast) == 1, "the batch was not broadcast")
        self.exchange.cancel("BZE-USDC", created[0].client_order_id)
        await self._run_until(lambda: self.id_waits, "the cancel did not wait for the order id")
        self.node.check_tx_gate.set_result(None)
        await self._run_until(lambda: self.windows and not self.windows[-1].done(), "the cancel was not queued")

        # The cancel's own tx is being broadcast when the next status poll runs.
        self.node.check_tx_gate = asyncio.get_event_loop().create_future()
        self.windows[-1].set_result(None)
        await self._run_until(lambda: len(self.node.broadcast) == 2, "the cancel was not broadcast")
        await self._status_update()
        await self._settle()
        self.node.check_tx_gate.set_result(None)
        self.node.check_tx_gate = None
        for _ in range(3):
            await self._settle()
            for window in self.windows:
                if not window.done():
                    window.set_result(None)

        cancels = [m.order_id for sent in self.node.broadcast for m in sent.messages if m.kind == "cancel"]
        self.assertEqual([f"{6820000:024d}"], cancels)
        await self._run_until(lambda: created[0].client_order_id in self._event_ids(MarketEvent.OrderCancelled), "not cancelled")

    async def test_cancel_of_an_order_whose_broadcast_is_refused_ends_without_waiting_out_its_timeout(self):
        self.node.check_tx_gate = asyncio.get_event_loop().create_future()
        self.node.check_tx_answers = [(13, "insufficient fee")]
        created = self.exchange.batch_order_create(self._ladder(1))
        await self._run_until(lambda: len(self.node.broadcast) == 1, "the batch was not broadcast")

        cancel_all = asyncio.ensure_future(self.exchange.cancel_all(timeout_seconds=5))
        await self._settle()
        self.node.check_tx_gate.set_result(None)
        self.node.check_tx_gate = None
        results = await cancel_all

        # The create failed while the cancel waited: nothing to cancel, nothing sent, no wait left behind.
        self.assertEqual([(created[0].client_order_id, False)], [(r.order_id, r.success) for r in results])
        self.assertEqual(([], 1), (self.node.landed, len(self.node.broadcast)))
        self.assertIn(created[0].client_order_id, self._failure_messages())
        self.assertTrue(self.id_waits and all(gate.cancelled() for gate in self.id_waits))

    async def test_cancel_whose_wait_for_the_id_times_out_is_sent_once_the_order_has_its_id(self):
        self.node.check_tx_gate = asyncio.get_event_loop().create_future()
        created = self.exchange.batch_order_create(self._ladder(2))
        await self._run_until(lambda: len(self.node.broadcast) == 1, "the batch was not broadcast")

        # Too late to drop the create, and the chain has not saved the order within the wait: the cancel is deferred.
        self.exchange.cancel("BZE-USDC", created[1].client_order_id)
        await self._run_until(lambda: self.id_waits, "the cancel did not wait for the order id")
        self.id_waits[0].set_result(None)
        await self._settle()
        self.assertEqual(1, len(self.node.broadcast))
        self.node.check_tx_gate.set_result(None)
        self.node.check_tx_gate = None
        await self._settle()

        # The cancel goes into the next batch, like any other.
        await self._run_until(lambda: self.windows and not self.windows[-1].done(), "the deferred cancel was not queued")
        self.windows[-1].set_result(None)
        await self._run_until(lambda: len(self.node.landed) == 2, "the deferred cancel was not sent")
        # The node saves the batch's creates as 6820000 and 6820001, in message order.
        self.assertEqual([("cancel", f"{6820001:024d}")], [(m.kind, m.order_id) for m in self.node.landed[1][1].messages])
        await self._run_until(
            lambda: created[1].client_order_id in self._event_ids(MarketEvent.OrderCancelled), "not cancelled"
        )
        self.assertEqual([created[1].client_order_id], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual({}, self._failure_messages())
        self._assert_rests_as_sent(created[0].client_order_id)

    async def test_stopping_while_a_deferred_cancel_waits_for_its_window_ends_it_quietly(self):
        self.node.check_tx_gate = asyncio.get_event_loop().create_future()
        created = self.exchange.batch_order_create(self._ladder(1))
        await self._run_until(lambda: len(self.node.broadcast) == 1, "the batch was not broadcast")
        self.exchange.cancel("BZE-USDC", created[0].client_order_id)
        await self._run_until(lambda: self.id_waits, "the cancel did not wait for the order id")
        self.id_waits[0].set_result(None)
        await self._settle()
        self.node.check_tx_gate.set_result(None)
        self.node.check_tx_gate = None
        await self._run_until(lambda: self.windows and not self.windows[-1].done(), "the deferred cancel was not queued")

        await self.exchange.stop_network()
        await self._settle()

        self.assertEqual(1, len(self.node.landed))
        self.assertFalse(self._logged(logging.ERROR, "Failed to cancel order"))

    async def test_single_send_fallback_skips_a_create_cancelled_while_its_batch_was_simulated(self):
        refusal = "failed to execute message; message index: 1: amount should be bigger than: 50000000: invalid order amount"
        self.node.refuse_simulation = (
            lambda sent: refusal if any(message.amount == "11000000" for message in sent.messages) else None
        )
        self.node.simulate_gate = asyncio.get_event_loop().create_future()
        created = self.exchange.batch_order_create(self._ladder(3))
        await self._run_until(lambda: len(self.node.simulated) == 1, "the batch was not simulated")

        self.exchange.cancel("BZE-USDC", created[0].client_order_id)
        await self._settle()
        self.node.simulate_gate.set_result(None)
        self.node.simulate_gate = None
        await self._settle()

        self.assertEqual([f"hbot:{created[2].client_order_id}"], [sent.memo for _, sent in self.node.landed])
        self.assertEqual([3, 1, 1], [len(sent.messages) for sent in self.node.simulated])
        self.assertEqual([created[0].client_order_id], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual({created[1].client_order_id}, set(self._failure_messages()))

    async def test_stopping_while_a_batch_is_broadcast_keeps_following_its_orders(self):
        # The network check failing (or a reconnect) stops the network while the node already has the tx.
        self.node.check_tx_gate = asyncio.get_event_loop().create_future()
        created = self.exchange.batch_order_create(self._ladder(2))
        await self._run_until(lambda: len(self.node.broadcast) == 1, "the batch was not broadcast")

        await self.exchange.stop_network()
        self.node.check_tx_gate.set_result(None)
        await self._settle()

        self.assertEqual(1, len(self.node.landed))
        self.assertEqual({}, self._failure_messages())
        await self._run_until(
            lambda: all(len(self._exchange_id(order.client_order_id) or "") == 24 for order in created), "not rested"
        )
        for order in created:
            self._assert_rests_as_sent(order.client_order_id)

    async def test_stopping_with_a_batch_waiting_for_its_window_fails_its_orders_and_sends_nothing(self):
        order_id = self.exchange.buy("BZE-USDC", Decimal("10"), OrderType.LIMIT, Decimal("0.0003"))
        await self._settle()
        self.assertEqual(1, len(self.windows))

        await self.exchange.stop_network()
        await self._settle()

        self.assertEqual([], self.node.broadcast)
        self.assertIn(order_id, self._failure_messages())

    # --- cancels of orders already gone from the book (tradebin 4008) ---

    def _cancel_orders(self, orders: List[InFlightOrder]) -> List[LimitOrder]:
        return [LimitOrder(order.client_order_id, "BZE-USDC", False, "BZE", "USDC", order.price, order.amount) for order in orders]

    async def test_a_cancel_refused_because_its_order_filled_ends_the_order_filled(self):
        await self._restore_resting([self._resting("OID-GONE", "BZE-USDC", oid(6810030), "12000000", "0.0006")])
        # Another account takes the whole order in a block the connector has not read yet.
        del self.node.resting[oid(6810030)]
        self.node.add_block([
            executed(oid(6810030), oid(6830030), "sell", "12000000", "0.0006", maker=ADDRESS, taker=OTHER_ADDRESS),
        ])

        self.exchange.cancel("BZE-USDC", "OID-GONE")
        await self._settle()
        self.windows[-1].set_result(None)
        await self._run_until(lambda: "OID-GONE" in self._event_ids(MarketEvent.SellOrderCompleted), "the order did not end filled")
        await self._settle()

        self.assertEqual([1], [len(sent.messages) for sent in self.node.simulated])
        self.assertEqual([], self.node.landed)
        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual({}, self._failure_messages())
        self._assert_fills([(Decimal("12"), Decimal("0.0006"), MAKER_FEE)])

    async def test_a_cancel_refused_because_its_order_is_gone_settles_nothing_while_the_blocks_cannot_be_read(self):
        await self._restore_resting([self._resting("OID-GONE", "BZE-USDC", oid(6810031), "12000000", "0.0006")])
        del self.node.resting[oid(6810031)]
        self.node.add_block([
            executed(oid(6810031), oid(6830031), "sell", "12000000", "0.0006", maker=ADDRESS, taker=OTHER_ADDRESS),
        ])
        self.node.fail_block_reads = True

        self.exchange.cancel("BZE-USDC", "OID-GONE")
        await self._settle()
        self.windows[-1].set_result(None)
        await self._run_until(lambda: self._logged(logging.WARNING, "Leaving it as it is for now"), "the refusal was not handled")
        await self._settle()

        # Its fill is still unread, so it is neither closed as cancelled nor as filled.
        self.assertEqual(OrderState.OPEN, self._state("OID-GONE"))
        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))
        self.assertEqual([], self._event_ids(MarketEvent.SellOrderCompleted))
        self.assertEqual([], self.node.landed)

    async def test_a_batch_refused_for_a_gone_order_sends_the_other_cancels_in_one_tx(self):
        orders = [
            self._resting(f"OID-{index}", "BZE-USDC", oid(6810040 + index), str(10000000 + index), "0.0006")
            for index in range(3)
        ]
        await self._restore_resting(orders)
        # Cancelled from the dapp meanwhile.
        del self.node.resting[oid(6810041)]

        self.exchange.batch_order_cancel(self._cancel_orders(orders))
        await self._settle()

        self.assertEqual([3, 2], [len(sent.messages) for sent in self.node.simulated])
        self.assertEqual([[oid(6810040), oid(6810042)]], [[m.order_id for m in sent.messages] for _, sent in self.node.landed])
        await self._run_until(
            lambda: {"OID-0", "OID-1", "OID-2"} <= set(self._event_ids(MarketEvent.OrderCancelled)), "not cancelled"
        )
        self.assertEqual({}, self._failure_messages())
        self.assertTrue(self._logged(
            logging.INFO, f"Beezee cancel of order OID-1 refused: order {oid(6810041)} is no longer on the book"
        ))

    async def test_a_batch_tx_failed_for_a_gone_order_fails_its_creates_and_reopens_the_other_cancelled_orders(self):
        orders = [
            self._resting("OID-A", "BZE-USDC", oid(6810050), "10000000", "0.0006"),
            self._resting("OID-B", "BZE-USDC", oid(6810051), "11000000", "0.0007"),
        ]
        await self._restore_resting(orders)

        def filled_meanwhile(sent: SentTx) -> Optional[Tuple[int, str, str]]:
            # Another account takes OID-A in full between the simulation and the tx: the whole tx is reverted.
            del self.node.resting[oid(6810050)]
            self.node.add_block([
                executed(oid(6810050), oid(6830050), "sell", "10000000", "0.0006", maker=ADDRESS, taker=OTHER_ADDRESS),
            ])
            self.node.fail_delivery = lambda later: None
            return 4008, "tradebin", "failed to execute message; message index: 0: order not found"

        self.node.fail_delivery = filled_meanwhile
        created = self.exchange.batch_order_create([self._limit_order("BZE-USDC", True, "10", "0.0003")])
        self.exchange.batch_order_cancel(self._cancel_orders(orders))
        await self._settle()

        self.assertEqual([["cancel", "cancel", "create"]], [sent.kinds for _, sent in self.node.landed])
        await self._run_until(lambda: "OID-A" in self._event_ids(MarketEvent.SellOrderCompleted), "OID-A did not end filled")
        await self._run_until(lambda: created[0].client_order_id in self._failure_messages(), "the create did not fail")
        await self._run_until(lambda: self._logged(logging.WARNING, "The order stays open. client_order_id=OID-B"), "OID-B not reopened")
        await self._settle()

        self.assertEqual(OrderState.OPEN, self._state("OID-B"))
        self.assertEqual([], self._event_ids(MarketEvent.OrderCancelled))
        self._assert_fills([(Decimal("10"), Decimal("0.0006"), MAKER_FEE)])


class BeezeeMaxMessagesPerTxTests(BeezeeBatchingTestCase):
    config_overrides = {"batch_window_ms": WINDOW_MS, "max_messages_per_tx": 3}

    async def test_max_messages_per_tx_splits_a_batch_into_txs_in_order(self):
        created = self.exchange.batch_order_create(self._ladder(7))
        await self._settle()

        self.assertEqual([3, 3, 1], [len(sent.messages) for _, sent in self.node.landed])
        # Consecutive sequences, one per tx, and the orders in their submission order.
        self.assertEqual([3, 4, 5], [sent.sequence for _, sent in self.node.landed])
        self.assertEqual(
            [Decimal(order.price) for order in created],
            [Decimal(message.price) for _, sent in self.node.landed for message in sent.messages],
        )
        await self._run_until(
            lambda: all(len(self._exchange_id(order.client_order_id) or "") == 24 for order in created), "not rested"
        )
        for order in created:
            self._assert_rests_as_sent(order.client_order_id)

    async def test_single_calls_filling_a_tx_send_it_without_waiting_for_the_window(self):
        orders = [
            self.exchange.buy("BZE-USDC", Decimal(10 + index), OrderType.LIMIT, Decimal("0.0003") - Decimal(index) / 100000)
            for index in range(4)
        ]
        await self._settle()

        self.assertEqual([3], [len(sent.messages) for _, sent in self.node.landed])
        self.assertTrue(self.windows and not any(window.done() for window in self.windows))
        self.windows[-1].set_result(None)
        await self._settle()

        self.assertEqual([3, 1], [len(sent.messages) for _, sent in self.node.landed])
        await self._run_until(lambda: all(len(self._exchange_id(order) or "") == 24 for order in orders), "not rested")
        for order in orders:
            self._assert_rests_as_sent(order)


# The fake node simulates 80000 gas per message; with gas adjustment 1.3:
CREATE_GAS = 104000
# Every tx's gas limit also covers the fee deduction, which the zero-fee simulation skips.
FEE_DEDUCTION_GAS = 30000


class BeezeeBatchGasTests(BeezeeBatchingTestCase):
    async def test_a_create_pays_its_simulated_gas_whatever_else_waits_for_a_block(self):
        # Chain v8.3.0 has no order queue: messages of the account still waiting for a block add nothing.
        self.node.block_gate = asyncio.get_event_loop().create_future()
        for price in ("0.0003", "0.0002"):
            self.exchange.buy("BZE-USDC", Decimal("10"), OrderType.LIMIT, Decimal(price))
            await self._settle()
            self.windows[-1].set_result(None)
            await self._settle()

        self.assertEqual([CREATE_GAS + FEE_DEDUCTION_GAS] * 2, [sent.gas_limit for _, sent in self.node.landed])
        self.node.block_gate.set_result(None)
