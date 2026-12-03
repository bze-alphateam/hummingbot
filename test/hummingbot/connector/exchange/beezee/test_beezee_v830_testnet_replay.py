"""Replays of real chain v8.3.0 txs and blocks, recorded on testnet `bzetestnet-3` (8.3.0-rc1) by the BZE-300 run.

The fixtures (fixtures/*_v830_testnet.json) are the node's own answers: REST `/cosmos/tx/v1beta1/txs/{hash}`, RPC
`/block_results` and one REST `/cosmos/tx/v1beta1/simulate` refusal. They hold addresses and tx hashes only, no keys.
Each test settles them through the same restore + tx lookup + block paths as the synthetic v8.3.0 fixtures of
test_beezee_order_tracking.py. The traded account is the recorded order owner, run in delegated mode with the bot key of
test_beezee_delegated.py (wallet and delegated mode track orders the same way, and a fixture's account cannot be signed
for here).

Every tx answer is recorded. Three tests have no recorded block for their tx's height and mock that block as one tx
holding the tx's own recorded events (`block_results(height, tradebin_events(response))`): the create refunded with
`below_min_amount`, the delegated cancel batch and the fill + swap. The block only shows that the connector books
nothing twice from it; the outcome comes from the recorded tx.
"""
import logging
import re
from decimal import Decimal
from test.hummingbot.connector.exchange.beezee.test_beezee_delegated import BOT_ADDRESS, BOT_MNEMONIC, valid_grants
from test.hummingbot.connector.exchange.beezee.test_beezee_order_tracking import (
    MAKER_FEE,
    REST_URL,
    TAKER_FEE,
    BeezeeChainTestCase,
    amended,
    block_results,
    canceled,
    executed,
    load_fixture,
    oid,
    refunded,
    saved,
)
from typing import Any, Dict, List, Optional, Tuple

from aioresponses import CallbackResult
from yarl import URL

from hummingbot.connector.exchange.beezee import beezee_constants as CONSTANTS
from hummingbot.connector.exchange.beezee.beezee_amm import BeezeeSwapRequest
from hummingbot.connector.exchange.beezee.beezee_api_data_source import BeezeeTxRefusedError
from hummingbot.connector.exchange.beezee.beezee_utils import BeezeeDelegatedMnemonicAccountMode
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState
from hummingbot.core.event.events import MarketEvent

# The run's wallets: A traded in wallet mode, B was the counterparty and, in delegated mode, the granter.
WALLET_A = "bze1v5ragdqeywf3ewcv4yjhkc2xhamwdhzdewlvmq"
WALLET_B = "bze1v8ejl7ewu5fctlljcqcren372ce3swaz9n9ywh"
# Another testnet account whose bid the arbitrage took.
OTHER_MAKER = "bze1z3mkcr2jz424w6m49frgjmy9uhlrx69phqwg3l"
TUSDC = "factory/bze1z3mkcr2jz424w6m49frgjmy9uhlrx69phqwg3l/testusd"
MARKET = f"ubze/{TUSDC}"
PAIR = "BZE-TUSDC"
POOL_ID = f"{TUSDC}_ubze"
METADATA = {
    "ubze": {"symbol": "BZE", "display": "bze", "denom_units": [{"denom": "ubze", "exponent": 0}, {"denom": "bze", "exponent": 6}]},
    TUSDC: {"symbol": "TUSDC", "display": "tusdc", "denom_units": [{"denom": TUSDC, "exponent": 0}, {"denom": "tusdc", "exponent": 6}]},
}
# Both tokens have 6 decimals, so a chain price is the display price and 1,000,000 base units are one token.
UNIT = Decimal("1000000")


def tx_info(name: str) -> Tuple[Dict[str, Any], str, int]:
    """A recorded tx answer, its hash and its height."""
    response = load_fixture(name)
    return response, response["tx_response"]["txhash"], int(response["tx_response"]["height"])


def block_events(name: str) -> List[Dict[str, Any]]:
    """The tradebin events of every tx of a recorded block."""
    return [
        event for result in load_fixture(name)["result"]["txs_results"] or [] for event in result["events"]
        if event["type"].startswith("bze.tradebin.")
    ]


def tradebin_events(response: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [event for event in response["tx_response"]["events"] if event["type"].startswith("bze.tradebin.")]


def tx_messages(response: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The tx's messages, the inner ones of a MsgExec in their place."""
    messages = []
    for message in response["tx"]["body"]["messages"]:
        messages += message.get("msgs", [message])
    return messages


class BeezeeTestnetReplayTestCase(BeezeeChainTestCase):
    """The connector on the testnet market BZE/TUSDC, trading `account_address` through a bot key."""

    account_address = WALLET_A
    signer_address = BOT_ADDRESS
    markets = [{"base": "ubze", "quote": TUSDC}]
    metadata = METADATA
    denom_labels = {TUSDC: "TUSDC"}
    trading_pairs = [PAIR]

    def _account_type(self):
        return BeezeeDelegatedMnemonicAccountMode(mnemonic=BOT_MNEMONIC, granter_address=self.account_address)

    def _mock_chain_state(self):
        super()._mock_chain_state()
        self.mock_api.get(
            re.compile(rf"^{re.escape(REST_URL + CONSTANTS.AUTHZ_GRANTS_PATH_URL)}\?.*$"), repeat=True, payload=valid_grants()
        )
        self.mock_api.get(
            f"{REST_URL}{CONSTANTS.FEE_ALLOWANCE_PATH_URL}/{self.account_address}/{BOT_ADDRESS}", repeat=True,
            payload={"allowance": {"granter": self.account_address, "grantee": BOT_ADDRESS, "allowance": {
                "@type": "/cosmos.feegrant.v1beta1.BasicAllowance", "spend_limit": [], "expiration": None,
            }}},
        )

    def _mock_simulate(self):
        # Registered per test: the first matching mock answers.
        pass

    # --- helpers ---

    def _new_order(self, client_order_id: str, side: str, amount: Decimal, price: Decimal,
                   exchange_order_id: str) -> InFlightOrder:
        return InFlightOrder(
            client_order_id=client_order_id, trading_pair=PAIR, order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY if side == "buy" else TradeType.SELL, amount=amount, price=price,
            creation_timestamp=1.0, exchange_order_id=exchange_order_id, initial_state=OrderState.OPEN,
        )

    def _created_orders(self, response: Dict[str, Any], tx_hash: str) -> List[InFlightOrder]:
        """One order per MsgCreateOrder of the tx, as the connector tracks it while the tx is pending."""
        return [
            self._new_order(f"OID-{index}", message["order_type"], Decimal(message["amount"]) / UNIT,
                            Decimal(message["price"]), tx_hash)
            for index, message in enumerate(
                message for message in tx_messages(response) if message["@type"] == "/bze.tradebin.MsgCreateOrder"
            )
        ]

    @staticmethod
    def _pending(client_order_id: str, tx_hash: str, msg_index: int, fill_group: Optional[str] = None) -> Dict[str, Any]:
        pending = {"client_order_id": client_order_id, "tx_hash": tx_hash, "msg_index": msg_index}
        if fill_group is not None:
            pending["fill_group"] = fill_group
        return pending

    def _restore_pending_creates(self, orders: List[InFlightOrder], tx_hash: str, height: int,
                                 fills: Optional[Dict[str, str]] = None, resting: List[InFlightOrder] = (),
                                 cancels: Optional[Dict[str, Dict[str, Any]]] = None):
        fills = fills or {}
        state = {
            "last_processed_height": height - 1,
            "creates": {
                order.client_order_id: self._pending(order.client_order_id, tx_hash, index, fills.get(order.client_order_id))
                for index, order in enumerate(orders)
            },
            "cancels": cancels or {},
        }
        if fills:
            state["fills"] = fills
        self._restore(list(resting) + orders, state)

    def _fill_log(self) -> List[tuple]:
        return [
            (fill.order_id, fill.amount, fill.price, fill.trade_fee.flat_fees, fill.exchange_trade_id)
            for fill in self.events[MarketEvent.OrderFilled].event_log
        ]

    def _tracked(self, client_order_id: str) -> Optional[InFlightOrder]:
        return self.exchange._order_tracker.fetch_order(client_order_id)

    def _saved_state(self) -> Dict[str, Any]:
        return self.exchange.tracking_states[CONSTANTS.TRACKING_STATE_KEY]

    def _book(self, *order_ids: str):
        self._mock_user_orders(MARKET, list(order_ids), repeat=True)


class BeezeeTestnetRecordedEventTests(BeezeeTestnetReplayTestCase):
    """The synthetic event helpers build exactly what the chain emits."""

    def test_event_helpers_match_the_recorded_events(self):
        create_batch, _, _ = tx_info("tx_create_batch_v830_testnet.json")
        self.assertEqual(
            saved(oid(62391), "buy", "20000000", "0.9108000000", owner=WALLET_A, market_id=MARKET),
            tradebin_events(create_batch)[0],
        )
        cancel_batch, _, _ = tx_info("tx_cancel_batch_v830_testnet.json")
        self.assertEqual(
            canceled(oid(62391), "buy", "20000000", "0.9108000000", owner=WALLET_A, market_id=MARKET),
            tradebin_events(cancel_batch)[0],
        )
        self.assertEqual(
            [executed(oid(62405), oid(62407), "sell", "5000000", "0.9292000000", maker=WALLET_A, taker=WALLET_B,
                      market_id=MARKET)],
            block_events("block_results_maker_partial_fill_v830_testnet.json"),
        )
        self.assertEqual(
            [amended(oid(62414), oid(62412), "buy", "0.9050000000", "5000000", "25000000", owner=WALLET_A,
                     market_id=MARKET)],
            block_events("block_results_merge_outside_v830_testnet.json"),
        )
        fill, _, _ = tx_info("tx_fill_three_levels_v830_testnet.json")
        # A refund gives back the coin the order spent: the quote of a buy. Prices keep the string they were placed
        # with (bzed sent "0.94", the connector sends ten decimals).
        self.assertEqual([
            executed(oid(62415), oid(62417), "sell", "10000000", "0.94", maker=WALLET_B, taker=WALLET_A, market_id=MARKET),
            refunded(oid(62418), "buy", "5000000", "no_match", owner=WALLET_A, market_id=MARKET, refund=f"4710000{TUSDC}"),
            executed(oid(62416), oid(62419), "sell", "10000000", "0.945", maker=WALLET_B, taker=WALLET_A, market_id=MARKET),
            refunded(oid(62419), "buy", "5000000", "unfilled_remainder", owner=WALLET_A, market_id=MARKET,
                     refund=f"4725000{TUSDC}"),
        ], tradebin_events(fill))

    def test_msg_exec_events_carry_the_outer_msg_index_and_the_inner_authz_msg_index(self):
        # Chain v8.3.0 keeps the v8.2.0 shape: msg_index is the MsgExec's own index (0), authz_msg_index the inner
        # message's, set right before msg_index.
        response, _, _ = tx_info("tx_exec_create_batch_v830_testnet.json")
        self.assertEqual(
            [[("authz_msg_index", str(index)), ("msg_index", "0")] for index in range(4)],
            [[(a["key"], a["value"]) for a in event["attributes"][-2:]] for event in tradebin_events(response)],
        )
        self.assertEqual(
            [oid(62472 + index) for index in range(4)],
            [next(a["value"].strip('"') for a in event["attributes"] if a["key"] == "id") for event in tradebin_events(response)],
        )


class BeezeeTestnetWalletReplayTests(BeezeeTestnetReplayTestCase):
    """Txs and blocks of wallet A."""

    async def test_create_batch_rests_each_order_under_the_id_of_its_saved_event(self):
        response, tx_hash, height = tx_info("tx_create_batch_v830_testnet.json")
        orders = self._created_orders(response, tx_hash)
        self._restore_pending_creates(orders, tx_hash, height)
        self._mock_tx(tx_hash, response)
        self._set_height(height)
        self._mock_blocks({height: load_fixture("block_results_create_batch_v830_testnet.json")})

        await self._status_update()
        await self._run_until(
            lambda: [self._exchange_id(order.client_order_id) for order in orders] == [oid(62391 + i) for i in range(4)],
            "the creates did not get their ids",
        )
        await self._drain()

        self.assertEqual([OrderState.OPEN] * 4, [self._state(order.client_order_id) for order in orders])
        self.assertEqual([], self._fill_log())
        self.assertEqual([], self._event_ids(MarketEvent.OrderFailure))
        self.assertEqual({}, self._saved_state()["creates"])

    async def test_cancel_batch_cancels_each_of_its_orders(self):
        response, tx_hash, height = tx_info("tx_cancel_batch_v830_testnet.json")
        create_batch, create_tx, _ = tx_info("tx_create_batch_v830_testnet.json")
        orders = [
            self._new_order(order.client_order_id, order.trade_type.name.lower(), order.amount, order.price, oid(62391 + index))
            for index, order in enumerate(self._created_orders(create_batch, create_tx))
        ]
        self._restore(orders, {"last_processed_height": height - 1, "creates": {}, "cancels": {
            order.client_order_id: {"client_order_id": order.client_order_id, "tx_hash": tx_hash, "order_id": order.exchange_order_id}
            for order in orders
        }})
        self._mock_tx(tx_hash, response)
        self._set_height(height)
        self._mock_blocks({height: load_fixture("block_results_cancel_batch_v830_testnet.json")})
        # The book as read before the cancel tx: the orders still rest.
        self._book(*[order.exchange_order_id for order in orders])

        await self._status_update()
        await self._run_until(
            lambda: {order.client_order_id for order in orders} <= set(self._event_ids(MarketEvent.OrderCancelled)),
            "the cancels were not confirmed",
        )
        await self._drain()

        self.assertEqual([], self._fill_log())
        self.assertEqual({}, self._saved_state()["cancels"])

    async def test_maker_fills_of_another_account_are_booked_once_each_until_filled(self):
        partial_height, full_height = 4540003, 4540005
        order = self._new_order("OID-S", "sell", Decimal("20"), Decimal("0.9292"), oid(62405))
        self._restore([order], {"last_processed_height": partial_height - 1, "creates": {}, "cancels": {}})
        self._book(oid(62405))
        self._set_height(full_height)
        self._mock_blocks({
            partial_height: load_fixture("block_results_maker_partial_fill_v830_testnet.json"),
            partial_height + 1: block_results(partial_height + 1),
            full_height: load_fixture("block_results_maker_full_fill_v830_testnet.json"),
        })

        await self._status_update()
        await self._run_until(lambda: "OID-S" in self._event_ids(MarketEvent.SellOrderCompleted), "the order did not fill")
        await self._status_update()
        await self._drain()

        self.assertEqual([
            ("OID-S", Decimal("5"), Decimal("0.9292"), MAKER_FEE, f"{oid(62407)}-{oid(62405)}-maker"),
            ("OID-S", Decimal("15"), Decimal("0.9292"), [], f"{oid(62408)}-{oid(62405)}-maker"),
        ], self._fill_log())

    async def test_refresh_after_a_stale_cancel_books_the_fill_and_settles_the_rest_of_the_batch(self):
        # B filled OID-S in full at 4540022; the refresh's cancel of it was refused (4008) and the batch went out again
        # without it: the cancel of OID-B and two creates, in tx 5AC0... at 4540023.
        fill_height = 4540022
        response, tx_hash, height = tx_info("tx_refresh_after_stale_cancel_v830_testnet.json")
        resting = [
            self._new_order("OID-B", "buy", Decimal("20"), Decimal("0.91"), oid(62409)),
            self._new_order("OID-S", "sell", Decimal("20"), Decimal("0.93"), oid(62410)),
        ]
        creates = self._created_orders(response, tx_hash)
        self._restore_pending_creates(creates, tx_hash, fill_height, resting=resting, cancels={
            "OID-B": {"client_order_id": "OID-B", "tx_hash": tx_hash, "order_id": oid(62409)},
        })
        self._mock_tx(tx_hash, response)
        self._set_height(height)
        self._mock_blocks({
            fill_height: load_fixture("block_results_stale_cancel_fill_v830_testnet.json"),
            height: load_fixture("block_results_refresh_after_stale_cancel_v830_testnet.json"),
        })
        self._book(oid(62412), oid(62413))

        await self._status_update()
        await self._run_until(
            lambda: "OID-S" in self._event_ids(MarketEvent.SellOrderCompleted)
            and "OID-B" in self._event_ids(MarketEvent.OrderCancelled)
            and [self._exchange_id(order.client_order_id) for order in creates] == [oid(62412), oid(62413)],
            "the refresh was not settled",
        )
        await self._drain()

        self.assertEqual(
            [("OID-S", Decimal("20"), Decimal("0.93"), MAKER_FEE, f"{oid(62411)}-{oid(62410)}-maker")], self._fill_log()
        )
        self.assertEqual([OrderState.OPEN] * 2, [self._state(order.client_order_id) for order in creates])

    async def test_recorded_4008_simulation_refusal_is_an_order_not_found_refusal(self):
        # The REST simulation answer (HTTP 500) names neither the tradebin codespace nor the code 4008: only its text
        # tells the refusal apart.
        refusal = load_fixture("simulate_cancel_4008_v830_testnet.json")
        self.mock_api.post(f"{REST_URL}{CONSTANTS.SIMULATE_TX_PATH_URL}", status=500, payload=refusal)
        data_source = self.exchange._build_data_source()

        with self.assertRaises(BeezeeTxRefusedError) as raised:
            await data_source.simulate_gas([data_source.cancel_order_message(MARKET, "sell", oid(62413))], sequence=3)

        error = raised.exception
        self.assertEqual(("simulation", None, None), (error.stage, error.code, error.codespace))
        self.assertTrue(error.is_order_not_found)
        self.assertEqual(2, refusal["code"])
        self.assertIn("order not found", error.chain_message)

    async def test_create_merged_into_by_a_create_outside_the_bot_ends_canceled(self):
        height = 4540030
        order = self._new_order("OID-R", "buy", Decimal("20"), Decimal("0.905"), oid(62412))
        self._restore([order], {"last_processed_height": height - 1, "creates": {}, "cancels": {}})
        self._book(oid(62414))
        self._set_height(height)
        self._mock_blocks({height: load_fixture("block_results_merge_outside_v830_testnet.json")})

        await self._status_update()
        await self._run_until(lambda: "OID-R" in self._event_ids(MarketEvent.OrderCancelled), "the merge was not seen")

        self.assertEqual([], self._fill_log())
        self.assertTrue(self._logged(
            logging.WARNING,
            f"Beezee order OID-R ({oid(62412)}) was merged into order {oid(62414)} by a create outside the bot at height {height}",
        ))

    async def test_fill_of_three_levels_settles_a_fill_a_no_match_and_an_unfilled_remainder(self):
        response, tx_hash, height = tx_info("tx_fill_three_levels_v830_testnet.json")
        entries = [
            self._new_order("F1", "buy", Decimal("10"), Decimal("0.94"), tx_hash),
            self._new_order("F2", "buy", Decimal("5"), Decimal("0.942"), tx_hash),
            self._new_order("F3", "buy", Decimal("15"), Decimal("0.945"), tx_hash),
        ]
        self._restore_pending_creates(entries, tx_hash, height, fills={"F1": "F1", "F2": "F1", "F3": "F1"})
        self._mock_tx(tx_hash, response)
        self._set_height(height)
        self._mock_blocks({height: load_fixture("block_results_fill_three_levels_v830_testnet.json")})

        await self._status_update()
        await self._run_until(
            lambda: "F1" in self._event_ids(MarketEvent.BuyOrderCompleted)
            and {"F2", "F3"} <= set(self._event_ids(MarketEvent.OrderCancelled)),
            "the fill was not settled",
        )

        # The taker fee is paid once per message, on its first fill.
        self.assertEqual([
            ("F1", Decimal("10"), Decimal("0.94"), TAKER_FEE, f"{oid(62417)}-{oid(62415)}-taker"),
            ("F3", Decimal("10"), Decimal("0.945"), [], f"{oid(62419)}-{oid(62416)}-taker"),
        ], self._fill_log())
        self.assertEqual([oid(62417), oid(62418), oid(62419)], [self._tracked(f).exchange_order_id for f in ("F1", "F2", "F3")])
        self.assertTrue(self._logged(logging.INFO, "Beezee fill F2: the chain refunded 5000000 base units (no_match)"))
        self.assertTrue(self._logged(logging.INFO, "Beezee fill F3: the chain refunded 5000000 base units (unfilled_remainder)"))

    async def test_create_with_a_remainder_below_the_minimum_is_refunded_and_ends_canceled_with_its_taker_fill(self):
        response, tx_hash, height = tx_info("tx_create_below_min_v830_testnet.json")
        [order] = self._created_orders(response, tx_hash)
        self._restore_pending_creates([order], tx_hash, height)
        self._mock_tx(tx_hash, response)
        self._set_height(height)
        self._mock_blocks({height: block_results(height, tradebin_events(response))})

        await self._status_update()
        await self._run_until(lambda: order.client_order_id in self._event_ids(MarketEvent.OrderCancelled), "not settled")

        self.assertEqual(
            [(order.client_order_id, Decimal("196"), Decimal("0.95"), TAKER_FEE, f"{oid(62420)}-{oid(51849)}-taker")],
            self._fill_log(),
        )
        self.assertTrue(self._logged(logging.INFO, "the chain refunded 2 base units (below_min_amount)"))

    async def test_self_fill_in_one_batch_books_the_second_leg_as_taker(self):
        response, tx_hash, height = tx_info("tx_self_fill_v830_testnet.json")
        sell, buy = self._created_orders(response, tx_hash)
        self._restore_pending_creates([sell, buy], tx_hash, height)
        self._mock_tx(tx_hash, response)
        self._set_height(height)
        self._mock_blocks({height: load_fixture("block_results_self_fill_v830_testnet.json")})
        self._book()

        await self._status_update()
        await self._run_until(
            lambda: buy.client_order_id in self._event_ids(MarketEvent.BuyOrderCompleted)
            and sell.client_order_id in self._event_ids(MarketEvent.SellOrderCompleted),
            "the self-fill was not settled",
        )
        await self._drain()

        # The chain charged 1,000 ubze for the sell (msg_index 0) and 100,000 ubze for the buy (msg_index 1).
        self.assertEqual(sorted([
            (buy.client_order_id, Decimal("5"), Decimal("0.925"), TAKER_FEE, f"{oid(62461)}-{oid(62460)}-taker"),
            (sell.client_order_id, Decimal("5"), Decimal("0.925"), MAKER_FEE, f"{oid(62461)}-{oid(62460)}-maker"),
        ]), sorted(self._fill_log()))


class BeezeeTestnetDelegatedReplayTests(BeezeeTestnetReplayTestCase):
    """MsgExec txs of the bot key for granter B."""

    account_address = WALLET_B

    async def test_exec_create_batch_rests_each_order_under_the_id_of_its_saved_event(self):
        response, tx_hash, height = tx_info("tx_exec_create_batch_v830_testnet.json")
        orders = self._created_orders(response, tx_hash)
        self._restore_pending_creates(orders, tx_hash, height)
        self._mock_tx(tx_hash, response)
        self._set_height(height)
        self._mock_blocks({height: load_fixture("block_results_exec_create_batch_v830_testnet.json")})

        await self._status_update()
        await self._run_until(
            lambda: [self._exchange_id(order.client_order_id) for order in orders] == [oid(62472 + i) for i in range(4)],
            "the creates did not get their ids",
        )
        await self._drain()

        self.assertEqual([OrderState.OPEN] * 4, [self._state(order.client_order_id) for order in orders])
        self.assertEqual([], self._fill_log())

    async def test_maker_fill_of_the_granters_order_comes_from_the_block(self):
        height = 4540155
        order = self._new_order("OID-S", "sell", Decimal("20"), Decimal("0.93425"), oid(62474))
        self._restore([order], {"last_processed_height": height - 1, "creates": {}, "cancels": {}})
        self._book(oid(62474))
        self._set_height(height)
        self._mock_blocks({height: load_fixture("block_results_exec_maker_fill_v830_testnet.json")})

        await self._status_update()
        await self._run_until(lambda: self._fill_log(), "no maker fill")
        await self._drain()

        self.assertEqual(
            [("OID-S", Decimal("5"), Decimal("0.93425"), MAKER_FEE, f"{oid(62476)}-{oid(62474)}-maker")], self._fill_log()
        )
        self.assertEqual(OrderState.PARTIALLY_FILLED, self._state("OID-S"))

    async def test_exec_cancel_batch_cancels_each_of_its_orders(self):
        response, tx_hash, height = tx_info("tx_exec_cancel_batch_v830_testnet.json")
        orders = [
            self._new_order("OID-B1", "buy", Decimal("20"), Decimal("0.91575"), oid(62472)),
            self._new_order("OID-B2", "buy", Decimal("20"), Decimal("0.911125"), oid(62473)),
            self._new_order("OID-S2", "sell", Decimal("20"), Decimal("0.938875"), oid(62475)),
        ]
        self._restore(orders, {"last_processed_height": height - 1, "creates": {}, "cancels": {
            order.client_order_id: {"client_order_id": order.client_order_id, "tx_hash": tx_hash, "order_id": order.exchange_order_id}
            for order in orders
        }})
        self._mock_tx(tx_hash, response)
        self._set_height(height)
        self._mock_blocks({height: block_results(height, tradebin_events(response))})
        # The book as read before the cancel tx: the orders still rest.
        self._book(*[order.exchange_order_id for order in orders])

        await self._status_update()
        await self._run_until(
            lambda: {"OID-B1", "OID-B2", "OID-S2"} <= set(self._event_ids(MarketEvent.OrderCancelled)),
            "the cancels were not confirmed",
        )
        await self._drain()

        self.assertEqual({}, self._saved_state()["cancels"])


class BeezeeTestnetFillAndSwapReplayTests(BeezeeTestnetReplayTestCase):
    """The arbitrage tx of the pool/book script: a MsgFillOrders taking a bid, then a MsgMultiSwap buying on the pool."""

    def _liquidity_pools(self) -> List[Dict[str, Any]]:
        return [self._pool()]

    @staticmethod
    def _pool() -> Dict[str, Any]:
        # The TUSDC/BZE pool as testnet listed it on the day of the run.
        return {
            "id": POOL_ID, "base": TUSDC, "quote": "ubze", "lp_denom": f"ulp_{POOL_ID}", "creator": OTHER_MAKER,
            "fee": "0.002000000000000000",
            "fee_dest": {"treasury": "0.000000000000000000", "burner": "0.500000000000000000", "providers": "0.500000000000000000"},
            "reserve_base": "185048541947", "reserve_quote": "254220082521", "stable": False,
        }

    def _mock_chain_state(self):
        super()._mock_chain_state()
        self.mock_api.get(
            re.compile(rf"^{re.escape(REST_URL + CONSTANTS.LIQUIDITY_POOL_PATH_URL)}\?.*$"), repeat=True,
            callback=lambda url, **kwargs: CallbackResult(payload={"pool": self._pool()}),
        )

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        await self.exchange._refresh_pools()
        balances = {"BZE": Decimal("1000"), "TUSDC": Decimal("100")}
        self.exchange._account_balances = dict(balances)
        self.exchange._account_available_balances = dict(balances)

    async def test_fill_and_swap_settle_from_one_tx_lookup(self):
        response, tx_hash, height = tx_info("tx_fill_and_swap_v830_testnet.json")
        self.mock_api.post(f"{REST_URL}{CONSTANTS.SIMULATE_TX_PATH_URL}", repeat=True, payload={"gas_info": {"gas_used": "344481"}})
        self._mock_broadcast(tx_hash)
        self.mock_api.get(f"{REST_URL}{CONSTANTS.GET_TX_PATH_URL}/{tx_hash}", repeat=True, payload=response)
        self._set_height(height)
        self._mock_blocks({height: block_results(height, tradebin_events(response))})

        [fill_id], [swap_id] = self.exchange.fill_orders_and_swap(
            PAIR, "sell", [(Decimal("0.89"), Decimal("20"))],
            [BeezeeSwapRequest(PAIR, "buy", Decimal("14.58846"), Decimal("0.5"))],
        )
        await self._run_until(lambda: swap_id in self._event_ids(MarketEvent.BuyOrderCompleted), "the swap did not settle")
        await self._run_until(lambda: fill_id in self._event_ids(MarketEvent.SellOrderCompleted), "the fill did not settle")
        await self._drain()

        fills = {fill.order_id: fill for fill in self.events[MarketEvent.OrderFilled].event_log}
        self.assertEqual(
            (Decimal("20"), Decimal("0.89"), TAKER_FEE, f"{oid(62470)}-{oid(51686)}-taker"),
            (fills[fill_id].amount, fills[fill_id].price, fills[fill_id].trade_fee.flat_fees, fills[fill_id].exchange_trade_id),
        )
        self.assertEqual(Decimal("20.000001"), fills[swap_id].amount)
        self.assertEqual(1, len(self.mock_api.requests.get(("GET", URL(f"{REST_URL}{CONSTANTS.GET_TX_PATH_URL}/{tx_hash}")), [])))
