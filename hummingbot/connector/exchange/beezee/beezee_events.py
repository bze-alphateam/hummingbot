import json
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional

from hummingbot.connector.exchange.beezee import beezee_constants as CONSTANTS


@dataclass(frozen=True)
class TradebinEvent:
    """A typed `bze.tradebin.*` event with its attribute values decoded.

    Typed (protobuf) events JSON-encode their attribute values, so a string field arrives as `"sell"`.
    """

    type: str
    attributes: Dict[str, str]

    def get(self, key: str, default: str = "") -> str:
        return self.attributes.get(key, default)


def _decode_attribute_value(value: Any) -> str:
    if not isinstance(value, str):
        return str(value)
    try:
        decoded = json.loads(value)
    except (TypeError, ValueError):
        return value
    return decoded if isinstance(decoded, str) else value


def tradebin_events(raw_events: Iterable[Dict[str, Any]]) -> List[TradebinEvent]:
    """Returns the tradebin events of a raw ABCI event list, in order."""
    events: List[TradebinEvent] = []
    for raw_event in raw_events or []:
        event_type = raw_event.get("type", "")
        if not event_type.startswith(CONSTANTS.TRADEBIN_EVENT_PREFIX):
            continue
        attributes = {
            attribute.get("key", ""): _decode_attribute_value(attribute.get("value", ""))
            for attribute in raw_event.get("attributes") or []
        }
        events.append(TradebinEvent(type=event_type, attributes=attributes))
    return events


def tx_tradebin_events(tx_response: Dict[str, Any]) -> List[TradebinEvent]:
    """Returns the tradebin events of a `/cosmos/tx/v1beta1/txs/{hash}` tx_response."""
    return tradebin_events(tx_response.get("events") or [])


def block_tradebin_events(block_results: Dict[str, Any]) -> List[TradebinEvent]:
    """Returns the tradebin events of an RPC `/block_results` result, tx by tx in block order.

    Chain v8.3.0 and later emit every order event in the tx that caused it (the order engine runs only inside the
    tradebin message servers), so the finalize-block events hold none of an account's order events and are not read.
    """
    raw_events: List[Dict[str, Any]] = []
    for tx_result in block_results.get("txs_results") or []:
        raw_events.extend(tx_result.get("events") or [])
    return tradebin_events(raw_events)


# === Outcomes of an account's own messages in its tx (chain v8.3.0 and later) ===
#
# Every create and every MsgFillOrders entry gets an order id from one counter before it executes, so within one tx
# the ids of an account's creates and fill entries are strictly increasing in message order. Each of them emits at
# least one event carrying its id: OrderExecutedEvent (it took a resting order), OrderSavedEvent / OrderAmendedEvent
# (the rest of a create rested) or OrderMessageRefundedEvent (the rest went back).


def taker_order_id(event: TradebinEvent, account: str) -> Optional[str]:
    """The id of the account's own create or fill entry this event is about, or None for any other event.

    An OrderExecutedEvent counts when the account is the taker (its `order_id`), never when it is only the maker (a
    resting order's fill, read from the blocks). OrderCanceledEvent never counts: cancels of a batch run before its
    creates and carry the cancelled order's id."""
    if event.type == CONSTANTS.ORDER_EXECUTED_EVENT:
        if event.get("taker") != account:
            return None
        return event.get("order_id") or None
    if event.get("owner") != account:
        return None
    if event.type == CONSTANTS.ORDER_AMENDED_EVENT:
        return event.get("id") or None
    if event.type == CONSTANTS.ORDER_SAVED_EVENT:
        return event.get("order_id") or event.get("id") or None
    if event.type == CONSTANTS.ORDER_MESSAGE_REFUNDED_EVENT:
        return event.get("order_id") or None
    return None


@dataclass
class TakerOutcome:
    """What one create or fill entry of the account did in its tx: its fills as taker, then how it ended."""

    order_id: str
    fills: List[TradebinEvent] = field(default_factory=list)
    saved: Optional[TradebinEvent] = None
    amended: Optional[TradebinEvent] = None
    refund: Optional[TradebinEvent] = None

    @property
    def rests(self) -> bool:
        return self.saved is not None or self.amended is not None

    @property
    def market_id(self) -> str:
        return next((event.get("market_id") for event in self._events() if event.get("market_id")), "")

    @property
    def side(self) -> str:
        """The account's side: an OrderExecutedEvent carries the maker's side, every other event the account's own."""
        for event in (self.saved, self.amended, self.refund):
            if event is not None and event.get("order_type"):
                return event.get("order_type")
        if self.fills:
            maker_side = self.fills[0].get("order_type")
            return CONSTANTS.SIDE_BUY if maker_side == CONSTANTS.SIDE_SELL else CONSTANTS.SIDE_SELL
        return ""

    @property
    def price(self) -> str:
        """The price the order was placed at (chain units): matching is exact-price, so a fill's price is it too."""
        for event in (self.saved, self.amended) + tuple(self.fills):
            if event is not None and event.get("price"):
                return event.get("price")
        return ""

    def _events(self) -> List[TradebinEvent]:
        return [event for event in [self.saved, self.amended, self.refund] + self.fills if event is not None]


def taker_outcomes(events: Iterable[TradebinEvent], account: str) -> List[TakerOutcome]:
    """The outcomes of the account's creates and fill entries in a tx, one per distinct id in order of first
    appearance, which is message order. The k-th outcome belongs to the k-th create or fill entry of the account."""
    outcomes: Dict[str, TakerOutcome] = {}
    for event in events:
        order_id = taker_order_id(event, account)
        if order_id is None:
            continue
        outcome = outcomes.setdefault(order_id, TakerOutcome(order_id=order_id))
        if event.type == CONSTANTS.ORDER_EXECUTED_EVENT:
            outcome.fills.append(event)
        elif event.type == CONSTANTS.ORDER_SAVED_EVENT:
            outcome.saved = event
        elif event.type == CONSTANTS.ORDER_AMENDED_EVENT:
            outcome.amended = event
        else:
            outcome.refund = event
    return list(outcomes.values())


def fill_trade_id(event: TradebinEvent, role: str) -> str:
    """The trade id of one side of an OrderExecutedEvent: `{taker order id}-{maker order id}-{role}`, role "taker" or
    "maker". A taker order fills one maker order at most once, so the pair is unique, and the tx lookup and the block
    scan build the same id from the event alone."""
    return f"{event.get('order_id')}-{event.get('id')}-{role}"
