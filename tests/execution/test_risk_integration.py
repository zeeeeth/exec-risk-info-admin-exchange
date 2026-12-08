"""Risk protocol and order lifecycle through real handlers and socket pairs."""

import json
import socket
from unittest.mock import patch

import pytest

from authentication.authenticator import Authenticator
from connection.ip_address import IpAddress
from connection.message_codec import read_message
from execution.client_handler import ExecutionClientHandler
from execution.component import ExecutionComponent
from execution.order_book_handler import ExecutionOrderBookHandler
from execution.risk_limit_store import RiskLimitStore
from execution.risk_manager import RiskManager, RollingLimit, UserLimits
from proto import common_pb2 as common, execution_pb2 as execution, order_book_pb2 as book, risk_limits_pb2 as risk


RISK_CASES = [
    (common.RISK_GET_USER_LIMITS_REQUEST, risk.GetUserRiskLimitsRequest, risk.GetUserRiskLimitsResponse),
    (common.RISK_SET_USER_LIMITS_REQUEST, risk.SetUserRiskLimitsRequest, risk.SetUserRiskLimitsResponse),
    (common.RISK_GET_INSTRUMENT_LIMITS_REQUEST, risk.GetInstrumentRiskLimitsRequest, risk.GetInstrumentRiskLimitsResponse),
    (common.RISK_SET_INSTRUMENT_LIMITS_REQUEST, risk.SetInstrumentRiskLimitsRequest, risk.SetInstrumentRiskLimitsResponse),
]


class Harness:
    def __init__(self, directory):
        self.path = directory / "users.json"
        self.path.write_text(json.dumps({"users": [
            {"username": name, "password": "secret", "full_name": name, "services": services}
            for name, services in [("alice", ["execution", "risk_limits"]),
                                   ("bob", ["execution", "risk_limits"]),
                                   ("exec_only", ["execution"]), ("risk_only", ["risk_limits"])]
        ]}))
        self.manager = RiskManager(clock=lambda: 0)
        self.component = ExecutionComponent(self.manager, RiskLimitStore(self.path))
        self.component.add_instrument("AAPL", 3)
        self.component.add_instrument("MSFT", 4)
        self.sockets = []
        server, self.backend = self.pair()
        self.handler = ExecutionOrderBookHandler(server, IpAddress("localhost", 9000), lambda: None, self.component)
        self.component.register_order_book_handler(self.handler)
        self.auth = Authenticator(self.path)
        self.origins = {}
        self.cancel_origins = {}
        self.counter = 10

    def pair(self):
        pair = socket.socketpair()
        for sock in pair:
            sock.settimeout(0.2)
            self.sockets.append(sock)
        return pair

    def client(self, username="alice", login=True):
        server, peer = self.pair()
        handler = ExecutionClientHandler(server, IpAddress("localhost", 1000), lambda: None, self.auth, self.component)
        client = (handler, peer)
        if login:
            response = self.call(client, common.AUTH_LOGIN_REQUEST,
                                 common.LoginRequest(request_id=1, username=username, password="secret"), common.LoginResponse)
            assert not response.error_message
        return client

    @staticmethod
    def read(client, response_type):
        _message_type, payload = read_message(client[1])
        response = response_type()
        response.ParseFromString(payload)
        return response

    def call(self, client, message_type, request, response_type):
        client[0].handle_message(message_type, request.SerializeToString())
        response = self.read(client, response_type)
        assert response.request_id == request.request_id
        return response

    def set_user(self, client, quantity=0, rate=0, window=0):
        return self.call(client, common.RISK_SET_USER_LIMITS_REQUEST,
                         risk.SetUserRiskLimitsRequest(request_id=2, user_risk_limits=risk.UserRiskLimits(
                             max_outstanding_quantity=quantity,
                             message_rate_rolling_limit=risk.RollingWindowLimit(limit=rate, window_in_seconds=window))),
                         risk.SetUserRiskLimitsResponse)

    def set_instrument(self, client, symbol="AAPL", **kwargs):
        return self.call(client, common.RISK_SET_INSTRUMENT_LIMITS_REQUEST,
                         risk.SetInstrumentRiskLimitsRequest(request_id=3, instrument_symbol=symbol,
                                                            instrument_risk_limits=risk.InstrumentRiskLimits(**kwargs)),
                         risk.SetInstrumentRiskLimitsResponse)

    def insert(self, client, quantity=10, price=0.1, symbol="AAPL", reject=False, side=common.BUY):
        self.counter += 1
        request = execution.InsertOrderRequest(request_id=self.counter, instrument_symbol=symbol,
                                               side=side, price=price, quantity=quantity)
        client[0].handle_message(common.EXEC_INSERT_ORDER_REQUEST, request.SerializeToString())
        if reject:
            response = self.read(client, execution.InsertOrderResponse)
            assert response.request_id == request.request_id
            assert response.error_message
            return response
        _kind, payload = read_message(self.backend)
        forwarded = book.InsertOrderRequest.FromString(payload)
        self.origins[forwarded.request_id] = client
        return forwarded.request_id

    def ack(self, internal_id, order_id=500, traded=0, trade_ids=(), error=""):
        response = book.InsertOrderResponse(request_id=internal_id, order_id=order_id,
                                           traded_quantity=traded, trade_ids=trade_ids, error_message=error)
        self.handler.handle_message(common.ORDER_BOOK_INSERT_ORDER_RESPONSE, response.SerializeToString())
        client = self.origins[internal_id]
        return None if client[0].closed else self.read(client, execution.InsertOrderResponse)

    def cancel(self, client, order_id=500, reject=False):
        self.counter += 1
        request = execution.CancelOrderRequest(request_id=self.counter, instrument_symbol="AAPL", order_id=order_id)
        client[0].handle_message(common.EXEC_CANCEL_ORDER_REQUEST, request.SerializeToString())
        if reject:
            response = self.read(client, execution.CancelOrderResponse)
            assert response.request_id == request.request_id and response.order_id == order_id
            assert response.error_message
            return response
        _kind, payload = read_message(self.backend)
        forwarded = book.CancelOrderRequest.FromString(payload)
        self.cancel_origins[forwarded.request_id] = client
        return forwarded.request_id

    def cancel_ack(self, internal_id, error=""):
        response = book.CancelOrderResponse(request_id=internal_id, error_message=error)
        self.handler.handle_message(common.ORDER_BOOK_CANCEL_ORDER_RESPONSE, response.SerializeToString())
        client = self.cancel_origins.get(internal_id)
        return None if client is None or client[0].closed else self.read(client, execution.CancelOrderResponse)

    def read_cancel(self):
        kind, payload = read_message(self.backend)
        assert kind == common.ORDER_BOOK_CANCEL_ORDER_REQUEST
        return book.CancelOrderRequest.FromString(payload)

    def cancelled(self, order_id=500, order_book_id=3):
        self.handler.handle_message(common.ORDER_BOOK_ON_ORDER_CANCELLED,
                                    book.OnOrderCancelled(order_book_id=order_book_id, order_id=order_id).SerializeToString())

    def trade(self, buy=500, sell=900, quantity=4, trade_id=42, aggressor_side=common.BUY):
        self.handler.handle_message(common.ORDER_BOOK_ON_TRADE, book.OnTrade(
            trade_id=trade_id, order_book_id=3, buy_order_id=buy, sell_order_id=sell,
            quantity=quantity, price=0.1, aggressor_side=aggressor_side,
        ).SerializeToString())

    def close(self):
        for sock in self.sockets:
            sock.close()


@pytest.fixture
def h(tmp_path):
    harness = Harness(tmp_path)
    yield harness
    harness.close()


@pytest.mark.parametrize("message_type,request_type,response_type", RISK_CASES)
@pytest.mark.parametrize("authenticated", [False, True])
def test_all_risk_operations_require_risk_permission(h, message_type, request_type, response_type, authenticated):
    client = h.client("exec_only", login=authenticated)
    response = h.call(client, message_type, request_type(request_id=70), response_type)
    assert response.error_message
    assert not client[0].closed


def test_risk_only_login_and_configuration_does_not_authorize_trading(h):
    client = h.client("risk_only")
    assert not h.set_user(client, 100).error_message
    h.insert(client, reject=True)
    h.cancel(client, reject=True)
    assert "risk_only" not in h.manager.message_windows


def test_defaults_round_trips_multiple_symbols_and_shared_connections_without_broadcast(h):
    first = h.client()
    second = h.client()
    defaults = h.call(first, common.RISK_GET_USER_LIMITS_REQUEST,
                      risk.GetUserRiskLimitsRequest(request_id=11), risk.GetUserRiskLimitsResponse)
    assert defaults.user_risk_limits.max_outstanding_quantity == 0
    defaults = h.call(first, common.RISK_GET_INSTRUMENT_LIMITS_REQUEST,
                      risk.GetInstrumentRiskLimitsRequest(request_id=12), risk.GetInstrumentRiskLimitsResponse)
    assert not defaults.risk_limits_by_instrument
    assert not h.set_user(first, 100, 20, 5).error_message
    assert not h.set_instrument(first, max_outstanding_amount=0.1 + 0.2).error_message
    assert not h.set_instrument(first, "MSFT", max_outstanding_quantity=50).error_message
    with pytest.raises(socket.timeout):
        second[1].recv(1)
    response = h.call(second, common.RISK_GET_INSTRUMENT_LIMITS_REQUEST,
                      risk.GetInstrumentRiskLimitsRequest(request_id=13), risk.GetInstrumentRiskLimitsResponse)
    assert set(response.risk_limits_by_instrument) == {"AAPL", "MSFT"}
    assert response.risk_limits_by_instrument["AAPL"].max_outstanding_amount == 0.3
    assert h.component.risk_limit_store.load_all()[0]["alice"].max_outstanding_quantity == 100


@pytest.mark.parametrize("instrument", [False, True])
def test_missing_nested_settings_rejected_but_present_all_zero_settings_disable(h, instrument):
    client = h.client()
    if instrument:
        kind, response_type = common.RISK_SET_INSTRUMENT_LIMITS_REQUEST, risk.SetInstrumentRiskLimitsResponse
        request = risk.SetInstrumentRiskLimitsRequest(request_id=77, instrument_symbol="AAPL")
        assert h.call(client, kind, request, response_type).error_message
        request.instrument_risk_limits.CopyFrom(risk.InstrumentRiskLimits())
    else:
        kind, response_type = common.RISK_SET_USER_LIMITS_REQUEST, risk.SetUserRiskLimitsResponse
        request = risk.SetUserRiskLimitsRequest(request_id=77)
        assert h.call(client, kind, request, response_type).error_message
        request.user_risk_limits.CopyFrom(risk.UserRiskLimits())
    assert not h.call(client, kind, request, response_type).error_message


def test_invalid_symbol_and_negative_limits_leave_settings_unchanged(h):
    client = h.client()
    assert not h.set_user(client, 100).error_message
    assert h.set_user(client, -1).error_message
    assert h.set_instrument(client, "", max_outstanding_quantity=1).error_message
    assert h.set_instrument(client, max_outstanding_amount=float("nan")).error_message
    assert h.manager.get_user_limits("alice").max_outstanding_quantity == 100
    assert h.manager.get_instrument_limits("alice") == {}


def test_two_connections_cannot_bypass_pending_reservation(h):
    first, second = h.client(), h.client()
    assert not h.set_user(first, 100).error_message
    pending = h.insert(first, 60)
    h.insert(second, 60, reject=True)
    assert set(h.component.pending_requests) == {pending}
    assert h.manager.user_outstanding["alice"] == 60
    h.ack(pending, traded=40, trade_ids=[42])
    assert h.manager.user_outstanding["alice"] == 20
    h.trade(quantity=40)
    h.read(first, execution.OnTrade)
    assert h.manager.user_outstanding["alice"] == 20
    h.insert(second, 80)
    assert h.manager.user_outstanding["alice"] == 100


def test_backend_rejection_releases_reservation_but_not_flow(h):
    client = h.client()
    assert not h.set_instrument(client, order_quantity_rolling_limit=risk.RollingWindowLimit(limit=10, window_in_seconds=5)).error_message
    pending = h.insert(client, 6)
    assert h.ack(pending, error="book rejection").error_message
    assert h.manager.user_outstanding["alice"] == 0
    h.insert(client, 6, reject=True)
    assert not h.component.pending_requests


def test_cancellation_remains_charged_until_success(h):
    client = h.client()
    h.set_user(client, 100)
    h.ack(h.insert(client, 80))
    cancel_id = h.cancel(client)
    h.insert(client, 30, reject=True)
    assert h.cancel_ack(cancel_id, "cannot cancel").error_message
    assert h.manager.user_outstanding["alice"] == 80
    assert not h.cancel_ack(h.cancel(client)).error_message
    assert h.manager.user_outstanding["alice"] == 0
    h.cancelled()
    assert h.manager.user_outstanding["alice"] == 0
    h.insert(client, 100)


@pytest.mark.parametrize("event_first", [False, True])
def test_cancel_response_and_event_release_fractional_remainder_once(h, event_first):
    client = h.client()
    h.ack(h.insert(client, 3, 0.1 + 0.2))
    h.trade(quantity=1)
    h.read(client, execution.OnTrade)
    assert h.manager.exposure_for("alice", "AAPL").amount_units == 6000
    cancel_id = h.cancel(client)
    if event_first:
        h.cancelled()
    h.cancel_ack(cancel_id)
    h.cancelled()
    assert h.manager.exposure_for("alice", "AAPL").amount_units == 0
    assert not h.component.pending_requests


def test_message_attempts_include_local_and_rate_rejected_cancellations_but_not_gets(h):
    client = h.client()
    h.set_user(client, rate=1, window=10)
    h.insert(client, symbol="UNKNOWN", reject=True)
    response = h.cancel(client, order_id=999, reject=True)
    assert "message-rate" in response.error_message
    h.call(client, common.RISK_GET_USER_LIMITS_REQUEST,
           risk.GetUserRiskLimitsRequest(request_id=99), risk.GetUserRiskLimitsResponse)
    assert h.manager.message_windows["alice"].total == 2
    assert not h.component.pending_requests


@pytest.mark.parametrize("before_ack", [False, True])
def test_disconnect_keeps_exposure_until_cancellation_and_preserves_history(h, before_ack):
    client = h.client()
    h.set_user(client, 100, 20, 10)
    pending = h.insert(client, 60)
    if not before_ack:
        h.ack(pending, traded=40, trade_ids=[42])
    client[0].on_disconnect()
    assert client[0].closed and not client[0].request_queue
    if before_ack:
        assert h.component.pending_requests[pending].client_connection is None
        h.ack(pending, traded=40, trade_ids=[42])
    assert h.manager.user_outstanding["alice"] == 20
    assert h.component.get_route(3, 500) is None
    reconnect = h.client()
    h.insert(reconnect, 81, reject=True)
    assert h.manager.message_windows["alice"].total == 2
    automatic = h.read_cancel()
    assert automatic.order_id == 500
    h.trade(quantity=40)
    assert h.component.live_orders[(3, 500)].remaining_quantity == 20
    assert h.manager.user_outstanding["alice"] == 20
    h.cancel_ack(automatic.request_id)
    assert h.manager.user_outstanding["alice"] == 0
    assert not h.component.live_orders
    assert not h.component.order_routes
    assert not h.component.pending_requests
    assert h.manager.message_windows["alice"].total == 2
    h.insert(reconnect, 100)


def test_persistence_failure_does_not_publish_limits_or_reset_history(h):
    client = h.client()
    h.set_user(client, 100, 2, 10)
    h.insert(client, symbol="UNKNOWN", reject=True)
    window = h.manager.message_windows["alice"]
    previous = h.path.read_bytes()
    with patch("execution.risk_limit_store.os.replace", side_effect=OSError("disk unavailable")):
        response = h.set_user(client)
    assert response.error_message == "disk unavailable"
    assert response.request_id == 2
    assert h.manager.message_windows["alice"] is window
    assert h.manager.get_user_limits("alice").max_outstanding_quantity == 100
    assert h.path.read_bytes() == previous


def test_risk_rejection_counts_message_without_pending_request_or_instrument_flow(h):
    client = h.client()
    h.set_user(client, rate=10, window=10)
    h.set_instrument(client,
                     order_quantity_rolling_limit=risk.RollingWindowLimit(limit=10, window_in_seconds=5),
                     order_amount_rolling_limit=risk.RollingWindowLimit(limit=1, window_in_seconds=5))
    h.insert(client, 6, 0.2, reject=True)
    assert h.manager.user_outstanding.get("alice", 0) == 0
    assert h.manager.exposure_for("alice", "AAPL").quantity == 0
    assert h.manager.exposure_for("alice", "AAPL").amount_units == 0
    assert h.manager.quantity_windows[("alice", "AAPL")].total == 0
    assert h.manager.amount_windows[("alice", "AAPL")].total == 0
    assert not h.component.pending_requests
    assert h.manager.message_windows["alice"].total == 1
    with pytest.raises(socket.timeout):
        read_message(h.backend)
    pending = h.insert(client, 5, 0.2)
    assert set(h.component.pending_requests) == {pending}
    assert h.manager.user_outstanding["alice"] == 5
    assert h.manager.quantity_windows[("alice", "AAPL")].total == 5
    assert h.manager.amount_windows[("alice", "AAPL")].total == 10_000


@pytest.mark.parametrize("same_user", [False, True])
def test_trade_releases_each_users_own_order_and_preserves_private_notifications(h, same_user):
    seller = h.client()
    buyer = seller if same_user else h.client("bob")
    h.ack(h.insert(seller, 10, 0.2, side=common.SELL), order_id=100)
    h.ack(h.insert(buyer, 4, 0.3), order_id=500, traded=4, trade_ids=[42])
    h.trade(buy=500, sell=100, quantity=4)
    h.read(buyer, execution.OnTrade)
    h.read(seller, execution.OnTrade)
    assert h.manager.exposure_for("alice", "AAPL").amount_units == 12000
    if not same_user:
        assert h.manager.exposure_for("bob", "AAPL").amount_units == 0


@pytest.mark.parametrize("aggressor_side", [common.BUY, common.SELL])
@pytest.mark.parametrize("same_connection", [False, True])
def test_trade_notifies_maker_before_taker(h, monkeypatch, aggressor_side, same_connection):
    maker = h.client()
    taker = maker if same_connection else h.client("bob")
    maker_side = common.SELL if aggressor_side == common.BUY else common.BUY
    h.ack(h.insert(maker, 6, 0.2, side=maker_side), order_id=100)
    h.ack(h.insert(taker, 6, 0.2, side=aggressor_side), order_id=500,
          traded=6, trade_ids=[42])

    notifications = []
    for handler in {maker[0], taker[0]}:
        original_send = handler.send_message

        def record_send(message_type, message, original_send=original_send):
            assert message_type == common.EXEC_ON_TRADE
            notifications.append((message.order_id, message.side, message.is_aggressive))
            original_send(message_type, message)

        monkeypatch.setattr(handler, "send_message", record_send)

    h.trade(buy=500 if aggressor_side == common.BUY else 100,
            sell=100 if aggressor_side == common.BUY else 500,
            quantity=6, aggressor_side=aggressor_side)

    assert notifications == [(100, maker_side, False), (500, aggressor_side, True)]
    assert h.read(maker, execution.OnTrade).order_id == 100
    assert h.read(taker, execution.OnTrade).order_id == 500
    assert not h.component.live_orders
    assert not h.component.order_routes
    assert h.manager.user_outstanding["alice"] == 0
    if not same_connection:
        assert h.manager.user_outstanding["bob"] == 0


@pytest.mark.parametrize("aggressor_side", [common.BUY, common.SELL])
def test_maker_notification_failure_still_notifies_taker(h, aggressor_side):
    maker, taker = h.client(), h.client("bob")
    maker_side = common.SELL if aggressor_side == common.BUY else common.BUY
    h.ack(h.insert(maker, 6, 0.2, side=maker_side), order_id=100)
    h.ack(h.insert(taker, 6, 0.2, side=aggressor_side), order_id=500,
          traded=6, trade_ids=[42])

    with patch.object(maker[0], "send_message", side_effect=ConnectionError("maker send failed")):
        h.trade(buy=500 if aggressor_side == common.BUY else 100,
                sell=100 if aggressor_side == common.BUY else 500,
                quantity=6, aggressor_side=aggressor_side)

    notification = h.read(taker, execution.OnTrade)
    assert notification.order_id == 500
    assert notification.is_aggressive
    assert maker[0].closed
    assert not taker[0].closed
    assert not h.component.order_routes
    assert h.manager.user_outstanding["alice"] == 0
    assert h.manager.user_outstanding["bob"] == 0


def test_wire_amount_flow_uses_whole_currency_limit_and_cancellation_does_not_refund_it(h):
    client = h.client()
    now = [0]
    h.manager.clock = lambda: now[0]
    assert not h.set_instrument(client, order_amount_rolling_limit=risk.RollingWindowLimit(
        limit=1, window_in_seconds=5)).error_message
    h.ack(h.insert(client, 10, 0.1))  # Exactly one currency unit.
    h.cancel_ack(h.cancel(client))
    assert h.manager.user_outstanding["alice"] == 0
    h.insert(client, 1, 0.1, reject=True)
    now[0] = 5_000_000_000
    h.insert(client, 10, 0.1)


def test_aggregate_counters_equal_live_orders_plus_pending_inserts(h):
    first, second = h.client(), h.client("bob")
    a = h.insert(first, 10, 0.1)
    b = h.insert(second, 20, 0.2, symbol="MSFT")
    def audit():
        quantities, amounts = {}, {}
        for live in h.component.live_orders.values():
            key = (live.username, h.component.resolve_order_book_id_to_instrument(live.order_book_id))
            quantities[key] = quantities.get(key, 0) + live.remaining_quantity
            amounts[key] = amounts.get(key, 0) + live.remaining_quantity * live.limit_price_units
        for pending in h.component.pending_requests.values():
            if hasattr(pending.context, "quantity"):
                context = pending.context
                key = (pending.username, h.component.resolve_order_book_id_to_instrument(context.order_book_id))
                quantities[key] = quantities.get(key, 0) + context.quantity
                amounts[key] = amounts.get(key, 0) + context.quantity * context.limit_price_units
        for key, exposure in h.manager.instrument_outstanding.items():
            assert exposure.quantity == quantities.get(key, 0)
            assert exposure.amount_units == amounts.get(key, 0)
        for username, quantity in h.manager.user_outstanding.items():
            assert quantity == sum(q for (owner, _symbol), q in quantities.items() if owner == username)
    audit()
    h.ack(b, order_id=900, error="rejected")
    audit()
    h.ack(a, traded=4, trade_ids=[42])
    audit()
    h.trade(quantity=4)
    h.read(first, execution.OnTrade)
    audit()
    h.trade(quantity=2, trade_id=43)
    h.read(first, execution.OnTrade)
    audit()
    pending_cancel = h.cancel(first)
    audit()
    h.cancelled()
    audit()
    h.cancel_ack(pending_cancel)
    audit()


@pytest.mark.parametrize("message_type,request_type,response_type", RISK_CASES)
def test_malformed_risk_payload_rejected_without_closing_or_charging(h, message_type, request_type, response_type):
    client = h.client()
    h.set_user(client, rate=1, window=10)
    client[0].handle_message(message_type, b"\xff" * 20)
    response = h.read(client, response_type)
    assert response.request_id == 0 and response.error_message
    assert not client[0].closed
    assert "alice" not in h.manager.message_windows


@pytest.mark.parametrize("close_method", ["on_disconnect", "_close_client", "unknown_message"])
def test_disconnect_cancels_username_orders_across_connections_and_instruments(h, close_method):
    first, second, unrelated = h.client(), h.client(), h.client("bob")
    h.set_user(first, 100, rate=2, window=10)
    h.set_instrument(first,
                     order_quantity_rolling_limit=risk.RollingWindowLimit(limit=10, window_in_seconds=10),
                     order_amount_rolling_limit=risk.RollingWindowLimit(limit=10, window_in_seconds=10))
    h.ack(h.insert(first, 5), order_id=100)
    h.ack(h.insert(second, 7, symbol="MSFT"), order_id=101)
    h.ack(h.insert(unrelated, 3), order_id=200)
    first[0].request_queue.append((common.EXEC_INSERT_ORDER_REQUEST,
                                  execution.InsertOrderRequest(request_id=99, instrument_symbol="AAPL",
                                                               price=0.1, quantity=1).SerializeToString()))

    with patch.object(first[0], "close_callback", side_effect=first[0].on_disconnect) as close_callback:
        if close_method == "unknown_message":
            first[0].request_queue.appendleft((9999, b""))
            first[0]._process_queued_requests()
        else:
            getattr(first[0], close_method)()
        first[0].on_disconnect()
        first[0]._close_client()
        assert close_callback.call_count == (0 if close_method == "on_disconnect" else 1)

    cancellations = [h.read_cancel(), h.read_cancel()]
    assert {(request.order_book_id, request.order_id) for request in cancellations} == {(3, 100), (4, 101)}
    assert first[0].closed and not first[0].request_queue
    assert not second[0].closed
    assert h.component.get_route(3, 100) is None
    assert h.component.order_routes[(4, 101)].client_connection is second[0]
    assert h.manager.user_outstanding["alice"] == 12
    assert h.manager.message_windows["alice"].total == 2
    for request in cancellations:
        assert h.component.pending_requests[request.request_id].client_connection is None
        h.cancel_ack(request.request_id)
    assert set(h.component.live_orders) == {(3, 200)}
    assert set(h.component.order_routes) == {(3, 200)}
    assert "alice" not in h.component.user_to_orders
    assert h.manager.user_outstanding["alice"] == 0
    assert h.manager.user_outstanding["bob"] == 3
    assert h.manager.quantity_windows[("alice", "AAPL")].total == 5
    assert h.manager.amount_windows[("alice", "AAPL")].total == 5000
    assert not h.component.pending_requests
    with pytest.raises(socket.timeout):
        read_message(h.backend)


@pytest.mark.parametrize("traded,error", [(0, ""), (4, ""), (10, ""), (0, "book rejection")])
def test_disconnect_cancels_late_insert_remainder_without_affecting_new_session_orders(h, traded, error):
    old = h.client()
    pending = h.insert(old, 10)
    old[0].on_disconnect()
    assert h.component.pending_requests[pending].context.cancel_on_ack
    assert h.component.pending_requests[pending].client_connection is None
    reconnect = h.client()
    new_pending = h.insert(reconnect, 2)
    assert not h.component.pending_requests[new_pending].context.cancel_on_ack

    h.ack(pending, order_id=500, traded=traded, trade_ids=[42] if traded else [], error=error)
    assert h.component.get_route(3, 500) is None
    remainder = 0 if error else 10 - traded
    if remainder:
        automatic = h.read_cancel()
        assert automatic.order_id == 500
        assert h.manager.user_outstanding["alice"] == remainder + 2
        h.cancel_ack(automatic.request_id)
    if traded:
        h.trade(quantity=traded)
    h.ack(new_pending, order_id=501)
    assert set(h.component.live_orders) == {(3, 501)}
    assert set(h.component.order_routes) == {(3, 501)}
    assert h.manager.user_outstanding["alice"] == 2
    assert not h.component.pending_requests
    with pytest.raises(socket.timeout):
        read_message(h.backend)
    with pytest.raises(socket.timeout):
        read_message(reconnect[1])


def test_disconnect_reuses_existing_client_cancellation(h):
    client = h.client()
    h.ack(h.insert(client, 10))
    pending = h.cancel(client)
    client[0].on_disconnect()
    assert set(h.component.pending_requests) == {pending}
    assert h.manager.user_outstanding["alice"] == 10
    with pytest.raises(socket.timeout):
        read_message(h.backend)
    h.cancel_ack(pending)
    assert not h.component.live_orders
    assert not h.component.order_routes
    assert not h.component.pending_requests


@pytest.mark.parametrize("event_first", [False, True])
@pytest.mark.parametrize("fill", [0, 4])
def test_disconnect_cancel_releases_only_remaining_exposure_in_either_event_order(h, event_first, fill):
    client = h.client()
    h.ack(h.insert(client, 10, 0.1 + 0.2))
    client[0].on_disconnect()
    cancellation = h.read_cancel()
    if fill:
        h.trade(quantity=fill)
    assert h.manager.exposure_for("alice", "AAPL").amount_units == (10 - fill) * 3000
    if event_first:
        h.cancelled()
        assert cancellation.request_id in h.component.pending_requests
    h.cancel_ack(cancellation.request_id)
    h.cancelled()
    h.cancel_ack(cancellation.request_id)
    assert h.manager.user_outstanding["alice"] == 0
    assert h.manager.exposure_for("alice", "AAPL").amount_units == 0
    assert not h.component.live_orders
    assert not h.component.order_routes
    assert not h.component.pending_requests


def test_full_fill_before_disconnect_cancel_rejection_does_not_release_twice(h):
    client = h.client()
    h.ack(h.insert(client, 10))
    client[0].on_disconnect()
    cancellation = h.read_cancel()
    h.trade(quantity=10)
    assert cancellation.request_id in h.component.pending_requests
    assert h.manager.user_outstanding["alice"] == 0
    h.cancel_ack(cancellation.request_id, error="order already filled")
    assert h.manager.user_outstanding["alice"] == 0
    assert not h.component.live_orders
    assert not h.component.order_routes
    assert not h.component.pending_requests


def test_disconnect_cancel_rejection_retains_order_and_risk(h, caplog):
    client = h.client()
    h.set_user(client, 10)
    h.ack(h.insert(client, 10))
    client[0].on_disconnect()
    cancellation = h.read_cancel()
    h.cancel_ack(cancellation.request_id, error="cancellation failed")
    assert h.component.live_orders[(3, 500)].remaining_quantity == 10
    assert h.component.get_route(3, 500) is None
    assert h.manager.user_outstanding["alice"] == 10
    assert "cancellation failed" in caplog.text
    assert not h.component.pending_requests
    reconnect = h.client()
    h.insert(reconnect, 1, reject=True)


def test_trade_delivery_failure_cancels_users_other_resting_orders(h):
    maker, taker = h.client(), h.client("bob")
    h.ack(h.insert(maker, 6, side=common.SELL), order_id=100)
    h.ack(h.insert(maker, 3, symbol="MSFT"), order_id=101)
    h.ack(h.insert(taker, 3), order_id=500, traded=3, trade_ids=[42])
    with patch.object(maker[0], "send_message", side_effect=ConnectionError("maker disconnected")):
        h.trade(buy=500, sell=100, quantity=3)
    assert h.read(taker, execution.OnTrade).order_id == 500
    assert maker[0].closed and not taker[0].closed
    cancellations = [h.read_cancel(), h.read_cancel()]
    assert {(request.order_book_id, request.order_id) for request in cancellations} == {(3, 100), (4, 101)}
    assert h.manager.user_outstanding["alice"] == 6
    for request in cancellations:
        h.cancel_ack(request.request_id)
    assert h.manager.user_outstanding["alice"] == 0
    assert not h.component.live_orders
    assert not h.component.order_routes


def test_disconnect_marks_other_connections_pending_inserts_for_same_username(h):
    closing, active, unrelated = h.client(), h.client(), h.client("bob")
    own_pending = h.insert(active, 6)
    other_pending = h.insert(unrelated, 7)
    closing[0].on_disconnect()
    assert h.component.pending_requests[own_pending].context.cancel_on_ack
    assert not h.component.pending_requests[other_pending].context.cancel_on_ack
    assert h.component.pending_requests[own_pending].client_connection is active[0]
    assert not h.ack(own_pending, order_id=500).error_message
    automatic = h.read_cancel()
    assert automatic.order_id == 500
    h.cancel_ack(automatic.request_id)
    h.ack(other_pending, order_id=600)
    assert set(h.component.live_orders) == {(3, 600)}
    assert h.manager.user_outstanding["alice"] == 0
    assert h.manager.user_outstanding["bob"] == 7


@pytest.mark.parametrize("aggressor_side", [common.BUY, common.SELL])
def test_shared_connection_trade_failure_invalidates_both_captured_routes(h, aggressor_side):
    client = h.client()
    maker_side = common.SELL if aggressor_side == common.BUY else common.BUY
    h.ack(h.insert(client, 6, 0.2, side=maker_side), order_id=100)
    h.ack(h.insert(client, 10, 0.2, side=aggressor_side), order_id=500,
          traded=4, trade_ids=[42])
    maker_route = h.component.get_route(3, 100)
    taker_route = h.component.get_route(3, 500)

    with patch.object(client[0], "send_message", side_effect=ConnectionError("connection failed")) as send:
        h.trade(buy=500 if aggressor_side == common.BUY else 100,
                sell=100 if aggressor_side == common.BUY else 500,
                quantity=4, aggressor_side=aggressor_side)
        assert send.call_count == 1

    assert maker_route.client_connection is None
    assert taker_route.client_connection is None
    assert not h.component.order_routes
    assert h.component.live_orders[(3, 100)].remaining_quantity == 2
    assert h.component.live_orders[(3, 500)].remaining_quantity == 6
    assert h.manager.user_outstanding["alice"] == 8
    cancellations = [h.read_cancel(), h.read_cancel()]
    assert {request.order_id for request in cancellations} == {100, 500}
    for cancellation in cancellations:
        h.cancel_ack(cancellation.request_id)
    assert h.manager.user_outstanding["alice"] == 0
    assert not h.component.live_orders
    assert not h.component.pending_requests


def test_removed_full_fill_route_does_not_block_multiple_counterparty_notifications(h):
    first, second, taker = h.client(), h.client("bob"), h.client("exec_only")
    h.ack(h.insert(first, 3, side=common.SELL), order_id=100)
    h.ack(h.insert(second, 2, side=common.SELL), order_id=200)
    h.ack(h.insert(taker, 5), order_id=500, traded=5, trade_ids=[42, 43])
    route = h.component.get_route(3, 500)
    assert route.awaiting_notification_ids == {42, 43}
    taker[0].on_disconnect()
    assert h.component.get_route(3, 500) is None
    assert route.client_connection is None

    with patch.object(taker[0], "send_message", side_effect=AssertionError("closed recipient")) as send:
        h.trade(buy=500, sell=100, quantity=3, trade_id=42)
        h.trade(buy=500, sell=200, quantity=2, trade_id=43)
        send.assert_not_called()
    assert h.read(first, execution.OnTrade).quantity == 3
    assert h.read(second, execution.OnTrade).quantity == 2
    assert not h.component.live_orders
    assert not h.component.order_routes
    assert not h.component.pending_requests
    assert all(quantity == 0 for quantity in h.manager.user_outstanding.values())
