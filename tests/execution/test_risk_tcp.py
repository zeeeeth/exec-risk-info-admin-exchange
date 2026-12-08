"""Real TCP/selector checks against Execution and the real matching engine."""

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import pytest

from connection.message_codec import encode_message
from proto import common_pb2 as common, execution_pb2 as execution, risk_limits_pb2 as risk


class Client:
    def __init__(self, sock):
        self.sock = sock
        sock.settimeout(3)

    def send(self, kind, message):
        payload = message if isinstance(message, bytes) else message.SerializeToString()
        self.sock.sendall(encode_message(kind, payload))

    def _exact(self, count):
        data = b""
        while len(data) < count:
            chunk = self.sock.recv(count - len(data))
            if not chunk:
                raise EOFError("Server closed the connection")
            data += chunk
        return data

    def read(self, kind, cls):
        length = int.from_bytes(self._exact(4), "big")
        payload = self._exact(length)
        actual = int.from_bytes(payload[:4], "big")
        assert actual == kind
        return cls.FromString(payload[4:])

    def login(self, username="alice", password="secret", request_id=1):
        self.send(common.AUTH_LOGIN_REQUEST, common.LoginRequest(
            request_id=request_id, username=username, password=password))
        return self.read(common.AUTH_LOGIN_RESPONSE, common.LoginResponse)


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def exchange(tmp_path):
    root = Path(__file__).resolve().parents[2]
    book_port, execution_port = _free_port(), _free_port()
    while execution_port == book_port:
        execution_port = _free_port()
    users = tmp_path / "users.json"
    users.write_text(json.dumps({"users": [
        {"username": name, "password": "secret", "full_name": name,
         "services": ["execution", "risk_limits"]} for name in ("alice", "bob")
    ]}))
    logs = tmp_path / "logs"
    logs.mkdir()
    common_config = {"logLevel": "ERROR", "logDirectory": str(logs), "dataFilePath": str(users)}
    book_config = tmp_path / "book.json"
    book_config.write_text(json.dumps({**common_config, "listenOn": {"host": "127.0.0.1", "port": book_port}}))
    execution_config = tmp_path / "execution.json"
    execution_config.write_text(json.dumps({**common_config,
        "listenOn": {"host": "127.0.0.1", "port": execution_port},
        "connectTo": {"order_book": {"host": "127.0.0.1", "port": book_port}},
    }))
    processes, output_files, clients = [], [], []
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(root) + os.pathsep + str(root / "src") + os.pathsep + environment.get("PYTHONPATH", "")

    def start(module, config, name):
        output = (tmp_path / f"{name}.stdout.log").open("wb")
        output_files.append(output)
        process = subprocess.Popen([sys.executable, "-m", module, "-c", str(config)],
                                   cwd=root, env=environment, stdout=output, stderr=subprocess.STDOUT,
                                   creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        processes.append(process)
        return process

    def connect(port, process):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if process.poll() is not None:
                details = "\n".join(p.read_text(errors="replace") for p in tmp_path.glob("*.stdout.log"))
                pytest.fail("Service exited during startup:\n" + details)
            try:
                client = Client(socket.create_connection(("127.0.0.1", port), timeout=0.2))
                clients.append(client)
                return client
            except OSError:
                time.sleep(0.01)
        pytest.fail("Service did not listen within five seconds")

    try:
        book_process = start("tests.execution.risk_process_fixture", book_config, "book")
        # Keep the readiness connection alive; the real book broadcasts its snapshot on connect.
        connect(book_port, book_process)
        execution_process = start("execution.main", execution_config, "execution")
        first = connect(execution_port, execution_process)
        assert not first.login().error_message

        def new_client(username="alice"):
            client = connect(execution_port, execution_process)
            assert not client.login(username).error_message
            return client

        yield first, new_client, users, execution_process
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        for client in clients:
            client.sock.close()
        for output in output_files:
            output.close()


def _set_instrument(client, cap):
    client.send(common.RISK_SET_INSTRUMENT_LIMITS_REQUEST, risk.SetInstrumentRiskLimitsRequest(
        request_id=2, instrument_symbol="AAPL", instrument_risk_limits=risk.InstrumentRiskLimits(
            max_outstanding_amount=cap)))
    response = client.read(common.RISK_SET_INSTRUMENT_LIMITS_RESPONSE, risk.SetInstrumentRiskLimitsResponse)
    assert response.request_id == 2 and not response.error_message


def _insert(client, request_id, quantity, side=common.BUY):
    client.send(common.EXEC_INSERT_ORDER_REQUEST, execution.InsertOrderRequest(
        request_id=request_id, instrument_symbol="AAPL", side=side, price=0.1, quantity=quantity))
    response = client.read(common.EXEC_INSERT_ORDER_RESPONSE, execution.InsertOrderResponse)
    assert response.request_id == request_id
    return response


def _cancel(client, request_id, order_id):
    client.send(common.EXEC_CANCEL_ORDER_REQUEST, execution.CancelOrderRequest(
        request_id=request_id, instrument_symbol="AAPL", order_id=order_id))
    response = client.read(common.EXEC_CANCEL_ORDER_RESPONSE, execution.CancelOrderResponse)
    assert response.request_id == request_id and response.order_id == order_id
    assert not response.error_message


def test_real_matching_fractional_release_and_repeated_cancel_cycles(exchange):
    alice, new_client, _users, _process = exchange
    bob = new_client("bob")
    _set_instrument(alice, 0.1 + 0.2)
    resting = _insert(alice, 3, 3)
    assert not resting.error_message
    assert _insert(alice, 4, 1).error_message
    incoming = _insert(bob, 5, 1, common.SELL)
    assert incoming.traded_quantity == 1 and not incoming.error_message
    assert bob.read(common.EXEC_ON_TRADE, execution.OnTrade).quantity == 1
    assert alice.read(common.EXEC_ON_TRADE, execution.OnTrade).quantity == 1
    replacement = _insert(alice, 6, 1)
    assert not replacement.error_message
    _cancel(alice, 7, replacement.order_id)
    _cancel(alice, 8, resting.order_id)
    for request_id in range(10, 30, 2):
        order = _insert(alice, request_id, 3)
        assert not order.error_message
        _cancel(alice, request_id + 1, order.order_id)


def test_real_tcp_corruption_disconnect_and_configuration_survival(exchange):
    alice, new_client, _users, process = exchange
    _set_instrument(alice, 0.3)
    alice.send(common.RISK_GET_USER_LIMITS_REQUEST, b"\xff" * 20)
    rejection = alice.read(common.RISK_GET_USER_LIMITS_RESPONSE, risk.GetUserRiskLimitsResponse)
    assert rejection.request_id == 0 and rejection.error_message
    alice.send(common.RISK_GET_USER_LIMITS_REQUEST, risk.GetUserRiskLimitsRequest(request_id=50))
    assert not alice.read(common.RISK_GET_USER_LIMITS_RESPONSE, risk.GetUserRiskLimitsResponse).error_message
    for _ in range(5):
        client = new_client()
        client.sock.close()
    unknown = new_client()
    unknown.send(9999, b"")
    assert unknown.sock.recv(1) == b""
    alice.sock.close()
    reconnect = new_client()
    reconnect.send(common.RISK_GET_INSTRUMENT_LIMITS_REQUEST, risk.GetInstrumentRiskLimitsRequest(request_id=51))
    settings = reconnect.read(common.RISK_GET_INSTRUMENT_LIMITS_RESPONSE, risk.GetInstrumentRiskLimitsResponse)
    assert settings.risk_limits_by_instrument["AAPL"].max_outstanding_amount == 0.3
    assert process.poll() is None


def test_real_tcp_pipelined_inserts_observe_reserved_or_live_budget(exchange):
    client, _new_client, _users, _process = exchange
    client.send(common.RISK_SET_USER_LIMITS_REQUEST, risk.SetUserRiskLimitsRequest(
        request_id=2, user_risk_limits=risk.UserRiskLimits(max_outstanding_quantity=100)))
    assert not client.read(common.RISK_SET_USER_LIMITS_RESPONSE, risk.SetUserRiskLimitsResponse).error_message
    for request_id in (3, 4):
        client.send(common.EXEC_INSERT_ORDER_REQUEST, execution.InsertOrderRequest(
            request_id=request_id, instrument_symbol="AAPL", price=0.1, quantity=60))
    replies = [client.read(common.EXEC_INSERT_ORDER_RESPONSE, execution.InsertOrderResponse) for _ in range(2)]
    by_id = {response.request_id: response for response in replies}
    assert not by_id[3].error_message
    assert by_id[4].error_message


@pytest.mark.parametrize("close_method", ["socket", "unknown_message"])
def test_real_disconnect_cancels_resting_order_and_restores_capacity(exchange, close_method):
    alice, new_client, _users, process = exchange
    _set_instrument(alice, 0.3)
    original = _insert(alice, 3, 3)
    assert not original.error_message
    if close_method == "unknown_message":
        alice.send(9999, b"")
        assert alice.sock.recv(1) == b""
    alice.sock.close()

    reconnect = new_client()
    deadline = time.monotonic() + 3
    request_id = 10
    while True:
        replacement = _insert(reconnect, request_id, 3)
        if not replacement.error_message:
            break
        assert time.monotonic() < deadline, "Disconnect cancellation did not restore risk capacity"
        request_id += 1
        time.sleep(0.01)
    assert replacement.order_id != original.order_id

    bob = new_client("bob")
    incoming = _insert(bob, 100, 4, common.SELL)
    assert not incoming.error_message
    assert incoming.traded_quantity == 3
    maker_trade = reconnect.read(common.EXEC_ON_TRADE, execution.OnTrade)
    taker_trade = bob.read(common.EXEC_ON_TRADE, execution.OnTrade)
    assert maker_trade.order_id == replacement.order_id
    assert maker_trade.quantity == taker_trade.quantity == 3
    assert not maker_trade.is_aggressive and taker_trade.is_aggressive
    assert process.poll() is None
