#  Kurigram - Telegram MTProto API Client Library for Python
#
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#  Copyright (C) 2024-present KurimuzonAkuma <https://github.com/KurimuzonAkuma>
#
#  This file is part of Kurigram.
#
#  Kurigram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Kurigram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Kurigram. If not, see <https://www.gnu.org/licenses/>.

from __future__ import annotations as _annotations

import asyncio
import gc
import time
from hashlib import sha1, sha256
from io import BytesIO
from os import urandom
from typing import TYPE_CHECKING, Final
from unittest.mock import AsyncMock, Mock

import pytest

import pyrogram
from pyrogram import raw
from pyrogram.errors import BadMsgNotification
from pyrogram.crypto import aes, mtproto
from pyrogram.raw.core import (
    FutureSalt,
    FutureSalts,
    Int,
    Long,
    Message,
    MsgContainer,
    TLObject,
)
from pyrogram.session.session import AuthKeyNotFound, Result, Session, SessionState

if TYPE_CHECKING:
    from concurrent.futures import Executor

_DC_ID: Final[int] = 2
_PORT: Final[int] = 443
_AUTH_KEY: Final[bytes] = bytes(256)
_PACKET: Final[bytes] = b"one packet"

# The salt the session holds before the server offers a new one, and the one it offers.
_STALE_SALT: Final[int] = 111
_NEW_SALT: Final[int] = 999

# The two salts of a pool: the one in use, and the one that takes over from it.
_CURRENT_SALT: Final[int] = 222
_NEXT_SALT: Final[int] = 333

# How long the server gives a salt, and how much of it is left when a test starts.
_SALT_LIFETIME: Final[int] = 30 * 60
_SALT_LEFT: Final[int] = 30

# `bad_server_salt` error code: "incorrect server salt".
#  https://core.telegram.org/mtproto/service_messages_about_messages#notice-of-ignored-error-message
_INCORRECT_SERVER_SALT: Final[int] = 48

# `bad_msg_notification` error codes: `msg_id` too low or too high and `msg_seqno` too
#  low or too high, which a re-send with a new identity recovers, and "incorrect two
#  lower order `msg_id` bits", a client bug no re-send can fix.
#  https://core.telegram.org/mtproto/service_messages_about_messages#notice-of-ignored-error-message
_MSG_ID_TOO_LOW: Final[int] = 16
_MSG_ID_TOO_HIGH: Final[int] = 17
_MSG_ID_NOT_DIVISIBLE_BY_FOUR: Final[int] = 18
_MSG_SEQNO_TOO_LOW: Final[int] = 32
_MSG_SEQNO_TOO_HIGH: Final[int] = 33

# Long enough that a `stop()` which does not wait would have returned several times
#  over, short enough to keep the suite quick.
_NOT_DONE_TIMEOUT: Final[float] = 0.1

# What `Session.STOP_TIMEOUT` is replaced with, so a test of the cancelling path does
#  not sit through the real grace period.
_SHORT_STOP_TIMEOUT: Final[float] = 0.05


class StubProtocol:
    def __init__(self) -> None:
        # `handle_packet` unpacks in this executor; `None` means the loop default one.
        self.crypto_executor: Executor | None = None


class StubConnection:
    def __init__(self) -> None:
        self.closed = asyncio.Event()
        self.packets = [_PACKET]
        self.sent: list[bytes] = []
        self.protocol = StubProtocol()

    async def connect(self) -> None:
        pass

    async def send(self, payload: bytes) -> None:
        self.sent.append(payload)

    async def recv(self) -> bytes | None:
        if self.packets:
            return self.packets.pop()

        await self.closed.wait()
        return None

    async def close(self) -> None:
        self.closed.set()


class AnsweringConnection(StubConnection):
    """Answers every awaited request with the next of `answers`, as the server would"""

    def __init__(self, *, session: Session, answers: list[TLObject]) -> None:
        super().__init__()

        self._session = session
        self._answers = answers

    async def send(self, payload: bytes) -> None:
        await super().send(payload)

        for msg_id in self._session.results:
            self._session.results.resolve(msg_id, answer=self._answers.pop(0))


def _bad_msg_notification(*, error_code: int) -> raw.types.BadMsgNotification:
    return raw.types.BadMsgNotification(
        bad_msg_id=0,
        bad_msg_seqno=0,
        error_code=error_code,
    )


def _session() -> Session:
    client = pyrogram.Client("test", api_id=1, api_hash="0" * 32, in_memory=True)

    return Session(client, _DC_ID, "127.0.0.1", _PORT, _AUTH_KEY, test_mode=True)


def _started_session() -> Session:
    session = _session()

    session.connection = StubConnection()
    session._state = SessionState.STARTED
    session.is_started.set()

    return session


async def test_outgoing_message_serializes_once_when_packed() -> None:
    body = raw.functions.Ping(ping_id=1).write()
    request = Mock(write=Mock(return_value=body))
    message = await _session().msg_factory.create(request)
    request.write.assert_not_called()

    packet = message.write()

    request.write.assert_called_once_with()
    assert message.length == len(body)
    assert packet == Long(message.msg_id) + Int(message.seq_no) + Int(len(body)) + body


def _pack_as_server(message: Message, *, session_id: bytes, auth_key: bytes) -> bytes:
    """`pyrogram.crypto.mtproto.pack`, in the direction the server writes.

    The outer salt is the sender's own and `unpack` skips it, so it is left at zero.
    """
    data: bytes = Long(0) + session_id + message.write()
    padding = urandom(-(len(data) + 12) % 16 + 12)

    # 96 = 88 + 8, the offset an incoming message keys on.
    msg_key = sha256(auth_key[96 : 96 + 32] + data + padding).digest()[8:24]
    aes_key, aes_iv = mtproto.kdf(auth_key, msg_key, False)

    return (
        sha1(auth_key).digest()[-8:] + msg_key + aes.ige256_encrypt(data + padding, aes_key, aes_iv)
    )


async def _server_packet(*, session: Session, body: TLObject) -> bytes:
    """Pack a body into the packet a server would have written"""
    # A server message identity is odd, and the factory allocates client ones.
    message = Message(
        body,
        await session.msg_factory.allocate_message_identity() + 1,
        1,
        len(body),
    )

    return _pack_as_server(
        message,
        session_id=session.session_id,
        auth_key=session.auth_key,
    )


async def _bad_server_salt_packet(*, session: Session, bad_msg_id: int) -> bytes:
    body = raw.types.BadServerSalt(
        bad_msg_id=bad_msg_id,
        bad_msg_seqno=0,
        error_code=_INCORRECT_SERVER_SALT,
        new_server_salt=_NEW_SALT,
    )

    return await _server_packet(
        session=session,
        body=body,
    )


def _last_sent_salt(session: Session) -> int:
    """Read back the salt the session packed its last outgoing message with"""
    connection = session.connection
    assert isinstance(connection, StubConnection)

    # `mtproto.pack` writes `auth_key_id` (8 bytes) and `msg_key` (16), then the
    #  encrypted block, which opens on the salt.
    payload = connection.sent[-1]
    aes_key, aes_iv = mtproto.kdf(session.auth_key, payload[8:24], True)

    return Long.read(BytesIO(aes.ige256_decrypt(payload[24:], aes_key, aes_iv)))


async def _future_salts_packet(
    *,
    session: Session,
    req_msg_id: int,
    salts: list[FutureSalt],
) -> bytes:
    body = FutureSalts(
        req_msg_id=req_msg_id,
        now=int(session.client.server_time),
        salts=salts,
    )

    return await _server_packet(
        session=session,
        body=body,
    )


async def _take_future_salts(*, session: Session, salts: list[FutureSalt]) -> None:
    """Answer the `GetFutureSalts` the session sends, the way the server would"""
    requesting = asyncio.ensure_future(session._update_future_salts())

    while not session.results and not requesting.done():
        await asyncio.sleep(0)

    assert session.results, "the session asked for no future salts"

    await session.handle_packet(
        await _future_salts_packet(
            session=session,
            req_msg_id=next(iter(session.results)),
            salts=salts,
        ),
    )

    await requesting


def _pool_expiring_now(session: Session) -> list[FutureSalt]:
    """A pool of two: a salt with seconds left, and the one that succeeds it"""
    now = int(session.client.server_time)

    return [
        FutureSalt(
            valid_since=now - _SALT_LIFETIME,
            valid_until=now + _SALT_LEFT,
            salt=_CURRENT_SALT,
        ),
        FutureSalt(
            valid_since=now + _SALT_LEFT,
            valid_until=now + _SALT_LEFT + _SALT_LIFETIME,
            salt=_NEXT_SALT,
        ),
    ]


def _recorded_future_salts_requests(session: Session, *, valid_for: int) -> list[TLObject]:
    """Answer every `GetFutureSalts` where it is sent, and collect what was asked"""
    requests: list[TLObject] = []

    async def send(
        data: TLObject,
        *,
        wait_response: bool = True,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> FutureSalts:
        requests.append(data)

        # The second entry is what keeps the pool from emptying as the first is
        #  promoted, so the threshold is what decides the next request rather than
        #  the pool being empty.
        now = int(session.client.server_time)
        expires_at: int = now + valid_for
        salts = [
            FutureSalt(
                valid_since=now - _SALT_LIFETIME,
                valid_until=expires_at,
                salt=_CURRENT_SALT,
            ),
            FutureSalt(
                valid_since=expires_at,
                valid_until=expires_at + _SALT_LIFETIME,
                salt=_NEXT_SALT,
            ),
        ]

        return FutureSalts(
            req_msg_id=0,
            now=now,
            salts=salts,
        )

    session.send = send

    return requests


async def test_stop_waits_for_the_packet_it_is_still_handling() -> None:
    session = _started_session()

    release = asyncio.Event()
    handled: bool = False

    async def handle_packet(packet: bytes) -> None:
        nonlocal handled

        await release.wait()
        handled = True

    session.handle_packet = handle_packet
    session.recv_task = asyncio.create_task(session.recv_worker())

    await asyncio.sleep(0)

    stopping = asyncio.ensure_future(session.stop())

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(asyncio.shield(stopping), _NOT_DONE_TIMEOUT)

    assert not handled

    release.set()
    await stopping

    assert handled
    assert session.pending_tasks == set()


async def test_stop_cancels_a_packet_that_will_not_finish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Session, "STOP_TIMEOUT", _SHORT_STOP_TIMEOUT)

    session = _started_session()

    async def handle_packet(packet: bytes) -> None:
        await asyncio.Event().wait()

    session.handle_packet = handle_packet
    session.recv_task = asyncio.create_task(session.recv_worker())

    await asyncio.sleep(0)

    handling = next(iter(session.pending_tasks))

    await session.stop()

    assert handling.cancelled()
    assert session.pending_tasks == set()


async def test_a_finished_task_leaves_the_pending_set() -> None:
    session = _started_session()

    task = session._create_tracked_task(asyncio.sleep(0))

    assert session.pending_tasks == {task}

    await task
    await asyncio.sleep(0)

    assert session.pending_tasks == set()


async def test_a_restart_queued_before_stop_does_not_reconnect() -> None:
    session = _started_session()

    started: bool = False

    async def start() -> None:
        nonlocal started

        started = True

    session.start = start

    # The task is only scheduled here: it runs once the loop is yielded to, which is
    #  after the stop below, and that is the order the client shuts down in.
    restarting = asyncio.create_task(session.restart())

    await session.stop()
    await restarting

    assert not started
    assert session.state is SessionState.STOPPED


async def test_a_restart_already_starting_is_stopped_again() -> None:
    session = _started_session()

    starting = asyncio.Event()
    release = asyncio.Event()

    async def start() -> None:
        starting.set()
        await release.wait()

        session._state = SessionState.STARTED
        session.is_started.set()

    session.start = start
    restarting = asyncio.create_task(session.restart())

    await starting.wait()
    await session.stop()

    release.set()
    await restarting

    assert session.state is SessionState.STOPPED
    assert not session.is_started.is_set()


@pytest.mark.parametrize(
    ("error_code", "error_message"),
    [
        pytest.param(
            404,
            "Auth key not found in the system. Try again or delete your session file "
            "and log in again with your phone number or bot token.",
            id="auth-key-not-found",
        ),
        pytest.param(
            429,
            "Transport flood. Please slow down your requests.",
            id="transport-flood",
        ),
    ],
)
async def test_a_transport_error_on_a_started_session_restarts_it(
    caplog: pytest.LogCaptureFixture,
    *,
    error_code: int,
    error_message: str,
) -> None:
    session = _started_session()

    restarted = asyncio.Event()

    async def restart() -> None:
        session.is_started.set()
        restarted.set()

    session.restart = restart

    # Before: `-404` raised `AuthKeyNotFound` ahead of the restart, so the session
    #  stayed `STARTED` with nothing reading its connection.
    await _receive_transport_error(session, error_code=error_code)
    await asyncio.wait_for(restarted.wait(), _NOT_DONE_TIMEOUT)

    # The transport code remains visible even when reconnect succeeds.
    assert f"Server sent transport error: {error_code} ({error_message})" in caplog.messages


class RestartCounter:
    def __init__(self, session: Session) -> None:
        self.session = session
        self._count: int = 0

    @property
    def count(self) -> int:
        return self._count

    async def __call__(self) -> None:
        self._count += 1
        self.session.is_started.set()


async def _receive_transport_error(
    session: Session,
    *,
    error_code: int,
) -> None:
    # A transport error is a 4-byte packet holding the negated code.
    session.connection.packets = [Int(-error_code)]

    session.client.is_connected = True
    session.recv_task = asyncio.create_task(session.recv_worker())
    if error_code == 404:
        with pytest.raises(AuthKeyNotFound):
            await session.recv_task
    else:
        await session.recv_task
    if session.restart_task is not None:
        await asyncio.wait_for(session.restart_task, _NOT_DONE_TIMEOUT)


async def _wait_until_stopped(session: Session) -> None:
    while session.state is not SessionState.STOPPED:
        await asyncio.sleep(0)


async def test_a_key_the_server_keeps_rejecting_ends_in_auth_key_not_found(
    caplog: pytest.LogCaptureFixture,
) -> None:
    session = _started_session()
    session.restart = RestartCounter(session)

    for _ in range(Session.TRANSPORT_ERROR_RETRIES):
        await _receive_transport_error(session, error_code=404)

    # The reconnect in flight: `start()` waits for its `Ping`, a call waits for the start.
    session.is_started.clear()
    session._state = SessionState.STARTING

    pinging = asyncio.ensure_future(session.send(raw.functions.Ping(ping_id=0)))
    invoking = asyncio.ensure_future(session.invoke(raw.functions.help.GetConfig()))

    while not session.results:
        await asyncio.sleep(0)

    # Before: every `-404` restarted the session, forever.
    await _receive_transport_error(session, error_code=404)

    for call in (pinging, invoking):
        with pytest.raises(AuthKeyNotFound):
            await asyncio.wait_for(call, _NOT_DONE_TIMEOUT)

    await asyncio.wait_for(_wait_until_stopped(session), _NOT_DONE_TIMEOUT)

    assert session.restart.count == Session.TRANSPORT_ERROR_RETRIES
    assert any(
        message.endswith(
            f": transport error 404 on {Session.TRANSPORT_ERROR_RETRIES + 1} connections in a row, "
            "the server no longer knows its auth key"
        )
        for message in caplog.messages
    )


def _started_media_session(client: pyrogram.Client) -> Session:
    session = Session(client, _DC_ID, "127.0.0.1", _PORT, _AUTH_KEY, test_mode=True, is_media=True)

    session.connection = StubConnection()
    session._state = SessionState.STARTED
    session.is_started.set()

    return session


async def _give_up(session: Session) -> None:
    session.restart = RestartCounter(session)

    for _ in range(Session.TRANSPORT_ERROR_RETRIES + 1):
        await _receive_transport_error(session, error_code=404)

    await asyncio.wait_for(_wait_until_stopped(session), _NOT_DONE_TIMEOUT)


async def test_a_media_session_that_gave_up_leaves_the_client() -> None:
    client = pyrogram.Client("test", api_id=1, api_hash="0" * 32, in_memory=True)
    media_session = client.media_sessions[_DC_ID] = _started_media_session(client)

    # Before: the stopped session stayed here, and `get_session()` handed it to the next call.
    await _give_up(media_session)

    assert _DC_ID not in client.media_sessions


async def test_a_media_session_that_gave_up_takes_the_session_it_borrowed_the_key_from() -> None:
    client = pyrogram.Client("test", api_id=1, api_hash="0" * 32, in_memory=True)

    # Off the home DC the media session borrows the key of the DC's own session.
    dc_session = client.sessions[_DC_ID] = _started_session()
    dc_session.client = client
    media_session = client.media_sessions[_DC_ID] = _started_media_session(client)

    await _give_up(media_session)
    await asyncio.wait_for(_wait_until_stopped(dc_session), _NOT_DONE_TIMEOUT)

    # Kept, a new media session would borrow the same rejected key.
    assert _DC_ID not in client.sessions
    with pytest.raises(AuthKeyNotFound):
        await asyncio.wait_for(dc_session._wait_started_or_auth_key_gone(), _NOT_DONE_TIMEOUT)


async def test_a_media_session_that_gave_up_leaves_a_session_with_another_key() -> None:
    client = pyrogram.Client("test", api_id=1, api_hash="0" * 32, in_memory=True)

    dc_session = client.sessions[_DC_ID] = _started_session()
    dc_session.auth_key = bytes([1]) * 256
    media_session = client.media_sessions[_DC_ID] = _started_media_session(client)

    await _give_up(media_session)

    assert client.sessions[_DC_ID] is dc_session
    assert dc_session.state is SessionState.STARTED


async def test_a_media_session_that_gave_up_leaves_the_one_that_replaced_it() -> None:
    client = pyrogram.Client("test", api_id=1, api_hash="0" * 32, in_memory=True)
    media_session = _started_media_session(client)
    replacement = client.media_sessions[_DC_ID] = _started_media_session(client)

    await _give_up(media_session)

    assert client.media_sessions[_DC_ID] is replacement


@pytest.mark.parametrize(
    ("transport_error_count", "delay"),
    [
        pytest.param(0, None, id="none-after-other-errors"),
        pytest.param(1, 1, id="first"),
        pytest.param(3, 4, id="third"),
        pytest.param(6, 32, id="last"),
        pytest.param(10, 32, id="capped"),
    ],
)
async def test_a_restart_after_a_transport_error_waits_longer_each_time(
    monkeypatch: pytest.MonkeyPatch,
    *,
    transport_error_count: int,
    delay: int | None,
) -> None:
    session = _started_session()
    session._transport_error_count = transport_error_count

    async def start() -> None:
        pass

    session.start = start

    sleeps: list[float] = []
    states: list[SessionState] = []
    sleep = asyncio.sleep

    # The wait comes after the stop: before it, the session is `STARTED` with no receive worker.
    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        states.append(session.state)

        await sleep(0)

    monkeypatch.setattr(asyncio, "sleep", record_sleep)

    await session.restart()

    assert sleeps == ([] if delay is None else [Session.RETRY_DELAY * delay])
    assert states == ([] if delay is None else [SessionState.STOPPED])


async def test_an_answered_invoke_leaves_nothing_waiting_for_the_auth_key_to_go() -> None:
    session = _started_session()

    async def send(
        data: TLObject,
        *,
        wait_response: bool = True,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> raw.types.Pong:
        return raw.types.Pong(
            msg_id=0,
            ping_id=0,
        )

    session.send = send

    for _ in range(3):
        await session.invoke(raw.functions.Ping(ping_id=0))

    await asyncio.sleep(0)

    assert asyncio.all_tasks() == {asyncio.current_task()}


async def test_cancelling_an_invoke_during_reconnect_drains_both_waiters() -> None:
    session = _session()
    before = asyncio.all_tasks()
    request = asyncio.create_task(session.invoke(raw.functions.help.GetConfig()))
    await asyncio.sleep(0)
    request.cancel()
    with pytest.raises(asyncio.CancelledError):
        await request
    assert asyncio.all_tasks() == before


async def test_a_transport_flood_backs_off_and_never_gives_up() -> None:
    session = _started_session()
    session.restart = RestartCounter(session)

    for _ in range(Session.TRANSPORT_ERROR_RETRIES + 1):
        await _receive_transport_error(session, error_code=429)

    assert session.restart.count == Session.TRANSPORT_ERROR_RETRIES + 1
    assert session._transport_error_count == Session.TRANSPORT_ERROR_RETRIES + 1
    assert session.state is SessionState.STARTED


async def test_a_404_after_other_transport_errors_counts_from_one() -> None:
    session = _started_session()
    session.restart = RestartCounter(session)

    for _ in range(Session.TRANSPORT_ERROR_RETRIES):
        await _receive_transport_error(session, error_code=429)

    await _receive_transport_error(session, error_code=404)

    assert session._transport_error_count == 1
    assert session.state is SessionState.STARTED


async def test_a_packet_that_decrypts_resets_the_transport_error_count() -> None:
    session = _started_session()
    session.restart = RestartCounter(session)

    for _ in range(Session.TRANSPORT_ERROR_RETRIES):
        await _receive_transport_error(session, error_code=404)

    pong = raw.types.Pong(
        msg_id=0,
        ping_id=0,
    )
    packet = await _server_packet(
        session=session,
        body=pong,
    )

    await session.handle_packet(packet)

    await _receive_transport_error(session, error_code=404)

    assert session.restart.count == Session.TRANSPORT_ERROR_RETRIES + 1
    assert session.state is SessionState.STARTED


@pytest.mark.parametrize(
    "worker",
    [
        pytest.param("ping_task", id="ping"),
        pytest.param("recv_task", id="recv"),
    ],
)
async def test_a_restart_gets_past_a_worker_that_died(worker: str) -> None:
    session = _started_session()

    async def die() -> None:
        raise AttributeError("'BadMsgNotification' object has no attribute 'salts'")

    setattr(session, worker, asyncio.create_task(die()))
    await asyncio.sleep(0)

    started: bool = False

    async def start() -> None:
        nonlocal started

        started = True

    session.start = start

    # Before: `restart()` raised the worker's `AttributeError` and the session stayed
    #  `STOPPING`, so every later `invoke` failed after `WAIT_TIMEOUT`.
    await session.restart()

    assert started
    assert getattr(session, worker) is None


async def test_stop_preserves_an_answer_received_before_send_returns() -> None:
    session = _started_session()

    async def answer_and_stop(payload: bytes) -> None:
        (msg_id,) = session.results
        pong = raw.types.Pong(msg_id=msg_id, ping_id=42)
        await session.handle_packet(await _server_packet(session=session, body=pong))
        await session.stop()

    session.connection.send = answer_and_stop
    result = await session.send(raw.functions.Ping(ping_id=42))

    assert result.ping_id == 42
    assert session.results == {}


async def test_request_timeout_drains_the_waiter() -> None:
    session = _started_session()
    pending = []

    async def no_answer(payload: bytes) -> None:
        pending.extend(session.results.values())

    session.connection.send = no_answer
    with pytest.raises(TimeoutError, match="Request timed out"):
        await session.send(raw.functions.Ping(ping_id=0), timeout=0)

    assert not pending[0].event.is_set()
    assert asyncio.all_tasks() == {asyncio.current_task()}
    assert session.results == {}


async def test_a_second_answer_to_the_same_request_is_ignored() -> None:
    session = _started_session()
    msg_id = await session.msg_factory.allocate_message_identity()
    future = session.results.add(msg_id)

    first, second = (
        raw.types.Pong(
            msg_id=msg_id,
            ping_id=ping_id,
        )
        for ping_id in (1, 2)
    )

    for pong in (first, second):
        packet = await _server_packet(
            session=session,
            body=pong,
        )

        await session.handle_packet(packet)

    assert future.value == first


async def test_a_send_failing_after_stop_leaves_no_unretrieved_exception() -> None:
    session = _started_session()
    unretrieved: list[str] = []
    asyncio.get_running_loop().set_exception_handler(
        lambda _, context: unretrieved.append(context["message"]),
    )

    async def stop_then_fail(payload: bytes) -> None:
        await session.stop()
        raise ConnectionResetError

    session.connection.send = stop_then_fail
    with pytest.raises(ConnectionResetError):
        await session.send(raw.functions.Ping(ping_id=0))

    gc.collect()
    await asyncio.sleep(0)

    assert unretrieved == []


async def test_stop_fails_the_request_still_waiting_for_its_answer() -> None:
    session = _started_session()

    sending = asyncio.ensure_future(session.send(raw.functions.Ping(ping_id=0)))

    while not session.results:
        await asyncio.sleep(0)

    await session.stop()

    with pytest.raises(TimeoutError, match="stopped"):
        await asyncio.wait_for(sending, _NOT_DONE_TIMEOUT)

    assert session.results == {}


async def test_stop_empties_the_pending_requests_before_any_waiter_runs() -> None:
    session = _started_session()
    future = session.results.add(await session.msg_factory.allocate_message_identity())

    await session.stop()

    assert session.results == {}
    assert isinstance(future.exception, TimeoutError)


async def test_a_cancelled_request_leaves_no_waiter_behind() -> None:
    session = _started_session()

    sending = asyncio.ensure_future(session.send(raw.functions.Ping(ping_id=0)))

    while not session.results:
        await asyncio.sleep(0)

    (future,) = session.results.values()
    sending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sending

    assert not future.event.is_set()
    assert asyncio.all_tasks() == {asyncio.current_task()}
    assert session.results == {}


async def test_a_restart_keeps_the_acks_the_session_still_owes() -> None:
    session = _started_session()

    # A server message identity is odd, and its ack was never flushed.
    unacked_msg_id: int = await session.msg_factory.allocate_message_identity() + 1
    session.pending_acks.add(unacked_msg_id)

    # The half of `restart()` that runs before it reconnects.
    await session._stop()

    assert session.pending_acks == {unacked_msg_id}


def _recorded_sends(session: Session) -> list[TLObject]:
    """Replace `session.send` with one that only records what it is given"""
    sent: list[TLObject] = []

    async def send(
        data: TLObject,
        wait_response: bool = True,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> None:
        sent.append(data)

    session.send = send

    return sent


async def _updates_too_long_packet(session: Session) -> bytes:
    """A content-related server message, which the session owes an ack for"""
    return await _server_packet(
        session=session,
        body=raw.types.UpdatesTooLong(),
    )


async def test_the_acks_leave_once_the_threshold_is_owed() -> None:
    session = _started_session()
    sent = _recorded_sends(session)

    for _ in range(Session.ACKS_THRESHOLD - 1):
        await session.handle_packet(await _updates_too_long_packet(session))

    assert sent == []

    await session.handle_packet(await _updates_too_long_packet(session))

    assert [type(data) for data in sent] == [raw.types.MsgsAck]
    assert len(sent[0].msg_ids) == Session.ACKS_THRESHOLD
    assert session.pending_acks == set()


async def test_no_ack_is_sent_when_none_is_owed() -> None:
    session = _started_session()
    sent = _recorded_sends(session)

    await session._send_acks()

    assert sent == []


async def test_an_ack_queued_while_the_acks_are_on_their_way_stays_owed() -> None:
    session = _started_session()

    sent_msg_id: int = await session.msg_factory.allocate_message_identity() + 1
    late_msg_id: int = await session.msg_factory.allocate_message_identity() + 1

    session.pending_acks.add(sent_msg_id)

    async def send(
        data: TLObject,
        wait_response: bool = True,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> None:
        # Another `handle_packet` queues an ack while these are being sent.
        session.pending_acks.add(late_msg_id)

    session.send = send

    await session._send_acks()

    assert session.pending_acks == {late_msg_id}


async def test_the_ping_task_sends_a_single_owed_ack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Above zero, for the reason `test_the_ping_task_outlives_a_bad_msg_notification_for_its_future_salts` gives.
    monkeypatch.setattr(Session, "PING_INTERVAL", _SHORT_STOP_TIMEOUT / 10)

    session = _started_session()
    sent: list[TLObject] = []
    acked = asyncio.Event()

    # A server message identity is odd.
    owed_msg_id: int = await session.msg_factory.allocate_message_identity() + 1
    session.pending_acks.add(owed_msg_id)

    async def send(
        data: TLObject,
        wait_response: bool = True,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> None:
        sent.append(data)

        if isinstance(data, raw.types.MsgsAck):
            acked.set()

    async def update_future_salts() -> None:
        pass

    session.send = send
    session._update_future_salts = update_future_salts
    ping_task = asyncio.create_task(session.ping_worker())

    await asyncio.wait_for(acked.wait(), _NOT_DONE_TIMEOUT)

    session.ping_task_event.set()
    await ping_task

    acks = [data for data in sent if isinstance(data, raw.types.MsgsAck)]

    assert acks == [raw.types.MsgsAck(msg_ids=[owed_msg_id])]
    assert session.pending_acks == set()


async def test_the_ping_task_keeps_an_owed_ack_its_send_failed_to_carry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Session, "PING_INTERVAL", _SHORT_STOP_TIMEOUT / 10)

    session = _started_session()
    ack_attempts: list[TLObject] = []
    acked = asyncio.Event()

    owed_msg_id: int = await session.msg_factory.allocate_message_identity() + 1
    session.pending_acks.add(owed_msg_id)

    async def send(
        data: TLObject,
        wait_response: bool = True,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> None:
        if not isinstance(data, raw.types.MsgsAck):
            return

        ack_attempts.append(data)

        # What every transport send failure becomes.
        if len(ack_attempts) == 1:
            raise OSError("connection lost")

        acked.set()

    async def update_future_salts() -> None:
        pass

    session.send = send
    session._update_future_salts = update_future_salts
    ping_task = asyncio.create_task(session.ping_worker())

    await asyncio.wait_for(acked.wait(), _NOT_DONE_TIMEOUT)

    session.ping_task_event.set()
    await ping_task

    assert ack_attempts == [raw.types.MsgsAck(msg_ids=[owed_msg_id])] * 2
    assert session.pending_acks == set()


async def test_a_rejected_message_does_not_drop_the_rest_of_its_container() -> None:
    session = _started_session()

    ping_msg_id = await session.msg_factory.allocate_message_identity()
    session.results.add(ping_msg_id)

    # Server identities are odd: 1 modulo 4 for an answer, 3 for anything else. The
    #  re-sent message keeps its older identity, which is below the one stored first.
    base_msg_id = await session.msg_factory.allocate_message_identity()
    resent_msg_id: int = base_msg_id + 3
    new_session_msg_id: int = base_msg_id + 7
    pong_msg_id: int = base_msg_id + 9
    container_msg_id: int = base_msg_id + 13

    new_session_created = raw.types.NewSessionCreated(
        first_msg_id=ping_msg_id,
        unique_id=0,
        server_salt=0,
    )
    resent_update = raw.types.UpdatesTooLong()
    pong = raw.types.Pong(
        msg_id=ping_msg_id,
        ping_id=0,
    )
    container = MsgContainer(
        [
            Message(new_session_created, new_session_msg_id, 2, len(new_session_created)),
            Message(resent_update, resent_msg_id, 3, len(resent_update)),
            Message(pong, pong_msg_id, 4, len(pong)),
        ],
    )

    await session.handle_packet(
        _pack_as_server(
            Message(container, container_msg_id, 4, len(container)),
            session_id=session.session_id,
            auth_key=session.auth_key,
        ),
    )

    # Was "Restarting session due to - TimeoutError - Request timed out" from `start()`.
    assert session.results[ping_msg_id].value == pong
    assert session.stored_msg_ids == [new_session_msg_id, pong_msg_id]


async def test_a_bad_server_salt_nobody_awaits_still_updates_the_salt() -> None:
    session = _started_session()
    session.salt = _STALE_SALT

    # `ping_worker` sends with `wait_response=False`, so no future is registered.
    ping_msg_id = await session.msg_factory.allocate_message_identity()

    await session.handle_packet(
        await _bad_server_salt_packet(
            session=session,
            bad_msg_id=ping_msg_id,
        ),
    )

    assert ping_msg_id not in session.results
    assert session.salt == _NEW_SALT


async def test_a_bad_server_salt_still_resolves_the_call_that_waits_for_it() -> None:
    session = _started_session()
    session.salt = _STALE_SALT

    awaited_msg_id = await session.msg_factory.allocate_message_identity()
    session.results.add(awaited_msg_id)

    await session.handle_packet(
        await _bad_server_salt_packet(
            session=session,
            bad_msg_id=awaited_msg_id,
        ),
    )

    assert isinstance(session.results[awaited_msg_id].value, raw.types.BadServerSalt)
    assert session.salt == _NEW_SALT


async def test_the_session_packs_with_the_pooled_salt_once_the_current_one_expires() -> None:
    session = _started_session()

    await _take_future_salts(
        session=session,
        salts=_pool_expiring_now(session),
    )

    await session.send(raw.functions.Ping(ping_id=0), wait_response=False)

    assert _last_sent_salt(session) == _CURRENT_SALT

    # Past the first salt's `valid_until`, and nothing has sent a `BadServerSalt`.
    session.client._server_time_offset += _SALT_LEFT + 1

    await session.send(raw.functions.Ping(ping_id=0), wait_response=False)

    assert _last_sent_salt(session) == _NEXT_SALT
    assert session.results == {}


async def test_future_salts_are_not_asked_for_twice_within_the_minute() -> None:
    session = _started_session()

    # A salt already inside the threshold, so the interval is the one thing left
    #  that can stop the second request.
    requests = _recorded_future_salts_requests(session, valid_for=_SALT_LEFT)

    await session._update_future_salts()
    await session._update_future_salts()

    assert len(requests) == 1


async def test_future_salts_are_asked_for_before_the_current_salt_expires() -> None:
    session = _started_session()

    # A salt that outlives the interval below, but not by the whole threshold.
    requests = _recorded_future_salts_requests(
        session,
        valid_for=Session.FUTURE_SALTS_INTERVAL + _SALT_LEFT,
    )

    await session._update_future_salts()

    session.client._server_time_offset += Session.FUTURE_SALTS_INTERVAL + 1

    await session._update_future_salts()

    assert len(requests) == 2
    assert session.salt_valid_until > session.client.server_time


@pytest.mark.parametrize(
    "state",
    [
        pytest.param(SessionState.STOPPED, id="never-started"),
        pytest.param(SessionState.STARTING, id="left-starting-by-a-failed-start"),
    ],
)
async def test_invoke_on_a_session_that_is_not_running_raises(
    state: SessionState,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Short enough to keep the suite quick, and `invoke()` waits it out in full
    #  before it gives up on a session that is not running.
    monkeypatch.setattr(Session, "WAIT_TIMEOUT", 0.05)

    session = _session()
    session._state = state

    with pytest.raises(TimeoutError) as raised:
        await session.invoke(raw.functions.help.GetConfig())

    message = str(raised.value)

    assert 'invoke "help.GetConfig"' in message

    # `Session.__str__` carries the state, so this pins the message on both parameters.
    assert str(session) in message


def _client_message(session: Session, payload: bytes) -> Message:
    aes_key, aes_iv = mtproto.kdf(session.auth_key, payload[8:24], True)
    plain = BytesIO(aes.ige256_decrypt(payload[24:], aes_key, aes_iv))
    plain.read(16)  # salt and session id
    return Message.read(plain)


@pytest.mark.parametrize("history", ["recent", "stored"])
@pytest.mark.parametrize("duplicate_count,pending", [(1, False), (30, True)])
async def test_known_duplicates_ack_without_restart_or_hiding_fresh_pong(
    history: str, duplicate_count: int, pending: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = _started_session()
    monkeypatch.setattr(Session, "ACKS_THRESHOLD", 1)
    restarted: list[str] = []
    monkeypatch.setattr(session, "schedule_restart", restarted.append)
    request = await session.msg_factory.allocate_message_identity()
    session.results[request] = Result()
    duplicate_id = await session.msg_factory.allocate_message_identity() + 1
    fresh_id = await session.msg_factory.allocate_message_identity() + 1
    getattr(session, f"{history}_msg_ids").append(duplicate_id)
    if pending:
        session.pending_acks.add(duplicate_id)
    duplicate = raw.types.NewSessionCreated(first_msg_id=1, unique_id=2, server_salt=3)
    pong = raw.types.Pong(msg_id=request, ping_id=7)
    messages = [Message(duplicate, duplicate_id, 1, len(duplicate))] * duplicate_count
    messages.append(Message(pong, fresh_id, 2, len(pong)))

    await session.handle_packet(await _server_packet(session=session, body=MsgContainer(messages)))

    assert restarted == []
    assert session.results[request].event.is_set()
    assert session.results[request].value == pong
    assert session.ignore_count == 0
    assert duplicate_id in getattr(session, f"{history}_msg_ids")
    assert isinstance(session.connection, StubConnection)
    assert len(session.connection.sent) == 1
    ack = _client_message(session, session.connection.sent[0]).body
    assert isinstance(ack, raw.types.MsgsAck)
    assert ack.msg_ids == [duplicate_id]
    assert session.pending_acks == set()


async def test_matched_bad_msg_code16_recovers_clock_with_stored_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("pyrogram.client.time.time", lambda: 1_700_000_000.0)
    session = _started_session()
    session.client._server_time_offset = -60
    session.stored_msg_ids = [await session.msg_factory.allocate_message_identity() - 3]
    server_id = (1_700_000_000 << 32) + 1
    assert isinstance(session.connection, StubConnection)

    async def answer(payload: bytes) -> None:
        request = _client_message(session, payload)
        body = raw.types.BadMsgNotification(
            bad_msg_id=request.msg_id, bad_msg_seqno=request.seq_no, error_code=16
        )
        await session.handle_packet(
            _pack_as_server(
                Message(body, server_id, 0, len(body)),
                session_id=session.session_id,
                auth_key=session.auth_key,
            )
        )

    monkeypatch.setattr(session.connection, "send", answer)
    with pytest.raises(BadMsgNotification) as rejected:
        await session.send(raw.functions.Ping(ping_id=0), timeout=0.1)

    assert rejected.value.code == 16
    assert session.client._server_time_offset == 0
    assert server_id in session.stored_msg_ids
    assert session.ignore_count == 0
    assert session.results == {}
    assert await session.msg_factory.allocate_message_identity() > server_id - 2**32


async def test_fresh_seq0_bootstraps_clock_without_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("pyrogram.client.time.time", lambda: 1_700_000_000.0)
    session = _started_session()
    session.client._server_time_offset = -60
    request = await session.msg_factory.allocate_message_identity()
    session.results[request] = Result()
    pong = raw.types.Pong(msg_id=request, ping_id=0)
    server_id = (1_700_000_000 << 32) + 1

    await session.handle_packet(
        _pack_as_server(
            Message(pong, server_id, 0, len(pong)),
            session_id=session.session_id,
            auth_key=session.auth_key,
        )
    )

    assert session.client._server_time_offset == 0
    assert session.results[request].event.is_set()
    assert session.results[request].value == pong
    assert session.stored_msg_ids == [server_id]


@pytest.mark.parametrize("detailed_type", [raw.types.MsgDetailedInfo, raw.types.MsgNewDetailedInfo])
async def test_detailed_info_pending_ack_does_not_hide_unprocessed_answer(detailed_type) -> None:
    session = _started_session()
    request = await session.msg_factory.allocate_message_identity()
    session.results[request] = Result()
    answer_id = await session.msg_factory.allocate_message_identity() + 1
    session.stored_msg_ids = [answer_id - 4]
    pong = raw.types.Pong(msg_id=request, ping_id=7)
    answer = raw.types.RpcResult(req_msg_id=request, result=pong)
    kwargs = {"msg_id": request} if detailed_type is raw.types.MsgDetailedInfo else {}
    detail = detailed_type(answer_msg_id=answer_id, bytes=len(answer), status=0, **kwargs)
    await session.handle_packet(await _server_packet(session=session, body=detail))
    assert answer_id in session.pending_acks
    assert answer_id not in session.stored_msg_ids

    await session.handle_packet(
        await _server_packet(
            session=session,
            body=MsgContainer([Message(answer, answer_id, 1, len(answer))]),
        )
    )

    assert session.results[request].event.is_set()
    assert session.results[request].value == pong
    assert answer_id in session.stored_msg_ids
    assert session.ignore_count == 0


@pytest.mark.parametrize("rejection", ["recent", "stored", "below-min", "too-old", "too-new"])
async def test_rejected_container_item_does_not_hide_a_fresh_reply(rejection: str) -> None:
    session = _started_session()
    old_request = await session.msg_factory.allocate_message_identity()
    new_request = await session.msg_factory.allocate_message_identity()
    session.results[old_request] = Result()
    session.results[new_request] = Result()
    old_id = await session.msg_factory.allocate_message_identity() + 1
    fresh_id = await session.msg_factory.allocate_message_identity() + 1
    if rejection == "recent":
        session.recent_msg_ids = [old_id]
    elif rejection == "stored":
        session.stored_msg_ids = [old_id]
    elif rejection == "below-min":
        old_id = fresh_id - 8
        session.stored_msg_ids = [old_id + 4]
    elif rejection == "too-old":
        old_id -= 301 << 32
        session.stored_msg_ids = [old_id - 4]
    else:
        old_id += 31 << 32
        session.stored_msg_ids = [fresh_id - 4]
    old_reply = raw.types.Pong(msg_id=old_request, ping_id=1)
    fresh_reply = raw.types.Pong(msg_id=new_request, ping_id=2)
    container = MsgContainer(
        [
            Message(old_reply, old_id, 1, len(old_reply)),
            Message(fresh_reply, fresh_id, 1, len(fresh_reply)),
        ]
    )

    await session.handle_packet(await _server_packet(session=session, body=container))

    assert not session.results[old_request].event.is_set()
    assert session.results[new_request].event.is_set()
    assert session.results[new_request].value.ping_id == 2
    expected_acks = {old_id, fresh_id} if rejection in ("recent", "stored") else {fresh_id}
    assert session.pending_acks == expected_acks


async def test_reconnect_container_keeps_pong_after_multiple_replayed_items() -> None:
    session = _started_session()
    request = await session.msg_factory.allocate_message_identity()
    session.results[request] = Result()
    bodies = [
        raw.types.NewSessionCreated(first_msg_id=1, unique_id=2, server_salt=3),
        raw.types.RpcResult(req_msg_id=4, result=raw.types.Pong(msg_id=4, ping_id=1)),
        raw.types.Pong(msg_id=request, ping_id=0),
    ]
    messages = [
        Message(body, await session.msg_factory.allocate_message_identity() + 1, 1, len(body))
        for body in bodies
    ]
    session.recent_msg_ids = [item.msg_id for item in messages[:2]]

    await session.handle_packet(
        await _server_packet(session=session, body=MsgContainer(messages)),
    )

    assert session.results[request].event.is_set()
    assert session.results[request].value.ping_id == 0
    assert session.pending_tasks == set()


async def test_rejected_only_container_never_resolves_a_request() -> None:
    session = _started_session()
    request = await session.msg_factory.allocate_message_identity()
    session.results[request] = Result()
    body = raw.types.Pong(msg_id=request, ping_id=0)
    message = Message(body, await session.msg_factory.allocate_message_identity() + 1, 1, len(body))
    session.recent_msg_ids = [message.msg_id]

    await session.handle_packet(
        await _server_packet(session=session, body=MsgContainer([message])),
    )

    assert not session.results[request].event.is_set()
    assert session.pending_tasks == set()


async def test_rejection_threshold_still_restarts_and_stops_packet_processing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _started_session()
    session.ignore_count = Session.MAX_CONSECUTIVE_IGNORED - 1
    restarted: list[str] = []
    monkeypatch.setattr(session, "schedule_restart", restarted.append)
    request = await session.msg_factory.allocate_message_identity()
    session.results[request] = Result()
    body = raw.types.Pong(msg_id=request, ping_id=0)
    fresh_id = await session.msg_factory.allocate_message_identity() + 1
    old_id = fresh_id - 8
    session.stored_msg_ids = [old_id + 4]

    await session.handle_packet(
        await _server_packet(
            session=session,
            body=MsgContainer(
                [
                    Message(body, old_id, 1, len(body)),
                    Message(body, fresh_id, 1, len(body)),
                ]
            ),
        ),
    )

    assert len(restarted) == 1
    assert not session.results[request].event.is_set()


@pytest.mark.parametrize("same_container", [True, False])
async def test_recent_even_seq_repeated_cannot_resolve_a_request(same_container: bool) -> None:
    session = _started_session()
    request = await session.msg_factory.allocate_message_identity()
    session.results[request] = Result()
    body = raw.types.Pong(msg_id=request, ping_id=9)
    old_id = await session.msg_factory.allocate_message_identity() + 1
    session.recent_msg_ids = [old_id]
    message = Message(body, old_id, 0, len(body))
    if same_container:
        await session.handle_packet(
            await _server_packet(session=session, body=MsgContainer([message, message])),
        )
    else:
        for _ in range(2):
            await session.handle_packet(
                await _server_packet(session=session, body=MsgContainer([message])),
            )
    assert not session.results[request].event.is_set()
    assert session.recent_msg_ids == [old_id]
    assert old_id not in session.stored_msg_ids
    assert session.ignore_count == 0


@pytest.mark.parametrize("stored", [False, True])
async def test_fresh_item_resets_rejection_count_even_without_stored_history(
    stored: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = _started_session()
    old_id = await session.msg_factory.allocate_message_identity() + 1
    fresh_id = await session.msg_factory.allocate_message_identity() + 1
    session.recent_msg_ids = [old_id]
    if stored:
        session.stored_msg_ids = [old_id - 4]
    session.ignore_count = 7
    times: list[int] = []
    monkeypatch.setattr(session.client, "_set_server_time", times.append)
    body = raw.types.NewSessionCreated(first_msg_id=1, unique_id=2, server_salt=3)
    await session.handle_packet(
        await _server_packet(
            session=session,
            body=MsgContainer(
                [
                    Message(body, old_id, 0, len(body)),
                    Message(body, fresh_id, 0, len(body)),
                ]
            ),
        )
    )
    assert session.ignore_count == 0
    assert fresh_id in session.stored_msg_ids
    assert times == [fresh_id]


@pytest.mark.parametrize("rejection", ["below-min", "too-old", "too-new"])
async def test_multiple_rejections_reach_threshold_before_a_fresh_sibling(
    rejection: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _started_session()
    session.ignore_count = Session.MAX_CONSECUTIVE_IGNORED - 2
    restarted: list[str] = []
    monkeypatch.setattr(session, "schedule_restart", restarted.append)
    request = await session.msg_factory.allocate_message_identity()
    session.results[request] = Result()
    body = raw.types.Pong(msg_id=request, ping_id=3)
    fresh_id = await session.msg_factory.allocate_message_identity() + 1
    old_id = fresh_id - 8
    session.stored_msg_ids = [old_id + 4]
    if rejection == "too-old":
        old_id -= 301 << 32
        session.stored_msg_ids = [old_id - 4]
    elif rejection == "too-new":
        old_id += 31 << 32
    times: list[int] = []
    monkeypatch.setattr(session.client, "_set_server_time", times.append)
    await session.handle_packet(
        await _server_packet(
            session=session,
            body=MsgContainer(
                [
                    Message(body, old_id, 1, len(body)),
                    Message(body, old_id, 1, len(body)),
                    Message(body, fresh_id, 2, len(body)),
                ]
            ),
        )
    )
    assert len(restarted) == 1
    assert session.ignore_count == Session.MAX_CONSECUTIVE_IGNORED
    assert not session.results[request].event.is_set()
    assert session.pending_acks == set()
    assert old_id not in session.stored_msg_ids
    assert times == []


@pytest.mark.parametrize("history", ["recent", "stored"])
async def test_known_duplicate_reacks_across_containers_without_dispatch_or_clock_change(
    history: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _started_session()
    monkeypatch.setattr(Session, "ACKS_THRESHOLD", 1)
    old_id = await session.msg_factory.allocate_message_identity() + 1
    getattr(session, f"{history}_msg_ids").append(old_id)
    session.ignore_count = 7
    times: list[int] = []
    monkeypatch.setattr(session.client, "_set_server_time", times.append)
    body = raw.types.UpdatesTooLong()
    seen: list[TLObject] = []

    async def handle_updates(body: TLObject) -> None:
        seen.append(body)

    monkeypatch.setattr(session.client, "handle_updates", handle_updates)
    for seq_no in (1, 1, 0):
        await session.handle_packet(
            await _server_packet(
                session=session,
                body=MsgContainer(
                    [
                        Message(body, old_id, seq_no, len(body)),
                    ]
                ),
            )
        )
    assert times == []
    await session._wait_pending_tasks()
    assert seen == []
    assert session.ignore_count == 7
    assert getattr(session, f"{history}_msg_ids") == [old_id]
    assert session.pending_acks == set()
    assert isinstance(session.connection, StubConnection)
    assert len(session.connection.sent) == 2
    for payload in session.connection.sent:
        ack = _client_message(session, payload).body
        assert isinstance(ack, raw.types.MsgsAck)
        assert ack.msg_ids == [old_id]


async def test_duplicate_only_packet_flushes_prior_and_repeated_acks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _started_session()
    monkeypatch.setattr(Session, "ACKS_THRESHOLD", 1)
    valid_id = await session.msg_factory.allocate_message_identity() + 1
    duplicate_id = await session.msg_factory.allocate_message_identity() + 1
    session.pending_acks = {valid_id}
    session.recent_msg_ids = [duplicate_id]
    body = raw.types.NewSessionCreated(first_msg_id=1, unique_id=2, server_salt=3)
    await session.handle_packet(
        await _server_packet(
            session=session,
            body=MsgContainer([Message(body, duplicate_id, 1, len(body))]),
        )
    )
    assert isinstance(session.connection, StubConnection)
    assert len(session.connection.sent) == 1
    payload = session.connection.sent[0]
    aes_key, aes_iv = mtproto.kdf(session.auth_key, payload[8:24], True)
    plain = BytesIO(aes.ige256_decrypt(payload[24:], aes_key, aes_iv))
    plain.read(16)
    ack = Message.read(plain).body
    assert isinstance(ack, raw.types.MsgsAck)
    assert set(ack.msg_ids) == {valid_id, duplicate_id}
    assert session.pending_acks == set()


async def test_valid_sibling_still_acks_and_dispatches_update_after_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _started_session()
    old_id = await session.msg_factory.allocate_message_identity() + 1
    fresh_id = await session.msg_factory.allocate_message_identity() + 1
    session.recent_msg_ids = [old_id]
    seen: list[TLObject] = []

    async def handle_updates(body: TLObject) -> None:
        seen.append(body)

    monkeypatch.setattr(session.client, "handle_updates", handle_updates)
    body = raw.types.UpdatesTooLong()
    container = MsgContainer(
        [
            Message(body, old_id, 1, len(body)),
            Message(body, fresh_id, 1, len(body)),
            Message(body, fresh_id, 1, len(body)),
        ]
    )
    for _ in range(2):
        await session.handle_packet(await _server_packet(session=session, body=container))
    await session._wait_pending_tasks()
    assert seen == [body]
    assert session.pending_acks == {old_id, fresh_id}
    assert session.ignore_count == 0


async def test_start_handshake_accepts_fresh_pong_after_replayed_container_items(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _session()
    monkeypatch.setattr(Session, "ACKS_THRESHOLD", 1)
    old_ids = [await session.msg_factory.allocate_message_identity() + 1 for _ in range(2)]
    session.recent_msg_ids = old_ids.copy()

    class HandshakeConnection(StubConnection):
        def __init__(self) -> None:
            super().__init__()
            self.incoming: asyncio.Queue[bytes | None] = asyncio.Queue()
            self.handshake_states: list[SessionState] = []

        async def connect(self) -> None:
            pass

        async def recv(self) -> bytes | None:
            return await self.incoming.get()

        async def close(self) -> None:
            await self.incoming.put(None)

        async def send(self, payload: bytes) -> None:
            self.sent.append(payload)
            request = _client_message(session, payload)
            if isinstance(request.body, raw.types.MsgsAck):
                return
            self.handshake_states.append(session.state)
            if isinstance(request.body, raw.functions.Ping):
                pong = raw.types.Pong(msg_id=request.msg_id, ping_id=request.body.ping_id)
                old_session = raw.types.NewSessionCreated(
                    first_msg_id=1, unique_id=2, server_salt=3
                )
                old_result = raw.types.RpcResult(
                    req_msg_id=4, result=raw.types.Pong(msg_id=4, ping_id=1)
                )
                bodies = [old_session, old_result, pong]
                ids = [*old_ids, await session.msg_factory.allocate_message_identity() + 1]
                reply: TLObject = MsgContainer(
                    [
                        Message(body, msg_id, seq_no, len(body))
                        for body, msg_id, seq_no in zip(bodies, ids, (1, 3, 4), strict=True)
                    ]
                )
            else:
                assert isinstance(request.body, raw.functions.InvokeWithLayer)
                assert isinstance(request.body.query, raw.functions.InitConnection)
                assert isinstance(request.body.query.query, raw.functions.help.GetConfig)
                config = raw.types.Config(
                    date=0,
                    expires=0,
                    test_mode=True,
                    this_dc=_DC_ID,
                    dc_options=[],
                    dc_txt_domain_name="",
                    chat_size_max=0,
                    megagroup_size_max=0,
                    forwarded_count_max=0,
                    online_update_period_ms=0,
                    offline_blur_timeout_ms=0,
                    offline_idle_timeout_ms=0,
                    online_cloud_timeout_ms=0,
                    notify_cloud_delay_ms=0,
                    notify_default_delay_ms=0,
                    push_chat_period_ms=0,
                    push_chat_limit=0,
                    edit_time_limit=0,
                    revoke_time_limit=0,
                    revoke_pm_time_limit=0,
                    rating_e_decay=0,
                    stickers_recent_limit=0,
                    channels_read_media_period=0,
                    call_receive_timeout_ms=0,
                    call_ring_timeout_ms=0,
                    call_connect_timeout_ms=0,
                    call_packet_timeout_ms=0,
                    me_url_prefix="",
                    caption_length_max=0,
                    message_length_max=0,
                    webfile_dc_id=_DC_ID,
                )
                reply = raw.types.RpcResult(req_msg_id=request.msg_id, result=config)
            await self.incoming.put(await _server_packet(session=session, body=reply))

    connection = HandshakeConnection()
    monkeypatch.setattr(session.client, "connection_factory", lambda **kwargs: connection)

    async def api_id() -> int:
        return 1

    monkeypatch.setattr(session.client.storage, "api_id", api_id)
    await asyncio.wait_for(session.start(), 1)
    try:
        assert session.state is SessionState.STARTED
        assert session.is_started.is_set()
        assert connection.handshake_states == [SessionState.STARTING] * 2
        acks = [_client_message(session, payload).body for payload in connection.sent]
        assert any(
            isinstance(ack, raw.types.MsgsAck) and set(ack.msg_ids) == set(old_ids) for ack in acks
        )
        assert session.recent_msg_ids == old_ids
        assert session.ignore_count == 0
    finally:
        await session.stop()


async def test_session_invoke_with_zero_attempts_does_not_send() -> None:
    session = _started_session()
    pong = raw.types.Pong(msg_id=0, ping_id=0)
    session.connection = AnsweringConnection(session=session, answers=[pong])

    with pytest.raises(TimeoutError):
        await session.invoke(raw.functions.Ping(ping_id=0), retries=0)
    assert not session.connection.sent
    assert await session.invoke(raw.functions.Ping(ping_id=0), retries=1) == pong
    assert len(session.connection.sent) == 1


@pytest.mark.parametrize(
    ("client_retries", "retries", "attempts"),
    [(3, 0, 0), (0, None, 0), (2, None, 2), (0, 1, 1), (1, 3, 3)],
)
async def test_client_invoke_counts_the_initial_send_in_the_attempt_budget(
    client_retries: int,
    retries: int | None,
    attempts: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _started_session()
    client = session.client
    client.session = session
    client.is_connected = True
    client.retries = client_retries
    send = AsyncMock(side_effect=OSError("connection lost"))
    sleep = AsyncMock()
    monkeypatch.setattr(session, "send", send)
    monkeypatch.setattr(asyncio, "sleep", sleep)

    with pytest.raises(TimeoutError):
        await client.invoke(raw.functions.help.GetConfig(), retries=retries)

    assert send.await_count == attempts
    assert sleep.await_count == max(0, attempts - 1)


async def test_request_callback_answer_does_not_repeat_a_click_on_timeout() -> None:
    session = _started_session()
    client = session.client
    client.session = session
    client.is_connected = True
    client.retry_delay = 0
    client.resolve_peer = AsyncMock(return_value=raw.types.InputPeerSelf())
    send = AsyncMock(side_effect=TimeoutError)
    session.send = send

    with pytest.raises(TimeoutError):
        await client.request_callback_answer("me", 1, b"click")

    send.assert_awaited_once()


async def test_a_bad_msg_notification_answer_is_raised_not_returned() -> None:
    session = _started_session()
    session.connection = AnsweringConnection(
        session=session,
        answers=[_bad_msg_notification(error_code=_MSG_ID_TOO_LOW)],
    )

    # Returned, it reached callers as their result: `_update_future_salts()` read
    #  `.salts` off it and the `AttributeError` killed the ping task.
    with pytest.raises(BadMsgNotification) as raised:
        await session.send(raw.functions.Ping(ping_id=0))

    assert raised.value.code == _MSG_ID_TOO_LOW


@pytest.mark.parametrize(
    "error_code",
    [
        pytest.param(_MSG_ID_TOO_LOW, id="msg-id-too-low"),
        pytest.param(_MSG_ID_TOO_HIGH, id="msg-id-too-high"),
        pytest.param(_MSG_SEQNO_TOO_LOW, id="msg-seqno-too-low"),
        pytest.param(_MSG_SEQNO_TOO_HIGH, id="msg-seqno-too-high"),
    ],
)
async def test_invoke_resends_a_request_the_server_rejected_for_its_identity(
    error_code: int,
) -> None:
    session = _started_session()
    pong = raw.types.Pong(
        msg_id=0,
        ping_id=0,
    )
    session.connection = AnsweringConnection(
        session=session,
        answers=[_bad_msg_notification(error_code=error_code), pong],
    )

    result = await session.invoke(
        raw.functions.Ping(ping_id=0),
        retry_delay=0,
    )

    assert result == pong


async def test_invoke_waits_for_the_session_to_reconnect_before_retrying(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _started_session()
    waiting_for_reconnect = asyncio.Event()
    wait_until_started = session.is_started.wait
    sent = 0
    pong = raw.types.Pong(msg_id=0, ping_id=0)

    async def send(query, *, timeout):
        nonlocal sent
        assert session.is_started.is_set()
        sent += 1
        if sent == 1:
            session.is_started.clear()
            raise TimeoutError("Session stopped before an answer arrived")
        return pong

    async def wait():
        if not session.is_started.is_set():
            waiting_for_reconnect.set()
        await wait_until_started()

    monkeypatch.setattr(session.is_started, "wait", wait)
    monkeypatch.setattr(session, "send", send)
    request = asyncio.create_task(session.invoke(raw.functions.Ping(ping_id=0), retry_delay=0))
    try:
        await asyncio.wait_for(waiting_for_reconnect.wait(), timeout=1)
        assert not request.done()
        session.is_started.set()
        assert await asyncio.wait_for(request, timeout=1) == pong
    finally:
        request.cancel()
        await asyncio.gather(request, return_exceptions=True)

    assert sent == 2


async def test_invoke_raises_a_bad_msg_notification_no_resend_can_fix() -> None:
    session = _started_session()
    connection = AnsweringConnection(
        session=session,
        answers=[_bad_msg_notification(error_code=_MSG_ID_NOT_DIVISIBLE_BY_FOUR)],
    )
    session.connection = connection

    with pytest.raises(BadMsgNotification):
        await session.invoke(
            raw.functions.Ping(ping_id=0),
            retry_delay=0,
        )

    assert len(connection.sent) == 1


def _start_answered_with(*, session: Session, error_code: int) -> AnsweringConnection:
    """Make `start()` connect to a server that answers its `Ping` with this notification"""
    connection = AnsweringConnection(
        session=session,
        answers=[
            _bad_msg_notification(error_code=error_code),
            raw.types.Pong(msg_id=0, ping_id=0),
            raw.types.Pong(msg_id=0, ping_id=0),
        ],
    )
    connection.packets = []
    session.client.connection_factory = lambda **_: connection

    return connection


async def test_start_retries_rejected_handshake_before_reporting_ready(monkeypatch) -> None:
    session = _session()
    connection = _start_answered_with(
        session=session,
        error_code=_MSG_ID_TOO_LOW,
    )

    async def api_id():
        return 1

    monkeypatch.setattr(session.client.storage, "api_id", api_id)
    try:
        await session.start()
        assert session.state is SessionState.STARTED
        assert session.is_started.is_set()
        assert len(connection.sent) == 3
        assert session.restart_task is None
    finally:
        await session.stop()


async def test_start_answered_with_a_bad_msg_notification_no_resend_can_fix_stops() -> None:
    session = _session()
    connection = _start_answered_with(
        session=session,
        error_code=_MSG_ID_NOT_DIVISIBLE_BY_FOUR,
    )

    with pytest.raises(BadMsgNotification):
        await session.start()

    assert session.state is SessionState.STOPPED
    assert len(connection.sent) == 1
    assert connection.closed.is_set()


@pytest.mark.parametrize(
    ("error_code", "clock_offset"),
    [
        pytest.param(_MSG_ID_TOO_LOW, -_SALT_LIFETIME, id="clock-behind"),
        pytest.param(_MSG_ID_TOO_HIGH, _SALT_LIFETIME, id="clock-ahead"),
    ],
)
async def test_a_clock_bad_msg_notification_syncs_the_time_after_the_first_message(
    *,
    error_code: int,
    clock_offset: int,
) -> None:
    session = _started_session()
    packet = await _server_packet(
        session=session,
        body=_bad_msg_notification(error_code=error_code),
    )

    # A clock this far off is what makes the server answer this code.
    session.client._server_time_offset = clock_offset

    await session.handle_packet(packet)

    assert abs(session.client._server_time_offset) < _SALT_LEFT


async def test_the_resend_after_a_msg_id_too_high_follows_the_corrected_clock() -> None:
    session = _started_session()
    packet = await _server_packet(
        session=session,
        body=_bad_msg_notification(error_code=_MSG_ID_TOO_HIGH),
    )

    session.client._server_time_offset = _SALT_LIFETIME
    await session.msg_factory.allocate_message_identity()

    await session.handle_packet(packet)

    resent_msg_id = await session.msg_factory.allocate_message_identity()

    # Was 1800 seconds ahead: the factory went on from the rejected `msg_id`.
    assert resent_msg_id / 2**32 - time.time() < _SALT_LEFT


async def test_the_ping_task_outlives_a_bad_msg_notification_for_its_future_salts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Above zero: at zero `asyncio.wait_for` cancels `Event.wait()` before it runs and
    #  raises `TimeoutError` on a set event too, so the worker never sees the stop below.
    #  https://github.com/python/cpython/blob/ebf955df7a89ed0c7968f79faec1de49f61ed7cb/Lib/asyncio/tasks.py#L475-L485
    monkeypatch.setattr(Session, "PING_INTERVAL", _SHORT_STOP_TIMEOUT / 10)

    session = _started_session()
    attempts: int = 0
    retried = asyncio.Event()

    async def update_future_salts() -> None:
        nonlocal attempts

        attempts += 1

        if attempts > 1:
            retried.set()

        raise BadMsgNotification(_MSG_ID_TOO_LOW)

    session._update_future_salts = update_future_salts
    ping_task = asyncio.create_task(session.ping_worker())

    await asyncio.wait_for(retried.wait(), _NOT_DONE_TIMEOUT)

    assert not ping_task.done()

    session.ping_task_event.set()
    await ping_task


async def test_small_packet_does_not_overtake_inflight_large_executor_packet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading
    from concurrent.futures import ThreadPoolExecutor

    session = _started_session()
    executor = ThreadPoolExecutor(max_workers=1)
    session.connection.protocol.crypto_executor = executor
    try:
        id1 = await session.msg_factory.allocate_message_identity() + 1
        id2 = await session.msg_factory.allocate_message_identity() + 1
        large_body = raw.types.upload.File(
            type=raw.types.storage.FilePartial(), mtime=1, bytes=b"A" * 70000
        )
        small_body = raw.types.Pong(msg_id=10, ping_id=20)
        p1 = _pack_as_server(
            Message(large_body, id1, 0, len(large_body)),
            session_id=session.session_id,
            auth_key=session.auth_key,
        )
        p2 = _pack_as_server(
            Message(small_body, id2, 0, len(small_body)),
            session_id=session.session_id,
            auth_key=session.auth_key,
        )
        assert len(p1) > Session.INLINE_CRYPTO_THRESHOLD
        assert len(p2) <= Session.INLINE_CRYPTO_THRESHOLD

        entered = threading.Event()
        release = threading.Event()
        real_unpack = mtproto.unpack

        def gated_unpack(buf, *args, **kwargs):
            if buf.getbuffer().nbytes > Session.INLINE_CRYPTO_THRESHOLD:
                entered.set()
                release.wait(timeout=2)
            return real_unpack(buf, *args, **kwargs)

        monkeypatch.setattr(mtproto, "unpack", gated_unpack)
        t1 = asyncio.create_task(session.handle_packet(p1))
        await asyncio.to_thread(entered.wait, 2)
        t2 = asyncio.create_task(session.handle_packet(p2))
        await asyncio.sleep(0.02)
        # Small packet must stay queued behind the large executor packet, not overtake it.
        assert id2 not in session.stored_msg_ids
        release.set()
        await asyncio.gather(t1, t2)
        assert session.stored_msg_ids == [id1, id2]
    finally:
        executor.shutdown(wait=True)


async def test_tcp_close_does_not_strand_pending_packet_tasks_before_session_stop() -> None:
    from pyrogram.connection.transport.tcp.tcp import TCP

    session = _started_session()
    tcp = TCP(ipv6=False, proxy=None)
    session.connection.protocol = tcp
    id1 = await session.msg_factory.allocate_message_identity() + 1
    large_body = raw.types.upload.File(
        type=raw.types.storage.FilePartial(), mtime=1, bytes=b"B" * 70000
    )
    pkt = _pack_as_server(
        Message(large_body, id1, 0, len(large_body)),
        session_id=session.session_id,
        auth_key=session.auth_key,
    )
    try:
        pending = session._create_tracked_task(session.handle_packet(pkt))
        await tcp.close()
        await pending
        assert id1 in session.stored_msg_ids
        await session._stop()
        assert tcp.crypto_executor._shutdown is True
    finally:
        tcp.shutdown_executor()
