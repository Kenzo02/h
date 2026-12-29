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
import bisect
import logging
import os
import time
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from enum import Enum, auto
from functools import partial
from hashlib import sha1, sha256
from io import BytesIO
from typing import TYPE_CHECKING, Any, Final

import pyrogram
from pyrogram import raw, utils
from pyrogram.connection.proxy import client_proxy_address
from pyrogram.crypto import aes, mtproto
from pyrogram.errors import (
    AuthKeyDuplicated,
    BadMsgNotification,
    ChatWriteForbidden,
    FloodPremiumWait,
    FloodWait,
    Forbidden,
    InternalServerError,
    RPCError,
    SecurityCheckMismatch,
    ServiceUnavailable,
    Unauthorized,
)
from pyrogram.raw.all import layer
from pyrogram.raw.core import FutureSalt, FutureSalts, Int, MsgContainer, TLObject
from pyrogram.update_ingress_metrics import record_ingress

from .internals import MsgFactory, PendingRequests
from .internals.pending_requests import Result
from .update_custody import PendingUpdateCustody, PtsRange

if TYPE_CHECKING:
    from collections.abc import Coroutine, Iterable

    from pyrogram.connection import Connection

log = logging.getLogger(__name__)

_AUTH_KEY_NOT_FOUND_MESSAGE: Final = (
    "Auth key not found in the system. Try again or delete your session file "
    "and log in again with your phone number or bot token."
)
_TRANSPORT_ERRORS: Final[dict[int, str]] = {
    404: _AUTH_KEY_NOT_FOUND_MESSAGE,
    429: "Transport flood. Please slow down your requests.",
    444: "Invalid data center. Please check your configuration.",
}


class SessionNotReady(TimeoutError):
    """Raised when `is_started.wait()` timed out before entering `send()`.

    `no_send` stays True as the backward-compatible marker that the failing wait
    itself did not enter `send()` (safe for idempotent callers such as
    `DeleteMessages`). Non-idempotent publication callers MUST inspect
    `prior_send_attempted` (`False` proves no earlier retry attempt in this
    `Session.invoke()` or scoped publication entered `send()`).
    """

    def __init__(
        self,
        session: Session,
        query_name: str,
        *,
        prior_send_attempted: bool = False,
    ):
        self.session = session
        self.query_name = query_name
        self.prior_send_attempted = bool(prior_send_attempted)
        self.no_send = True
        super().__init__(
            f'Waited {session.WAIT_TIMEOUT}s to invoke "{query_name}", and {session} is not started'
        )


@dataclass
class AlbumPublicationPolicy:
    """One caller task, client and primary session, for `messages.SendMultiMedia` only."""

    task: asyncio.Task | None
    client: pyrogram.Client
    session: Session | None
    attempted: bool = False
    succeeded: bool = False


_album_publication_policy: ContextVar[AlbumPublicationPolicy | None] = ContextVar(
    "_album_publication_policy", default=None
)


@contextmanager
def single_attempt_album_publication(client: pyrogram.Client):
    """Opt into one native publication attempt without changing shared client defaults.

    Child tasks inherit context but cannot use this policy. `attempted` fences off
    high-level parsing/enrichment errors after publication from readiness recovery.
    """
    policy = AlbumPublicationPolicy(asyncio.current_task(), client, client.session)
    token = _album_publication_policy.set(policy)
    try:
        yield policy
    finally:
        _album_publication_policy.reset(token)


class PublicationUnconfirmed(RuntimeError):
    """A scoped publication must not fall back to a fresh native query."""


@dataclass
class OrdinaryPublicationPolicy:
    """Explicit business publication bound to one task, actor, session and peer."""

    task: asyncio.Task | None
    client: pyrogram.Client
    session: Session | None
    account_id: int
    peer_bytes: bytes
    method: str
    source_ids: tuple[int, ...]
    on_intent: Any
    on_receipt: Any
    before_attempt: Any
    wait_retry: Any
    max_retries: int = 3
    on_result: Any = None
    attempted: bool = False
    unknown: bool = False
    succeeded: bool = False
    query_bytes: bytes | None = None
    target_ids: tuple[int, ...] | None = None
    session_identity: tuple[bytes, bytes] | None = None
    native_calls: int = 0

    def check(self, session: Session | None) -> None:
        actor = getattr(self.client, "me", None)
        if (
            session is None
            or session is not self.session
            or self.client.session is not session
            or getattr(actor, "id", None) != self.account_id
            or getattr(actor, "is_bot", True)
            or (
                self.session_identity is not None
                and (session.session_id, session.auth_key_id) != self.session_identity
            )
        ):
            msg = "ordinary_publication_identity_changed"
            raise PublicationUnconfirmed(msg)


_ordinary_publication_policy: ContextVar[OrdinaryPublicationPolicy | None] = ContextVar(
    "_ordinary_publication_policy", default=None
)


@contextmanager
def ordinary_publication(
    client: pyrogram.Client,
    *,
    account_id: int,
    peer: TLObject,
    method: str,
    source_ids: tuple[int, ...],
    on_intent: Any,
    on_receipt: Any,
    before_attempt: Any,
    wait_retry: Any,
    max_retries: int = 3,
    on_result: Any = None,
):
    """Opt in at an explicit business call site, never around a whole helper.

    Synchronous hooks commit before wire and before optional enrichment. The retry
    hook owns bounded cancellable waits and ownership verification.
    Optional `on_result` observes the exact native result synchronously before
    full receipt validation, including partial results. Failure remains unknown.
    """
    if (
        method not in ("SendMessage", "SendMedia", "SendMultiMedia")
        or not source_ids
        or len(set(source_ids)) != len(source_ids)
        or any(member <= 0 for member in source_ids)
        or not 0 <= max_retries <= 3
    ):
        msg = "ordinary_publication_invalid_manifest"
        raise PublicationUnconfirmed(msg)
    policy = OrdinaryPublicationPolicy(
        asyncio.current_task(),
        client,
        client.session,
        account_id,
        peer.write(),
        method,
        tuple(source_ids),
        on_intent,
        on_receipt,
        before_attempt,
        wait_retry,
        max_retries,
        on_result=on_result,
    )
    if getattr(type(client.session), "ORDINARY_PUBLICATION_CONTRACT_VERSION", None) != 1:
        msg = "ordinary_publication_native_contract_unavailable"
        raise PublicationUnconfirmed(msg)
    policy.check(client.session)
    policy.session_identity = (client.session.session_id, client.session.auth_key_id)
    token = _ordinary_publication_policy.set(policy)
    try:
        yield policy
    finally:
        _ordinary_publication_policy.reset(token)


def _publication_receipt(
    query: Any, result: Any, random_ids: tuple[int, ...], account_id: int
) -> tuple[int, ...]:
    # Self-only incoming representations retain exact RPC and peer ownership.
    self_peer = isinstance(query.peer, raw.types.InputPeerSelf) or (
        isinstance(query.peer, raw.types.InputPeerUser) and query.peer.user_id == account_id
    )
    # `UpdateShortSentMessage` belongs to this exact scalar RPC, not an update stream.
    if isinstance(result, raw.types.UpdateShortSentMessage) and len(random_ids) == 1:
        if result.id > 0 and (result.out or self_peer):
            return (result.id,)
    updates = getattr(result, "updates", [])
    mapping = {}
    messages = {}
    for update in updates:
        if isinstance(update, raw.types.UpdateMessageID):
            if update.random_id not in random_ids or update.random_id in mapping:
                msg = "ordinary_publication_foreign_or_duplicate_mapping"
                raise PublicationUnconfirmed(msg)
            mapping[update.random_id] = update.id
        elif isinstance(
            update,
            (
                raw.types.UpdateNewMessage,
                raw.types.UpdateNewChannelMessage,
                raw.types.UpdateNewScheduledMessage,
            ),
        ):
            message = update.message
            peer = message.peer_id
            destination = query.peer
            same_peer = (
                (
                    isinstance(destination, raw.types.InputPeerChannel)
                    and isinstance(peer, raw.types.PeerChannel)
                    and destination.channel_id == peer.channel_id
                )
                or (
                    isinstance(destination, raw.types.InputPeerChat)
                    and isinstance(peer, raw.types.PeerChat)
                    and destination.chat_id == peer.chat_id
                )
                or (
                    isinstance(destination, raw.types.InputPeerUser)
                    and isinstance(peer, raw.types.PeerUser)
                    and destination.user_id == peer.user_id
                )
                or (
                    isinstance(destination, raw.types.InputPeerSelf)
                    and isinstance(peer, raw.types.PeerUser)
                    and peer.user_id == account_id
                )
            )
            if (
                message.id in messages
                or not same_peer
                or not (getattr(message, "out", False) or self_peer)
            ):
                msg = "ordinary_publication_foreign_or_conflicting_message"
                raise PublicationUnconfirmed(msg)
            messages[message.id] = message
    target_ids = tuple(mapping.get(random_id, 0) for random_id in random_ids)
    if (
        any(target <= 0 for target in target_ids)
        or len(set(target_ids)) != len(random_ids)
        or set(messages) != set(target_ids)
    ):
        msg = "ordinary_publication_receipt_incomplete"
        raise PublicationUnconfirmed(msg)
    return target_ids


async def _invoke_ordinary_publication(
    session: Session,
    query: TLObject,
    inner: Any,
    policy: OrdinaryPublicationPolicy,
    timeout: float,
):
    if policy.query_bytes is not None:
        msg = "ordinary_publication_fresh_query_forbidden"
        raise PublicationUnconfirmed(msg)
    query_bytes = query.write()
    ids = (
        tuple(item.random_id for item in inner.multi_media)
        if isinstance(inner, raw.functions.messages.SendMultiMedia)
        else (inner.random_id,)
    )
    if (
        inner.peer.write() != policy.peer_bytes
        or len(ids) != len(policy.source_ids)
        or len(set(ids)) != len(ids)
        or any(not random_id for random_id in ids)
    ):
        msg = "ordinary_publication_query_manifest_mismatch"
        raise PublicationUnconfirmed(msg)
    policy.query_bytes = query_bytes
    for attempt in range(policy.max_retries + 1):
        policy.check(session)
        if query.write() != query_bytes:
            msg = "ordinary_publication_query_mutated"
            raise PublicationUnconfirmed(msg)
        try:
            if not await session._wait_started_or_auth_key_gone():
                raise asyncio.TimeoutError
        except AuthKeyNotFound as error:
            if policy.unknown:
                raise PublicationUnconfirmed("ordinary_publication_outcome_unconfirmed") from error
            raise
        except asyncio.TimeoutError as error:
            if attempt == policy.max_retries:
                if policy.unknown:
                    msg = "ordinary_publication_outcome_unconfirmed"
                    raise PublicationUnconfirmed(msg) from error
                raise SessionNotReady(
                    session,
                    f"messages.{policy.method}",
                    prior_send_attempted=bool(policy.attempted),
                ) from error
            await policy.wait_retry(attempt, "readiness")
            continue
        if not policy.attempted:
            # A failed intent transaction guarantees zero native writes.
            policy.on_intent(query_bytes, ids)
        policy.attempted = True
        policy.native_calls += 1
        try:
            result = await session.send(query, timeout=timeout)
        except asyncio.CancelledError:
            policy.unknown = True
            raise
        except AuthKeyNotFound as error:
            policy.unknown = True
            raise PublicationUnconfirmed("ordinary_publication_outcome_unconfirmed") from error
        except (OSError, InternalServerError, ServiceUnavailable) as error:
            policy.unknown = True
            failure = error
        except RPCError as error:
            # Telegram can encode `RANDOM_ID_DUPLICATE` as either 400 or 500.
            if getattr(error, "ID", None) == "RANDOM_ID_DUPLICATE":
                policy.unknown = True
                failure = error
            elif policy.unknown:
                msg = "ordinary_publication_outcome_unconfirmed"
                raise PublicationUnconfirmed(msg) from error
            else:
                raise
        else:
            # Fence before parsing/persistence: neither failure may create fresh IDs.
            policy.succeeded = True
            policy.unknown = True
            try:
                if policy.on_result is not None:
                    policy.on_result(result)
                targets = _publication_receipt(inner, result, ids, policy.account_id)
                policy.on_receipt(targets)
                policy.target_ids = targets
            except Exception as error:
                msg = "ordinary_publication_receipt_unconfirmed"
                raise PublicationUnconfirmed(msg) from error
            return result
        if attempt == policy.max_retries:
            msg = "ordinary_publication_outcome_unconfirmed"
            raise PublicationUnconfirmed(msg) from failure
        await policy.wait_retry(attempt, "unknown")


_cleanup_origin: ContextVar[tuple[asyncio.Task | None, asyncio.Task | None] | None] = ContextVar(
    "_cleanup_origin", default=None
)


def _cleanup_caller() -> asyncio.Task | None:
    current = asyncio.current_task()
    inherited = _cleanup_origin.get()
    # Detached tasks inherit context, but are not synchronously awaiting this
    # cleanup. Only the helper task itself may stand in for its waiting caller.
    return inherited[1] if inherited is not None and inherited[0] is current else current


async def _finish_cleanup(
    coroutine: Coroutine[Any, Any, Any] | asyncio.Task, *, preserve_failure: bool = False
) -> None:
    # Keep a strong reference and drain even if the owner is cancelled repeatedly.
    # Only cleanup runs separately; startup stays in its original caller task.
    if isinstance(coroutine, asyncio.Task):
        task = coroutine
    else:
        origin = _cleanup_caller()

        async def cleanup():
            token = _cleanup_origin.set((asyncio.current_task(), origin))
            try:
                return await coroutine
            finally:
                _cleanup_origin.reset(token)

        task = asyncio.create_task(cleanup())
    cancelled = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            if cancelled is None:
                cancelled = error
        except Exception:
            break
    if cancelled is not None:
        if preserve_failure and not task.cancelled() and task.exception() is not None:
            task.result()
        if not task.cancelled():
            task.exception()
        raise cancelled
    task.result()


def _safe_error_detail(error: BaseException | None) -> str:
    # Arbitrary exception text can contain TL data, auth bytes or credential URLs.
    # Allow only details derived from known system/protocol codes, not supplied text.
    if error is None:
        return "none"
    if isinstance(error, asyncio.CancelledError):
        return "cancelled"
    if isinstance(error, (TimeoutError, asyncio.TimeoutError)):
        return "timed out"
    cause = error.__cause__ if error.__cause__ is not None else error
    if isinstance(cause, asyncio.CancelledError):
        return "cancelled"
    if isinstance(cause, (TimeoutError, asyncio.TimeoutError)):
        return "timed out"
    if isinstance(cause, BadMsgNotification) and isinstance(getattr(cause, "code", None), int):
        return f"bad_msg_{cause.code}"
    if isinstance(cause, RPCError) and isinstance(getattr(cause, "CODE", None), int):
        rpc_id = getattr(cause, "ID", None)
        if isinstance(rpc_id, str) and rpc_id.isascii() and rpc_id.replace("_", "").isalnum():
            return f"rpc_{cause.CODE}_{rpc_id[:48]}"
        return f"rpc_{cause.CODE}"
    if isinstance(cause, OSError) and isinstance(cause.errno, int) and 0 < cause.errno < 256:
        return os.strerror(cause.errno)[:120]
    return "omitted"


def _log_lifecycle(
    logger: logging.Logger,
    client: pyrogram.Client,
    dc_id: int,
    is_media: bool,
    is_cdn: bool,
    state: str,
    phase: str,
    attempt: int,
    error: BaseException | None = None,
    restart_active: bool = False,
    retry_delay: float | None = None,
    level: int | None = None,
    trigger: str = "none",
    trigger_code: int | None = None,
) -> None:
    # Names can contain phone numbers. Use a stable label, never the raw name.
    label = sha256(str(getattr(client, "name", "")).encode()).hexdigest()[:12]
    logger.log(
        level if level is not None else (logging.ERROR if error is not None else logging.INFO),
        "Session lifecycle client=%s dc=%s media=%s cdn=%s state=%s phase=%s "
        "attempt=%s restart_active=%s error=%s detail=%s retry_delay=%s "
        "trigger=%s trigger_code=%s",
        label,
        dc_id,
        is_media,
        is_cdn,
        state,
        phase,
        attempt,
        restart_active,
        type(error).__name__[:64] if error is not None else "none",
        _safe_error_detail(error),
        retry_delay,
        trigger,
        trigger_code,
    )


class SessionState(Enum):
    STARTING = auto()
    STARTED = auto()
    STOPPING = auto()
    STOPPED = auto()
    STOP_FAILED = auto()


class SessionCleanupError(RuntimeError):
    def __init__(
        self, failures: list[tuple[str, BaseException]], *, session: Session | None = None
    ):
        self.failures = tuple(failures)
        self.session = session
        super().__init__("Session cleanup failed; see sanitized lifecycle diagnostics")


class TransportError(Exception):
    pass


class AuthKeyNotFound(TransportError):
    pass


class Session:
    ORDINARY_PUBLICATION_CONTRACT_VERSION = 1
    ORDINARY_PUBLICATION_RESULT_CONTRACT_VERSION = 1
    START_TIMEOUT = 5
    STOP_TIMEOUT = 2
    WAIT_TIMEOUT = 15
    SLEEP_THRESHOLD = 10
    MAX_RETRIES = 10
    ACKS_THRESHOLD = 10
    PING_INTERVAL = 5
    RETRY_DELAY = 1
    STORED_MSG_IDS_MAX_SIZE = 1000 * 2
    CRYPTO_EXECUTOR_WORKERS = 1
    INLINE_CRYPTO_THRESHOLD = 65536
    MAX_CONSECUTIVE_IGNORED = 30
    RESTART_RETRY_DELAY = 1
    RESTART_RETRY_MAX_DELAY = 30

    # Reconnects in a row on one transport error before the delay stops doubling, about a
    #  minute in all. TDLib backs off on `-429` and never gives up on it; on `-404` it checks
    #  the key and logs out only if that check fails. Nothing here checks it, so a run of
    #  `-404` past the limit stands in for the check and stops the session:
    #  https://github.com/tdlib/td/blob/d1085f9cebc5a62379991ae1652673954f229c1f/td/telegram/net/ConnectionCreator.cpp#L106-L108
    #  https://github.com/tdlib/td/blob/d1085f9cebc5a62379991ae1652673954f229c1f/td/telegram/net/ConnectionCreator.cpp#L571-L575
    #  https://github.com/tdlib/td/blob/d1085f9cebc5a62379991ae1652673954f229c1f/td/telegram/net/Session.cpp#L629-L662
    TRANSPORT_ERROR_RETRIES = 6

    # TDLib asks for a new pool when the pool is empty or the current salt has under a
    #  minute left, and never more often than once a minute. Both thresholds and the
    #  count are TDLib's:
    #  https://github.com/tdlib/td/blob/d1085f9cebc5a62379991ae1652673954f229c1f/td/mtproto/AuthData.h#L233-L245
    #  https://github.com/tdlib/td/blob/d1085f9cebc5a62379991ae1652673954f229c1f/td/mtproto/SessionConnection.cpp#L949-L954
    FUTURE_SALTS_COUNT = 64
    FUTURE_SALTS_THRESHOLD = 60
    FUTURE_SALTS_INTERVAL = 60

    def __init__(
        self,
        client: pyrogram.Client,
        dc_id: int,
        server_address: str,
        port: int,
        auth_key: bytes,
        test_mode: bool,
        is_media: bool = False,
        is_cdn: bool = False,
        fallback_endpoints: Iterable[tuple[str, int]] | None = None,
    ):
        self.client = client
        self.dc_id = dc_id
        self.server_address = server_address
        self.port = port
        self.auth_key = auth_key
        self.test_mode = test_mode
        self.is_media = is_media
        self.is_cdn = is_cdn
        source = (
            client.sessions.get(dc_id)
            if is_media and dc_id != getattr(client.session, "dc_id", None)
            else None
        )
        self._media_source = weakref.ref(source) if source is not None else None
        self.fallback_endpoints = tuple(
            dict.fromkeys(((server_address, port),) + tuple(fallback_endpoints or ()))
        )

        self.connection: Connection | None = None

        self._state = SessionState.STOPPED
        self._state_lock = asyncio.Lock()
        self._startup_phase = "idle"
        self._startup_attempt = 0
        self._stop_task: asyncio.Task | None = None
        self._initial_start_owner: asyncio.Task | None = None
        self._upload_fallback = False
        self._restart_requested = False

        self.auth_key_id = sha1(auth_key).digest()[-8:]

        self.session_id = os.urandom(8)
        self.msg_factory = MsgFactory(self.client)

        self.salt = 0
        self.salt_valid_until: float = 0.0

        # A salt changes every 30 minutes and the old one is accepted for a further 1800
        #  seconds, so a session holding a single one is wrong within the hour:
        #  https://core.telegram.org/mtproto/description (Terminology, "Server Salt").
        self.future_salts: list[FutureSalt] = []
        self._future_salts_requested_at: float = 0.0

        self.ignore_count = 0

        self._transport_error: int = 0
        self._transport_error_count: int = 0
        self._transport_backoff_consumed = False
        self._auth_key_gone = asyncio.Event()

        self.pending_acks: set[int] = set()

        self.results = PendingRequests()

        self.stored_msg_ids: list[int] = []
        self.recent_msg_ids: list[int] = []

        self.ping_task: asyncio.Task | None = None
        self.ping_task_event = asyncio.Event()

        self.recv_task: asyncio.Task | None = None

        self.pending_tasks: set[asyncio.Task] = set()
        self._inflight_executor_unpacks = 0
        # Accepted update bodies have session custody, not transport custody.
        # Keep their original tasks/context/FIFO lock position across reconnect;
        # a terminal stop still discards them under the existing no-replay policy.
        self._update_tasks: set[asyncio.Task] = set()
        self._update_custody = PendingUpdateCustody()
        self._update_fault_logged_at: float | None = None
        self._update_fault_suppressed = 0
        self._reconnecting = False

        self.is_started = asyncio.Event()
        self.restart_lock = asyncio.Lock()
        self.restart_task: asyncio.Task | None = None

        # Never cleared: a stopped session is replaced rather than started again, since
        #  every caller that stops one then asks `Client.get_session()` to build a fresh one.
        self._must_stay_stopped: bool = False

    @property
    def state(self) -> SessionState:
        """Get current session state"""
        return self._state

    async def _set_state(self, new_state: SessionState) -> None:
        """Set session state"""
        async with self._state_lock:
            old_state = self._state
            self._state = new_state

            log.debug("Session state changed: %s -> %s", old_state.name, new_state.name)

    def _create_tracked_task(
        self,
        coroutine: Coroutine[Any, Any, Any],
        *,
        update: bool = False,
        message_id: int | None = None,
        ranges: tuple[PtsRange, ...] = (),
    ) -> asyncio.Task:
        # The set is what `stop()` waits on, and it is also the strong reference the
        #  loop does not hold: an unreferenced task can be collected mid-execution.
        #  https://docs.python.org/3/library/asyncio-task.html#creating-tasks
        task = asyncio.create_task(coroutine)

        self.pending_tasks.add(task)
        task.add_done_callback(self.pending_tasks.discard)
        if update:
            self._update_tasks.add(task)
            if message_id is not None:
                self._update_custody.claim(message_id, ranges)
            task.add_done_callback(partial(self._update_task_done, message_id=message_id))
            record_ingress(self.client, "tasks_accepted")

        return task

    def _update_task_done(self, task: asyncio.Task, *, message_id: int | None = None) -> None:
        self._update_tasks.discard(task)
        error = None if task.cancelled() else task.exception()
        if message_id is not None:
            self._update_custody.release(
                message_id, completed=not task.cancelled() and error is None
            )
        if error is not None:
            # Retrieving task.exception() consumes asyncio's unhandled diagnostic.
            # Replace it even without an observer, without payload/traceback logs.
            now = time.monotonic()
            if self._update_fault_logged_at is None or now - self._update_fault_logged_at >= 60:
                self._update_fault_logged_at = now
                name = type(error).__name__
                name = (
                    name
                    if name.isascii() and name.isidentifier() and len(name) <= 80
                    else "Exception"
                )
                log.error(
                    "accepted_update_failed owner=sdk_native operation=client.handle_updates "
                    "error_type=%s suppressed=%s action=inspect_native_ingress",
                    name,
                    self._update_fault_suppressed,
                )
                self._update_fault_suppressed = 0
            else:
                self._update_fault_suppressed = min(
                    (1 << 31) - 1, self._update_fault_suppressed + 1
                )
        outcome = (
            "tasks_cancelled"
            if task.cancelled()
            else ("tasks_failed" if error is not None else "tasks_completed")
        )
        record_ingress(self.client, outcome)

    async def _wait_pending_tasks(self, exclude: asyncio.Task | None = None) -> None:
        # A tracked `handle_packet` spawns a tracked `handle_updates`, so drain
        # successive generations. The worker requesting stop cannot join itself.
        while True:
            round_tasks = self.pending_tasks - {exclude}
            if self._reconnecting and not self._must_stay_stopped:
                round_tasks -= self._update_tasks
            if not round_tasks:
                break
            _, running = await asyncio.wait(round_tasks, timeout=self.STOP_TIMEOUT)
            if self._must_stay_stopped:
                record_ingress(self.client, "terminal_cancelled", len(running & self._update_tasks))
            for task in running:
                task.cancel()
            for result in await asyncio.gather(*round_tasks, return_exceptions=True):
                if isinstance(result, Exception):
                    # Finished worker faults are diagnostic, not teardown failures.
                    self._log_lifecycle("cleanup-pending", self._startup_attempt, result)

    def _log_lifecycle(
        self,
        phase: str,
        attempt: int,
        error: BaseException | None = None,
        restart_active: bool | None = None,
        retry_delay: float | None = None,
        level: int | None = None,
        trigger: str = "none",
        trigger_code: int | None = None,
    ) -> None:
        _log_lifecycle(
            log,
            self.client,
            self.dc_id,
            self.is_media,
            self.is_cdn,
            self.state.name,
            phase,
            attempt,
            error,
            bool(self.restart_task and not self.restart_task.done())
            if restart_active is None
            else restart_active,
            retry_delay,
            level,
            trigger,
            trigger_code,
        )

    async def start(self):
        try:
            await self._start()
        except BaseException as error:
            if asyncio.current_task() is self._initial_start_owner:
                self._must_stay_stopped = True
            # Background retry owns its failure record, avoiding duplicate errors.
            if asyncio.current_task() is not self.restart_task:
                self._log_lifecycle(self._startup_phase, self._startup_attempt, error)
            try:
                await self._stop()
            except (Exception, asyncio.CancelledError):
                # Teardown reports its failures independently; preserve the origin.
                pass
            raise

    def _check_receiver(self) -> None:
        task = self.recv_task
        if task is None or task.done():
            if task is not None and not task.cancelled():
                error = task.exception()
                if isinstance(error, AuthKeyNotFound) and not self._auth_key_gone.is_set():
                    raise ConnectionError("Session receiver got transport error 404") from error
                if error is not None:
                    raise error
            raise ConnectionError("Session receiver stopped before readiness")
        if self._restart_requested:
            raise ConnectionError("Session restart requested during startup")

    async def _send_startup_query(self, query: TLObject) -> None:
        try:
            await self.send(query, timeout=self.START_TIMEOUT)
        except BadMsgNotification as error:
            if error.code not in BadMsgNotification.RESENDABLE_CODES or self._must_stay_stopped:
                raise
            self._check_receiver()
            self._log_lifecycle("handshake-retry", 2, error)
            await self.send(query, timeout=self.START_TIMEOUT)

    async def _start(self):
        if self._state in (SessionState.STARTED, SessionState.STARTING):
            log.debug("Session already started")
            return

        if self._must_stay_stopped:
            log.debug("Session must remain stopped")
            return

        for endpoint_index, (server_address, port) in enumerate(self.fallback_endpoints):
            if self._must_stay_stopped:
                return

            await self._set_state(SessionState.STARTING)
            self._startup_phase = "connect"
            self._startup_attempt = endpoint_index + 1
            self._log_lifecycle(
                self._startup_phase,
                self._startup_attempt,
                restart_active=bool(self.restart_task and (not self.restart_task.done())),
            )
            self.server_address = server_address
            self.port = port
            connection = self.client.connection_factory(
                dc_id=self.dc_id,
                server_address=server_address,
                port=port,
                test_mode=self.test_mode,
                proxy=self.client.proxy,
                media=self.is_media,
                protocol_factory=self.client.protocol_factory,
                crypto_executor_workers=self.CRYPTO_EXECUTOR_WORKERS,
            )
            self.connection = connection
            started_at = time.monotonic()

            try:
                await connection.connect()

                # An owner can stop the session while the transport is blocked
                # in connect(). Do not begin the MTProto handshake after that
                # stop has closed this connection.
                if self._must_stay_stopped:
                    # The owner's stop saw STARTING and closed this connection before
                    # its blocked connect() completed. It may have opened afterwards,
                    # while the session is already STOPPED, so close this exact transport.
                    await connection.close()
                    return

                self.recv_task = asyncio.create_task(self.recv_worker())
                self._startup_phase = "handshake"

                if self._must_stay_stopped:
                    await self._stop()
                    return

                await self._send_startup_query(raw.functions.Ping(ping_id=0))

                init_connection_params = self.client.init_connection_params
                proxy_address = client_proxy_address(self.client.proxy)
                client_proxy: raw.types.InputClientProxy | None = None

                if proxy_address is not None:
                    client_proxy = raw.types.InputClientProxy(
                        address=proxy_address.hostname, port=proxy_address.port
                    )

                if isinstance(init_connection_params, dict):
                    init_connection_params = utils.obj_to_jsonvalue(init_connection_params)

                if not self.is_cdn:
                    await self._send_startup_query(
                        raw.functions.InvokeWithLayer(
                            layer=layer,
                            query=raw.functions.InitConnection(
                                api_id=await self.client.storage.api_id(),
                                app_version=self.client.app_version,
                                device_model=self.client.device_model,
                                system_version=self.client.system_version,
                                system_lang_code=self.client.system_lang_code,
                                lang_pack=self.client.lang_pack,
                                lang_code=self.client.lang_code,
                                query=raw.functions.help.GetConfig(),
                                params=init_connection_params,
                                proxy=client_proxy,
                            ),
                        ),
                    )

                self._check_receiver()
                self.ping_task = asyncio.create_task(self.ping_worker())
            except (AuthKeyDuplicated, Unauthorized):
                raise
            except (OSError, RPCError, ConnectionError, TimeoutError) as e:
                if self._upload_fallback and isinstance(
                    e,
                    (
                        FloodWait,
                        FloodPremiumWait,
                        Forbidden,
                        ChatWriteForbidden,
                        Unauthorized,
                        PermissionError,
                    ),
                ):
                    # A rejected hidden-upload startup must not authorize another endpoint.
                    raise
                elapsed = time.monotonic() - started_at
                try:
                    await self._stop()
                except SessionCleanupError as cleanup_error:
                    if self._upload_fallback:
                        raise cleanup_error from e
                    raise e from None

                if self._must_stay_stopped:
                    return

                next_endpoint = (
                    self.fallback_endpoints[endpoint_index + 1]
                    if endpoint_index + 1 < len(self.fallback_endpoints)
                    else None
                )

                if next_endpoint is None:
                    raise ConnectionError(
                        f"Unable to start session on DC{self.dc_id} via "
                        f"{len(self.fallback_endpoints)} endpoint(s)"
                    ) from e

                log.warning(
                    "DC%s endpoint %s:%s failed after %.3fs with %s: %s; falling back to %s:%s",
                    self.dc_id,
                    server_address,
                    port,
                    elapsed,
                    e.__class__.__name__,
                    _safe_error_detail(e),
                    next_endpoint[0],
                    next_endpoint[1],
                )
                continue
            else:
                self.fallback_endpoints = tuple(
                    dict.fromkeys(((server_address, port),) + self.fallback_endpoints)
                )
                break

        if self._must_stay_stopped:
            await self._stop()
            return

        log.info("Session initialized: Pyrogram v%s (Layer %s)", pyrogram.__version__, layer)
        log.info("Device: %s - %s", self.client.device_model, self.client.app_version)
        log.info("System: %s (%s)", self.client.system_version, self.client.lang_code)

        await self._set_state(SessionState.STARTED)
        self._check_receiver()
        self.is_started.set()

        log.info("Session started")

        if callable(self.client.connect_handler):
            self._startup_phase = "connect-callback"
            try:
                await self.client.connect_handler(self.client, self)
            except Exception as e:
                self._log_lifecycle("connect-callback", self._startup_attempt, e)
        if self._must_stay_stopped:
            await self._stop()
            return
        self._check_receiver()
        self._startup_phase = "ready"

    async def stop(self):
        # `restart()` reads this, and the flag is set before the state check below so a
        #  stop that arrives while a restart is already between its own `stop()` and
        #  `start()` still counts.
        self._must_stay_stopped = True

        await self._stop()

    def _has_live_workers(self) -> bool:
        workers = self.pending_tasks | {
            self.ping_task,
            self.recv_task,
            self.restart_task,
            self._initial_start_owner,
        }
        return any(task is not None and not task.done() for task in workers)

    async def _stop(self) -> None:
        current = _cleanup_caller()
        task = self._stop_task
        if task is not None and not task.done():
            # A worker being drained cannot join its own owner. Its stop request
            # is honored, but only independent callers can wait for completion.
            if current in self.pending_tasks or current in (self.recv_task, self.ping_task):
                return
            await _finish_cleanup(task, preserve_failure=self._upload_fallback)
            # A terminal stop can join a reconnect's already-running cleanup.
            # That owner may have passed its retention decision before stop won.
            if self._must_stay_stopped and self.pending_tasks - {current}:
                await self._stop()
            return
        if self._state is SessionState.STOP_FAILED and task is not None:
            task.result()
        if self._state is SessionState.STOPPED:
            if self._must_stay_stopped and self.pending_tasks - {current}:
                # Reconnect has closed the transport, but accepted updates still
                # belong to us. Drain without closing that transport a second time.
                task = self._stop_task = asyncio.create_task(self._wait_pending_tasks(current))
                await _finish_cleanup(task, preserve_failure=self._upload_fallback)
            log.debug("Session already stopped")
            return

        # Publish the real owner before yielding, not another wrapper around stop.
        task = self._stop_task = asyncio.create_task(self._stop_resources(current))
        cleanup_error = None
        try:
            await _finish_cleanup(task, preserve_failure=self._upload_fallback)
        except SessionCleanupError as error:
            cleanup_error = error

        # Resources settle before callbacks, so cross-task callback reentry cannot
        # wait for the callback which is awaiting it.
        if callable(self.client.disconnect_handler):
            try:
                await self.client.disconnect_handler(self.client, self)
            except Exception as e:
                self._log_lifecycle("disconnect-callback", self._startup_attempt, e)
        if cleanup_error is not None:
            raise cleanup_error

    async def _stop_resources(self, origin: asyncio.Task | None) -> None:
        await self._set_state(SessionState.STOPPING)

        self.ignore_count = 0

        self.is_started.clear()

        self.stored_msg_ids.clear()

        # ACK obligations belong to the session, not this connection, and survive
        # reconnects. Received-ID sets handle deduplication: pending_acks can also
        # name a not-yet-received body announced by MsgDetailedInfo.
        # https://core.telegram.org/mtproto/description#message-identifier-msg-id

        # Nothing re-sends a pending waiter's request, so no answer can arrive:
        #  failing each waiter here turns a silent `WAIT_TIMEOUT` into an immediate, accurate error.
        if self._auth_key_gone.is_set():
            self.results.fail_all(AuthKeyNotFound, message=_AUTH_KEY_NOT_FOUND_MESSAGE)
        else:
            self.results.fail_all(TimeoutError, message="Session stopped before an answer arrived")

        self.ping_task_event.set()

        failures: list[tuple[str, BaseException]] = []

        async def drain(phase, awaitable, worker=None):
            try:
                await awaitable
                return True
            except (Exception, asyncio.CancelledError) as error:
                self._log_lifecycle(f"cleanup-{phase}", self._startup_attempt, error)
                # Only an exception from the finished worker is diagnostic. Keep
                # cancellation, drain timeouts and provider close errors explicit.
                if (
                    worker is not None
                    and worker.done()
                    and not worker.cancelled()
                    and worker.exception() is error
                ):
                    return True
                failures.append((phase, error))
                return False

        if self.ping_task is not None and self.ping_task is not origin:
            # A send already in flight uses the transport's budget, not the
            # update-worker grace period. Do not cancel a healthy provider send.
            await drain("ping", self.ping_task, self.ping_task)
            self.ping_task = None
        # A ping worker requesting stop must still see the signal when its
        # synchronous caller resumes; it cannot be joined by its own cleanup.
        if self.ping_task is not origin:
            self.ping_task_event.clear()

        # Providers own their close deadlines (WEB DELETE alone can take 20s).
        # The shielded stop owner must let them settle before releasing workers.
        closed = self.connection is None or await drain("close", self.connection.close())
        if not closed:
            # An injected provider may reject close. Do not claim the transport
            # is closed or silently reconnect this object over it.
            self._must_stay_stopped = True

        if self.recv_task is not None and self.recv_task is not origin:
            if not closed and not self.recv_task.done():
                self.recv_task.cancel()
            await drain("recv", asyncio.wait_for(self.recv_task, self.STOP_TIMEOUT), self.recv_task)
            self.recv_task = None

        await drain("pending", self._wait_pending_tasks(origin))
        if self.connection is not None:
            if hasattr(self.connection, "shutdown_executor"):
                self.connection.shutdown_executor()
            else:
                protocol = getattr(self.connection, "protocol", None)
                if protocol is not None and hasattr(protocol, "shutdown_executor"):
                    protocol.shutdown_executor()
        if self._reconnecting and not self._must_stay_stopped:
            # Repeated reconnects may retain the same task; this is an observation
            # count, not unique updates. No historical replay is requested.
            record_ingress(self.client, "retained_on_reconnect", len(self._update_tasks))
        await self._set_state(SessionState.STOPPED if closed else SessionState.STOP_FAILED)
        if failures:
            if self._upload_fallback:
                # Custody survives caller unwinding, without replacing borrowed sessions
                # or automatically retrying a provider close which already failed.
                self.client._failed_upload_sessions.add(self)
            raise SessionCleanupError(failures, session=self)
        log.info("Session stopped")

    def _give_up(self) -> None:
        log.error(
            "Stopping %s: transport error 404 on %s connections in a row, the server no longer knows its auth key",
            self,
            self._transport_error_count,
        )

        self._leave_client()
        self._schedule_terminal_stop()

    def _schedule_terminal_stop(self) -> None:
        # Both the rejected transport and its paired secondary must wake
        # startup and RPC waiters before asynchronous shutdown can race them.
        self._auth_key_gone.set()
        self.results.fail_all(AuthKeyNotFound, message=_AUTH_KEY_NOT_FOUND_MESSAGE)
        # Not awaited: `stop()` waits for the receive worker, which is the caller.
        retiring = self.client._retiring_sessions
        if self in retiring:
            return
        self._must_stay_stopped = True
        self.is_started.clear()

        def settled(task: asyncio.Task) -> None:
            error = asyncio.CancelledError() if task.cancelled() else task.exception()
            if error is None or self.state is SessionState.STOPPED:
                retiring.pop(self, None)
            if error is not None:
                self._log_lifecycle(
                    "terminal-cleanup",
                    self._transport_error_count,
                    error,
                    trigger="recv-transport",
                    trigger_code=404,
                )

        retiring[self] = asyncio.create_task(self.stop())
        retiring[self].add_done_callback(settled)

    def _leave_client(self) -> None:
        """Retire only the rejected cache generation, never the account session."""
        sessions = self.client.media_sessions if self.is_media else self.client.sessions
        if sessions.get(self.dc_id) is not self or self.client.session is self:
            return
        del sessions[self.dc_id]

        # A cached media session can retire its own secondary source, not a
        # replacement that happens to use the same key or the home session.
        dc_session = self._media_source() if self._media_source is not None else None
        if (
            dc_session is not None
            and self.client.sessions.get(self.dc_id) is dc_session
            and dc_session is not self.client.session
            and dc_session.auth_key == self.auth_key
        ):
            del self.client.sessions[self.dc_id]
            dc_session._schedule_terminal_stop()

    async def _wait_started_or_auth_key_gone(self) -> bool:
        if not self.is_started.is_set() and not self._auth_key_gone.is_set():
            waits = (
                asyncio.create_task(self.is_started.wait()),
                asyncio.create_task(self._auth_key_gone.wait()),
            )
            try:
                await asyncio.wait(
                    waits, timeout=self.WAIT_TIMEOUT, return_when=asyncio.FIRST_COMPLETED
                )
            finally:
                for wait in waits:
                    wait.cancel()
                await asyncio.gather(*waits, return_exceptions=True)
        if self._auth_key_gone.is_set():
            raise AuthKeyNotFound(_AUTH_KEY_NOT_FOUND_MESSAGE)
        return self.is_started.is_set()

    def _transport_retry_delay(self) -> float | None:
        if not self._transport_error_count or self._transport_backoff_consumed:
            return None
        retry = min(self._transport_error_count, self.TRANSPORT_ERROR_RETRIES)
        return self.RETRY_DELAY * 2 ** (retry - 1)

    async def restart(self):
        async with self.restart_lock:
            track_ingress = not self.is_media and not self._must_stay_stopped
            if track_ingress:
                record_ingress(self.client, "reconnects")
            self._reconnecting = True
            try:
                if self.stored_msg_ids:
                    self.recent_msg_ids = self.stored_msg_ids[:30]
                await self._stop()
                delay = self._transport_retry_delay()
                if delay is not None and not self._must_stay_stopped:
                    await asyncio.sleep(delay)
                    self._transport_backoff_consumed = True
                if self._must_stay_stopped:
                    if track_ingress:
                        record_ingress(self.client, "reconnect_failed")
                    return
                await self.start()
                # Public stop wins even across the reconnect handoff.
                if self._must_stay_stopped:
                    await self._stop()
                    if track_ingress:
                        record_ingress(self.client, "reconnect_failed")
                elif track_ingress:
                    record_ingress(self.client, "reconnect_ready")
            except BaseException:
                if track_ingress:
                    record_ingress(self.client, "reconnect_failed")
                raise
            finally:
                self._reconnecting = False

    def schedule_restart(self, reason: str):
        if self._must_stay_stopped:
            return
        self._restart_requested = True
        self.is_started.clear()
        if self.restart_task and not self.restart_task.done():
            log.debug("Session restart already scheduled")
            return

        self.restart_task = asyncio.create_task(self._restart_until_started(reason))

    async def _restart_until_started(self, reason: str):
        retry_delay = self.RESTART_RETRY_DELAY
        attempt = 0
        last_failure = None
        trigger = reason if reason in {"recv-null", "unpack", "validation", "ping"} else "external"
        trigger_code = None
        if reason.startswith("recv-transport:"):
            code = reason.removeprefix("recv-transport:")
            if code.isdecimal() and len(code) <= 4:
                trigger, trigger_code = "recv-transport", int(code)

        while getattr(self.client, "is_connected", True) and not self._must_stay_stopped:
            self._restart_requested = False
            attempt += 1
            self._log_lifecycle(
                "reconnect",
                attempt,
                restart_active=True,
                trigger=trigger,
                trigger_code=trigger_code,
            )
            try:
                await self.restart()
                if self._must_stay_stopped or not getattr(self.client, "is_connected", True):
                    break
                if self._restart_requested or not self.is_started.is_set():
                    raise ConnectionError("Session lost readiness during reconnect")
            except (AuthKeyDuplicated, AuthKeyNotFound, Unauthorized) as error:
                self._log_lifecycle(
                    "reconnect-aborted",
                    attempt,
                    error,
                    True,
                    trigger=trigger,
                    trigger_code=trigger_code,
                )
                return
            except Exception as e:
                if self._must_stay_stopped:
                    break
                cause = e.__cause__ if e.__cause__ is not None else e
                failure = (type(e), type(cause), self._startup_phase, _safe_error_detail(e))
                # Only a new rejection pays its delay in restart(). An unrelated
                # connect failure keeps the rejection streak, not its spent delay.
                transport_delay = self._transport_retry_delay()
                self._log_lifecycle(
                    "reconnect-backoff",
                    attempt,
                    e,
                    True,
                    transport_delay if transport_delay is not None else retry_delay,
                    level=logging.ERROR if failure != last_failure else logging.WARNING,
                    trigger=trigger,
                    trigger_code=trigger_code,
                )
                last_failure = failure
                if transport_delay is None:
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, self.RESTART_RETRY_MAX_DELAY)
            else:
                self._log_lifecycle("reconnect-ready", attempt, restart_active=True)
                return

        self._log_lifecycle("reconnect-stopped", attempt, restart_active=True)

    async def handle_packet(self, packet):
        try:
            executor = self.connection.protocol.crypto_executor
            if (
                self._inflight_executor_unpacks == 0
                and aes._crypto_backend is not None
                and len(packet) <= self.INLINE_CRYPTO_THRESHOLD
                and isinstance(executor, ThreadPoolExecutor)
            ):
                data = mtproto.unpack(
                    BytesIO(packet),
                    self.session_id,
                    self.auth_key,
                    self.auth_key_id,
                )
            else:
                self._inflight_executor_unpacks += 1
                try:
                    data = await asyncio.get_running_loop().run_in_executor(
                        executor,
                        mtproto.unpack,
                        BytesIO(packet),
                        self.session_id,
                        self.auth_key,
                        self.auth_key_id,
                    )
                finally:
                    self._inflight_executor_unpacks -= 1
        except ValueError as e:
            log.debug(e)
            log.info("Restarting session due to - %s - %s", e.__class__.__name__, e)
            self.schedule_restart("unpack")
            return

        # A packet that decrypts proves the server still knows the key.
        self._transport_error_count = 0

        messages = data.body.messages if isinstance(data.body, MsgContainer) else [data]

        log.debug("Received: %s", data)

        for msg in messages:
            stored_idx = bisect.bisect_left(self.stored_msg_ids, msg.msg_id)
            in_stored = (
                stored_idx < len(self.stored_msg_ids)
                and self.stored_msg_ids[stored_idx] == msg.msg_id
            )
            if (
                msg.msg_id in self._update_custody.messages
                or msg.msg_id in self.recent_msg_ids
                or in_stored
            ):
                # A known retransmission still needs an ACK, but must not replay its
                # body, change the clock, or count towards a security restart.
                # https://core.telegram.org/mtproto/service_messages#message-copies
                if msg.seq_no % 2 != 0:
                    self.pending_acks.add(msg.msg_id)
                continue

            # Correct the clock before applying the time window, including for clock
            # notifications with nonzero sequence numbers. Duplicates cannot reach here.
            clock_is_off = (
                isinstance(msg.body, raw.types.BadMsgNotification)
                and msg.body.error_code in BadMsgNotification.CLOCK_CODES
            )
            if msg.seq_no == 0 or clock_is_off:
                self.client._set_server_time(msg.msg_id)
            if clock_is_off:
                self.msg_factory.reset_message_identity()
            try:
                if len(self.stored_msg_ids) > Session.STORED_MSG_IDS_MAX_SIZE:
                    del self.stored_msg_ids[: Session.STORED_MSG_IDS_MAX_SIZE // 2]

                if self.stored_msg_ids:
                    if msg.msg_id < self.stored_msg_ids[0]:
                        raise SecurityCheckMismatch(
                            "The msg_id is lower than all the stored values"
                        )

                    time_diff = (
                        msg.msg_id - (await self.msg_factory.allocate_message_identity())
                    ) / 2**32

                    if time_diff > 30:
                        raise SecurityCheckMismatch(
                            "The msg_id belongs to over 30 seconds in the future. "
                            "Most likely the client time has to be synchronized."
                        )

                    if time_diff < -300:
                        raise SecurityCheckMismatch(
                            "The msg_id belongs to over 300 seconds in the past. "
                            "Most likely the client time has to be synchronized."
                        )

            except SecurityCheckMismatch as e:
                log.info("Discarding message: %s", e)

                self.ignore_count += 1

                if self.ignore_count >= self.MAX_CONSECUTIVE_IGNORED:
                    log.info("Restarting session due to - %s - %s", e.__class__.__name__, e)
                    self.schedule_restart("validation")
                    return

                # A container can mix invalid messages with a fresh handshake reply.
                # Reject this item without dropping independently validated siblings.
                continue
            else:
                bisect.insort(self.stored_msg_ids, msg.msg_id)
                self.ignore_count = 0

            if msg.seq_no % 2 != 0:
                # `MsgDetailedInfo` can queue an ACK before the answer body arrives,
                # so membership in `pending_acks` alone cannot identify a duplicate.
                self.pending_acks.add(msg.msg_id)

            if isinstance(msg.body, (raw.types.MsgDetailedInfo, raw.types.MsgNewDetailedInfo)):
                self.pending_acks.add(msg.body.answer_msg_id)
                continue

            if isinstance(msg.body, raw.types.NewSessionCreated):
                continue

            msg_id = None

            if isinstance(msg.body, raw.types.BadServerSalt):
                msg_id = msg.body.bad_msg_id

                # Taken here rather than in `send()`, which only ever sees an answer
                #  somebody awaited. `ping_worker` sends with `wait_response=False`, so a
                #  salt offered in reply to a ping was dropped and an idle media session
                #  kept a retired one until every request on it timed out.
                #  https://core.telegram.org/mtproto/service_messages_about_messages#notice-of-ignored-error-message
                self.salt = msg.body.new_server_salt
            elif isinstance(msg.body, raw.types.BadMsgNotification):
                msg_id = msg.body.bad_msg_id
            elif isinstance(msg.body, (FutureSalts, raw.types.RpcResult)):
                msg_id = msg.body.req_msg_id
            elif isinstance(msg.body, raw.types.Pong):
                msg_id = msg.body.msg_id
            else:
                if self.client is not None:
                    body, ranges = self._update_custody.prepare(msg.body)
                    if body is not None:
                        self._create_tracked_task(
                            self.client.handle_updates(body),
                            update=True,
                            message_id=msg.msg_id,
                            ranges=ranges,
                        )

            self.results.resolve(msg_id, answer=getattr(msg.body, "result", msg.body))

        # Acks never ride along with a query here, so they go out on their own: from here once
        #  `ACKS_THRESHOLD` are owed, and from `ping_worker` whatever a quiet session owes.
        #  https://core.telegram.org/mtproto/service_messages_about_messages#acknowledgment-of-receipt
        if len(self.pending_acks) >= self.ACKS_THRESHOLD:
            await self._send_acks()

    async def _send_acks(self) -> None:
        """Acknowledge every server message in `pending_acks`"""
        if not self.pending_acks:
            return

        msg_ids = list(self.pending_acks)

        log.debug("Sending %s acks", len(msg_ids))

        try:
            await self.send(raw.types.MsgsAck(msg_ids=msg_ids), False)
        except OSError:
            pass
        else:
            # Only what was sent: another `handle_packet` may have queued ids during the
            #  `await`, and an id dropped before it is acked is re-sent by the server to the
            #  next connection: https://core.telegram.org/mtproto/description#content-related-message
            self.pending_acks.difference_update(msg_ids)

    def _current_salt(self, server_time: float) -> int:
        """Get the salt valid at `server_time`, dropping the ones it has passed"""
        while self.future_salts and self.future_salts[0].valid_since <= server_time:
            salt = self.future_salts.pop(0)

            self.salt = salt.salt
            self.salt_valid_until = salt.valid_until

        return self.salt

    async def _update_future_salts(self) -> None:
        server_time = self.client.server_time

        if server_time - self._future_salts_requested_at < self.FUTURE_SALTS_INTERVAL:
            return

        # Promote first, so `salt_valid_until` is the one actually in use right now.
        self._current_salt(server_time)

        if self.future_salts and self.salt_valid_until - server_time > self.FUTURE_SALTS_THRESHOLD:
            return

        self._future_salts_requested_at = server_time

        # The same budget `start()` gives its own round trips, rather than the whole
        #  `WAIT_TIMEOUT`: `stop()` waits on this task, and the request is pre-emptive,
        #  so an answer that does not arrive is asked for again a minute later.
        future_salts = await self.send(
            raw.functions.GetFutureSalts(num=self.FUTURE_SALTS_COUNT),
            timeout=self.START_TIMEOUT,
        )

        self.future_salts = sorted(future_salts.salts, key=lambda salt: salt.valid_since)

    async def ping_worker(self):
        log.info("PingTask started")

        while True:
            try:
                await asyncio.wait_for(self.ping_task_event.wait(), self.PING_INTERVAL)
            except asyncio.TimeoutError:
                pass
            else:
                break

            try:
                await self.send(
                    raw.functions.PingDelayDisconnect(
                        ping_id=await self.msg_factory.allocate_message_identity(),
                        disconnect_delay=self.WAIT_TIMEOUT + 10,
                    ),
                    wait_response=False,
                )
            except OSError as e:
                log.info("Restarting session due to - %s - %s", e.__class__.__name__, e)
                self.schedule_restart("ping")
                break
            except RPCError:
                pass

            # A send can itself initiate stop. Do not start another round trip
            # on the closing transport, even when this worker owns the stop.
            if self.ping_task_event.is_set() or self._must_stay_stopped:
                break

            try:
                await self._update_future_salts()

            # Only logged: the current salt still has a minute of life, and a
            #  `BadServerSalt` recovers the session anyway. `send` reports an answer
            #  that never came as `TimeoutError`, which is an `OSError`.
            except (OSError, RPCError, BadMsgNotification) as e:
                log.info("Could not get future salts - %s - %s", e.__class__.__name__, e)

            if self.ping_task_event.is_set() or self._must_stay_stopped:
                break

            # A `Pong` needs no ack, so pings never bring `pending_acks` to `ACKS_THRESHOLD`,
            #  and in a quiet session only this call sends what is owed:
            #  https://core.telegram.org/mtproto/service_messages#ping-messages-ping-pong
            await self._send_acks()

        log.info("PingTask stopped")

    async def recv_worker(self):
        log.info("NetworkTask started")
        reason = "recv-null"
        failure = ConnectionError("Session receiver reached EOF")
        try:
            while True:
                packet = await self.connection.recv()

                if packet is None or len(packet) == 4:
                    if packet:
                        if asyncio.current_task() is not self.recv_task or self._must_stay_stopped:
                            break
                        error_code = -Int.read(BytesIO(packet))
                        reason = f"recv-transport:{error_code}"
                        error_msg = _TRANSPORT_ERRORS.get(error_code, "unknown error")
                        log.warning("Server sent transport error: %s (%s)", error_code, error_msg)
                        if error_code != self._transport_error:
                            self._transport_error = error_code
                            self._transport_error_count = 0
                        self._transport_error_count += 1
                        self._transport_backoff_consumed = False
                        if error_code == 404:
                            if self._transport_error_count > self.TRANSPORT_ERROR_RETRIES:
                                self._give_up()
                            # Keep the worker diagnostic, but a transient 404 must not
                            # permanently fail callers waiting for a reconnect.
                            raise AuthKeyNotFound(_AUTH_KEY_NOT_FOUND_MESSAGE)
                    break

                self._create_tracked_task(self.handle_packet(packet))
        except asyncio.CancelledError:
            reason = "recv-cancelled"
            failure = ConnectionError("Session receiver was cancelled")
            raise
        except AuthKeyNotFound:
            failure = ConnectionError("Session receiver got transport error 404")
            raise
        except Exception as error:
            failure = error
            raise
        finally:
            # A completed receiver cannot deliver another answer, including during
            # handshake or a connect callback owned by the current restart task.
            if (
                asyncio.current_task() is self.recv_task
                and not self._must_stay_stopped
                and self.state in (SessionState.STARTING, SessionState.STARTED)
            ):
                self.is_started.clear()
                for result in self.results.values():
                    if not result.event.is_set():
                        result.exception = failure
                        result.event.set()
                if self.state is SessionState.STARTED:
                    self.schedule_restart(reason)
            log.info("NetworkTask stopped")

    async def send(self, data: TLObject, wait_response: bool = True, timeout: float = WAIT_TIMEOUT):
        message = await self.msg_factory.create(data)
        msg_id = message.msg_id

        pending = self.results.add(msg_id, Result()) if wait_response else None

        try:
            log.debug("Sent: %s", message)
            executor = self.connection.protocol.crypto_executor
            raw_bytes = getattr(data, "bytes", None)
            if (
                aes._crypto_backend is not None
                and (raw_bytes is None or len(raw_bytes) <= self.INLINE_CRYPTO_THRESHOLD)
                and isinstance(executor, ThreadPoolExecutor)
            ):
                payload = mtproto.pack(
                    message,
                    self._current_salt(self.client.server_time),
                    self.session_id,
                    self.auth_key,
                    self.auth_key_id,
                )
            else:
                payload = await asyncio.get_running_loop().run_in_executor(
                    executor,
                    mtproto.pack,
                    message,
                    self._current_salt(self.client.server_time),
                    self.session_id,
                    self.auth_key,
                    self.auth_key_id,
                )

            ordinary = _ordinary_publication_policy.get()
            send_inner = data
            if (
                ordinary is not None
                and ordinary.task is asyncio.current_task()
                and ordinary.client is self.client
            ):
                while isinstance(
                    send_inner,
                    (raw.functions.InvokeWithoutUpdates, raw.functions.InvokeWithTakeout),
                ):
                    send_inner = send_inner.query
            if (
                ordinary is not None
                and ordinary.task is asyncio.current_task()
                and ordinary.client is self.client
                and ordinary.query_bytes is not None
                and isinstance(
                    send_inner,
                    (
                        raw.functions.messages.SendMessage,
                        raw.functions.messages.SendMedia,
                        raw.functions.messages.SendMultiMedia,
                    ),
                )
            ):
                await ordinary.before_attempt()
                ordinary.check(self)
                if data.write() != ordinary.query_bytes:
                    msg = "ordinary_publication_query_mutated"
                    raise PublicationUnconfirmed(msg)
            await self.connection.send(payload)

            if pending is None:
                return None

            result = await self.results.wait(pending, timeout=timeout)
        finally:
            if pending is not None:
                self.results.discard(msg_id, result=pending)

        if isinstance(result, raw.types.RpcError):
            if isinstance(
                data, (raw.functions.InvokeWithoutUpdates, raw.functions.InvokeWithTakeout)
            ):
                data = data.query

            RPCError.raise_it(result, type(data))

        if isinstance(result, raw.types.BadMsgNotification):
            raise BadMsgNotification(result.error_code)

        # `handle_packet` has already taken the new salt, so this only re-sends.
        if isinstance(result, raw.types.BadServerSalt):
            return await self.send(data, wait_response, timeout)

        return result

    async def invoke(
        self,
        query: TLObject,
        retries: int = MAX_RETRIES,
        timeout: float = WAIT_TIMEOUT,
        sleep_threshold: float = SLEEP_THRESHOLD,
        retry_delay: float = RETRY_DELAY,
    ):
        inner_query = query
        while isinstance(
            inner_query, (raw.functions.InvokeWithoutUpdates, raw.functions.InvokeWithTakeout)
        ):
            inner_query = inner_query.query

        query_name = ".".join(inner_query.QUALNAME.split(".")[1:])

        ordinary = _ordinary_publication_policy.get()
        if (
            ordinary is not None
            and ordinary.task is asyncio.current_task()
            and ordinary.client is self.client
        ):
            probe: Any = inner_query
            while hasattr(probe, "query"):
                probe = probe.query
            if probe is not inner_query and isinstance(
                probe,
                (
                    raw.functions.messages.SendMessage,
                    raw.functions.messages.SendMedia,
                    raw.functions.messages.SendMultiMedia,
                ),
            ):
                msg = "ordinary_publication_unsupported_envelope"
                raise PublicationUnconfirmed(msg)
        if (
            ordinary is not None
            and ordinary.task is asyncio.current_task()
            and ordinary.client is self.client
            and isinstance(
                inner_query,
                (
                    raw.functions.messages.SendMessage,
                    raw.functions.messages.SendMedia,
                    raw.functions.messages.SendMultiMedia,
                ),
            )
        ):
            if type(inner_query).__name__ != ordinary.method:
                msg = "ordinary_publication_method_changed"
                raise PublicationUnconfirmed(msg)
            return await _invoke_ordinary_publication(self, query, inner_query, ordinary, timeout)

        policy = _album_publication_policy.get()
        scoped_publication = (
            policy is not None
            and policy.task is asyncio.current_task()
            and policy.client is self.client
            and isinstance(inner_query, raw.functions.messages.SendMultiMedia)
        )
        if scoped_publication and policy is not None:
            if policy.session is not self:
                # A same-owner publication may not inherit native retries when
                # peer resolution changed the primary session after scope entry.
                raise RuntimeError("album_publication_session_changed")
            retries = 1

        prior_send_attempted = False
        for attempt in range(1, retries + 1):
            if not await self._wait_started_or_auth_key_gone():
                raise SessionNotReady(self, query_name, prior_send_attempted=prior_send_attempted)

            try:
                if scoped_publication and policy is not None:
                    policy.attempted = True
                prior_send_attempted = True
                result = await self.send(query, timeout=timeout)
                if scoped_publication and policy is not None:
                    policy.succeeded = True
                return result
            except (FloodWait, FloodPremiumWait) as e:
                amount = e.seconds

                if scoped_publication or amount is None or amount > sleep_threshold >= 0:
                    raise

                if getattr(self, "is_media", False) and getattr(self, "client", None) is not None:
                    dc_id = getattr(self, "dc_id", None)
                    if dc_id is not None:
                        deadlines = getattr(self.client, "_media_flood_wait_until", None)
                        if not isinstance(deadlines, dict):
                            deadlines = {}
                            self.client._media_flood_wait_until = deadlines
                        deadlines[dc_id] = max(
                            deadlines.get(dc_id, 0.0),
                            asyncio.get_running_loop().time() + amount,
                        )

                if attempt == retries:
                    raise

                log.warning(
                    '[%s] Waiting for %s seconds before continuing (required by "%s")',
                    self.client.name,
                    amount,
                    query_name,
                )
                await asyncio.sleep(amount)
            except BadMsgNotification as e:
                if scoped_publication or e.code not in BadMsgNotification.RESENDABLE_CODES:
                    raise

                if attempt == retries:
                    break

                log.warning(
                    '[%s] Resending "%s" (attempt %s) due to: %s',
                    self.client.name,
                    query_name,
                    attempt,
                    e,
                )
            except (OSError, InternalServerError, ServiceUnavailable) as e:
                if isinstance(e, PermissionError) and (
                    isinstance(
                        inner_query,
                        (raw.functions.upload.SaveFilePart, raw.functions.upload.SaveBigFilePart),
                    )
                    or (
                        isinstance(inner_query, raw.functions.help.GetConfig)
                        and retries == 1
                        and sleep_threshold == 0
                    )
                ):
                    raise
                if scoped_publication:
                    raise
                if attempt == retries:
                    break

                # `TCP.send` raises a bare `TimeoutError`, an `OSError` whose `str()` is
                #  empty, so without the `repr` fallback the line would end at "due to: ".
                #  `pyrogram/connection/transport/tcp/tcp.py:505`.
                log.warning(
                    '[%s] Retrying "%s" (attempt %s) due to: %s',
                    self.client.name,
                    query_name,
                    attempt,
                    str(e) or repr(e),
                )

                await asyncio.sleep(retry_delay)

        raise TimeoutError(f'Failed to invoke "{query_name}" after {retries} retries')

    def __str__(self) -> str:
        return f"Session(dc_id={self.dc_id}, test_mode={self.test_mode}, is_media={self.is_media}, is_cdn={self.is_cdn}, state={self._state.name})"
