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
import functools
import inspect
import logging
import os
import platform
import re
import shutil
import sys
import time
from collections import deque
from concurrent.futures.thread import ThreadPoolExecutor
from contextlib import aclosing, asynccontextmanager
from datetime import datetime, timedelta
from hashlib import sha256
from importlib import import_module
from io import BytesIO
from itertools import chain
from mimetypes import MimeTypes
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO

import pyrogram
from pyrogram import __license__, __version__, enums, raw, utils
from pyrogram.connection.proxy import ProxyDict, normalize_proxy
from pyrogram.crypto import aes, rsa
from pyrogram.dc_options import (
    dedupe_dc_options,
    endpoint_cache_key,
    get_dc_endpoints,
    order_dc_endpoints,
    reorder_with_cached_endpoint,
    select_dc_option,
    static_dc_options,
    update_endpoint_cache,
)
from pyrogram.errors import (
    AuthBytesInvalid,
    AuthTokenExpired,
    BadRequest,
    CDNFileHashMismatch,
    ChannelPrivate,
    FileTokenInvalid,
    FloodPremiumWait,
    FloodWait,
    IncompleteDownload,
    PersistentTimestampInvalid,
    PersistentTimestampOutdated,
    RequestTokenInvalid,
    SessionPasswordNeeded,
    Unauthorized,
    VolumeLocNotFound,
)
from pyrogram.handlers.handler import Handler
from pyrogram.methods import Methods
from pyrogram.qrlogin import QRLogin
from pyrogram.session import Auth, Session
from pyrogram.session.session import SessionCleanupError, _finish_cleanup, _log_lifecycle
from pyrogram.storage import SQLiteStorage, Storage, UpdateState
from pyrogram.types import LinkPreviewOptions, TermsOfService, User
from pyrogram.utils import ainput

from .connection import Connection
from .connection.transport import TCP, TCPAbridged
from .dispatcher import Dispatcher
from .file_id import FileId, FileType, ThumbnailSource
from .parser import Parser
from .session.internals import MsgId
from .update_ingress_metrics import UpdateIngressMetrics, record_ingress
from .update_parser_policy import should_parse_update
from .update_peer_cache import (
    PeerIngestionScope,
    UpdatePeerCache,
    cached_update_peers,
    forget_changed_peer,
    peer_cache_for,
    peer_lease,
    remember_peer,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Sequence

    from pyrogram._typing import PathType
    from pyrogram.connection import Proxy

log = logging.getLogger(__name__)
BIG_FILE_DOWNLOAD_MULTI_SESSION_MIN_BYTES = 16 * 1024 * 1024
MAX_BIG_FILE_DOWNLOAD_SESSIONS = 4


async def _check_cdn_chunk(
    session: Session,
    *,
    file_token: bytes,
    file_hashes: dict[int, raw.types.FileHash],
    offset: int,
    chunk: bytes,
) -> None:
    """Check every hashed part of a decrypted CDN chunk, asking the file's DC for a missing hash.

    https://core.telegram.org/cdn#verifying-files
    """
    part_offset = offset

    while part_offset < offset + len(chunk):
        if part_offset not in file_hashes:
            answer = await session.invoke(
                raw.functions.upload.GetCdnFileHashes(
                    file_token=file_token,
                    offset=part_offset,
                )
            )

            file_hashes.update((file_hash.offset, file_hash) for file_hash in answer)

        file_hash = file_hashes.get(part_offset)

        if file_hash is None or file_hash.limit <= 0:
            msg = f"Check failed: the file's DC has no hash for the CDN part at {part_offset}"
            raise CDNFileHashMismatch(msg)

        part = chunk[part_offset - offset : part_offset - offset + file_hash.limit]
        CDNFileHashMismatch.check(
            file_hash.hash == sha256(part).digest(),
            "file_hash.hash == sha256(part).digest()",
        )

        part_offset += file_hash.limit


def _plugin_handlers(target: Any) -> Sequence[tuple[Handler, int]] | None:
    handlers = getattr(target, "handlers", None)

    # A PyMongo collection answers any attribute with a sub-collection, so `hasattr` is
    #  `True` and the loop below raises `TypeError: 'Collection' object is not iterable`.
    #  https://github.com/mongodb/mongo-python-driver/blob/77cd7ab9f6dc48e72a3bae94d2cca2e4200e6978/pymongo/synchronous/collection.py#L270
    if not isinstance(handlers, (list, tuple)):
        return None

    return handlers


def _extract_update_channel_id(update: Any) -> int | None:
    return getattr(
        getattr(getattr(update, "message", None), "peer_id", None), "channel_id", None
    ) or getattr(update, "channel_id", None)


def _wake_hydration_drained_waiters(client: Any) -> None:
    waiters = getattr(client, "_hydration_drained_waiters", None)
    if not waiters:
        return
    pending = list(waiters)
    waiters.clear()
    for waiter in pending:
        if not waiter.done():
            waiter.set_result(None)


def _release_channel_hydration_reservations(
    client: Any,
    channels: list[int],
    done_future: asyncio.Future[None],
) -> None:
    queues = getattr(client, "_hydration_channel_queues", None)
    if queues is not None:
        for cid in channels:
            q = queues.get(cid)
            if q is not None:
                try:
                    q.remove(done_future)
                except ValueError:
                    pass
                if not q:
                    del queues[cid]
    if not done_future.done():
        done_future.set_result(None)


class Client(Methods):
    """Kurigram Client, the main means for interacting with Telegram.

    Parameters:
        name (``str``):
            A name for the client, e.g.: "my_account".

        api_id (``int`` | ``str``, *optional*):
            The *api_id* part of the Telegram API key, as integer or string.
            E.g.: 12345 or "12345".

        api_hash (``str``, *optional*):
            The *api_hash* part of the Telegram API key, as string.
            E.g.: "0123456789abcdef0123456789abcdef".

        app_version (``str``, *optional*):
            Application version.
            Defaults to "Kurigram x.y.z".

        device_model (``str``, *optional*):
            Device model.
            Defaults to *platform.python_implementation() + " " + platform.python_version()*.

        system_version (``str``, *optional*):
            Operating System version.
            Defaults to *platform.system() + " " + platform.release()*.

        lang_pack (``str``, *optional*):
            Name of the language pack used on the client.
            Defaults to "" (empty string).

        lang_code (``str``, *optional*):
            Code of the language used on the client, in ISO 639-1 standard.
            Defaults to "en".

        system_lang_code (``str``, *optional*):
            Code of the language used on the system, in ISO 639-1 standard.
            Defaults to "en".

        ipv6 (``bool``, *optional*):
            Pass True to connect to Telegram using IPv6.
            If the session was previously used with IPv4,
            the first request will be made via IPv4,
            after which the server address will be updated (works both ways).
            Defaults to False (IPv4).

        proxy (``str`` | ``dict`` | :obj:`~pyrogram.connection.Proxy`, *optional*):
            The Proxy settings as a url, a dict, or one of the
            :obj:`~pyrogram.connection.Proxy` dataclasses.
            E.g.: *dict(scheme="socks5", hostname="11.22.33.44", port=1234, username="user", password="pass")*
            or *"http://11.22.33.44:1234"* or *"socks5://user:pass@11.22.33.44:1234"* or *"tg://socks?server=11.22.33.44&port=1234"*.
            The *username* and *password* can be omitted if the proxy doesn't require authorization.
            A WEB proxy takes *dict(scheme="web", hostname="relay.example.com", secret="...")* and a
            classic MTProxy *dict(scheme="mtproxy", hostname="11.22.33.44", port=443, secret="...")*
            or its ordinary share link *"tg://proxy?server=11.22.33.44&port=443&secret=..."*. A
            secret is read as hex, base64url or base64. The mtproxy scheme also takes an ee-prefixed
            secret, which appends the domain the connection then imitates a TLS session with;
            the web scheme cannot, because the relay speaks obfuscated2 to its own MTProxy and
            never adds the TLS record layer. A secret longer than 16 bytes - dd-prefixed or
            ee-prefixed - asks for random padding, and the transport that sends it is picked
            from the secret, so *proxy* is the only argument either scheme needs.
            Assigning ``client.proxy`` later accepts the same forms; the next connection uses it.

        test_mode (``bool``, *optional*):
            Enable or disable login to the test servers.
            Only applicable for new sessions and will be ignored in case previously created sessions are loaded.
            Defaults to False.

        bot_token (``str``, *optional*):
            Pass the Bot API token to create a bot session, e.g.: "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"
            Only applicable for new sessions.

        session_string (``str``, *optional*):
            Pass a session string to load the session in-memory.
            Implies ``in_memory=True``.

        in_memory (``bool``, *optional*):
            Pass True to start an in-memory session that will be discarded as soon as the client stops.
            In order to reconnect again using an in-memory session without having to login again, you can use
            :meth:`~pyrogram.Client.export_session_string` before stopping the client to get a session string you can
            pass to the ``session_string`` parameter.
            Defaults to False.

        phone_number (``str``, *optional*):
            Pass the phone number as string (with the Country Code prefix included) to avoid entering it manually.
            Only applicable for new sessions.

        phone_code (``str``, *optional*):
            Pass the phone code as string (for test numbers only) to avoid entering it manually.
            Only applicable for new sessions.

        password (``str``, *optional*):
            Pass the Two-Step Verification password as string (if required) to avoid entering it manually.
            Only applicable for new sessions.

        workers (``int``, *optional*):
            Number of maximum concurrent workers for handling incoming updates.
            Defaults to ``min(32, os.cpu_count() + 4)``.

        workdir (``str`` | ``os.PathLike``, *optional*):
            Define a custom working directory.
            The working directory is the location in the filesystem where Kurigram will store the session files.
            Defaults to the parent directory of the main script.

        plugins (``dict``, *optional*):
            Smart Plugins settings as dict, e.g.: *dict(root="plugins")*.

        parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
            Set the global parse mode of the client. By default, texts are parsed using both Markdown and HTML styles.
            You can combine both syntaxes together.

        no_updates (``bool``, *optional*):
            Pass True to disable incoming updates.
            When updates are disabled the client can't receive messages or other updates.
            Useful for batch programs that don't need to deal with updates.
            Defaults to False (updates enabled and received).

        skip_updates (``bool``, *optional*):
            Pass True to skip pending updates that arrived while the client was offline.
            Doesn't work if *in_memory* is set to True.
            Defaults to True.

        takeout (``bool``, *optional*):
            Pass True to let the client use a takeout session instead of a normal one, implies *no_updates=True*.
            Useful for exporting Telegram data. Methods invoked inside a takeout session (such as get_chat_history,
            download_media, ...) are less prone to throw FloodWait exceptions.
            Only available for users, bots will ignore this parameter.
            Defaults to False (normal session).

        retries (``int``, *optional*):
            Maximum number of attempts, including the initial send.
            Pass 1 to send once or 0 to make no attempt.
            Defaults to Session.MAX_RETRIES.

        timeout (``float``, *optional*):
            Set the timeout for TCP requests. Useful for when using a proxy or when the connection is slow.
            Defaults to Session.TIMEOUT.

        sleep_threshold (``float``, *optional*):
            Set a sleep threshold for flood wait exceptions happening globally in this client instance, below which any
            request that raises a flood wait will be automatically invoked again after sleeping for the required amount
            of time. Flood wait exceptions requiring higher waiting times will be raised.
            Defaults to Session.SLEEP_THRESHOLD.

        retry_delay (``float``, *optional*):
            Set the delay between retries for TCP requests.
            Defaults to Session.RETRY_DELAY.

        hide_password (``bool``, *optional*):
            Pass True to hide the password when typing it during the login.
            Defaults to False, because ``getpass`` (the library used) is known to be problematic in some
            terminal environments.

        max_concurrent_transmissions (``int``, *optional*):
            Set the maximum amount of concurrent transmissions (uploads & downloads).
            A value that is too high may result in network related issues.
            Defaults to 1.

        max_message_cache_size (``int``, *optional*):
            Set the maximum size of the message cache.
            Defaults to 1000.

        max_topic_cache_size (``int``, *optional*):
            Set the maximum size of the topic cache.
            Defaults to 1000.

        max_sticker_set_name_cache_size (``int``, *optional*):
            Set the maximum size of the sticker set name cache.
            Defaults to 250.

        storage_engine (:obj:`~pyrogram.storage.Storage`, *optional*):
            Pass an instance of your own implementation of session storage engine.
            Useful when you want to store your session in databases like Mongo, Redis, etc.

        client_platform (:obj:`~pyrogram.enums.ClientPlatform`, *optional*):
            The platform where this client is running.
            Defaults to 'other'

        link_preview_options (:obj:`~pyrogram.types.LinkPreviewOptions`, *optional*):
            Global link preview options for the client.

        fetch_replies (``bool``, *optional*):
            Pass True to automatically fetch replies for messages.
            Defaults to True.

        fetch_topics (``bool``, *optional*):
            Pass True to automatically fetch forum topics.
            Defaults to True.

        fetch_stories (``bool``, *optional*):
            Pass True to automatically fetch stories if they are missing.
            Defaults to True.

        fetch_stickers (``bool``, *optional*):
            Pass True to automatically fetch names of sticker sets.
            Defaults to True.

        init_connection_params (``dict`` | :obj:`~pyrogram.raw.base.JSONValue`, *optional*):
            Additional initConnection parameters.
            For now, only the tz_offset field is supported, for specifying timezone offset in seconds.
            A dict is converted on connect; an already built JSONValue is sent as it is.
    """

    APP_VERSION = f"Kurigram {__version__}"
    UPDATE_PARSER_POLICY_CONTRACT_VERSION = 1
    DEVICE_MODEL = f"{platform.python_implementation()} {platform.python_version()}"
    SYSTEM_VERSION = f"{platform.system()} {platform.release()}"

    LANG_PACK = ""
    LANG_CODE = "en"
    SYSTEM_LANG_CODE = "en"

    PARENT_DIR = Path(sys.argv[0]).parent

    INVITE_LINK_RE = re.compile(
        r"^(?:https?://)?(?:www\.)?(?:t(?:elegram)?\.(?:org|me|dog)/(?:joinchat/|\+))([\w-]+)$"
    )
    UPGRADED_GIFT_RE = re.compile(
        r"^(?:https?://)?(?:www\.)?(?:t(?:elegram)?\.(?:org|me|dog)/(?:nft/|\+))([\w-]+)$"
    )
    CHATLIST_INVITE_RE = re.compile(
        r"^(?:https?://)?(?:www\.)?(?:t(?:elegram)?\.(?:org|me|dog)/(?:addlist/|\+))([\w-]+)$"
    )
    SAVED_GIFT_RE = re.compile(r"^(-\d+)_(\d+)$")
    CHANNEL_MESSAGE_LINK_RE = re.compile(
        r"^(?:https?://)?(?:www\.)?(?:t(?:elegram)?\.(?:org|me|dog)/(?:c/)?)([\w]+)(?:.+)?$"
    )
    WORKERS = min(32, (os.cpu_count() or 0) + 4)  # os.cpu_count() can be None
    WORKDIR = PARENT_DIR

    # Interval of seconds in which the updates watchdog will kick in
    UPDATES_WATCHDOG_INTERVAL = 15 * 60

    # Abort only uploads with no acknowledged parts or provider-mandated wait.
    UPLOAD_STALL_TIMEOUT: float = 60

    # The storage writes peers and update states without a commit, so they reach the
    #  session file at the next `save()`, which `_storage_saver` runs this often.
    STORAGE_SAVE_INTERVAL = 20

    MAX_CONCURRENT_TRANSMISSIONS = 1
    MAX_MESSAGE_CACHE_SIZE = 1000
    MAX_TOPIC_CACHE_SIZE = 1000
    MAX_STICKER_SET_NAME_CACHE_SIZE = 250

    mimetypes = MimeTypes()
    with (Path(__file__).parent / "mime_types.txt").open(encoding="utf-8") as mime_types:
        mimetypes.readfp(mime_types)

    def __init__(
        self,
        name: str,
        api_id: int | str | None = None,
        api_hash: str | None = None,
        app_version: str = APP_VERSION,
        device_model: str = DEVICE_MODEL,
        system_version: str = SYSTEM_VERSION,
        lang_pack: str = LANG_PACK,
        lang_code: str = LANG_CODE,
        system_lang_code: str = SYSTEM_LANG_CODE,
        ipv6: bool = False,
        proxy: str | ProxyDict | Proxy | None = None,
        test_mode: bool = False,
        bot_token: str | None = None,
        session_string: str | None = None,
        in_memory: bool | None = None,
        phone_number: str | None = None,
        phone_code: str | None = None,
        password: str | None = None,
        workers: int = WORKERS,
        workdir: PathType = WORKDIR,
        plugins: dict | None = None,
        parse_mode: enums.ParseMode = enums.ParseMode.DEFAULT,
        no_updates: bool | None = None,
        skip_updates: bool = True,
        takeout: bool | None = None,
        sleep_threshold: float = Session.SLEEP_THRESHOLD,
        hide_password: bool = False,
        max_concurrent_transmissions: int = MAX_CONCURRENT_TRANSMISSIONS,
        max_message_cache_size: int = MAX_MESSAGE_CACHE_SIZE,
        max_topic_cache_size: int = MAX_TOPIC_CACHE_SIZE,
        storage_engine: Storage | None = None,
        client_platform: enums.ClientPlatform = enums.ClientPlatform.OTHER,
        link_preview_options: LinkPreviewOptions | None = None,
        fetch_replies: bool = True,
        fetch_topics: bool = True,
        fetch_stories: bool = True,
        fetch_stickers: bool = True,
        init_connection_params: dict | raw.base.JSONValue | None = None,
        connection_factory: type[Connection] = Connection,
        protocol_factory: type[TCP] = TCPAbridged,
        max_sticker_set_name_cache_size: int = MAX_STICKER_SET_NAME_CACHE_SIZE,
        *,
        retries: int = Session.MAX_RETRIES,
        timeout: float = Session.WAIT_TIMEOUT,
        retry_delay: float = Session.RETRY_DELAY,
    ):
        super().__init__()

        self.name = name
        self.api_id = int(api_id) if api_id else None
        self.api_hash = api_hash
        self.app_version = app_version
        self.device_model = device_model
        self.system_version = system_version
        self.lang_pack = lang_pack.lower()
        self.lang_code = lang_code.lower()
        self.system_lang_code = system_lang_code.lower()
        self.ipv6 = ipv6
        self.proxy = proxy
        self.test_mode = test_mode
        self.bot_token = bot_token
        self.session_string = session_string
        self.in_memory = in_memory
        self.phone_number = phone_number
        self.phone_code = phone_code
        self.password = password
        self.workers = workers
        self.workdir = Path(workdir)
        self.plugins = plugins
        self.parse_mode = parse_mode
        self.no_updates = no_updates
        self.skip_updates = skip_updates
        self.takeout = takeout
        self.retries = retries
        self.timeout = timeout
        self.sleep_threshold = sleep_threshold
        self.retry_delay = retry_delay
        self.hide_password = hide_password
        self.max_concurrent_transmissions = max_concurrent_transmissions
        self.max_message_cache_size = max_message_cache_size
        self.max_topic_cache_size = max_topic_cache_size
        self.max_sticker_set_name_cache_size = max_sticker_set_name_cache_size
        self.client_platform = client_platform
        self.link_preview_options = link_preview_options
        self.fetch_replies = fetch_replies
        self.fetch_topics = fetch_topics
        self.fetch_stories = fetch_stories
        self.fetch_stickers = fetch_stickers
        self.init_connection_params = init_connection_params
        self.connection_factory = connection_factory
        self.protocol_factory = protocol_factory

        self.executor = ThreadPoolExecutor(self.workers, thread_name_prefix="Handler")

        self.storage: Storage

        if self.session_string:
            self.storage = SQLiteStorage(
                self.name, workdir=self.workdir, session_string=self.session_string, in_memory=True
            )
        elif self.in_memory:
            self.storage = SQLiteStorage(self.name, workdir=self.workdir, in_memory=True)
        elif isinstance(storage_engine, Storage):
            self.storage = storage_engine
        else:
            self.storage = SQLiteStorage(self.name, workdir=self.workdir)

        self.dispatcher: Dispatcher = Dispatcher(self)

        self.rnd_id = MsgId
        self._server_time_offset = 0.0

        self.parser: Parser = Parser(self)

        self.session: Session | None = None

        self.business_connections = {}

        self.sessions = {}
        self.media_sessions = {}
        # Rejected sessions are no longer borrowable, but shutdown still owns them.
        self._retiring_sessions: dict[Session, asyncio.Task] = {}
        # Failed owned upload transports stay reachable, never in the borrowed cache.
        self._failed_upload_sessions: set[Session] = set()
        self.sessions_lock = asyncio.Lock()
        self._update_state_lock = asyncio.Lock()
        self._active_channel_hydrations: int = 0
        self._exclusive_update_state_waiters: int = 0
        self._hydration_channel_queues: dict[int, deque[asyncio.Future[None]]] = {}
        self._hydration_drained_waiters: list[asyncio.Future[None]] = []
        self._update_state_epoch: int = 0
        self._common_max_date: int | None = None
        self._common_max_seq: int | None = None

        self.save_file_semaphore = asyncio.Semaphore(self.max_concurrent_transmissions)
        self.get_file_semaphore = asyncio.Semaphore(self.max_concurrent_transmissions)

        self.is_connected = None
        self.is_initialized = None

        self.takeout_id = None

        self.start_handler = None
        self.stop_handler = None
        self.connect_handler = None
        self.disconnect_handler = None

        self.me: User | None = None

        self.message_split_ranges: list[raw.base.MessageRange] | None = None

        self.message_cache = utils.Cache(self.max_message_cache_size)
        self._update_peer_cache = UpdatePeerCache()
        # Optional synchronous native-ingress interest predicate. False retains
        # raw delivery and cursors, but avoids hydration and parsed consumers.
        # See update_parser_policy.py; unset preserves all existing behavior.
        self.update_parser_policy: Callable[[raw.base.Update], bool] | None = None
        self.update_ingress_observer: Callable[[dict[str, int]], None] | None = None
        self._update_ingress_metrics = UpdateIngressMetrics()
        self.topic_cache = utils.Cache(self.max_topic_cache_size)
        self.sticker_set_name_cache = utils.Cache(self.max_sticker_set_name_cache_size)

        # Sometimes, for some reason, the server will stop sending updates and will only respond to pings.
        # This watchdog will invoke updates.GetState in order to wake up the server and enable it sending updates again
        # after some idle time has been detected.
        self.updates_watchdog_task = None
        self.updates_watchdog_event = asyncio.Event()
        self.last_update_time = datetime.now()

        self._storage_saver_task: asyncio.Task[None] | None = None

        # `start()` records the loop it is running on, and `pyrogram/sync.py` is the one
        #  reader: a call arriving from a thread with no loop of its own reaches this one
        #  through `run_coroutine_threadsafe`, which takes the loop as an argument.
        self._loop: asyncio.AbstractEventLoop | None = None

        self._app_config: raw.types.help.AppConfig | None = None
        self.__config: raw.types.Config | None = None

    def __enter__(self):
        return self.start()

    def __exit__(self, *args):
        try:
            # `Client.stop` is only a plain coroutine function here when `pyrogram.sync`
            #  hasn't patched it into a blocking sync wrapper (see pyrogram/sync.py);
            #  `ty` can't see that runtime substitution.
            self.stop()  # ty: ignore[unused-awaitable]
        except ConnectionError:
            pass

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(self, *args):
        try:
            await self.stop()
        except ConnectionError:
            pass

    # An `asyncio` primitive binds to the first loop that awaits it and refuses every other
    #  one, and each of these is built in `__init__`, where there is no loop yet. A second
    #  `run()` on one client died with `<asyncio.locks.Event object at 0x...> is bound to a
    #  different event loop`.
    #  https://github.com/python/cpython/blob/323c59a5e348347be2ce2b7ea55fcb30bf68b2d3/Lib/asyncio/mixins.py#L19
    def _rebuild_loop_bound_state(self) -> None:
        self.sessions_lock = asyncio.Lock()
        self._update_state_lock = asyncio.Lock()
        self._active_channel_hydrations = 0
        self._exclusive_update_state_waiters = 0
        self._hydration_channel_queues = {}
        self._hydration_drained_waiters = []
        self._update_state_epoch = 0
        self._common_max_date = None
        self._common_max_seq = None

        self.save_file_semaphore = asyncio.Semaphore(self.max_concurrent_transmissions)
        self.get_file_semaphore = asyncio.Semaphore(self.max_concurrent_transmissions)

        self.updates_watchdog_event = asyncio.Event()

        self.message_cache.reset_lock()
        self._update_peer_cache.reset_lock()
        self.topic_cache.reset_lock()
        self.sticker_set_name_cache.reset_lock()

    async def updates_watchdog(self):
        while True:
            try:
                await asyncio.wait_for(
                    self.updates_watchdog_event.wait(), self.UPDATES_WATCHDOG_INTERVAL
                )
            except asyncio.TimeoutError:
                pass
            else:
                break

            if datetime.now() - self.last_update_time > timedelta(
                seconds=self.UPDATES_WATCHDOG_INTERVAL
            ):
                await self.invoke(raw.functions.updates.GetState())

                if not self.skip_updates:
                    await self.recover_gaps()

    async def _storage_saver(self) -> None:
        while True:
            await asyncio.sleep(self.STORAGE_SAVE_INTERVAL)

            try:
                await self.storage.save()
            # A save that raises out of here ends the task, and no later write is saved.
            except Exception:
                log.exception(
                    "Saving the storage failed, retrying in %s s",
                    self.STORAGE_SAVE_INTERVAL,
                )

    async def authorize(self) -> User:
        if self.bot_token:
            return await self.sign_in_bot(self.bot_token)

        print(f"Welcome to Kurigram (version {__version__})")
        print(
            f"Kurigram is free software and comes with ABSOLUTELY NO WARRANTY. Licensed\n"
            f"under the terms of the {__license__}.\n"
        )

        while True:
            try:
                if not self.phone_number:
                    while True:
                        value = await ainput("Enter phone number or bot token: ")

                        if not value:
                            continue

                        confirm = await ainput(f'Is "{value}" correct? (y/N): ')

                        if confirm.lower() == "y":
                            break

                    if ":" in value:
                        self.bot_token = value
                        return await self.sign_in_bot(value)
                    else:
                        self.phone_number = value

                sent_code = await self.send_phone_number_code(self.phone_number)
            except BadRequest as e:
                print(e.MESSAGE)
                self.phone_number = None
                self.bot_token = None
            else:
                break

        if sent_code.type == enums.SentCodeType.SETUP_EMAIL_REQUIRED:
            print("Setup email required for authorization")

            while True:
                try:
                    while True:
                        email = await ainput("Enter email: ")

                        if not email:
                            continue

                        confirm = await ainput(f'Is "{email}" correct? (y/N): ')

                        if confirm.lower() == "y":
                            break

                    await self.invoke(
                        raw.functions.account.SendVerifyEmailCode(
                            purpose=raw.types.EmailVerifyPurposeLoginSetup(
                                phone_number=self.phone_number,
                                phone_code_hash=sent_code.phone_code_hash,
                            ),
                            email=email,
                        )
                    )

                    email_code = await ainput("Enter confirmation code: ")

                    email_sent_code = await self.invoke(
                        raw.functions.account.VerifyEmail(
                            purpose=raw.types.EmailVerifyPurposeLoginSetup(
                                phone_number=self.phone_number,
                                phone_code_hash=sent_code.phone_code_hash,
                            ),
                            verification=raw.types.EmailVerificationCode(code=email_code),
                        )
                    )

                    if isinstance(email_sent_code, raw.types.account.EmailVerifiedLogin):
                        if isinstance(
                            email_sent_code.sent_code, raw.types.auth.SentCodePaymentRequired
                        ):
                            # TODO: raw.functions.auth.CheckPaidAuth
                            raise Unauthorized(
                                f"You need to pay {email_sent_code.sent_code.amount}{email_sent_code.sent_code.currency} or purchase premium to continue authorization "
                                "process, which is currently not supported by Kurigram."
                            )
                except BadRequest as e:
                    print(e.MESSAGE)
                else:
                    break
        else:
            sent_code_descriptions = {
                enums.SentCodeType.APP: "Telegram app",
                enums.SentCodeType.SMS: "SMS",
                enums.SentCodeType.CALL: "phone call",
                enums.SentCodeType.FLASH_CALL: "phone flash call",
                enums.SentCodeType.FRAGMENT_SMS: "Fragment",
                enums.SentCodeType.EMAIL_CODE: "email code",
            }

            print(
                f"The confirmation code has been sent via {sent_code_descriptions[sent_code.type]}"
            )

        while True:
            if not self.phone_code:
                self.phone_code = await ainput("Enter confirmation code: ")

            try:
                signed_in = await self.sign_in(
                    self.phone_number, sent_code.phone_code_hash, self.phone_code
                )
            except BadRequest as e:
                print(e.MESSAGE)
                self.phone_code = None
            except SessionPasswordNeeded as e:
                print(e.MESSAGE)

                while True:
                    print(f"Password hint: {await self.get_password_hint()}")

                    if not self.password:
                        self.password = await ainput(
                            "Enter 2FA password (empty to recover): ",
                            hide=self.hide_password,
                        )

                    try:
                        if not self.password:
                            confirm = await ainput("Confirm password recovery (y/N): ")

                            if confirm.lower() == "y":
                                email_pattern = await self.send_recovery_code()
                                print(f"The recovery code has been sent to {email_pattern}")

                                while True:
                                    recovery_code = await ainput("Enter recovery code: ")

                                    try:
                                        return await self.recover_password(recovery_code)
                                    except BadRequest as e:
                                        print(e.MESSAGE)
                                    except Exception as e:
                                        log.exception(e)
                                        raise
                            else:
                                self.password = None
                        else:
                            return await self.check_password(self.password)
                    except BadRequest as e:
                        print(e.MESSAGE)
                        self.password = None
            else:
                break

        if isinstance(signed_in, User):
            return signed_in

        while True:
            first_name = await ainput("Enter first name: ")
            last_name = await ainput("Enter last name (empty to skip): ")

            try:
                signed_up = await self.sign_up(
                    self.phone_number, sent_code.phone_code_hash, first_name, last_name
                )
            except BadRequest as e:
                print(e.MESSAGE)
            else:
                break

        if isinstance(signed_in, TermsOfService):
            print("\n" + signed_in.text + "\n")
            await self.accept_terms_of_service(signed_in.id)

        return signed_up

    async def authorize_qr(self, except_ids: list[int] | None = None) -> User:
        # `qrcode` is an optional extra, so importing it at module level would break
        #  `import pyrogram` for everyone who did not install it.
        try:
            from qrcode import QRCode  # noqa: PLC0415 # ty: ignore[unresolved-import]
        except ImportError as er:
            raise ImportError(
                "`qrcode` is not installed, run `pip install 'kurigram[qrcode]'`"
            ) from er

        qr_login = QRLogin(self, except_ids or [])
        await qr_login.recreate()

        qr = QRCode(version=1)

        while True:
            try:
                print(
                    "\x1b[2J\n"
                    f"Welcome to Kurigram (version {__version__})\n"
                    "Kurigram is free software and comes with ABSOLUTELY NO WARRANTY. Licensed\n"
                    f"under the terms of the {__license__}.\n"
                    "Scan the QR code below to login\n"
                    "Settings -> Privacy and Security -> Active Sessions -> Scan QR Code.",
                    flush=True,
                )

                qr.clear()
                qr.add_data(qr_login.url)
                qr.print_ascii(tty=True)
                log.info("Waiting for QR code being scanned.")

                signed_in = await qr_login.wait()

                if signed_in:
                    log.info(f"Logged in successfully as {signed_in.full_name}")
                    return signed_in
            except asyncio.TimeoutError:
                log.info("Recreating QR code.")
                await qr_login.recreate()
            except AuthTokenExpired:
                log.info("Auth token expired. Recreating QR code.")
                await qr_login.recreate()
            except SessionPasswordNeeded as e:
                print(e.MESSAGE)

                while True:
                    print(f"Password hint: {await self.get_password_hint()}")

                    if not self.password:
                        self.password = await ainput(
                            "Enter 2FA password (empty to recover): ",
                            hide=self.hide_password,
                        )

                    try:
                        if not self.password:
                            confirm = await ainput("Confirm password recovery (y/N): ")

                            if confirm.lower() == "y":
                                email_pattern = await self.send_recovery_code()
                                print(f"The recovery code has been sent to {email_pattern}")

                                while True:
                                    recovery_code = await ainput("Enter recovery code: ")

                                    try:
                                        return await self.recover_password(recovery_code)
                                    except BadRequest as e:
                                        print(e.MESSAGE)
                                    except Exception as e:
                                        log.exception(e)
                                        raise
                            else:
                                self.password = None
                        else:
                            return await self.check_password(self.password)
                    except BadRequest as e:
                        print(e.MESSAGE)
                        self.password = None
            else:
                break

        raise ValueError("QR login finished without a signed-in user")

    def set_parse_mode(self, parse_mode: enums.ParseMode | None):
        """Set the parse mode to be used globally by the client.

        When setting the parse mode with this method, all other methods having a *parse_mode* parameter will follow the
        global value by default.

        Parameters:
            parse_mode (:obj:`~pyrogram.enums.ParseMode`):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.

        Example:
            .. code-block:: python

                from pyrogram import enums

                # Default combined mode: Markdown + HTML
                await app.send_message("me", "1. **markdown** and <i>html</i>")

                # Force Markdown-only, HTML is disabled
                app.set_parse_mode(enums.ParseMode.MARKDOWN)
                await app.send_message("me", "2. **markdown** and <i>html</i>")

                # Force HTML-only, Markdown is disabled
                app.set_parse_mode(enums.ParseMode.HTML)
                await app.send_message("me", "3. **markdown** and <i>html</i>")

                # Disable the parser completely
                app.set_parse_mode(enums.ParseMode.DISABLED)
                await app.send_message("me", "4. **markdown** and <i>html</i>")

                # Bring back the default combined mode
                app.set_parse_mode(enums.ParseMode.DEFAULT)
                await app.send_message("me", "5. **markdown** and <i>html</i>")
        """

        self.parse_mode = parse_mode

    async def fetch_peers(self, peers: Sequence[raw.base.User | raw.base.Chat]) -> bool:
        if not peers:
            return False
        is_min = False
        parsed_peers = []
        parsed_usernames = []

        scope = PeerIngestionScope(self)
        cache = scope.cache
        for peer in peers:
            await remember_peer(cache, peer, peer_lease(peers, peer))
            if not scope.check("cache_peer"):
                return is_min
            if getattr(peer, "min", False):
                is_min = True
                continue

            usernames = []
            phone_number = None

            if isinstance(peer, raw.types.User):
                peer_id = peer.id
                access_hash = peer.access_hash
                phone_number = peer.phone
                peer_type = "bot" if peer.bot else "user"

                if peer.username:
                    usernames.append(peer.username.lower())
                elif peer.usernames:
                    usernames.extend(username.username.lower() for username in peer.usernames)
            elif isinstance(peer, (raw.types.Chat, raw.types.ChatForbidden)):
                peer_id = -peer.id
                access_hash = 0
                peer_type = "group"
            elif isinstance(peer, raw.types.Channel):
                peer_id = utils.get_channel_id(peer.id)
                access_hash = peer.access_hash
                peer_type = (
                    "direct"
                    if peer.monoforum
                    else "channel"
                    if peer.broadcast
                    else "forum"
                    if peer.forum
                    else "supergroup"
                )

                if peer.username:
                    usernames.append(peer.username.lower())
                elif peer.usernames:
                    usernames.extend(username.username.lower() for username in peer.usernames)
            elif isinstance(peer, raw.types.ChannelForbidden):
                peer_id = utils.get_channel_id(peer.id)
                access_hash = peer.access_hash
                peer_type = "channel" if peer.broadcast else "supergroup"
            elif isinstance(peer, (raw.types.Community, raw.types.CommunityForbidden)):
                peer_id = utils.get_channel_id(peer.id)
                access_hash = peer.access_hash
                peer_type = "community"
            else:
                continue

            parsed_peers.append((peer_id, access_hash, peer_type, phone_number))

            if usernames:
                parsed_usernames.append((peer_id, usernames))

        await self.storage.update_peers(parsed_peers)
        if not scope.check("storage_peers"):
            return is_min

        if parsed_usernames:
            await self.storage.update_usernames(parsed_usernames)
            scope.check("storage_usernames")

        return is_min

    @asynccontextmanager
    async def _exclusive_update_state_lock(self):
        """Acquire exclusive access to update_state, draining any in-flight per-channel hydrations."""
        await self._update_state_lock.acquire()
        held = True
        self._exclusive_update_state_waiters = getattr(self, "_exclusive_update_state_waiters", 0) + 1
        try:
            while getattr(self, "_active_channel_hydrations", 0) > 0:
                waiters = getattr(self, "_hydration_drained_waiters", None)
                if waiters is None:
                    waiters = []
                    self._hydration_drained_waiters = waiters
                waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
                waiters.append(waiter)
                self._update_state_lock.release()
                held = False
                try:
                    await waiter
                finally:
                    if waiter in waiters:
                        waiters.remove(waiter)
                await self._update_state_lock.acquire()
                held = True
            self._common_max_date = None
            self._common_max_seq = None
            yield
        finally:
            self._exclusive_update_state_waiters = max(
                0, getattr(self, "_exclusive_update_state_waiters", 1) - 1
            )
            if held:
                self._update_state_lock.release()

    async def handle_updates(self, updates):
        await self._update_state_lock.acquire()
        state_lock_held = [True]
        try:
            await self._handle_updates(updates, _state_lock_held=state_lock_held)
        finally:
            if state_lock_held[0]:
                self._update_state_lock.release()

    async def _handle_updates(self, updates, *, _state_lock_held: list[bool] | None = None):
        self.last_update_time = datetime.now()

        if isinstance(updates, (raw.types.Updates, raw.types.UpdatesCombined)):
            reserved_channels: list[int] = []
            reservation_done: asyncio.Future[None] | None = None
            hydration_started = False
            epoch_at_start = getattr(self, "_update_state_epoch", 0)
            pending_update_states: list[UpdateState] = []

            async def _flush_pending_update_states() -> None:
                if not pending_update_states:
                    return
                batch = tuple(pending_update_states)
                pending_update_states.clear()
                if len(batch) == 1:
                    await self.storage.set_update_state(batch[0])
                    return
                if getattr(self, "_storage_batch_update_state", True):
                    try:
                        await self.storage.set_update_state(batch)
                        return
                    except (TypeError, AttributeError):
                        self._storage_batch_update_state = False
                for state in batch:
                    await self.storage.set_update_state(state)

            try:
                hydration_queues = getattr(self, "_hydration_channel_queues", None)
                if hydration_queues and _state_lock_held is not None and _state_lock_held[0]:
                    # Atomically reserve every channel touched by this container in arrival order
                    # BEFORE releasing _update_state_lock. Every wait edge points strictly to an
                    # earlier arrival (a DAG), eliminating mixed-channel deadlocks and preserving
                    # strict per-channel FIFO order across single- and mixed-channel containers.
                    batch_channels = sorted(
                        {
                            cid
                            for upd in updates.updates
                            if (cid := _extract_update_channel_id(upd)) is not None
                        }
                    )
                    if batch_channels and any(cid in hydration_queues for cid in batch_channels):
                        predecessors: list[asyncio.Future[None]] = []
                        seen_pred_ids: set[int] = set()
                        reservation_done = asyncio.get_running_loop().create_future()
                        for cid in batch_channels:
                            q = hydration_queues.get(cid)
                            if q is None:
                                q = deque()
                                hydration_queues[cid] = q
                            elif q:
                                pred = q[-1]
                                if id(pred) not in seen_pred_ids:
                                    seen_pred_ids.add(id(pred))
                                    predecessors.append(pred)
                            q.append(reservation_done)
                            reserved_channels.append(cid)

                        if predecessors:
                            self._update_state_lock.release()
                            _state_lock_held[0] = False
                            await asyncio.gather(*predecessors, return_exceptions=True)
                            await self._update_state_lock.acquire()
                            _state_lock_held[0] = True

                # A min constructor is not a gap. Merge an already-known full peer
                # before deciding whether native hydration is still necessary.
                cache = peer_cache_for(self)
                for update in updates.updates:
                    await forget_changed_peer(cache, update)
                update_users = await cached_update_peers(cache, updates.users)
                update_chats = await cached_update_peers(cache, updates.chats)
                is_min = any(
                    (
                        await self.fetch_peers(update_users),
                        await self.fetch_peers(update_chats),
                    )
                )

                users = {u.id: u for u in update_users}
                chats = {c.id: c for c in update_chats}
                updates_list = updates.updates

                for idx, update in enumerate(updates_list):
                    channel_id = _extract_update_channel_id(update)

                    pts = getattr(update, "pts", None)
                    qts = getattr(update, "qts", None)

                    update_state = None

                    if pts is not None or qts is not None:
                        state_id = utils.get_channel_id(channel_id) if channel_id else 0

                        update_state = UpdateState(
                            state_id,
                            pts,
                            qts,
                            None,
                            None,
                        )

                    if isinstance(update, raw.types.UpdateChannelTooLong):
                        log.info(update)

                    parse_update = should_parse_update(self, update)
                    record_ingress(self, "full" if parse_update else "raw_only")
                    if (
                        isinstance(update, raw.types.UpdateNewChannelMessage)
                        and is_min
                        and parse_update
                    ):
                        message = update.message

                        if not isinstance(message, raw.types.MessageEmpty):
                            await _flush_pending_update_states()
                            record_ingress(self, "hydration_attempts")
                            # Decouple network GetChannelDifference RPC from the global lock when
                            # the remaining tail of this container touches only this channel and no
                            # exclusive start()/recover_gaps() barrier is waiting.
                            can_decouple = (
                                channel_id is not None
                                and _state_lock_held is not None
                                and _state_lock_held[0]
                                and getattr(self, "_exclusive_update_state_waiters", 0) == 0
                                and all(
                                    (
                                        (tail_cid := _extract_update_channel_id(tail_upd))
                                        == channel_id
                                        or (
                                            tail_cid is None
                                            and getattr(tail_upd, "pts", None) is None
                                            and getattr(tail_upd, "qts", None) is None
                                        )
                                    )
                                    for tail_upd in updates_list[idx + 1 :]
                                )
                            )
                            if can_decouple:
                                if hydration_queues is None:
                                    hydration_queues = {}
                                    self._hydration_channel_queues = hydration_queues
                                if channel_id not in reserved_channels:
                                    if reservation_done is None:
                                        reservation_done = asyncio.get_running_loop().create_future()
                                    q = hydration_queues.get(channel_id)
                                    if q is None:
                                        q = deque()
                                        hydration_queues[channel_id] = q
                                    pred = q[-1] if q else None
                                    q.append(reservation_done)
                                    reserved_channels.append(channel_id)
                                    if pred is not None:
                                        self._update_state_lock.release()
                                        _state_lock_held[0] = False
                                        await asyncio.gather(pred, return_exceptions=True)
                                        await self._update_state_lock.acquire()
                                        _state_lock_held[0] = True
                                if not hydration_started:
                                    self._active_channel_hydrations = (
                                        getattr(self, "_active_channel_hydrations", 0) + 1
                                    )
                                    hydration_started = True
                                self._update_state_lock.release()
                                _state_lock_held[0] = False

                            try:
                                diff = await self.invoke(
                                    raw.functions.updates.GetChannelDifference(
                                        channel=await self.resolve_peer(
                                            utils.get_channel_id(channel_id)
                                        ),
                                        filter=raw.types.ChannelMessagesFilter(
                                            ranges=[
                                                raw.types.MessageRange(
                                                    min_id=update.message.id,
                                                    max_id=update.message.id,
                                                )
                                            ]
                                        ),
                                        pts=update.pts - update.pts_count,
                                        limit=update.pts,
                                        force=False,
                                    )
                                )
                            # Failed peer hydration must not drop the current update or
                            # the remaining batch, including its recoverable cursors.
                            except (
                                ChannelPrivate,
                                PersistentTimestampOutdated,
                                PersistentTimestampInvalid,
                                TimeoutError,
                            ) as error:
                                if can_decouple and not _state_lock_held[0]:
                                    await self._update_state_lock.acquire()
                                    _state_lock_held[0] = True
                                record_ingress(self, "hydration_fallbacks")
                                log.warning(
                                    "update_peer_hydration_failed channel_id=%s message_id=%s "
                                    "error_type=%s action=dispatch_original_update",
                                    channel_id,
                                    message.id,
                                    type(error).__name__,
                                )
                            else:
                                if can_decouple and not _state_lock_held[0]:
                                    await self._update_state_lock.acquire()
                                    _state_lock_held[0] = True
                                record_ingress(self, "hydration_completed")
                                if not isinstance(diff, raw.types.updates.ChannelDifferenceEmpty):
                                    users.update({u.id: u for u in diff.users})
                                    chats.update({c.id: c for c in diff.chats})
                                    is_min = any(
                                        getattr(peer, "min", False)
                                        for peer in chain(users.values(), chats.values())
                                    )

                    if parse_update:
                        self.dispatcher.enqueue(update, users=users, chats=chats)
                    else:
                        self.dispatcher.enqueue(update, users=users, chats=chats, parse=False)

                    # Hydrating a minimal channel update can suspend. Keep its cursor
                    # recoverable until the hydrated update is available for dispatch,
                    # batching consecutive non-suspending states in one storage call.
                    if update_state is not None:
                        pending_update_states.append(update_state)

                await _flush_pending_update_states()

                current_epoch = getattr(self, "_update_state_epoch", 0)
                prev_date = getattr(self, "_common_max_date", None)
                prev_seq = getattr(self, "_common_max_seq", None)
                if current_epoch == epoch_at_start:
                    write_date = updates.date
                    write_seq = updates.seq
                else:
                    write_date = (
                        updates.date
                        if updates.date is not None
                        and (prev_date is None or updates.date >= prev_date)
                        else None
                    )
                    write_seq = (
                        updates.seq
                        if updates.seq is not None
                        and (prev_seq is None or updates.seq >= prev_seq)
                        else None
                    )
                if write_date is not None or write_seq is not None:
                    await self.storage.set_update_state(
                        UpdateState(0, None, None, write_date, write_seq)
                    )
                    self._update_state_epoch = current_epoch + 1
                    if write_date is not None and (prev_date is None or write_date >= prev_date):
                        self._common_max_date = write_date
                    if write_seq is not None and (prev_seq is None or write_seq >= prev_seq):
                        self._common_max_seq = write_seq
            finally:
                try:
                    await _flush_pending_update_states()
                finally:
                    if reservation_done is not None:
                        _release_channel_hydration_reservations(
                            self, reserved_channels, reservation_done
                        )
                    if hydration_started:
                        remaining = max(0, getattr(self, "_active_channel_hydrations", 1) - 1)
                        self._active_channel_hydrations = remaining
                        if remaining == 0:
                            _wake_hydration_drained_waiters(self)
        elif isinstance(updates, (raw.types.UpdateShortMessage, raw.types.UpdateShortChatMessage)):
            diff = await self.invoke(
                raw.functions.updates.GetDifference(
                    pts=updates.pts - updates.pts_count, date=updates.date, qts=-1
                )
            )

            users = {u.id: u for u in diff.users}
            chats = {c.id: c for c in diff.chats}

            for message in diff.new_messages:
                self.dispatcher.enqueue(
                    raw.types.UpdateNewMessage(
                        message=message,
                        pts=updates.pts,
                        pts_count=updates.pts_count,
                    ),
                    users=users,
                    chats=chats,
                )

            for update in diff.other_updates:
                self.dispatcher.enqueue(
                    update,
                    users=users,
                    chats=chats,
                )

            await self.storage.set_update_state(
                UpdateState(0, updates.pts, None, updates.date, None)
            )
            self._update_state_epoch = getattr(self, "_update_state_epoch", 0) + 1
            prev_date = getattr(self, "_common_max_date", None)
            if updates.date is not None and (prev_date is None or updates.date >= prev_date):
                self._common_max_date = updates.date
        elif isinstance(updates, raw.types.UpdateShort):
            await forget_changed_peer(peer_cache_for(self), updates.update)
            self.dispatcher.enqueue(
                updates.update,
                users={},
                chats={},
            )
        elif isinstance(updates, raw.types.UpdatesTooLong):
            log.info(updates)

    async def load_session(self) -> int:
        """Load storage and return the initial salt if a new key was negotiated."""
        await self.storage.open()

        session_empty = any(
            [
                await self.storage.test_mode() is None,
                await self.storage.auth_key() is None,
                await self.storage.user_id() is None,
                await self.storage.is_bot() is None,
            ]
        )

        if session_empty:
            if not self.api_id or not self.api_hash:
                raise AttributeError(
                    "The API key is required for new authorizations. "
                    "More info: https://docs.pyrogram.org/start/auth"
                )

            await self.storage.api_id(self.api_id)

            await self.storage.dc_id(2)

            if self.test_mode:
                await self.storage.server_address(
                    "2001:67c:4e8:f002::e" if self.ipv6 else "149.154.167.40"
                )
                await self.storage.port(80)
            else:
                await self.storage.server_address(
                    "2001:67c:4e8:f002::a" if self.ipv6 else "149.154.167.51"
                )
                await self.storage.port(443)

            await self.storage.date(0)

            await self.storage.test_mode(self.test_mode)
            auth = Auth(
                self,
                await self.storage.dc_id(),
                await self.storage.server_address(),
                await self.storage.port(),
                await self.storage.test_mode(),
            )
            await self.storage.auth_key(await auth.create())
            await self.storage.user_id(None)
            await self.storage.is_bot(None)
            return auth.server_salt
        else:
            # Needed for migration from storage v2 to v3
            if not await self.storage.api_id():
                if self.api_id:
                    await self.storage.api_id(self.api_id)
                else:
                    while True:
                        try:
                            value = int(await ainput("Enter the api_id part of the API key: "))

                            if value <= 0:
                                print("Invalid value")
                                continue

                            confirm = await ainput(f'Is "{value}" correct? (y/N): ')

                            if confirm.lower() == "y":
                                await self.storage.api_id(value)
                                break
                        except Exception as e:
                            print(e)

        return 0

    def load_plugins(self):
        if self.plugins:
            plugins = self.plugins.copy()

            for option in ["include", "exclude"]:
                if plugins.get(option, []):
                    plugins[option] = [
                        (i.split()[0], i.split()[1:] or None) for i in self.plugins[option]
                    ]
        else:
            return

        if plugins.get("enabled", True):
            root = plugins["root"]
            include = plugins.get("include", [])
            exclude = plugins.get("exclude", [])

            count = 0

            if not include:
                for path in sorted(Path(root.replace(".", "/")).rglob("*.py")):
                    module_path = ".".join(path.parent.parts + (path.stem,))
                    module = import_module(module_path)

                    for name in vars(module).keys():
                        # The name comes from the module's own `__dict__`, so it always resolves.
                        target_attr = getattr(module, name)
                        target_handlers = _plugin_handlers(target_attr)

                        if target_handlers is not None:
                            for handler, group in target_handlers:
                                if isinstance(handler, Handler) and isinstance(group, int):
                                    self.add_handler(handler, group)

                                    log.info(
                                        '[%s] [LOAD] %s("%s") in group %s from "%s"',
                                        self.name,
                                        type(handler).__name__,
                                        name,
                                        group,
                                        module_path,
                                    )

                                    count += 1

                                else:
                                    log.warning(
                                        '[%s] [LOAD] Ignoring "%s" from "%s": expected a handler '
                                        "in an int group, got %s in %s",
                                        self.name,
                                        name,
                                        module_path,
                                        type(handler).__name__,
                                        type(group).__name__,
                                    )
            else:
                for path, handlers in include:
                    module_path = root + "." + path
                    warn_non_existent_functions = True

                    try:
                        module = import_module(module_path)
                    except ImportError:
                        log.warning(
                            '[%s] [LOAD] Ignoring non-existent module "%s"', self.name, module_path
                        )
                        continue

                    if "__path__" in dir(module):
                        log.warning('[%s] [LOAD] Ignoring namespace "%s"', self.name, module_path)
                        continue

                    if handlers is None:
                        handler_names = vars(module).keys()
                        warn_non_existent_functions = False
                    else:
                        handler_names = handlers

                    for name in handler_names:
                        target_attr = getattr(module, name, None)
                        target_handlers = _plugin_handlers(target_attr)

                        if target_handlers is not None:
                            for handler, group in target_handlers:
                                if isinstance(handler, Handler) and isinstance(group, int):
                                    self.add_handler(handler, group)

                                    log.info(
                                        '[%s] [LOAD] %s("%s") in group %s from "%s"',
                                        self.name,
                                        type(handler).__name__,
                                        name,
                                        group,
                                        module_path,
                                    )

                                    count += 1

                                else:
                                    log.warning(
                                        '[%s] [LOAD] Ignoring "%s" from "%s": expected a handler '
                                        "in an int group, got %s in %s",
                                        self.name,
                                        name,
                                        module_path,
                                        type(handler).__name__,
                                        type(group).__name__,
                                    )
                        elif warn_non_existent_functions:
                            log.warning(
                                '[%s] [LOAD] Ignoring non-existent function "%s" from "%s"',
                                self.name,
                                name,
                                module_path,
                            )

            if exclude:
                for path, handlers in exclude:
                    module_path = root + "." + path
                    warn_non_existent_functions = True

                    try:
                        module = import_module(module_path)
                    except ImportError:
                        log.warning(
                            '[%s] [UNLOAD] Ignoring non-existent module "%s"',
                            self.name,
                            module_path,
                        )
                        continue

                    if "__path__" in dir(module):
                        log.warning('[%s] [UNLOAD] Ignoring namespace "%s"', self.name, module_path)
                        continue

                    if handlers is None:
                        handler_names = vars(module).keys()
                        warn_non_existent_functions = False
                    else:
                        handler_names = handlers

                    for name in handler_names:
                        target_attr = getattr(module, name, None)
                        target_handlers = _plugin_handlers(target_attr)

                        if target_handlers is not None:
                            for handler, group in target_handlers:
                                if isinstance(handler, Handler) and isinstance(group, int):
                                    self.remove_handler(handler, group)

                                    log.info(
                                        '[%s] [UNLOAD] %s("%s") from group %s in "%s"',
                                        self.name,
                                        type(handler).__name__,
                                        name,
                                        group,
                                        module_path,
                                    )

                                    count -= 1

                                else:
                                    log.warning(
                                        '[%s] [UNLOAD] Ignoring "%s" from "%s": expected a handler '
                                        "in an int group, got %s in %s",
                                        self.name,
                                        name,
                                        module_path,
                                        type(handler).__name__,
                                        type(group).__name__,
                                    )
                        elif warn_non_existent_functions:
                            log.warning(
                                '[%s] [UNLOAD] Ignoring non-existent function "%s" from "%s"',
                                self.name,
                                name,
                                module_path,
                            )

            if count > 0:
                log.info(
                    '[{}] Successfully loaded {} plugin{} from "{}"'.format(
                        self.name, count, "s" if count > 1 else "", root
                    )
                )
            else:
                log.warning('[%s] No plugin loaded from "%s"', self.name, root)

    async def handle_download(self, packet):
        file_id, directory, file_name, in_memory, file_size, progress, progress_args = packet

        os.makedirs(directory, exist_ok=True) if not in_memory else None
        temp_file_path = (
            os.path.abspath(re.sub("\\\\", "/", os.path.join(directory, file_name))) + ".temp"
        )
        file = BytesIO() if in_memory else open(temp_file_path, "wb")
        received: int = 0

        try:
            async with aclosing(
                self.get_file(file_id, file_size, 0, 0, progress, progress_args)
            ) as chunks:
                async for chunk in chunks:
                    file.write(chunk)
                    received += len(chunk)

            # `file_size` is 0 when the size is unknown, as for a bare file id string. A
            #  known one catches every way the chunk loop can end early, not only the
            #  ones `get_file()` already raises on.
            if received < file_size:
                raise IncompleteDownload(received, file_size)
        except BaseException as e:
            if not in_memory:
                file.close()
                os.remove(temp_file_path)

            if isinstance(e, pyrogram.StopTransmission):
                return None

            raise e
        else:
            if in_memory:
                file.name = file_name
                return file
            else:
                file.close()
                file_path = str(Path(temp_file_path).with_suffix(""))
                shutil.move(temp_file_path, file_path)
                return file_path

    async def get_file(
        self,
        file_id: FileId,
        file_size: int = 0,
        limit: int = 0,
        offset: int = 0,
        progress: Callable | None = None,
        progress_args: tuple = (),
    ) -> AsyncGenerator[bytes, None]:
        """Download a file from Telegram, yielding its contents in chunks."""
        async with self.get_file_semaphore:
            file_type = file_id.file_type

            if file_type == FileType.CHAT_PHOTO:
                # `read_photo_tail()` only sets `chat_id` for the `CHAT_PHOTO` thumbnail sources,
                #  so a `FileId` of this `file_type` always carries one.
                chat_id = file_id.chat_id

                if chat_id is None:
                    msg = "Unexpected error. `CHAT_PHOTO` must always carry a `chat_id`"
                    raise RuntimeError(msg)

                if chat_id > 0:
                    peer = raw.types.InputPeerUser(
                        user_id=chat_id, access_hash=file_id.chat_access_hash
                    )
                else:
                    if file_id.chat_access_hash == 0:
                        peer = raw.types.InputPeerChat(chat_id=-chat_id)
                    else:
                        peer = raw.types.InputPeerChannel(
                            channel_id=utils.get_channel_id(chat_id),
                            access_hash=file_id.chat_access_hash,
                        )

                location = raw.types.InputPeerPhotoFileLocation(
                    peer=peer,
                    photo_id=file_id.media_id,
                    big=file_id.thumbnail_source
                    in (ThumbnailSource.CHAT_PHOTO_BIG, ThumbnailSource.CHAT_PHOTO_BIG_LEGACY),
                )
            elif file_type == FileType.PHOTO:
                location = raw.types.InputPhotoFileLocation(
                    id=file_id.media_id,
                    access_hash=file_id.access_hash,
                    file_reference=file_id.file_reference,
                    thumb_size=file_id.thumbnail_size,
                )
            else:
                location = raw.types.InputDocumentFileLocation(
                    id=file_id.media_id,
                    access_hash=file_id.access_hash,
                    file_reference=file_id.file_reference,
                    thumb_size=file_id.thumbnail_size,
                )

            current = 0
            total = abs(limit) or (1 << 31) - 1
            chunk_size = 1024 * 1024
            offset_bytes = abs(offset) * chunk_size

            dc_id = file_id.dc_id

            try:
                session = await self.get_session(dc_id, is_media=True)

                async def fetch_part(
                    part_offset: int,
                    part_session: Session | None = None,
                    *,
                    fast_failover: bool = False,
                    cdn_supported: bool = False,
                ) -> raw.base.upload.File:
                    target_session = session if part_session is None else part_session
                    query = raw.functions.upload.GetFile(
                        location=location,
                        offset=part_offset,
                        limit=chunk_size,
                        cdn_supported=cdn_supported,
                    )
                    if fast_failover and isinstance(target_session, Session):
                        return await target_session.invoke(
                            query, retries=2, sleep_threshold=30
                        )
                    return await target_session.invoke(query, sleep_threshold=30)

                # Only the first request asks for a CDN: the later ones run ahead in
                #  parallel and have no code path for a redirect. TDLib asks on every part.
                #  https://github.com/tdlib/td/blob/ba53e6aefe05047ca11c476bfad519c5d580e7d5/td/telegram/files/FileDownloader.cpp#L158-L163
                r = await fetch_part(offset_bytes, cdn_supported=True)

                if isinstance(r, raw.types.upload.FileCdnRedirect):
                    cdn_session = await self.get_session(
                        r.dc_id,
                        is_cdn=True,
                        temporary=True,
                    )

                    try:
                        file_hashes = {file_hash.offset: file_hash for file_hash in r.file_hashes}
                        while True:
                            try:
                                r2 = await cdn_session.invoke(
                                    raw.functions.upload.GetCdnFile(
                                        file_token=r.file_token,
                                        offset=offset_bytes,
                                        limit=chunk_size,
                                    )
                                )

                                if isinstance(r2, raw.types.upload.CdnFileReuploadNeeded):
                                    reuploaded = await session.invoke(
                                        raw.functions.upload.ReuploadCdnFile(
                                            file_token=r.file_token,
                                            request_token=r2.request_token,
                                        )
                                    )

                                    file_hashes.update(
                                        (file_hash.offset, file_hash) for file_hash in reuploaded
                                    )

                                    continue

                                chunk = r2.bytes

                                # https://core.telegram.org/cdn#decrypting-files
                                decrypted_chunk = await asyncio.get_running_loop().run_in_executor(
                                    self.executor,
                                    aes.ctr256_decrypt,
                                    chunk,
                                    r.encryption_key,
                                    bytearray(
                                        r.encryption_iv[:-4]
                                        + (offset_bytes // 16).to_bytes(4, "big")
                                    ),
                                )

                                await _check_cdn_chunk(
                                    session,
                                    file_token=r.file_token,
                                    file_hashes=file_hashes,
                                    offset=offset_bytes,
                                    chunk=decrypted_chunk,
                                )
                            except (FileTokenInvalid, RequestTokenInvalid, VolumeLocNotFound) as exc:
                                # A missing CDN volume is not EOF, even for unknown-size files.
                                log.warning("CDN read failed dc=%s offset=%s error=%s action=resume_from_file_dc",
                                            r.dc_id, offset_bytes, type(exc).__name__)
                                #  https://core.telegram.org/cdn#possible-errors-and-their-meanings
                                r = await fetch_part(offset_bytes)
                                break

                            yield decrypted_chunk

                            current += 1
                            offset_bytes += chunk_size

                            if progress:
                                func = functools.partial(
                                    progress,
                                    min(offset_bytes, file_size)
                                    if file_size != 0
                                    else offset_bytes,
                                    file_size,
                                    *progress_args,
                                )

                                if inspect.iscoroutinefunction(progress):
                                    await func()
                                else:
                                    loop = asyncio.get_running_loop()
                                    await loop.run_in_executor(self.executor, func)

                            if len(chunk) < chunk_size or current >= total:
                                break
                    finally:
                        await _finish_cleanup(cdn_session.stop(), preserve_failure=True)

                if isinstance(r, raw.types.upload.File):
                    # Keep bounded requests in flight and deliver their results in offset order.
                    prefetch_end: int = offset_bytes + (total - current) * chunk_size
                    if file_size:
                        prefetch_end = min(prefetch_end, file_size)
                    next_offset = offset_bytes + chunk_size
                    pending: deque[asyncio.Task] = deque()
                    extra_sessions: list[Session] = []
                    dead_sessions: set[Session] = set()
                    aborted = False
                    loop = asyncio.get_running_loop()

                    try:
                        configured_sessions = max(
                            1,
                            min(
                                MAX_BIG_FILE_DOWNLOAD_SESSIONS,
                                int(getattr(self, "big_file_download_sessions", 1)),
                            ),
                        )
                    except (TypeError, ValueError):
                        configured_sessions = 1

                    first_finished = len(r.bytes) < chunk_size or current + 1 >= total
                    if (
                        not first_finished
                        and configured_sessions > 1
                        and file_size >= BIG_FILE_DOWNLOAD_MULTI_SESSION_MIN_BYTES
                        and (prefetch_end - offset_bytes)
                        >= BIG_FILE_DOWNLOAD_MULTI_SESSION_MIN_BYTES
                    ):
                        primary_ep = (
                            (session.server_address, session.port)
                            if getattr(session, "server_address", None)
                            and getattr(session, "port", None)
                            else None
                        )
                        diverse_getter = getattr(self, "_get_diverse_media_endpoints", None)
                        extra_endpoints = (
                            await diverse_getter(dc_id, primary_ep, configured_sessions - 1)
                            if callable(diverse_getter)
                            else []
                        )

                        async def _open_extra_session(
                            endpoint: tuple[str, int] | None,
                        ) -> None:
                            open_kwargs: dict[str, Any] = {
                                "is_media": True,
                                "temporary": True,
                                "export_authorization": False,
                                "_upload_fallback": True,
                            }
                            if endpoint is not None:
                                open_kwargs["server_address"] = endpoint[0]
                                open_kwargs["port"] = endpoint[1]
                            extra = await self.get_session(dc_id, **open_kwargs)
                            extra_sessions.append(extra)

                        opener_tasks = [
                            asyncio.create_task(
                                _open_extra_session(
                                    extra_endpoints[idx] if idx < len(extra_endpoints) else None
                                )
                            )
                            for idx in range(configured_sessions - 1)
                        ]
                        try:
                            open_results = await asyncio.gather(
                                *opener_tasks, return_exceptions=True
                            )
                        except BaseException:
                            for task in opener_tasks:
                                if not task.done():
                                    task.cancel()

                            async def _cleanup_openers() -> None:
                                results = await asyncio.gather(
                                    *opener_tasks, return_exceptions=True
                                )
                                stop_results = (
                                    await asyncio.gather(
                                        *(extra.stop() for extra in list(extra_sessions)),
                                        return_exceptions=True,
                                    )
                                    if extra_sessions
                                    else []
                                )
                                cleanup_err: BaseException | None = None
                                for err in stop_results:
                                    if isinstance(err, BaseException) and (
                                        cleanup_err is None
                                        or isinstance(err, SessionCleanupError)
                                    ):
                                        cleanup_err = err
                                for result in results:
                                    if isinstance(result, SessionCleanupError):
                                        raise result
                                if cleanup_err is not None:
                                    raise cleanup_err

                            await _finish_cleanup(_cleanup_openers(), preserve_failure=True)
                            raise

                        cleanup_failure: SessionCleanupError | None = None
                        fatal_open_err: BaseException | None = None
                        for result in open_results:
                            if isinstance(result, SessionCleanupError):
                                cleanup_failure = result
                            elif isinstance(result, Exception):
                                log.warning(
                                    "[%s] Optional big-file download session failed to start (%s); "
                                    "continuing with %d session(s)",
                                    getattr(self, "name", "client"),
                                    type(result).__name__,
                                    1 + len(extra_sessions),
                                )
                            elif isinstance(result, BaseException):
                                if fatal_open_err is None:
                                    fatal_open_err = result
                        if cleanup_failure is not None or fatal_open_err is not None:
                            async def _cleanup_opened_on_err() -> None:
                                stop_results = (
                                    await asyncio.gather(
                                        *(extra.stop() for extra in list(extra_sessions)),
                                        return_exceptions=True,
                                    )
                                    if extra_sessions
                                    else []
                                )
                                for err in stop_results:
                                    if isinstance(err, SessionCleanupError):
                                        raise err

                            await _finish_cleanup(
                                _cleanup_opened_on_err(), preserve_failure=True
                            )
                            if cleanup_failure is not None:
                                raise cleanup_failure
                            assert fatal_open_err is not None
                            raise fatal_open_err

                    active_sessions = [session, *extra_sessions]
                    in_flight: dict[Session, int] = {s: 0 for s in active_sessions}

                    def _live_sessions() -> list[Session]:
                        return [s for s in active_sessions if s not in dead_sessions]

                    def _select_live_session(preferred: Session | None = None) -> Session | None:
                        if preferred is not None and preferred not in dead_sessions:
                            return preferred
                        live = _live_sessions()
                        if not live:
                            return None
                        return min(live, key=lambda s: (in_flight.get(s, 0), s is not session))

                    async def _await_coordinated_flood_wait() -> None:
                        while not aborted:
                            client_deadlines = getattr(self, "_media_flood_wait_until", None)
                            shared_until = (
                                float(client_deadlines.get(dc_id, 0.0))
                                if isinstance(client_deadlines, dict)
                                else 0.0
                            )
                            remaining = shared_until - loop.time()
                            if remaining <= 0:
                                return
                            await asyncio.sleep(remaining)

                    async def fetch_part_resilient(
                        part_offset: int,
                        preferred: Session | None = None,
                        *,
                        precounted: bool = False,
                    ):
                        nonlocal aborted
                        held_session: Session | None = preferred if precounted else None
                        try:
                            if len(active_sessions) == 1:
                                try:
                                    return await fetch_part(part_offset, session)
                                except BaseException:
                                    aborted = True
                                    raise
                            part_session = _select_live_session(preferred)
                            if part_session is None:
                                aborted = True
                                raise ConnectionError("All download sessions failed")
                            if part_session is not held_session:
                                if held_session is not None:
                                    in_flight[held_session] = max(
                                        0, in_flight.get(held_session, 1) - 1
                                    )
                                in_flight[part_session] = in_flight.get(part_session, 0) + 1
                                held_session = part_session
                            while True:
                                await _await_coordinated_flood_wait()
                                try:
                                    live_count = len(_live_sessions())
                                    return await fetch_part(
                                        part_offset,
                                        part_session,
                                        fast_failover=(
                                            live_count > 1 and part_session is not session
                                        ),
                                    )
                                except (FloodWait, FloodPremiumWait):
                                    aborted = True
                                    raise
                                except (ConnectionError, TimeoutError):
                                    dead_sessions.add(part_session)
                                    if aborted:
                                        raise
                                    replacement = _select_live_session(session)
                                    if replacement is None:
                                        aborted = True
                                        raise
                                    if held_session is not None:
                                        in_flight[held_session] = max(
                                            0, in_flight.get(held_session, 1) - 1
                                        )
                                    in_flight[replacement] = in_flight.get(replacement, 0) + 1
                                    held_session = replacement
                                    part_session = replacement
                                except BaseException:
                                    aborted = True
                                    raise
                        finally:
                            if held_session is not None:
                                in_flight[held_session] = max(
                                    0, in_flight.get(held_session, 1) - 1
                                )

                    try:
                        while True:
                            chunk = r.bytes
                            finished = len(chunk) < chunk_size or current + 1 >= total

                            if not finished and not aborted:
                                live_sessions = _live_sessions() or active_sessions
                                max_pending = min(16, 8 * len(live_sessions))
                                while len(pending) < max_pending and next_offset < prefetch_end:
                                    target_session = _select_live_session() or session
                                    in_flight[target_session] = in_flight.get(target_session, 0) + 1
                                    try:
                                        task = asyncio.create_task(
                                            fetch_part_resilient(
                                                next_offset, target_session, precounted=True
                                            )
                                        )
                                    except BaseException:
                                        in_flight[target_session] = max(
                                            0, in_flight.get(target_session, 1) - 1
                                        )
                                        raise
                                    pending.append(task)
                                    next_offset += chunk_size

                            yield chunk

                            current += 1
                            offset_bytes += chunk_size

                            if progress:
                                func = functools.partial(
                                    progress,
                                    min(offset_bytes, file_size)
                                    if file_size != 0
                                    else offset_bytes,
                                    file_size,
                                    *progress_args,
                                )

                                if inspect.iscoroutinefunction(progress):
                                    await func()
                                else:
                                    loop = asyncio.get_running_loop()
                                    await loop.run_in_executor(self.executor, func)

                            if finished:
                                break

                            # Keep probing in order if the reported size was too small or the
                            # last full block needs a follow-up request to detect EOF.
                            r = (
                                await pending.popleft()
                                if pending
                                else await fetch_part_resilient(offset_bytes, session)
                            )
                    finally:
                        aborted = True
                        if pending or extra_sessions:
                            async def _cleanup_download() -> None:
                                pending_results: list[Any] = []
                                if pending:
                                    for task in pending:
                                        if not task.done():
                                            task.cancel()
                                    pending_results = await asyncio.gather(
                                        *pending, return_exceptions=True
                                    )
                                stop_results = (
                                    await asyncio.gather(
                                        *(extra.stop() for extra in list(extra_sessions)),
                                        return_exceptions=True,
                                    )
                                    if extra_sessions
                                    else []
                                )
                                cleanup_err: BaseException | None = None
                                for err in stop_results:
                                    if isinstance(err, BaseException) and (
                                        cleanup_err is None
                                        or isinstance(err, SessionCleanupError)
                                    ):
                                        cleanup_err = err
                                for result in pending_results:
                                    if isinstance(result, SessionCleanupError):
                                        raise result
                                if cleanup_err is not None:
                                    raise cleanup_err

                            await _finish_cleanup(_cleanup_download(), preserve_failure=True)

            except Exception as e:
                raise e

    async def load_cdn_public_keys(self) -> None:
        """Add the CDN keys `help.getCdnConfig` lists to the RSA key table.

        A CDN DC creates its auth key with one of these keys, and Telegram may add or
        replace them at any time, so every CDN session asks again: one request beside
        the key exchange the session runs anyway. https://core.telegram.org/cdn
        """
        cdn_config = await self.invoke(raw.functions.help.GetCdnConfig())

        for cdn_public_key in cdn_config.public_keys:
            public_key = rsa.public_key_from_pem(cdn_public_key.public_key)
            rsa.server_public_keys[public_key.fingerprint] = public_key

    async def get_session(
        self,
        dc_id: int | None = None,
        is_media: bool = False,
        is_cdn: bool = False,
        business_connection_id: str | None = None,
        export_authorization: bool = True,
        server_address: str | None = None,
        port: int | None = None,
        temporary: bool = False,
        order_fallback_endpoints: bool = False,
        _upload_fallback: bool = False,
        initial_salt: int | None = None,
    ) -> Session:
        """Get existing session or create a new one.

        Parameters:
            dc_id (``int``, *optional*):
                Datacenter identifier.

            is_media (``bool``, *optional*):
                Pass True to get or create a media session.

            is_cdn (``bool``, *optional*):
                Pass True to get or create a cdn session.

            business_connection_id (``str``, *optional*):
                Business connection identifier.

            export_authorization (``bool``, *optional*):
                Pass True to export authorization after creating the session.
                Used only when creating a new session.

            server_address (``str``, *optional*):
                Custom server address to connect to.
                Used only when creating a new session.

            port (``int``, *optional*):
                Custom port to connect to.
                Used only when creating a new session.

            temporary (``bool``, *optional*):
                Create temporary session instead of getting from storage.
                Used only when uploading/downloading and don't forget to stop it.

            order_fallback_endpoints (``bool``, *optional*):
                Order a stored endpoint with the fork's same-DC fallback candidates.
                Explicit custom endpoints otherwise keep their original selection.

            _upload_fallback (``bool``, *optional*):
                Keep upload-local startup failures typed and retain failed cleanup custody.

            initial_salt (``int``, *optional*):
                Server salt negotiated with the newly stored authorization key.
        """
        if not dc_id:
            dc_id = await self.storage.dc_id()

        explicit_endpoint = server_address is not None or port is not None
        explicit_server_address = server_address is not None

        if explicit_server_address and port is None:
            port = 80 if await self.storage.test_mode() else 443

        if business_connection_id:
            dc_id = self.business_connections.get(business_connection_id)

            if dc_id is None:
                connection = await self.session.invoke(
                    raw.functions.account.GetBotBusinessConnection(
                        connection_id=business_connection_id
                    )
                )

                dc_id = self.business_connections[business_connection_id] = connection.updates[
                    0
                ].connection.dc_id

        is_current_dc = await self.storage.dc_id() == dc_id

        if not temporary and is_current_dc and not is_media:
            # Only reachable on a connected client, where `session` is set.
            if self.session is None:
                raise ConnectionError("Client is not connected")

            return self.session

        sessions = self.media_sessions if is_media else self.sessions

        if not temporary and sessions.get(dc_id):
            return sessions[dc_id]

        session = None
        auth = None
        phase = "prerequisites"
        attempt = 1
        try:
            phase = "endpoint"
            if not server_address or not port:
                dc_option = await self.get_dc_option(
                    dc_id, is_media=is_media, ipv6=self.ipv6, is_cdn=is_cdn
                )

                server_address = server_address or dc_option.ip_address
                port = port or dc_option.port

            fallback_endpoints = None
            fallback_cache_key = None

            if (
                not is_media
                and not is_cdn
                and not self.ipv6
                and not await self.storage.test_mode()
                and (not explicit_endpoint or order_fallback_endpoints)
            ):
                try:
                    static_endpoints = get_dc_endpoints(dc_id, False)
                except KeyError:
                    static_endpoints = ()

                is_known_static_endpoint = (server_address, port) in static_endpoints

                if explicit_endpoint and not is_known_static_endpoint:
                    static_endpoints = ()

                if not self.proxy and is_known_static_endpoint:
                    fallback_cache_key = endpoint_cache_key(dc_id, False, False, False, False)

                fallback_endpoints = tuple(
                    dict.fromkeys(((server_address, port),) + static_endpoints)
                )

                if is_known_static_endpoint:
                    fallback_endpoints = await order_dc_endpoints(
                        dc_id,
                        fallback_endpoints,
                        proxy=self.proxy,
                        preferred_endpoint=(server_address, port),
                        cache_key=fallback_cache_key,
                    )
                else:
                    fallback_endpoints = reorder_with_cached_endpoint(None, fallback_endpoints)

                server_address, port = fallback_endpoints[0]

            phase = "auth-key"
            if is_media:
                media_source = await self.get_session(dc_id)
                auth_key = media_source.auth_key
            else:
                if is_cdn:
                    await self.load_cdn_public_keys()

                if not is_current_dc:
                    auth = Auth(
                        self,
                        dc_id,
                        server_address,
                        port,
                        await self.storage.test_mode(),
                        fallback_endpoints=fallback_endpoints,
                        is_cdn=is_cdn,
                    )
                    auth_key = await auth.create()
                    initial_salt = getattr(auth, "server_salt", 0)
                    auth = None
                else:
                    auth_key = await self.storage.auth_key()

            test_mode = await self.storage.test_mode()
            # Prerequisites yield: another creator may have published meanwhile.
            # Reuse its owned session instead of replacing a live generation.
            if not temporary and sessions.get(dc_id):
                return sessions[dc_id]

            # Storage can yield after borrowing. Never publish media under a
            # successor's generation, even if both controls used the same key.
            if is_media and not is_current_dc and self.sessions.get(dc_id) is not media_source:
                phase = "media-source-changed"
                raise ConnectionError("Secondary session changed before media startup")

            session = Session(
                self,
                dc_id,
                server_address,
                port,
                auth_key,
                test_mode,
                is_media=is_media,
                is_cdn=is_cdn,
                fallback_endpoints=fallback_endpoints,
            )

            # Older load_session overrides return None when reusing a stored key.
            session.salt = 0 if initial_salt is None else initial_salt
            session._upload_fallback = _upload_fallback
            # Publish before `start`: connect callbacks can reenter `get_session`,
            # including through another task. Only this creator owns rollback/cleanup.
            if not temporary:
                sessions[dc_id] = session

            phase = "initial-start"
            session._initial_start_owner = asyncio.current_task()
            try:
                await session.start()
            finally:
                session._initial_start_owner = None

            update_endpoint_cache(
                fallback_cache_key,
                (session.server_address, session.port),
            )

            phase = "storage"
            if temporary and is_current_dc and not is_media and not is_cdn:
                await self.storage.server_address(session.server_address)
                await self.storage.port(session.port)

            # CDN sessions only serve file parts and never receive account authorization.
            if not is_current_dc and export_authorization and not is_cdn:
                for _ in range(3):
                    attempt = _ + 1
                    phase = "export-authorization"
                    exported_auth = await self.invoke(
                        raw.functions.auth.ExportAuthorization(dc_id=dc_id)
                    )

                    phase = "import-authorization"
                    try:
                        await session.invoke(
                            raw.functions.auth.ImportAuthorization(
                                id=exported_auth.id, bytes=exported_auth.bytes
                            )
                        )
                    except AuthBytesInvalid:
                        continue
                    else:
                        break
                else:
                    raise AuthBytesInvalid

            return session
        except BaseException as error:
            # A failed older creator must not remove a newer cache generation.
            if session is not None and not temporary and sessions.get(dc_id) is session:
                del sessions[dc_id]
            _log_lifecycle(
                log,
                self,
                dc_id,
                is_media,
                is_cdn,
                session.state.name if session is not None else "UNCREATED",
                phase,
                attempt,
                error,
                bool(session and session.restart_task and not session.restart_task.done()),
            )

            async def cleanup():
                if session is not None:
                    await session.stop()
                elif auth is not None and auth.connection is not None:
                    # `Auth.create` has a `finally` close, but cancellation can
                    # interrupt that await too. Do not stop borrowed DC sessions.
                    await auth.connection.close()

            try:
                await _finish_cleanup(cleanup(), preserve_failure=_upload_fallback)
            except asyncio.CancelledError:
                pass
            except Exception as cleanup_error:
                _log_lifecycle(
                    log,
                    self,
                    dc_id,
                    is_media,
                    is_cdn,
                    session.state.name if session is not None else "UNCREATED",
                    "cleanup",
                    attempt,
                    cleanup_error,
                )
                if _upload_fallback and isinstance(cleanup_error, SessionCleanupError):
                    if cleanup_error is error:
                        raise
                    raise cleanup_error from error
            raise

    async def _get_diverse_media_endpoints(
        self,
        dc_id: int,
        primary_endpoint: tuple[str, int] | None,
        count: int,
        *,
        max_prod: int | None = None,
        prefer_prod_offset: int = 0,
    ) -> list[tuple[str, int]]:
        """Return distinct provider-advertised endpoints for extra big-file media sessions."""
        if count <= 0 or not getattr(self, "big_file_diverse_endpoints", True):
            return []
        config = getattr(self, "_Client__config", None)
        if config is None:
            invoke = getattr(self, "invoke", None)
            if not callable(invoke):
                return []
            try:
                config = await invoke(
                    raw.functions.help.GetConfig(), retries=1, sleep_threshold=0, retry_delay=0
                )
                self.__config = config
            except Exception:
                return []
        storage = getattr(self, "storage", None)
        test_mode_fn = getattr(storage, "test_mode", None)
        if not callable(test_mode_fn):
            return []
        try:
            test_mode = bool(await test_mode_fn())
        except Exception:
            return []
        if bool(getattr(config, "test_mode", False)) != test_mode:
            return []

        ipv6 = bool(getattr(self, "ipv6", False))
        prod_candidates: list[tuple[str, int]] = []
        media_candidates: list[tuple[str, int]] = []
        seen: set[tuple[str, int]] = set()
        if primary_endpoint is not None:
            seen.add(primary_endpoint)

        for option in getattr(config, "dc_options", ()) or ():
            if (
                option.id != dc_id
                or bool(option.ipv6) != ipv6
                or option.cdn
                or option.tcpo_only
            ):
                continue
            ep = (option.ip_address, option.port)
            if ep in seen:
                continue
            seen.add(ep)
            if option.media_only:
                media_candidates.append(ep)
            else:
                prod_candidates.append(ep)

        if not test_mode and not ipv6:
            for option in static_dc_options(dc_id):
                ep = (option.ip_address, option.port)
                if ep not in seen:
                    seen.add(ep)
                    prod_candidates.append(ep)

        if prefer_prod_offset > 0 and len(prod_candidates) > prefer_prod_offset:
            offset = prefer_prod_offset % len(prod_candidates)
            prod_candidates = prod_candidates[offset:] + prod_candidates[:offset]

        selected_prod = (
            prod_candidates[: max(0, max_prod)] if max_prod is not None else prod_candidates
        )
        # Keep prod connections strictly bounded (<=4 including app.session + DL extra)
        # by placing any remaining upload slots back on media_only endpoints.
        selected_media = list(media_candidates)
        if max_prod is not None and primary_endpoint is not None and primary_endpoint not in selected_media:
            selected_media.append(primary_endpoint)

        result: list[tuple[str, int]] = []
        for ep in selected_prod:
            if len(result) >= count:
                break
            result.append(ep)
        if selected_media:
            idx = 0
            while len(result) < count:
                result.append(selected_media[idx % len(selected_media)])
                idx += 1
        elif selected_prod:
            idx = 0
            while len(result) < count:
                result.append(selected_prod[idx % len(selected_prod)])
                idx += 1
        return result

    async def _get_upload_fallback_session(
        self, dc_id: int, failed_session: Session
    ) -> Session | None:
        # Use only provider-advertised endpoints from this client's environment.
        # A temporary media session reuses the same-DC auth key without replacing
        # the borrowed cache generation or changing primary-session routing.
        config = await self.invoke(
            raw.functions.help.GetConfig(), retries=1, sleep_threshold=0, retry_delay=0
        )
        if bool(config.test_mode) != bool(await self.storage.test_mode()):
            return None

        for option in config.dc_options:
            if (
                option.id == dc_id
                and bool(option.ipv6) == self.ipv6
                and not option.cdn
                and not option.media_only
                and (option.ip_address, option.port)
                != (failed_session.server_address, failed_session.port)
            ):
                return await self.get_session(
                    dc_id,
                    is_media=True,
                    temporary=True,
                    export_authorization=False,
                    server_address=option.ip_address,
                    port=option.port,
                    _upload_fallback=True,
                )
        return None

    async def get_dc_option(
        self,
        dc_id: int | None = None,
        is_media: bool = False,
        is_cdn: bool = False,
        ipv6: bool = False,
    ) -> raw.types.DcOption:
        """Get the connection settings for a Telegram data center."""
        self.__config = await self.invoke(raw.functions.help.GetConfig())

        if dc_id is None:
            dc_id = self.__config.this_dc

        options = [dc for dc in self.__config.dc_options if dc.id == dc_id and dc.ipv6 == ipv6]  # type: List[raw.types.DcOption]

        if not options:
            raise ValueError(f"DC{dc_id} not found")

        if is_cdn:
            cdn_options = [dc for dc in options if dc.cdn]

            if cdn_options:
                return cdn_options[0]

            log.debug("No CDN datacenter found for DC%s, falling back to media DC", dc_id)

            is_media = True

        if is_media:
            media_options = [dc for dc in options if dc.media_only]

            if media_options:
                return await select_dc_option(
                    dc_id,
                    dedupe_dc_options(media_options),
                    proxy=self.proxy,
                )

            log.debug("No media datacenter found for DC%s, falling back to prod DC", dc_id)

        prod_options = [dc for dc in options if not dc.media_only]

        if prod_options:
            test_mode = await self.storage.test_mode()
            preferred_endpoint = None

            if not is_media and not is_cdn and not test_mode and not ipv6:
                if dc_id == await self.storage.dc_id():
                    preferred_endpoint = (self.session.server_address, self.session.port)

                prod_options = prod_options + static_dc_options(dc_id)

            return await select_dc_option(
                dc_id,
                dedupe_dc_options(prod_options),
                proxy=self.proxy,
                preferred_endpoint=preferred_endpoint,
            )

        raise ValueError("No suitable DC found")

    async def set_dc(
        self, dc_id: int | None = None, server_address: str | None = None, port: int | None = None
    ):
        """Set configuration for the specified datacenter.

        .. note::

            Be careful with this method, you can easily break your session.

        Parameters:
            dc_id (``int``, *optional*):
                Datacenter identifier.
                Defaults to the current datacenter.

            server_address (``str``, *optional*):
                Custom server address.

            port (``int``, *optional*):
                Custom port.
        """
        if not self.__config:
            self.__config = await self.invoke(raw.functions.help.GetConfig())

        dc_id = dc_id or self.__config.this_dc
        explicit_endpoint = server_address is not None or port is not None
        test_mode = await self.storage.test_mode()

        if server_address is not None and port is None:
            port = 80 if test_mode else 443

        if server_address is None or port is None:
            dc_option = await self.get_dc_option(dc_id, ipv6=self.ipv6)

            server_address = server_address or dc_option.ip_address
            port = port or dc_option.port

        cache_key = (
            endpoint_cache_key(dc_id, test_mode, self.ipv6, False, False)
            if not explicit_endpoint and not test_mode and not self.ipv6 and not self.proxy
            else None
        )

        await self.storage.dc_id(dc_id)
        await self.storage.server_address(server_address)
        await self.storage.port(port)

        if self.session.server_address != server_address or self.session.port != port:
            self.session.server_address = server_address
            self.session.port = port

            if explicit_endpoint:
                self.session.fallback_endpoints = ((server_address, port),)
            elif not test_mode and not self.ipv6:
                try:
                    static_endpoints = get_dc_endpoints(dc_id, False)
                except KeyError:
                    static_endpoints = ()

                self.session.fallback_endpoints = tuple(
                    dict.fromkeys(((server_address, port),) + static_endpoints)
                )

            await self.session.restart()
            await self.storage.server_address(self.session.server_address)
            await self.storage.port(self.session.port)
            update_endpoint_cache(cache_key, (self.session.server_address, self.session.port))
            log.info(
                "Changed session DC%s address to %s:%s",
                dc_id,
                self.session.server_address,
                self.session.port,
            )
        else:
            update_endpoint_cache(cache_key, (server_address, port))
            log.info("Session DC%s address is already %s:%s", dc_id, server_address, port)

    @property
    def proxy(self) -> Proxy | None:
        return self._proxy

    @proxy.setter
    def proxy(self, proxy: str | ProxyDict | Proxy | None) -> None:
        self._proxy = normalize_proxy(proxy)

    @property
    def server_time(self) -> float:
        return time.time() + self._server_time_offset

    def _set_server_time(self, msg_id: int):
        server_ts = msg_id / float(2**32)
        self._server_time_offset = server_ts - time.time()
        log.info(
            f"Time synced: offset={self._server_time_offset:.3f}s, server_time={utils.timestamp_to_datetime(server_ts)}"
        )

    async def get_message_split_ranges(self) -> list[raw.base.MessageRange]:
        if self.message_split_ranges is None:
            self.message_split_ranges = await self.invoke(raw.functions.messages.GetSplitRanges())
        return self.message_split_ranges

    def guess_mime_type(
        self, filename: PathType | BinaryIO | raw.types.InputFile | raw.types.InputFileBig
    ) -> str | None:
        if not isinstance(filename, (str, os.PathLike)):
            return self.mimetypes.guess_type(filename.name)[0]

        return self.mimetypes.guess_type(filename)[0]

    def guess_extension(self, mime_type: str) -> str | None:
        return self.mimetypes.guess_extension(mime_type)


# Preserve the historical import path for downstream callers and cached objects.
Cache = utils.Cache
