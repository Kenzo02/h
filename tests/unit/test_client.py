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

"""What `Client` does without a network: plugin loading, the download path and proxy assignment.

`load_plugins()` reads a plugin package without tripping over what else lives in it.
A plugin module is ordinary user code, so anything at all can sit beside the decorated
functions: a database handle, a client object, a lazily built proxy.

`handle_download` and `get_file` run their real chunk loop against a stubbed media
session, so what a progress callback raises provably ends the transfer.
"""

from __future__ import annotations as _annotations

import asyncio
import errno
import logging
from contextlib import aclosing
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Final, Protocol
from unittest.mock import AsyncMock, Mock

import pytest

import pyrogram.client
from pyrogram import Client, StopTransmission, enums, filters, raw
from pyrogram.client import _check_cdn_chunk, _plugin_handlers
from pyrogram.connection.proxy import HTTPProxy, SOCKS5Proxy
from pyrogram.crypto import rsa
from pyrogram.errors import CDNFileHashMismatch, IncompleteDownload, PeerIdInvalid, VolumeLocNotFound
from pyrogram.file_id import FileId, FileType
from pyrogram.handlers import MessageHandler
from tests.unit.cdn import (
    CDN_203_FINGERPRINT,
    CDN_203_PEM,
    CDN_HASH_PART,
    CdnNetwork,
    cdn_config_with_203,
)
from tests.unit.downloads import Downloader, MediaSession, file_part

if TYPE_CHECKING:
    from pyrogram.connection.proxy import Proxy, ProxyDict


@pytest.mark.parametrize("resolved_id", [42, 43])
async def test_username_fallback_uses_resolved_id_not_a_cached_alias(monkeypatch, resolved_id):
    client = Client("cached-peer", in_memory=True)
    client.is_connected = True
    await client.message_cache.set(
        (-7, 8),
        SimpleNamespace(
            chat=SimpleNamespace(type=enums.ChatType.GROUP),
            raw=SimpleNamespace(
                from_id=raw.types.PeerUser(user_id=42), peer_id=raw.types.PeerChat(chat_id=7)
            ),
            from_user=SimpleNamespace(username="current", id=42),
            sender_chat=None,
        ),
    )
    monkeypatch.setattr(client.storage, "get_peer_by_username", AsyncMock(side_effect=KeyError))
    monkeypatch.setattr(client.storage, "get_peer_by_id", AsyncMock(side_effect=KeyError))
    invoke = AsyncMock(return_value=SimpleNamespace(peer=raw.types.PeerUser(user_id=resolved_id)))
    monkeypatch.setattr(client, "invoke", invoke)
    if resolved_id == 42:
        peer = await client.resolve_peer("@current")
        assert peer == raw.types.InputPeerUserFromMessage(
            peer=raw.types.InputPeerChat(chat_id=7), msg_id=8, user_id=42
        )
    else:
        with pytest.raises(PeerIdInvalid):
            await client.resolve_peer("@current")
    invoke.assert_awaited_once()
    assert isinstance(invoke.await_args_list[0].args[0], raw.functions.contacts.ResolveUsername)


_PLUGIN_SOURCE: Final[str] = """
from pyrogram import Client


class AnyAttribute:
    # Answers every attribute with another instance, the way a PyMongo collection does.

    def __getattr__(self, name):
        return AnyAttribute()


collection = AnyAttribute()


@Client.on_message()
async def greet(client, message):
    pass
"""


_KEYWORD_PLUGIN_SOURCE: Final[str] = """
from pyrogram import Client, filters


@Client.on_message(filters=filters.text, group=1)
async def greet(client, message):
    pass
"""

_REFUSED_PLUGIN_SOURCE: Final[str] = """
async def greet(client, message):
    pass


greet.handlers = [("not a handler", 0)]
"""


class PluginWriter(Protocol):
    def __call__(self, package: str, *, source: str) -> str: ...


@pytest.fixture
def write_plugin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> PluginWriter:
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))

    # Each test needs a package of its own: `import_module` caches by name, so a second
    #  package sharing a name resolves to the first one's files.
    def _write(package: str, *, source: str) -> str:
        root: Path = tmp_path / package
        root.mkdir()
        (root / "handlers.py").write_text(source, encoding="utf-8")

        return package

    return _write


def _plugin_client(root: str) -> Client:
    client = Client(
        name="plugin_probe",
        in_memory=True,
    )
    client.plugins = {"root": root, "enabled": True}

    return client


def test_load_plugins_reads_past_an_attribute_proxy(write_plugin: PluginWriter) -> None:
    client = _plugin_client(write_plugin("proxy_plugins", source=_PLUGIN_SOURCE))

    client.load_plugins()

    registered = [
        handler
        for group in client.dispatcher.groups.values()
        for handler in group
        if isinstance(handler, MessageHandler)
    ]

    assert len(registered) == 1


def test_plugin_handlers_ignores_what_is_not_a_pair_list() -> None:
    class AnyAttribute:
        def __getattr__(self, name: str) -> AnyAttribute:
            return AnyAttribute()

    def undecorated() -> None:
        pass

    def decorated() -> None:
        pass

    decorated.handlers = [(MessageHandler(decorated), 0)]

    assert _plugin_handlers(AnyAttribute()) is None
    assert _plugin_handlers(undecorated) is None
    assert _plugin_handlers(decorated) == decorated.handlers


def test_load_plugins_registers_a_handler_declared_by_keyword(
    write_plugin: PluginWriter,
) -> None:
    client = _plugin_client(write_plugin("keyword_plugins", source=_KEYWORD_PLUGIN_SOURCE))

    client.load_plugins()

    (handler,) = client.dispatcher.groups[1]

    assert isinstance(handler, MessageHandler)
    assert handler.filters is filters.text


def test_load_plugins_reports_the_pair_it_refuses(
    write_plugin: PluginWriter,
    caplog: pytest.LogCaptureFixture,
) -> None:
    client = _plugin_client(write_plugin("refused_plugins", source=_REFUSED_PLUGIN_SOURCE))

    with caplog.at_level(logging.WARNING, logger="pyrogram.client"):
        client.load_plugins()

    assert client.dispatcher.groups == {}
    assert "greet" in caplog.text


def _proxy_client(*, proxy: str | ProxyDict | Proxy | None = None) -> Client:
    return Client(
        name="proxy_probe",
        in_memory=True,
        proxy=proxy,
    )


@pytest.mark.parametrize(
    ("proxy", "expected"),
    [
        pytest.param(
            "socks5://username:changeme@11.22.33.44:1234",
            SOCKS5Proxy(
                hostname="11.22.33.44",
                port=1234,
                username="username",
                password="changeme",
            ),
            id="url",
        ),
        pytest.param(
            {"scheme": "socks5", "hostname": "11.22.33.44", "port": 1234},
            SOCKS5Proxy(
                hostname="11.22.33.44",
                port=1234,
            ),
            id="dict",
        ),
        pytest.param(
            HTTPProxy(
                hostname="11.22.33.44",
                port=8080,
            ),
            HTTPProxy(
                hostname="11.22.33.44",
                port=8080,
            ),
            id="dataclass",
        ),
        pytest.param(None, None, id="none"),
    ],
)
def test_a_proxy_assigned_after_construction_is_normalized_like_the_constructor_argument(
    proxy: str | ProxyDict | Proxy | None,
    *,
    expected: Proxy | None,
) -> None:
    assigned = _proxy_client()
    assigned.proxy = proxy

    constructed = _proxy_client(proxy=proxy)

    assert assigned.proxy == expected
    assert constructed.proxy == expected


def test_an_invalid_proxy_is_refused_at_the_assignment() -> None:
    client = _proxy_client()

    with pytest.raises(ValueError, match="unknown proxy scheme"):
        client.proxy = {"scheme": "quic", "hostname": "11.22.33.44", "port": 443}


_CHUNK_SIZE: Final[int] = 1024 * 1024

# Three full chunks and a half, so the loop only ends early if something ends it.
_PAYLOAD_SIZE: Final[int] = 3 * _CHUNK_SIZE + _CHUNK_SIZE // 2


def _document_file_id() -> FileId:
    return FileId(
        file_type=FileType.DOCUMENT,
        dc_id=2,
        media_id=1,
        access_hash=1,
        file_reference=b"ref",
    )


async def test_a_download_reports_progress_in_bytes_and_lands_on_disk(tmp_path: Path) -> None:
    payload: bytes = b"x" * _PAYLOAD_SIZE
    reported: list[int] = []

    async def progress(current: int, total: int) -> None:
        reported.append(current)

    packet = (_document_file_id(), str(tmp_path), "whole.bin", False, _PAYLOAD_SIZE, progress, ())

    file_path = await Downloader(payload).handle_download(packet)

    assert file_path is not None
    assert Path(file_path).read_bytes() == payload
    assert reported == [_CHUNK_SIZE, 2 * _CHUNK_SIZE, 3 * _CHUNK_SIZE, _PAYLOAD_SIZE]


@pytest.mark.parametrize(
    "asynchronous",
    [
        pytest.param(True, id="async-callback"),
        pytest.param(False, id="sync-callback-via-executor"),
    ],
)
async def test_stop_transmission_from_a_progress_callback_ends_a_download(
    tmp_path: Path,
    *,
    asynchronous: bool,
) -> None:
    calls: list[int] = []

    def cancel_on_second_chunk(current: int, total: int) -> None:
        calls.append(current)

        if len(calls) == 2:
            raise StopTransmission

    async def asynchronous_cancel(current: int, total: int) -> None:
        cancel_on_second_chunk(current, total)

    progress = asynchronous_cancel if asynchronous else cancel_on_second_chunk
    packet = (_document_file_id(), str(tmp_path), "stopped.bin", False, _PAYLOAD_SIZE, progress, ())

    result = await Downloader(b"x" * _PAYLOAD_SIZE).handle_download(packet)

    assert result is None
    assert calls == [_CHUNK_SIZE, 2 * _CHUNK_SIZE]

    # The `.temp` file is deleted with the abort, so nothing at all is left behind.
    assert list(tmp_path.iterdir()) == []


def _downloader_ending_at(received: int) -> Downloader:
    payload: bytes = b"x" * _PAYLOAD_SIZE

    # The chunk holding byte `received` comes back cut there, and a short chunk ends
    #  the loop like the last one does.
    offset: int = received - received % _CHUNK_SIZE

    return Downloader(payload, {offset: file_part(payload[offset:received])})


@pytest.mark.parametrize(
    "received",
    [
        pytest.param(_CHUNK_SIZE + _CHUNK_SIZE // 2, id="half-a-chunk-mid-file"),
        pytest.param(_PAYLOAD_SIZE - 1, id="one-byte-at-the-end"),
    ],
)
async def test_a_download_shorter_than_its_known_size_fails(
    tmp_path: Path,
    *,
    received: int,
) -> None:
    packet = (_document_file_id(), str(tmp_path), "short.bin", False, _PAYLOAD_SIZE, None, ())

    with pytest.raises(IncompleteDownload, match=f"after {received} of") as caught:
        await _downloader_ending_at(received).handle_download(packet)

    assert (caught.value.received, caught.value.expected) == (received, _PAYLOAD_SIZE)

    assert list(tmp_path.iterdir()) == []


async def test_an_in_memory_download_shorter_than_its_known_size_fails(tmp_path: Path) -> None:
    packet = (_document_file_id(), str(tmp_path), "short.bin", True, _PAYLOAD_SIZE, None, ())

    with pytest.raises(IncompleteDownload):
        await _downloader_ending_at(_CHUNK_SIZE // 2).handle_download(packet)


async def test_a_download_of_unknown_size_is_not_checked_against_one(tmp_path: Path) -> None:
    # A bare file id string carries no size, so `download_media()` passes 0.
    packet = (_document_file_id(), str(tmp_path), "unknown.bin", False, 0, None, ())

    file_path = await Downloader(b"x" * _PAYLOAD_SIZE).handle_download(packet)

    assert file_path is not None
    assert Path(file_path).stat().st_size == _PAYLOAD_SIZE


@pytest.mark.parametrize("close_early", [False, True])
async def test_download_prefetches_in_parallel_and_yields_in_order(
    monkeypatch: pytest.MonkeyPatch, *, close_early: bool
) -> None:
    first = b"a" * _CHUNK_SIZE
    second = b"b" * _CHUNK_SIZE
    third = b"c"
    payload = first + second + third
    release_second = asyncio.Event()
    second_started = asyncio.Event()
    second_cancelled = asyncio.Event()
    third_received = asyncio.Event()
    invoke = MediaSession.invoke

    async def delayed_invoke(self, query, *, sleep_threshold):
        if query.offset == _CHUNK_SIZE:
            second_started.set()
            try:
                await release_second.wait()
            except asyncio.CancelledError:
                second_cancelled.set()
                raise

        result = await invoke(self, query, sleep_threshold=sleep_threshold)
        if query.offset == 2 * _CHUNK_SIZE:
            third_received.set()
        return result

    monkeypatch.setattr(MediaSession, "invoke", delayed_invoke)
    downloader = Downloader(payload)

    async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as chunks:
        assert await anext(chunks) == first
        await asyncio.wait_for(third_received.wait(), timeout=1)
        assert second_started.is_set()

        if not close_early:
            release_second.set()
            assert [chunk async for chunk in chunks] == [second, third]

    assert second_cancelled.is_set() == close_early
    assert not downloader.get_file_semaphore.locked()


class FullDisk:
    """An in-memory download buffer that refuses every write."""

    def write(self, data: bytes) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")


async def test_a_failed_write_releases_the_download_slot_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pyrogram.client, "BytesIO", FullDisk)
    downloader = Downloader(b"x" * _PAYLOAD_SIZE)
    packet = (_document_file_id(), "", "file", True, _PAYLOAD_SIZE, None, ())

    with pytest.raises(OSError, match="No space left"):
        await downloader.handle_download(packet)

    assert not downloader.get_file_semaphore.locked()


class _MultiSessionDownloader(Downloader):
    def __init__(self, primary, extra_factory) -> None:
        super().__init__(b"")
        self.name = "downloader"
        self.primary = primary
        self.extra_factory = extra_factory
        self.temp_calls = 0

    async def get_session(
        self,
        dc_id: int,
        *,
        is_media: bool = False,
        temporary: bool = False,
        export_authorization: bool = True,
        _upload_fallback: bool = False,
    ):
        if temporary:
            assert is_media is True
            assert export_authorization is False
            assert _upload_fallback is True
            self.temp_calls += 1
            return await self.extra_factory(self.temp_calls)
        return self.primary


class _TrackedDownloadSession:
    def __init__(self, payload: bytes, *, delay_by_offset: dict[int, float] | None = None) -> None:
        self.payload = payload
        self.delay_by_offset = delay_by_offset or {}
        self.offsets: list[int] = []
        self.stops = 0

    async def invoke(self, query: raw.functions.upload.GetFile, *, sleep_threshold: int = 0):
        delay = self.delay_by_offset.get(query.offset, 0.0)
        if delay:
            await asyncio.sleep(delay)
        self.offsets.append(query.offset)
        chunk = self.payload[query.offset : query.offset + query.limit]
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=chunk,
        )

    async def stop(self) -> None:
        self.stops += 1


async def test_big_file_download_sessions_stripes_in_order_and_stops_all_extras() -> None:
    chunks_expected = [bytes([i % 251]) * _CHUNK_SIZE for i in range(17)]
    chunks_expected.append(b"tail-bytes")
    payload = b"".join(chunks_expected)
    # Slow down an early offset so later offsets complete out of order on other sessions.
    delays = {_CHUNK_SIZE: 0.03, 2 * _CHUNK_SIZE: 0.02}
    primary = _TrackedDownloadSession(payload, delay_by_offset=delays)
    extras: list[_TrackedDownloadSession] = []

    async def make_extra(_idx: int):
        sess = _TrackedDownloadSession(payload, delay_by_offset=delays)
        extras.append(sess)
        return sess

    downloader = _MultiSessionDownloader(primary, make_extra)
    downloader.big_file_download_sessions = 4

    received: list[bytes] = []
    async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as stream:
        async for chunk in stream:
            received.append(chunk)

    assert received == chunks_expected
    assert downloader.temp_calls == 3
    assert len(extras) == 3
    assert all(len(s.offsets) > 0 for s in [primary, *extras])
    assert primary.stops == 0
    assert all(s.stops == 1 for s in extras)
    assert not downloader.get_file_semaphore.locked()


async def test_big_file_download_sessions_fails_open_on_start_error_and_mid_download_drop() -> None:
    chunks_expected = [bytes([i % 251]) * _CHUNK_SIZE for i in range(17)]
    payload = b"".join(chunks_expected)
    primary = _TrackedDownloadSession(payload)
    extras: list[_TrackedDownloadSession] = []
    dropped_once = False

    class _FlakyDownloadSession(_TrackedDownloadSession):
        async def invoke(self, query, *, sleep_threshold: int = 0):
            nonlocal dropped_once
            if not dropped_once:
                dropped_once = True
                raise ConnectionError("extra download socket dropped")
            return await super().invoke(query, sleep_threshold=sleep_threshold)

    async def make_extra(idx: int):
        if idx == 1:
            raise TimeoutError("optional download session connect timeout")
        sess = _FlakyDownloadSession(payload)
        extras.append(sess)
        return sess

    downloader = _MultiSessionDownloader(primary, make_extra)
    downloader.big_file_download_sessions = 3

    received = [chunk async for chunk in downloader.get_file(_document_file_id(), len(payload))]
    assert b"".join(received) == payload
    assert received == [*chunks_expected, b""]
    assert dropped_once is True
    assert primary.stops == 0
    assert len(extras) == 1 and extras[0].stops == 1
    assert not downloader.get_file_semaphore.locked()


async def test_big_file_download_sessions_early_close_and_floodwait_preserve_cleanup_error() -> None:
    from pyrogram.errors import FloodWait
    from pyrogram.session.session import SessionCleanupError

    payload = b"z" * (18 * _CHUNK_SIZE)
    cleanup_err = SessionCleanupError("extra download stop failed")
    extras: list[object] = []

    class _FailingStopSession(_TrackedDownloadSession):
        def __init__(self, fail_stop: bool = False, flood_offset: int | None = None) -> None:
            super().__init__(payload)
            self.fail_stop = fail_stop
            self.flood_offset = flood_offset

        async def invoke(self, query, *, sleep_threshold: int = 0):
            if self.flood_offset is not None and query.offset == self.flood_offset:
                raise FloodWait(42)
            return await super().invoke(query, sleep_threshold=sleep_threshold)

        async def stop(self) -> None:
            self.stops += 1
            if self.fail_stop:
                raise cleanup_err

    primary = _FailingStopSession()

    async def make_extra(idx: int):
        sess = _FailingStopSession(fail_stop=(idx == 1), flood_offset=(2 * _CHUNK_SIZE if idx == 2 else None))
        extras.append(sess)
        return sess

    downloader = _MultiSessionDownloader(primary, make_extra)
    downloader.big_file_download_sessions = 3

    with pytest.raises(SessionCleanupError) as raised:
        async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as stream:
            first = await anext(stream)
            assert len(first) == _CHUNK_SIZE
    assert raised.value is cleanup_err
    assert primary.stops == 0
    assert len(extras) == 2 and all(s.stops == 1 for s in extras)
    assert not downloader.get_file_semaphore.locked()

    # FloodWait propagates untouched and stops all extra sessions cleanly.
    extras.clear()
    primary_fw = _FailingStopSession()

    async def make_fw_extra(idx: int):
        sess = _FailingStopSession(fail_stop=False, flood_offset=(2 * _CHUNK_SIZE if idx == 1 else None))
        extras.append(sess)
        return sess

    downloader_fw = _MultiSessionDownloader(primary_fw, make_fw_extra)
    downloader_fw.big_file_download_sessions = 3
    with pytest.raises(FloodWait) as fw_raised:
        async with aclosing(downloader_fw.get_file(_document_file_id(), len(payload))) as stream:
            async for _chunk in stream:
                pass
    assert fw_raised.value.value == 42
    assert len(extras) == 2 and all(s.stops == 1 for s in extras)
    assert not downloader_fw.get_file_semaphore.locked()


async def test_big_file_download_sessions_skipped_for_small_files_short_limits_and_invalid_config() -> None:
    payload = b"m" * (18 * _CHUNK_SIZE)
    primary = _TrackedDownloadSession(payload)

    async def should_not_open(_idx: int):
        raise AssertionError("extra download session should not be opened")

    downloader = _MultiSessionDownloader(primary, should_not_open)
    downloader.big_file_download_sessions = 4

    # Below 16 MiB threshold.
    small = b"s" * (4 * _CHUNK_SIZE)
    downloader.primary = _TrackedDownloadSession(small)
    assert b"".join([c async for c in downloader.get_file(_document_file_id(), len(small))]) == small
    assert downloader.temp_calls == 0

    # limit=1 overlap probe on an 18 MiB file must not open extra sessions.
    downloader.primary = primary
    probe = [c async for c in downloader.get_file(_document_file_id(), len(payload), limit=1, offset=5)]
    assert len(probe) == 1 and len(probe[0]) == _CHUNK_SIZE
    assert downloader.temp_calls == 0

    # Tail < 16 MiB remaining on an 18 MiB file must not open extra sessions.
    tail = [c async for c in downloader.get_file(_document_file_id(), len(payload), offset=10)]
    assert b"".join(tail) == payload[10 * _CHUNK_SIZE :]
    assert downloader.temp_calls == 0

    # Non-numeric / None config degrades cleanly to 1 session.
    downloader.big_file_download_sessions = None  # type: ignore[assignment]
    whole = [c async for c in downloader.get_file(_document_file_id(), len(payload))]
    assert b"".join(whole) == payload
    assert downloader.temp_calls == 0


async def test_big_file_download_extra_session_real_get_session_propagates_cleanup_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real Client.get_session with _upload_fallback=True propagates SessionCleanupError on start+stop failure."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from pyrogram.session.session import SessionCleanupError

    cleanup_err = SessionCleanupError("temp extra download session stop failed")
    payload = b"q" * (17 * _CHUNK_SIZE + 123)
    primary = _TrackedDownloadSession(payload)
    primary.auth_key = b"\x00" * 256  # type: ignore[attr-defined]
    primary.server_address = "149.154.167.50"  # type: ignore[attr-defined]
    primary.port = 443  # type: ignore[attr-defined]

    class BrokenTempSession:
        def __init__(self, *args, **kwargs) -> None:
            self.state = SimpleNamespace(name="STARTING")
            self.restart_task = None
            self.server_address = "149.154.167.50"
            self.port = 443
            self._upload_fallback = False
            self._initial_start_owner = None

        async def start(self) -> None:
            assert self._upload_fallback is True
            raise ConnectionError("handshake failed")

        async def stop(self) -> None:
            raise cleanup_err

    monkeypatch.setattr("pyrogram.client.Session", BrokenTempSession)

    class RealGetSessionDownloader(Downloader):
        def __init__(self) -> None:
            super().__init__(payload)
            self.name = "downloader"
            self.ipv6 = False
            self.proxy = None
            self.session = primary
            self.sessions = {2: primary}
            self.media_sessions = {2: primary}
            self.business_connections: dict[str, int] = {}
            self.storage = SimpleNamespace(
                dc_id=AsyncMock(return_value=2),
                test_mode=AsyncMock(return_value=False),
            )

        async def get_dc_option(self, dc_id=None, is_media=False, is_cdn=False, ipv6=False):
            return SimpleNamespace(ip_address="149.154.167.50", port=443)

        async def get_session(self, *args, **kwargs):
            return await Client.get_session(self, *args, **kwargs)

    downloader = RealGetSessionDownloader()
    downloader.big_file_download_sessions = 2
    with pytest.raises(SessionCleanupError) as raised:
        async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as stream:
            async for _chunk in stream:
                pass
    assert raised.value is cleanup_err
    assert not downloader.get_file_semaphore.locked()


async def test_diverse_media_endpoints_spreads_prod_before_media_and_respects_disable() -> None:
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    app = Client("diverse", api_id=1, api_hash="0" * 32, in_memory=True)
    app.storage = SimpleNamespace(test_mode=AsyncMock(return_value=False))
    app._Client__config = raw.types.Config(  # type: ignore[attr-defined]
        date=1,
        expires=2,
        test_mode=False,
        this_dc=5,
        dc_options=[
            raw.types.DcOption(id=5, ip_address="149.154.171.255", port=443, media_only=True),
            raw.types.DcOption(id=5, ip_address="91.108.56.157", port=443, media_only=False),
            raw.types.DcOption(id=5, ip_address="2001:b28:f23f:f005::a", port=443, ipv6=True),
            raw.types.DcOption(id=5, ip_address="149.154.171.99", port=443, cdn=True),
        ],
        dc_txt_domain_name="apv3.stel.com",
        chat_size_max=200,
        megagroup_size_max=200000,
        forwarded_count_max=100,
        online_update_period_ms=210000,
        offline_blur_timeout_ms=5000,
        offline_idle_timeout_ms=30000,
        online_cloud_timeout_ms=300000,
        notify_cloud_delay_ms=30000,
        notify_default_delay_ms=150000,
        push_chat_period_ms=60000,
        push_chat_limit=2,
        edit_time_limit=172800,
        revoke_time_limit=172800,
        revoke_pm_time_limit=172800,
        rating_e_decay=2419200,
        stickers_recent_limit=30,
        channels_read_media_period=604800,
        call_receive_timeout_ms=20000,
        call_ring_timeout_ms=90000,
        call_connect_timeout_ms=30000,
        call_packet_timeout_ms=10000,
        me_url_prefix="https://t.me/",
        caption_length_max=1024,
        message_length_max=4096,
        webfile_dc_id=4,
    )

    # 1 extra for download: picks prod0 distinct from primary media_only.
    dl_eps = await app._get_diverse_media_endpoints(5, ("149.154.171.255", 443), 1)
    assert dl_eps == [("91.108.56.157", 443)]

    # 3 extras for upload with max_prod=2, prefer_prod_offset=1: avoids DL's prod0,
    # keeps total prod sockets <= 4 (app.session + DL prod0 + 2 UL prod), puts 3rd on media_only.
    ul_eps = await app._get_diverse_media_endpoints(
        5, ("149.154.171.255", 443), 3, max_prod=2, prefer_prod_offset=1
    )
    assert ul_eps == [
        ("91.108.56.130", 443),
        ("149.154.171.5", 443),
        ("149.154.171.255", 443),
    ]

    # Operator override disables endpoint spreading cleanly.
    app.big_file_diverse_endpoints = False
    assert await app._get_diverse_media_endpoints(5, ("149.154.171.255", 443), 3) == []


async def test_big_file_download_coordinates_shared_media_flood_wait_across_sessions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"f" * (18 * _CHUNK_SIZE)
    sleep_calls: list[float] = []
    real_sleep = asyncio.sleep

    async def fake_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        downloader._media_flood_wait_until.clear()
        await real_sleep(0)

    monkeypatch.setattr("pyrogram.client.asyncio.sleep", fake_sleep)

    class _PacedSession(_TrackedDownloadSession):
        def __init__(self, client_ref, trigger_offset: int | None = None) -> None:
            super().__init__(payload)
            self.client_ref = client_ref
            self.trigger_offset = trigger_offset
            self.triggered = False

        async def invoke(self, query, *, sleep_threshold: int = 0):
            if self.trigger_offset is not None and query.offset == self.trigger_offset and not self.triggered:
                self.triggered = True
                # Simulate Session.invoke recording a shared FloodWait deadline for DC 2.
                self.client_ref._media_flood_wait_until = {
                    2: asyncio.get_running_loop().time() + 0.25
                }
            return await super().invoke(query, sleep_threshold=sleep_threshold)

    primary = _PacedSession(None, trigger_offset=_CHUNK_SIZE)
    extras: list[_PacedSession] = []

    async def make_extra(_idx: int):
        sess = _PacedSession(downloader)
        extras.append(sess)
        return sess

    downloader = _MultiSessionDownloader(primary, make_extra)
    primary.client_ref = downloader
    downloader.big_file_download_sessions = 2

    received = [chunk async for chunk in downloader.get_file(_document_file_id(), len(payload))]
    assert b"".join(received) == payload
    assert any(delay > 0 for delay in sleep_calls)
    assert all(s.stops == 1 for s in extras)


async def test_connect_uses_initial_salt_only_for_a_fresh_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Keep the fork's production endpoint probes and cache out of this offline test.
    client = Client("salt_probe", api_id=1, api_hash="test", in_memory=True, test_mode=True)
    auth = Mock(return_value=Mock(create=AsyncMock(return_value=bytes(256)), server_salt=-42))
    monkeypatch.setattr(pyrogram.client, "Auth", auth)
    salts = []

    async def start(session: pyrogram.client.Session) -> None:
        salts.append(session.salt)

    monkeypatch.setattr(pyrogram.client.Session, "start", start)
    try:
        await client.connect()
        await client.storage.user_id(1)
        await client.storage.is_bot(False)
        client.is_connected = False
        monkeypatch.setattr(client.storage, "open", AsyncMock())
        await client.connect()
        assert salts == [-42, 0]
        auth.assert_called_once()
    finally:
        await client.storage.close()


@pytest.mark.parametrize("is_cdn", [False, True])
async def test_get_session_opens_a_cdn_session_without_authorization(
    monkeypatch: pytest.MonkeyPatch,
    is_cdn: bool,
) -> None:
    auth = Mock(return_value=Mock(create=AsyncMock(return_value=bytes(256)), server_salt=-73))
    session = Mock(return_value=AsyncMock())
    monkeypatch.setattr(pyrogram.client, "Auth", auth)
    monkeypatch.setattr(pyrogram.client, "Session", session)
    monkeypatch.setattr(rsa, "server_public_keys", {})
    client = Client(
        name="cdn_probe",
        in_memory=True,
    )

    # The export answer is any object: the patched `Session` takes the import unread.
    client.invoke = AsyncMock(return_value=cdn_config_with_203()) if is_cdn else AsyncMock()

    await client.storage.open()

    try:
        await client.storage.dc_id(2)
        await client.storage.test_mode(False)
        await client.get_session(
            203,
            is_cdn=is_cdn,
            server_address="127.0.0.1",
            port=443,
            temporary=True,
        )
    finally:
        await client.storage.close()

    sent = [type(call.args[0]).__name__ for call in client.invoke.await_args_list]
    assert session.return_value.salt == -73
    assert auth.call_args.kwargs == {"is_cdn": is_cdn, "fallback_endpoints": None}
    assert session.call_args.kwargs == {
        "is_media": False,
        "is_cdn": is_cdn,
        "fallback_endpoints": None,
    }
    assert sent == (["GetCdnConfig"] if is_cdn else ["ExportAuthorization"])
    assert list(rsa.server_public_keys) == ([CDN_203_FINGERPRINT] if is_cdn else [])


async def test_every_cdn_key_load_asks_telegram_again(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rsa, "server_public_keys", {})
    client = Client(
        name="cdn_keys",
        in_memory=True,
    )

    client.invoke = AsyncMock(return_value=cdn_config_with_203())

    await client.load_cdn_public_keys()
    await client.load_cdn_public_keys()

    assert client.invoke.await_count == 2
    assert rsa.server_public_keys == {CDN_203_FINGERPRINT: rsa.public_key_from_pem(CDN_203_PEM)}


def _redirect_to_cdn_203(
    dc_id: int,
    *,
    is_media: bool = False,
    is_cdn: bool = False,
    temporary: bool = False,
) -> AsyncMock:
    opened = AsyncMock()
    redirect = raw.types.upload.FileCdnRedirect(
        dc_id=203,
        file_token=b"token",
        encryption_key=bytes(32),
        encryption_iv=bytes(16),
        file_hashes=[],
    )

    opened.invoke.side_effect = ConnectionError("CDN reached") if is_cdn else [redirect]
    return opened


async def test_a_cdn_redirect_opens_the_session_on_the_cdn_dc() -> None:
    downloader = Downloader(b"")
    downloader.get_session = AsyncMock(side_effect=_redirect_to_cdn_203)

    with pytest.raises(ConnectionError, match="CDN reached"):
        async with aclosing(downloader.get_file(_document_file_id(), 1)) as chunks:
            await anext(chunks)

    opened = [
        (call.args[0], call.kwargs.get("is_cdn", False))
        for call in downloader.get_session.await_args_list
    ]

    assert opened == [(2, False), (203, True)]


async def test_a_file_comes_through_a_cdn_redirect_decrypted_and_whole() -> None:
    payload: bytes = bytes(range(256)) * (_CHUNK_SIZE // 256 + 16)
    network = CdnNetwork(payload)
    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])

    assert downloaded == payload
    assert [request.cdn_supported for request in network.file_requests] == [True]
    assert network.hash_requests == 1


async def test_a_cdn_chunk_that_fails_its_hash_is_refused() -> None:
    network = CdnNetwork(
        b"x" * 2 * CDN_HASH_PART,
        corrupt=True,
    )

    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    with pytest.raises(CDNFileHashMismatch):
        async with aclosing(downloader.get_file(_document_file_id(), 2 * CDN_HASH_PART)) as chunks:
            await anext(chunks)


async def test_only_the_first_request_of_a_download_asks_for_a_cdn() -> None:
    payload: bytes = b"x" * _PAYLOAD_SIZE
    downloader = Downloader(payload)
    media_session = MediaSession(payload)
    spy = AsyncMock(side_effect=media_session.invoke)
    downloader.get_session = AsyncMock(return_value=Mock(invoke=spy))

    async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])

    flags = [call.args[0].cdn_supported for call in spy.await_args_list]

    assert downloaded == payload
    assert flags == [True, False, False, False]


async def test_a_cdn_part_with_no_hash_yet_is_checked_after_asking_for_it() -> None:
    payload: bytes = bytes(range(256)) * 1600
    network = CdnNetwork(
        payload,
        hashes_per_answer=1,
    )

    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])

    assert downloaded == payload
    assert network.hash_requests == 3


async def test_a_corrupt_cdn_part_is_refused_when_its_hash_came_late() -> None:
    network = CdnNetwork(
        b"x" * 2 * CDN_HASH_PART,
        corrupt=True,
        hashes_per_answer=1,
    )

    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    with pytest.raises(CDNFileHashMismatch):
        async with aclosing(downloader.get_file(_document_file_id(), 2 * CDN_HASH_PART)) as chunks:
            await anext(chunks)


@pytest.mark.parametrize("missing_at", [0, _CHUNK_SIZE])
async def test_missing_cdn_volume_is_not_eof(missing_at: int) -> None:
    payload = bytes(range(251)) * 5000

    class MissingVolume(CdnNetwork):
        async def _cdn_answer(self, query):
            if query.offset == missing_at:
                raise VolumeLocNotFound
            return await super()._cdn_answer(query)

    network = MissingVolume(payload)
    downloader = Downloader(b"")
    downloader.get_session = network.get_session
    async with aclosing(downloader.get_file(_document_file_id(), 0, 2)) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])
    assert downloaded == payload
    assert [(r.offset, r.cdn_supported) for r in network.file_requests][:2] == [(0, True), (missing_at, False)]


async def test_a_cdn_that_drops_the_file_token_hands_the_rest_to_the_file_dc() -> None:
    # 251 does not divide 1 MiB, so a chunk fetched from the wrong offset differs.
    payload: bytes = bytes(index % 251 for index in range(_PAYLOAD_SIZE))
    network = CdnNetwork(
        payload,
        token_invalid_at=_CHUNK_SIZE,
    )

    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    # An unknown size and a limit of three chunks: nothing past the third is asked for.
    async with aclosing(downloader.get_file(_document_file_id(), 0, 3)) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])

    requests = [(request.offset, request.cdn_supported) for request in network.file_requests]

    assert downloaded == payload[: 3 * _CHUNK_SIZE]
    assert requests == [(0, True), (_CHUNK_SIZE, False), (2 * _CHUNK_SIZE, False)]


async def test_a_cdn_reupload_feeds_the_hashes_it_returns() -> None:
    payload: bytes = bytes(range(256)) * 16
    network = CdnNetwork(
        payload,
        reupload_first=True,
    )

    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])

    assert downloaded == payload
    assert network.hash_requests == 0


async def test_a_stale_cdn_request_token_hands_the_rest_to_the_file_dc() -> None:
    payload: bytes = bytes(range(256)) * 16
    network = CdnNetwork(
        payload,
        stale_request_token=True,
    )

    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])

    flags = [request.cdn_supported for request in network.file_requests]

    assert downloaded == payload
    assert flags == [True, False]


async def test_a_file_dc_that_drops_the_token_for_cdn_hashes_hands_it_the_rest() -> None:
    payload: bytes = bytes(range(256)) * (2 * CDN_HASH_PART // 256)
    network = CdnNetwork(
        payload,
        hashes_per_answer=1,
        hash_token_invalid=True,
    )

    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    async with aclosing(downloader.get_file(_document_file_id(), len(payload))) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])

    flags = [request.cdn_supported for request in network.file_requests]

    assert downloaded == payload
    assert flags == [True, False]


async def test_a_cdn_download_stops_at_its_limit() -> None:
    payload: bytes = bytes(range(256)) * (_CHUNK_SIZE // 256 + 16)
    network = CdnNetwork(payload)

    downloader = Downloader(b"")
    downloader.get_session = network.get_session

    async with aclosing(downloader.get_file(_document_file_id(), len(payload), 1)) as chunks:
        downloaded = b"".join([chunk async for chunk in chunks])

    assert downloaded == payload[:_CHUNK_SIZE]


async def test_a_cdn_part_the_file_dc_has_no_hash_for_is_refused() -> None:
    with pytest.raises(CDNFileHashMismatch, match="no hash"):
        await _check_cdn_chunk(
            Mock(invoke=AsyncMock(return_value=[])),
            file_token=b"token",
            file_hashes={},
            offset=0,
            chunk=b"x",
        )


async def test_a_cdn_hash_of_zero_length_is_refused() -> None:
    file_hashes = {
        0: raw.types.FileHash(
            offset=0,
            limit=0,
            hash=b"",
        ),
    }

    with pytest.raises(CDNFileHashMismatch, match="no hash"):
        await _check_cdn_chunk(
            AsyncMock(),
            file_token=b"token",
            file_hashes=file_hashes,
            offset=0,
            chunk=b"x",
        )
