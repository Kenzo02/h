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

"""A file that Telegram keeps on a CDN DC: https://core.telegram.org/cdn"""

from __future__ import annotations as _annotations

import asyncio
from hashlib import sha256
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from pyrogram import Client, raw
from pyrogram.crypto import aes, rsa
from pyrogram.errors import CDNFileHashMismatch, FileTokenInvalid, VolumeLocNotFound
from pyrogram.file_id import FileId, FileType
from pyrogram.raw.core import TLObject
from pyrogram.session import Auth

MIB = 1024 * 1024
HASHED = 128 * 1024
KEY, IV = bytes(range(32)), bytes(range(16, 32))

# The key of DC 203 from a real `help.getCdnConfig` answer.
CDN_203_FINGERPRINT = -4960899639492471258
CDN_203_PEM = """-----BEGIN RSA PUBLIC KEY-----
MIIBCgKCAQEAv/L6td+mj7Dl81NHfu+Xf1KNtvZPR1tS5xFqkiUson1u7D2ulK05
jM8HKvpV1o+1HPPqhaXhasvsX90u3TIHRQ0zuJKJxKAiZo3GK7phHozjAJ9VUFbO
7jKAa5BTE9tXgA5ZwJAiQWb3U6ykwRzk3fFRe5WaW7xfVUiepxyWGdr1eecoWCfB
af1TCXfcS7vcyljNT03pwt2YyS5iXE5IB5wBB5yqSSm4GYtWWR67UjIsXBd77TRp
foLGpfOdUHxBz4ZSj8D76m1zlpID5J2pF6bH4+ZCz0SUpv3j7bE8WFlvgMfwEPhw
xMYidRGayq9YlLlYd4D+Yoq0U6jS3MWTRQIDAQAB
-----END RSA PUBLIC KEY-----"""

# The secret of a server that exists only in this file. Its modulus is so small that about
# every second padded block is too large for it and has to be made again.
SERVER_P = int(
    "b5052d1f2ed9bf0d756207b2edf593f835145dde24d0cd58a583b97a28527e7802a131691b21560d9d1b2870dc5c4b5e"
    "97111833d8efe8a1eceebc9802d4d459b53c89573ee98c68ded616868aec1917c61d91f7b27cdcaa8eeb3d8cdd565118"
    "3167a1d322f76cc84bcdb33d20ea367792a36968cc6b39aaeabefdaa62523ab1",
    16,
)
SERVER_Q = int(
    "b505e14cf2fec35d2b100a37c61a36fd5589de9eadf4187d4337e1c78b4762cf7aac5199d23f8fb18d3da1dcebb7dc29"
    "9fa5eb28d9cdc8f54ba83488355fc1e0894f8e65fa5fbb6521ac865ff982ee8bc03e214738049d112120994a60813639"
    "9534c3388db7fe65b224f59a033e72b7d4385a064447d1bf3ef844d751e079dd",
    16,
)


class Network:
    """DC 2, which owns the file and hands it to CDN DC 203, and that CDN DC, which is not trusted."""

    get_file = Client.get_file

    def __init__(
        self,
        payload,
        *,
        direct=0,
        hashes_at_once=8,
        reuploads=0,
        lost_at=None,
        back_home=False,
        change=None,
        ends_at=None,
        ends_for=1,
        first_connection_dies=False,
    ):
        self.payload = payload
        self.direct = direct  # DC 2 sends this many parts by itself.
        self.hashes_at_once = hashes_at_once
        self.reuploads = reuploads  # So often the CDN DC says that it does not have the file yet.
        self.lost_at = lost_at  # The CDN DC refuses the first token from this offset on.
        self.back_home = back_home  # Then DC 2 sends the file by itself.
        self.change = change
        self.ends_at = ends_at  # The CDN DC has the file only up to here, and says so as if that were its end,
        self.ends_for = ends_for  # to so many tokens.
        self.first_connection_dies = first_connection_dies  # After it has sent the first part.
        self.tokens = 0
        self.own_connections = 0
        self.opened = []
        self.get_file_semaphore = asyncio.Semaphore(1)
        self.executor = None

    async def get_session(self, dc_id, *, is_media=False, is_cdn=False, temporary=False, **_):
        assert (dc_id, is_media) == ((203, False) if is_cdn else (2, True))
        assert temporary or not is_cdn
        session = AsyncMock()
        session.invoke.side_effect = self.cdn_dc if is_cdn else self.own_dc
        if self.first_connection_dies and not is_cdn and not self.own_connections:
            session.invoke.side_effect = self.dying_connection
        self.opened += [session] * is_cdn
        self.own_connections += not is_cdn
        await asyncio.sleep(0)
        return session

    def hashes(self, offset):
        starts = range(offset, len(self.payload), HASHED)[: self.hashes_at_once]
        return [
            raw.types.FileHash(offset=at, limit=HASHED, hash=sha256(self.payload[at : at + HASHED]).digest())
            for at in starts
        ]

    async def dying_connection(self, query, *, sleep_threshold=0):
        if getattr(query, "offset", None) != 0:
            raise ConnectionError("this connection is gone")
        return await self.own_dc(query)

    async def own_dc(self, query, *, sleep_threshold=0):
        if isinstance(query, raw.functions.upload.ReuploadCdnFile):
            self.reuploads -= 1
            return self.hashes(0)
        if isinstance(query, raw.functions.upload.GetCdnFileHashes):
            return self.hashes(query.offset)
        part = self.payload[query.offset : query.offset + query.limit]
        if query.offset < self.direct * MIB or (self.back_home and self.tokens):
            return raw.types.upload.File(type=raw.types.storage.FileUnknown(), mtime=0, bytes=part)
        self.tokens += 1
        return raw.types.upload.FileCdnRedirect(
            dc_id=203, file_token=b"%d" % self.tokens, encryption_key=KEY, encryption_iv=IV, file_hashes=self.hashes(0)
        )

    async def cdn_dc(self, query, *, sleep_threshold=0):
        if self.reuploads:
            return raw.types.upload.CdnFileReuploadNeeded(request_token=b"request")
        if self.lost_at is not None and query.offset >= self.lost_at and query.file_token == b"1":
            raise FileTokenInvalid
        there = self.payload[: self.ends_at] if int(query.file_token) <= self.ends_for else self.payload
        part = there[query.offset : query.offset + query.limit]
        if not part:
            return raw.types.upload.CdnFile(bytes=b"")
        encrypted = aes.ctr256_encrypt(part, KEY, bytearray(IV[:-4] + (query.offset // 16).to_bytes(4, "big")))
        if self.change is not None and query.offset <= self.change < query.offset + len(part):
            at = self.change - query.offset
            encrypted = encrypted[:at] + bytes([encrypted[at] ^ 1]) + encrypted[at + 1 :]
        return raw.types.upload.CdnFile(bytes=encrypted)

    async def download(self, *, size_known=True):
        file_id = FileId(file_type=FileType.DOCUMENT, dc_id=2, media_id=1, access_hash=1, file_reference=b"ref")
        got = b""
        async for part in self.get_file(file_id, len(self.payload) if size_known else 0):
            got += part
        return got


def content(size):
    return (bytes(range(251)) * (size // 251 + 1))[:size]


@pytest.mark.parametrize("size_known", [True, False])
@pytest.mark.parametrize("size", [10, 2 * MIB, 3 * MIB + 50_001])
@pytest.mark.parametrize(
    "conditions",
    [
        pytest.param({}, id="as-usual"),
        pytest.param({"hashes_at_once": 3}, id="hashes-in-small-answers"),
        pytest.param({"reuploads": 2}, id="the-cdn-dc-has-to-get-it-first"),
        pytest.param({"lost_at": 0}, id="token-refused-at-once"),
        pytest.param({"lost_at": MIB}, id="token-expires-on-the-way"),
        pytest.param({"lost_at": MIB, "back_home": True}, id="its-own-dc-sends-the-rest"),
        pytest.param({"direct": 1}, id="only-later-parts-are-on-the-cdn-dc"),
    ],
)
async def test_a_file_from_a_cdn_dc_arrives_whole(conditions, size, size_known) -> None:
    network = Network(content(size), **conditions)

    assert await network.download(size_known=size_known) == network.payload
    assert all(session.stop.await_count == 1 for session in network.opened)
    assert len(network.opened) == (size > network.direct * MIB)
    assert not network.get_file_semaphore.locked()


@pytest.mark.parametrize("ends_at", [0, HASHED, HASHED + 1, MIB, 3 * MIB])
async def test_a_file_that_ends_too_early_on_the_cdn_dc_is_asked_for_again(ends_at) -> None:
    network = Network(content(3 * MIB + 1), ends_at=ends_at)

    assert await network.download() == network.payload


@pytest.mark.parametrize(
    ("direct", "own_connections", "first_connection_dies"), [(0, 1, False), (1, 4, False), (1, 4, True)]
)
async def test_a_big_file_opens_more_connections_only_to_the_dc_that_sends_it(
    monkeypatch, direct, own_connections, first_connection_dies
) -> None:
    monkeypatch.setattr("pyrogram.client.BIG_FILE_DOWNLOAD_MULTI_SESSION_MIN_BYTES", 2 * MIB)
    network = Network(content(4 * MIB + 7), direct=direct, first_connection_dies=first_connection_dies)
    network.big_file_download_sessions = 4

    assert await network.download() == network.payload
    assert (network.own_connections, len(network.opened)) == (own_connections, 1)


@pytest.mark.parametrize(
    ("conditions", "error"),
    [
        pytest.param({"change": MIB + HASHED + 5}, CDNFileHashMismatch, id="a-changed-byte"),
        pytest.param({"hashes_at_once": 0}, CDNFileHashMismatch, id="no-hash-to-compare-with"),
        pytest.param({"reuploads": 1000}, VolumeLocNotFound, id="the-cdn-dc-never-has-it"),
        pytest.param({"ends_at": MIB, "ends_for": 1000}, VolumeLocNotFound, id="the-cdn-dc-never-has-all-of-it"),
    ],
)
async def test_a_part_that_cannot_be_trusted_or_had_ends_the_download(conditions, error) -> None:
    network = Network(content(2 * MIB), **conditions)

    with pytest.raises(error):
        await asyncio.wait_for(network.download(), 5)

    assert [session.stop.await_count for session in network.opened] == [1]


async def test_a_cdn_dc_gets_new_keys_a_known_address_and_no_authorization(monkeypatch) -> None:
    monkeypatch.setattr(rsa, "server_public_keys", {})
    sent = []

    async def answer(query, *_args, **_kwargs):
        sent.append(type(query).__name__)
        if isinstance(query, raw.functions.help.GetCdnConfig):
            return raw.types.CdnConfig(public_keys=[raw.types.CdnPublicKey(dc_id=203, public_key=CDN_203_PEM)])
        # The config of an account names no CDN DC, not even when files are redirected there.
        return SimpleNamespace(this_dc=2, dc_options=[raw.types.DcOption(id=2, ip_address="127.0.0.1", port=443)])

    exchange = Mock(return_value=Mock(create=AsyncMock(return_value=b"key"), connection=None))
    session = Mock(return_value=Mock(start=AsyncMock(), invoke=AsyncMock(side_effect=answer), server_address="", port=1))
    monkeypatch.setattr("pyrogram.client.Auth", exchange)
    monkeypatch.setattr("pyrogram.client.Session", session)
    client = Client("cdn", api_id=1, api_hash="", in_memory=True)
    await client.storage.open()
    await client.storage.dc_id(2)
    await client.storage.test_mode(False)
    monkeypatch.setattr(client, "invoke", answer)

    await client.get_session(203, is_cdn=True, temporary=True)

    assert exchange.call_args.args[1:4] == (203, "91.105.192.100", 443)
    assert exchange.call_args.kwargs["is_cdn"] is True
    assert list(rsa.server_public_keys) == [CDN_203_FINGERPRINT]
    assert not [name for name in sent if "Authorization" in name]


async def test_a_cdn_dc_can_open_every_key_request(monkeypatch) -> None:
    # https://core.telegram.org/mtproto/auth_key (step 4.1), read from the side of the server.
    key = rsa.PublicKey(m=SERVER_P * SERVER_Q, e=65537)
    private_exponent = pow(key.e, -1, (SERVER_P - 1) * (SERVER_Q - 1))
    monkeypatch.setattr(rsa, "server_public_keys", {key.fingerprint: key})
    p, q = 1229739323, 1402015859
    connection = AsyncMock()
    client = Mock(server_time=1700000000.0)
    client.connection_factory.return_value = connection
    opened = []

    def receive() -> bytes:
        request = Auth.unpack(BytesIO(connection.send.await_args.args[0]))
        if isinstance(request, raw.functions.ReqPqMulti):
            answer = raw.types.ResPQ(
                nonce=request.nonce,
                server_nonce=1,
                pq=(p * q).to_bytes(8, "big"),
                server_public_key_fingerprints=[key.fingerprint],
            )
            return Auth.pack(answer, client.server_time)
        block = pow(int.from_bytes(request.encrypted_data, "big"), private_exponent, key.m).to_bytes(256, "big")
        temp_key = bytes(a ^ b for a, b in zip(block[:32], sha256(block[32:]).digest(), strict=True))
        data_with_hash = aes.ige256_decrypt(block[32:], temp_key, bytes(32))
        data = data_with_hash[:192][::-1]
        assert data_with_hash[192:] == sha256(temp_key + data).digest()
        opened.append(TLObject.read(BytesIO(data)))
        raise ConnectionError("the server has read the request")

    connection.recv.side_effect = receive

    for _ in range(20):
        exchange = Auth(client, 203, "127.0.0.1", 443, False, is_cdn=True)
        exchange.MAX_RETRIES = 0
        with pytest.raises(ConnectionError, match="the server has read the request"):
            await exchange.create()

    assert {type(inner) for inner in opened} == {raw.types.PQInnerDataDc}
    assert {(inner.dc, inner.server_nonce, inner.p, inner.q) for inner in opened} == {
        (203, 1, p.to_bytes(4, "big"), q.to_bytes(4, "big"))
    }
