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

"""Reading a file that its own DC hands to a CDN DC: https://core.telegram.org/cdn"""

from __future__ import annotations as _annotations

import asyncio
import logging
from hashlib import sha256
from typing import TYPE_CHECKING, Any

from pyrogram import raw
from pyrogram.crypto import aes
from pyrogram.errors import (
    CDNFileHashMismatch,
    FileTokenInvalid,
    RequestTokenInvalid,
    VolumeLocNotFound,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    import pyrogram
    from pyrogram.raw.core import TLObject
    from pyrogram.session import Session

    # Sends a request to the file's own DC, over a connection that is known to work.
    Ask = Callable[[TLObject], Awaitable[Any]]

log = logging.getLogger(__name__)

# How often one part may ask for a new token, or make the CDN DC fetch the file, before it fails.
MAX_TRIES = 3


class CdnFile:
    """The parts of one file, read from the CDN DC that the file's own DC names.

    A CDN DC is not trusted: it gets no authorization, and every part it sends is compared
    with a hash that comes from the file's own DC.
    """

    def __init__(self, client: pyrogram.Client, file_size: int) -> None:
        self._client = client
        self._file_size = file_size  # 0 when nobody has told it.
        self._redirect: raw.types.upload.FileCdnRedirect | None = None
        self._hashes: dict[int, raw.types.FileHash] = {}
        self._opening = asyncio.Lock()
        self.sessions: dict[int, Session] = {}

    async def fetch(self, ask: Ask, query: raw.functions.upload.GetFile) -> raw.types.upload.File:
        """Return one part of the file, whether `ask` brings it or a redirect to a CDN DC."""
        for tries_left in reversed(range(MAX_TRIES)):
            redirect = self._redirect

            if redirect is None:
                redirect = await ask(query)

                if not isinstance(redirect, raw.types.upload.FileCdnRedirect):
                    return redirect

                self._redirect = redirect
                self._keep(redirect.file_hashes)

            try:
                part = await self._read(ask, redirect, query.offset, query.limit)
            except (FileTokenInvalid, RequestTokenInvalid, VolumeLocNotFound) as error:
                # The token expired or the CDN DC lost the file. Neither is the end of the file.
                #  https://core.telegram.org/cdn#possible-errors-and-their-meanings
                log.warning(
                    "CDN read failed dc=%s offset=%s error=%s action=%s",
                    redirect.dc_id,
                    query.offset,
                    type(error).__name__,
                    "ask_file_dc_again" if tries_left else "fail",
                )

                if self._redirect is redirect:
                    self._redirect = None

                if not tries_left:
                    raise
            else:
                return raw.types.upload.File(
                    type=raw.types.storage.FileUnknown(), mtime=0, bytes=part
                )

    async def close(self) -> None:
        results = await asyncio.gather(
            *(session.stop() for session in self.sessions.values()), return_exceptions=True
        )

        for result in results:
            if isinstance(result, BaseException):
                raise result

    def _keep(self, hashes: Iterable[raw.types.FileHash]) -> None:
        self._hashes.update((file_hash.offset, file_hash) for file_hash in hashes)

    async def _open(self, dc_id: int) -> Session:
        async with self._opening:
            if dc_id not in self.sessions:
                self.sessions[dc_id] = await self._client.get_session(
                    dc_id, is_cdn=True, temporary=True
                )

            return self.sessions[dc_id]

    async def _read(
        self, ask: Ask, redirect: raw.types.upload.FileCdnRedirect, offset: int, limit: int
    ) -> bytes:
        session = await self._open(redirect.dc_id)

        for _ in range(MAX_TRIES):
            answer = await session.invoke(
                raw.functions.upload.GetCdnFile(
                    file_token=redirect.file_token, offset=offset, limit=limit
                ),
                sleep_threshold=30,
            )

            if isinstance(answer, raw.types.upload.CdnFile):
                break

            self._keep(
                await ask(
                    raw.functions.upload.ReuploadCdnFile(
                        file_token=redirect.file_token, request_token=answer.request_token
                    )
                )
            )
        else:
            raise VolumeLocNotFound

        if len(answer.bytes) < min(limit, self._file_size - offset):
            raise VolumeLocNotFound  # The file goes on: the CDN DC does not have all of it.

        if not answer.bytes:  # The end of a file whose last part was a full one.
            return b""

        # https://core.telegram.org/cdn#decrypting-files
        part = await asyncio.get_running_loop().run_in_executor(
            self._client.executor,
            aes.ctr256_decrypt,
            answer.bytes,
            redirect.encryption_key,
            bytearray(redirect.encryption_iv[:-4] + (offset // 16).to_bytes(4, "big")),
        )
        await self._check(ask, redirect, offset, part)

        return part

    async def _check(
        self, ask: Ask, redirect: raw.types.upload.FileCdnRedirect, offset: int, part: bytes
    ) -> None:
        # https://core.telegram.org/cdn#verifying-files
        done = 0

        while done < len(part):
            if offset + done not in self._hashes:
                self._keep(
                    await ask(
                        raw.functions.upload.GetCdnFileHashes(
                            file_token=redirect.file_token, offset=offset + done
                        )
                    )
                )

            known = self._hashes.get(offset + done)
            CDNFileHashMismatch.check(
                known is not None
                and known.limit > 0
                and known.hash == sha256(part[done : done + known.limit]).digest(),
                "the CDN part matches the hash of the file's own DC",
            )
            done += known.limit
