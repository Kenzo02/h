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
import io
import logging
import math
import os
from hashlib import md5
from typing import TYPE_CHECKING, BinaryIO, overload

import pyrogram
from pyrogram import raw
from pyrogram.errors import FloodPremiumWait, FloodWait
from pyrogram.session.session import Session, SessionCleanupError, _finish_cleanup

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, Callable

    from pyrogram._typing import PathType

log = logging.getLogger(__name__)
BIG_FILE_MULTI_SESSION_MIN_BYTES = 16 * 1024 * 1024
MAX_BIG_FILE_UPLOAD_SESSIONS = 4


class SaveFile:
    # The three shapes below are what the body already does, so a caller storing the result
    #  into a required `InputFile` field is not asked to handle a `None` the arguments it
    #  passed cannot produce.
    #
    # Each repeats the implementation's `self`: a bare one reads as `SaveFile`, which is
    #  wider than `Client`, and an overload the implementation does not accept is an error.
    @overload
    async def save_file(
        self: pyrogram.Client,
        path: None,
        file_id: int | None = None,
        file_part: int = 0,
        progress: Callable | None = None,
        progress_args: tuple = (),
    ) -> None: ...

    @overload
    async def save_file(
        self: pyrogram.Client,
        path: raw.types.InputFile | raw.types.InputFileBig,
        file_id: int | None = None,
        file_part: int = 0,
        progress: Callable | None = None,
        progress_args: tuple = (),
    ) -> raw.types.InputFile | raw.types.InputFileBig: ...

    @overload
    async def save_file(
        self: pyrogram.Client,
        path: PathType | BinaryIO,
        file_id: int,
        file_part: int = 0,
        progress: Callable | None = None,
        progress_args: tuple = (),
    ) -> None: ...

    @overload
    async def save_file(
        self: pyrogram.Client,
        path: PathType | BinaryIO,
        file_id: None = None,
        file_part: int = 0,
        progress: Callable | None = None,
        progress_args: tuple = (),
    ) -> raw.types.InputFile | raw.types.InputFileBig: ...

    async def save_file(
        self: pyrogram.Client,
        path: PathType | BinaryIO | raw.types.InputFile | raw.types.InputFileBig | None,
        file_id: int | None = None,
        file_part: int = 0,
        progress: Callable | None = None,
        progress_args: tuple = (),
    ) -> raw.types.InputFile | raw.types.InputFileBig | None:
        """Upload a file onto Telegram servers, without actually sending the message to anyone.
        Useful whenever an InputFile type is required.

        .. note::

            This is a utility method intended to be used **only** when working with raw
            :obj:`functions <pyrogram.raw.functions>` (i.e: a Telegram API method you wish to use which is not
            available yet in the Client class as an easy-to-use method).

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            path (``str`` | ``os.PathLike`` | ``BinaryIO``):
                The path of the file you want to upload that exists on your local machine or a binary file-like object
                with its attribute ".name" set for in-memory uploads.

            file_id (``int``, *optional*):
                In case a file part expired, pass the file_id and the file_part to retry uploading that specific chunk.

            file_part (``int``, *optional*):
                In case a file part expired, pass the file_id and the file_part to retry uploading that specific chunk.

            progress (``Callable``, *optional*):
                Pass a callback function to view the file transmission progress.
                The function must take *(current, total)* as positional arguments (look at Other Parameters below for a
                detailed description) and will be called back each time a new file chunk has been successfully
                transmitted.

            progress_args (``tuple``, *optional*):
                Extra custom arguments for the progress callback function.
                You can pass anything you need to be available in the progress callback scope; for example, a Message
                object or a Client instance in order to edit the message with the updated progress status.

        Other Parameters:
            current (``int``):
                The amount of bytes transmitted so far.

            total (``int``):
                The total size of the file.

            *args (``tuple``, *optional*):
                Extra custom arguments as defined in the ``progress_args`` parameter.
                You can either keep ``*args`` or add every single extra argument in your function signature.

        Returns:
            ``InputFile`` | ``None``: On success, the uploaded file is returned in form of an InputFile object. In case
            *path* is None, and in case *file_id* is given so that a single missing part is uploaded instead of the
            whole file, None is returned. A failed upload raises.

        Raises:
            RPCError: In case of a Telegram RPC error, including one that happened while a part was being sent.
        """
        # If the given path is already an InputFile (or InputFileBig) instance, nothing needs to be uploaded.
        # Simply return it so that callers can reuse previously-uploaded files transparently.
        if isinstance(path, (raw.types.InputFile, raw.types.InputFileBig)):
            return path

        async with self.save_file_semaphore:
            if path is None:
                return None

            if isinstance(path, (str, os.PathLike)):
                fp = open(path, "rb")
                owns_file = True
            elif isinstance(path, io.IOBase):
                fp = path
                owns_file = False
            else:
                raise ValueError(
                    "Invalid file. Expected a file path as string or a binary (not text) file pointer"
                )

            try:
                file_name = getattr(fp, "name", "file.jpg")

                fp.seek(0, os.SEEK_END)
                file_size = fp.tell()
                fp.seek(0)

                return await self._save_file_impl(
                    fp=fp,
                    chunks=None,
                    file_size=file_size,
                    file_name=file_name,
                    file_id=file_id,
                    file_part=file_part,
                    progress=progress,
                    progress_args=progress_args,
                )
            finally:
                if owns_file:
                    fp.close()

    async def save_file_stream(
        self: pyrogram.Client,
        chunks: AsyncIterable[bytes],
        *,
        file_size: int,
        file_name: str = "file.bin",
        progress: Callable | None = None,
        progress_args: tuple = (),
        semaphore_timeout: float | None = None,
    ) -> raw.types.InputFile | raw.types.InputFileBig:
        """Upload a file onto Telegram servers from an async stream of chunks.

        The declared ``file_size`` must match the exact number of bytes yielded by ``chunks``.
        Uses the same multi-session upload engine, failover, FloodWait pacing, and
        ``SessionCleanupError`` custody as :meth:`~pyrogram.Client.save_file`.
        """
        if not isinstance(file_size, int) or isinstance(file_size, bool) or file_size <= 0:
            raise ValueError("File size equals to 0 B")

        stream_semaphore = getattr(self, "_stream_upload_semaphore", None)
        if stream_semaphore is None:
            stream_semaphore = asyncio.Semaphore(1)
            self._stream_upload_semaphore = stream_semaphore

        async def _acquire_with_timeout(sem: asyncio.Semaphore, timeout: float | None) -> None:
            if timeout is None:
                await sem.acquire()
                return
            acquire_task = asyncio.create_task(sem.acquire())
            try:
                await asyncio.wait_for(asyncio.shield(acquire_task), timeout=timeout)
            except BaseException:
                if not acquire_task.done():
                    acquire_task.cancel()
                try:
                    await acquire_task
                    # Permit acquired on the same tick as timeout/cancellation; release immediately.
                    sem.release()
                except BaseException:
                    pass
                raise

        # Cap overlapped streams to 1 per account without starving concurrent
        # ordinary save_file() uploads (photos, thumbnails, other tasks).
        # Still yield cleanly if an ordinary save_file() is already holding the slot.
        await _acquire_with_timeout(stream_semaphore, semaphore_timeout)
        try:
            if self.save_file_semaphore.locked():
                await _acquire_with_timeout(self.save_file_semaphore, semaphore_timeout)
                self.save_file_semaphore.release()

            result = await self._save_file_impl(
                fp=None,
                chunks=chunks,
                file_size=file_size,
                file_name=file_name or "file.bin",
                file_id=None,
                file_part=0,
                progress=progress,
                progress_args=progress_args,
            )
            assert result is not None
            return result
        finally:
            stream_semaphore.release()

    async def _save_file_impl(
        self: pyrogram.Client,
        *,
        fp: BinaryIO | None,
        chunks: AsyncIterable[bytes] | None,
        file_size: int,
        file_name: str,
        file_id: int | None,
        file_part: int,
        progress: Callable | None,
        progress_args: tuple,
    ) -> raw.types.InputFile | raw.types.InputFileBig | None:
        is_stream = fp is None
        fallback_session = None
        fallback_attempted = False
        fallback_lock = asyncio.Lock()
        extra_sessions: list = []
        dead_sessions: set = set()
        loop = asyncio.get_running_loop()
        last_progress = loop.time()
        flood_wait_until = last_progress
        progress_event = asyncio.Event()
        in_flight_parts = 0
        finished = False

        def _select_live_session_locked(preferred):
            if preferred is session:
                if fallback_session is not None and fallback_session not in dead_sessions:
                    return fallback_session
                if session not in dead_sessions:
                    return session
            elif preferred not in dead_sessions:
                return preferred
            elif fallback_session is not None and fallback_session not in dead_sessions:
                return fallback_session
            elif session not in dead_sessions:
                return session
            for candidate in extra_sessions:
                if candidate not in dead_sessions:
                    return candidate
            return None

        async def worker(assigned_session):
            nonlocal fallback_session, fallback_attempted, last_progress, flood_wait_until, in_flight_parts
            worker_waited_until = 0.0
            while not finished:
                data = await queue.get()

                if data is None:
                    return

                if is_stream:
                    in_flight_parts += 1
                    if in_flight_parts == 1:
                        last_progress = loop.time()
                        progress_event.set()
                try:
                    async with fallback_lock:
                        part_session = _select_live_session_locked(assigned_session)
                        if part_session is None:
                            raise ConnectionError("All upload sessions failed")
                    while not finished:
                        target_wait_until = flood_wait_until
                        if target_wait_until > worker_waited_until:
                            wait_remaining = target_wait_until - loop.time()
                            worker_waited_until = target_wait_until
                            if wait_remaining > 0:
                                await asyncio.sleep(wait_remaining)
                                if finished:
                                    return
                        try:
                            # Upload parts are hidden and addressed by `file_id` and part index.
                            # Keep native retries local, without replaying any publication helper.
                            # Allow brief reconnect recovery on multi-session big-file uploads so
                            # a single transient EOF during ramp-up never permanently retires a pool.
                            if extra_sessions and isinstance(part_session, Session):
                                await part_session.invoke(
                                    data, retries=3, sleep_threshold=0, retry_delay=0.3
                                )
                            else:
                                await part_session.invoke(
                                    data, retries=1, sleep_threshold=0, retry_delay=0
                                )
                            last_progress = loop.time()
                            progress_event.set()
                            break
                        except (FloodWait, FloodPremiumWait) as e:
                            seconds = e.seconds
                            if seconds is None:
                                raise
                            log.warning(
                                f"[{self.name}] Waiting for {seconds} seconds before continuing "
                                f"(required by {type(data).__name__} in save_file worker)"
                            )
                            target_until = loop.time() + seconds
                            flood_wait_until = max(flood_wait_until, target_until)
                            worker_waited_until = max(worker_waited_until, flood_wait_until)
                            progress_event.set()
                            await asyncio.sleep(seconds)
                        except (ConnectionError, TimeoutError):
                            async with fallback_lock:
                                dead_sessions.add(part_session)
                                if part_session is session and not fallback_attempted:
                                    fallback_attempted = True
                                    fallback_session = await self._get_upload_fallback_session(
                                        dc_id, session
                                    )
                                replacement = _select_live_session_locked(session)
                                if replacement is None:
                                    raise
                                part_session = replacement
                        except Exception as e:
                            log.exception(e)
                            raise
                finally:
                    if is_stream:
                        in_flight_parts -= 1
                        if in_flight_parts == 0:
                            progress_event.set()

        part_size = 512 * 1024

        if file_size == 0:
            raise ValueError("File size equals to 0 B")

        if self.me and self.me.is_premium:
            file_size_limit_mib = 4000
        else:
            file_size_limit_mib = 2000

        if file_size > file_size_limit_mib * 1024 * 1024:
            raise ValueError(f"Can't upload files bigger than {file_size_limit_mib} MiB")

        file_total_parts = int(math.ceil(file_size / part_size))
        is_big = file_size > 10 * 1024 * 1024
        is_missing_part = file_id is not None
        small_workers = max(1, min(4, int(getattr(self, "small_file_upload_workers", 1))))
        big_workers_per_session = 4
        if is_big and not is_missing_part:
            try:
                big_workers_per_session = max(
                    4, min(8, int(getattr(self, "big_file_upload_workers_per_session", 4)))
                )
            except (TypeError, ValueError):
                big_workers_per_session = 4
        workers_count = (
            1
            if is_missing_part
            else (
                big_workers_per_session
                if is_big
                else min(small_workers, max(1, file_total_parts))
            )
        )
        file_id = file_id or self.rnd_id()
        md5_sum = md5() if not is_big and not is_missing_part else None
        md5_checksum = ""
        dc_id = await self.storage.dc_id()

        session = await self.get_session(dc_id, is_media=True)
        try:
            configured_sessions = max(
                1,
                min(
                    MAX_BIG_FILE_UPLOAD_SESSIONS,
                    int(getattr(self, "big_file_upload_sessions", 1)),
                ),
            )
        except (TypeError, ValueError):
            configured_sessions = 1
        if (
            is_big
            and not is_missing_part
            and file_size >= BIG_FILE_MULTI_SESSION_MIN_BYTES
            and configured_sessions > 1
        ):
            primary_ep = (
                (session.server_address, session.port)
                if getattr(session, "server_address", None) and getattr(session, "port", None)
                else None
            )
            diverse_getter = getattr(self, "_get_diverse_media_endpoints", None)
            extra_endpoints = (
                await diverse_getter(
                    dc_id,
                    primary_ep,
                    configured_sessions - 1,
                    max_prod=2,
                    prefer_prod_offset=1,
                )
                if callable(diverse_getter)
                else []
            )

            async def _open_extra_session(endpoint: tuple[str, int] | None) -> None:
                open_kwargs = {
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
                open_results = await asyncio.gather(*opener_tasks, return_exceptions=True)
            except BaseException:
                for task in opener_tasks:
                    if not task.done():
                        task.cancel()

                async def _cleanup_openers() -> None:
                    results = await asyncio.gather(*opener_tasks, return_exceptions=True)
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
                            cleanup_err is None or isinstance(err, SessionCleanupError)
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
                        "[%s] Optional big-file upload session failed to start (%s); "
                        "continuing with %d session(s)",
                        self.name,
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

                await _finish_cleanup(_cleanup_opened_on_err(), preserve_failure=True)
                if cleanup_failure is not None:
                    raise cleanup_failure
                assert fatal_open_err is not None
                raise fatal_open_err

        active_sessions = [session, *extra_sessions]
        queue = asyncio.Queue(len(active_sessions))
        last_progress = loop.time()
        workers = [
            asyncio.create_task(worker(upload_session))
            for upload_session in active_sessions
            for _ in range(workers_count)
        ]
        callback_future = None

        async def _emit_part(chunk: bytes) -> bool:
            nonlocal file_part, callback_future
            if is_big:
                rpc = raw.functions.upload.SaveBigFilePart(
                    file_id=file_id,
                    file_part=file_part,
                    file_total_parts=file_total_parts,
                    bytes=chunk,
                )
            else:
                rpc = raw.functions.upload.SaveFilePart(
                    file_id=file_id, file_part=file_part, bytes=chunk
                )

            await queue.put(rpc)
            if finished:
                return False

            if is_missing_part:
                return False

            if md5_sum is not None:
                md5_sum.update(chunk)

            file_part += 1

            if progress:
                func = functools.partial(
                    progress,
                    min(file_part * part_size, file_size),
                    file_size,
                    *progress_args,
                )

                if inspect.iscoroutinefunction(progress):
                    await func()
                else:
                    callback_future = asyncio.get_running_loop().run_in_executor(
                        self.executor, func
                    )
                    # Cancelling the producer cannot stop a running executor callback.
                    # Retain the future for the upload owner's final drain.
                    await asyncio.shield(callback_future)
            return True

        async def produce() -> None:
            nonlocal md5_checksum

            if fp is not None:
                fp.seek(part_size * file_part)

                while not finished:
                    chunk = fp.read(part_size)

                    if not chunk:
                        if md5_sum is not None:
                            md5_checksum = "".join(
                                [hex(i)[2:].zfill(2) for i in md5_sum.digest()]
                            )
                        break

                    if not await _emit_part(chunk):
                        if is_missing_part:
                            break
                        return
            else:
                assert chunks is not None
                total_streamed = 0
                buf = bytearray()
                async for raw_chunk in chunks:
                    if finished:
                        return
                    if not isinstance(raw_chunk, (bytes, bytearray, memoryview)):
                        raise TypeError(
                            f"Expected bytes-like chunk in save_file_stream, got {type(raw_chunk).__name__}"
                        )
                    if not raw_chunk:
                        continue
                    total_streamed += len(raw_chunk)
                    if total_streamed > file_size:
                        raise ValueError(
                            f"Streamed bytes ({total_streamed}) exceeded declared file_size ({file_size})"
                        )
                    if not buf and len(raw_chunk) >= part_size:
                        data_bytes = (
                            raw_chunk if isinstance(raw_chunk, bytes) else bytes(raw_chunk)
                        )
                        pos = 0
                        end = len(data_bytes)
                        while end - pos >= part_size:
                            if not await _emit_part(data_bytes[pos : pos + part_size]):
                                return
                            pos += part_size
                        if pos < end:
                            buf.extend(data_bytes[pos:])
                    else:
                        buf.extend(raw_chunk)
                        while len(buf) >= part_size:
                            part = bytes(buf[:part_size])
                            del buf[:part_size]
                            if not await _emit_part(part):
                                return
                if finished:
                    return
                if buf:
                    if not await _emit_part(bytes(buf)):
                        return
                    buf.clear()
                if total_streamed != file_size or file_part != file_total_parts:
                    raise ValueError(
                        f"Streamed byte count mismatch: got {total_streamed} bytes ({file_part} parts), "
                        f"expected {file_size} bytes ({file_total_parts} parts)"
                    )
                if md5_sum is not None:
                    md5_checksum = "".join(
                        [hex(i)[2:].zfill(2) for i in md5_sum.digest()]
                    )

            for _ in workers:
                await queue.put(None)

        async def watch_progress():
            while not finished:
                progress_event.clear()
                if is_stream and in_flight_parts == 0:
                    await progress_event.wait()
                    continue
                remaining = (
                    max(last_progress, flood_wait_until)
                    + self.UPLOAD_STALL_TIMEOUT
                    - loop.time()
                )
                if remaining <= 0:
                    msg = "Upload stalled without acknowledged progress"
                    raise TimeoutError(msg)
                try:
                    await asyncio.wait_for(progress_event.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    # Re-read the deadline if another worker extended a provider wait.
                    continue

        producer = asyncio.create_task(produce())
        tasks = [producer, *workers]
        group = asyncio.gather(*tasks)
        watchdog = asyncio.create_task(watch_progress())
        try:
            # Observe failures even while `produce()` is blocked on `queue.put()`.
            # The owner cancels once; repeated cancellation must not interrupt drain.
            done, _ = await asyncio.wait(
                (group, watchdog), return_when=asyncio.FIRST_COMPLETED
            )
            if group in done:
                await group
            else:
                await watchdog
        finally:
            # Also retires `wait_for()` if it consumed a concurrent cancellation.
            finished = True
            progress_event.set()
            tasks.append(watchdog)
            for task in tasks:
                if not task.done():
                    task.cancel()

            async def cleanup():
                results = await asyncio.gather(*tasks, return_exceptions=True)
                await asyncio.gather(group, return_exceptions=True)
                if callback_future is not None:
                    await asyncio.gather(callback_future, return_exceptions=True)
                sessions_to_stop = list(extra_sessions)
                if fallback_session is not None:
                    sessions_to_stop.append(fallback_session)
                stop_results = (
                    await asyncio.gather(
                        *(sess.stop() for sess in sessions_to_stop),
                        return_exceptions=True,
                    )
                    if sessions_to_stop
                    else []
                )
                cleanup_err: BaseException | None = None
                for err in stop_results:
                    if isinstance(err, BaseException) and (
                        cleanup_err is None or isinstance(err, SessionCleanupError)
                    ):
                        cleanup_err = err
                for result in results:
                    if isinstance(result, SessionCleanupError):
                        raise result
                if cleanup_err is not None:
                    raise cleanup_err

            await _finish_cleanup(cleanup(), preserve_failure=True)

        if is_missing_part:
            return None

        if is_big:
            return raw.types.InputFileBig(id=file_id, parts=file_total_parts, name=file_name)

        return raw.types.InputFile(
            id=file_id, parts=file_total_parts, name=file_name, md5_checksum=md5_checksum
        )
