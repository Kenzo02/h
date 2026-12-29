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

import logging

import pyrogram
from pyrogram import raw
from pyrogram.session.session import SessionCleanupError, SessionState, _finish_cleanup

log = logging.getLogger(__name__)


class Terminate:
    async def terminate(self: pyrogram.Client, clear_handlers: bool = True):
        """Terminate the client by shutting down workers.

        This method does the opposite of :meth:`~pyrogram.Client.initialize`.
        It will stop the dispatcher and shut down updates and download workers.

        Parameters:
            clear_handlers (``bool``, *optional*):
                Clear the already existing handlers on restart the client.
                Default to True.

        Raises:
            ConnectionError: In case you try to terminate a client that is already terminated.
        """
        if not self.is_initialized:
            raise ConnectionError("Client is already terminated")

        if self.takeout_id:
            await self.invoke(raw.functions.account.FinishTakeoutSession())
            log.info("Takeout session %s finished", self.takeout_id)

        await _finish_cleanup(self._terminate_resources(clear_handlers=clear_handlers))

    async def _terminate_resources(self: pyrogram.Client, clear_handlers: bool = True):
        # Also owns rollback before initialize has committed is_initialized.
        failures = []
        if self._storage_saver_task is not None:
            self._storage_saver_task.cancel()
            await asyncio.wait([self._storage_saver_task])
            self._storage_saver_task = None

        if self.is_initialized:
            try:
                await self.storage.save()
            except (Exception, asyncio.CancelledError) as error:
                failures.append(("storage-save", error))

        try:
            await self.dispatcher.stop(clear_handlers=clear_handlers)
        except SessionCleanupError as error:
            failures.extend((f"dispatcher-{phase}", cause) for phase, cause in error.failures)
        failures.extend(await self._stop_auxiliary_sessions())

        self.updates_watchdog_event.set()
        if self.updates_watchdog_task is not None:
            self.updates_watchdog_task.cancel()
            try:
                await self.updates_watchdog_task
            except asyncio.CancelledError:
                self.updates_watchdog_task = None
            except Exception as error:
                failures.append(("watchdog", error))
            else:
                self.updates_watchdog_task = None
        self.updates_watchdog_event.clear()
        self.is_initialized = False
        if failures:
            raise SessionCleanupError(failures)

    async def _stop_auxiliary_sessions(self: pyrogram.Client, only_active: bool = False):
        failures = []
        # Preserve the established media -> auxiliary -> watchdog ordering, but
        # a rejected close must not strand independent sessions. Keep failed
        # resources (and any originating worker) reachable for diagnostics.
        for kind, sessions in (("media", self.media_sessions), ("auxiliary", self.sessions)):
            for dc_id, session in list(sessions.items()):
                if only_active and session.state in (
                    SessionState.STOPPED,
                    SessionState.STOP_FAILED,
                ):
                    continue
                try:
                    await session.stop()
                except SessionCleanupError as error:
                    failures.extend(
                        (f"{kind}-{dc_id}-{phase}", cause) for phase, cause in error.failures
                    )
                except (Exception, asyncio.CancelledError) as error:
                    failures.append((f"{kind}-{dc_id}", error))
                else:
                    if sessions.get(dc_id) is session and not session._has_live_workers():
                        sessions.pop(dc_id, None)

        return failures
