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
from typing import Any


class Result:
    """A request's outcome survives removal from the session during shutdown."""

    __slots__ = ("value", "event", "exception")

    def __init__(self) -> None:
        self.value: Any = None
        self.event = asyncio.Event()
        self.exception: Exception | None = None


class PendingRequests(dict[int, Result]):
    """Keep the fork's Result contract and resolve each request at most once."""

    def add(self, msg_id: int, result: Result | None = None) -> Result:
        if result is None:
            result = Result()
        self[msg_id] = result
        return result

    def resolve(self, msg_id: int, *, answer: Any) -> None:
        result = self.get(msg_id)
        if result is not None and not result.event.is_set():
            result.value = answer
            result.event.set()

    def fail_all(self, error_type: type[Exception], *, message: str) -> None:
        for result in self.values():
            if not result.event.is_set():
                result.exception = error_type(message)
                result.event.set()
        self.clear()

    @staticmethod
    async def wait(result: Result, *, timeout: float) -> Any:
        # wait_for can consume caller cancellation racing an answer on Python 3.10.
        waiter = asyncio.create_task(result.event.wait())
        try:
            await asyncio.wait((waiter,), timeout=timeout)
        finally:
            if not waiter.done():
                waiter.cancel()
                await asyncio.gather(waiter, return_exceptions=True)
        if result.exception is not None:
            raise result.exception
        if not result.event.is_set():
            raise TimeoutError("Request timed out")
        return result.value

    def discard(self, msg_id: int, *, result: Result) -> None:
        # Stop may already have cleared this entry; never remove another owner.
        if self.get(msg_id) is result:
            del self[msg_id]
