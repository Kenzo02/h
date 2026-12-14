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

from pathlib import Path

import pytest

from pyrogram.storage import SQLiteStorage, UpdateState


@pytest.mark.asyncio
async def test_sqlite_storage_round_trips_split_update_states():
    storage = SQLiteStorage("update-state", Path("."), in_memory=True)
    await storage.open()

    try:
        initial = UpdateState(0, 10, 20, 30, 40)
        assert await storage.set_update_state(initial) is None
        assert await storage.set_update_state(UpdateState(0, None, 21, None, 41)) is None
        assert await storage.set_update_state([UpdateState(1, 50, None, 60, None)]) is None

        assert await storage.get_update_states(0) == [UpdateState(0, 10, 21, 30, 41)]
        assert await storage.get_update_states([1]) == [UpdateState(1, 50, None, 60, None)]
        assert await storage.get_update_states([]) == []

        assert await storage.delete_update_state([0, 1]) is None

        assert await storage.get_update_states() == []
    finally:
        await storage.close()


@pytest.mark.asyncio
async def test_sqlite_storage_keeps_legacy_update_state_adapter():
    storage = SQLiteStorage("legacy-update-state", Path("."), in_memory=True)
    await storage.open()

    try:
        assert await storage.update_state() == []

        assert await storage.update_state((0, 10, 20, 30, 40)) is None
        assert await storage.update_state((1, 50, None, 10, None)) is None

        assert await storage.update_state() == [
            (1, 50, None, 10, None),
            (0, 10, 20, 30, 40),
        ]

        assert await storage.update_state(1) is None
        assert await storage.update_state() == [(0, 10, 20, 30, 40)]
    finally:
        await storage.close()


@pytest.mark.asyncio
async def test_conn_property_round_trips_the_connection() -> None:
    # self.conn moved from a plain attribute (declared non-Optional via a
    #  `# type:` comment but assigned None in __init__) to a property backed by
    #  self._conn, so open()/close() and every query still have to see the same
    #  connection object through the ordinary self.conn read/write syntax.
    storage = SQLiteStorage("test", Path(), in_memory=True)

    await storage.open()
    assert await storage.is_bot() is None

    await storage.date(0)
    assert await storage.date() == 0

    await storage.close()


def test_conn_raises_before_open() -> None:
    storage = SQLiteStorage("test", Path(), in_memory=True)

    with pytest.raises(RuntimeError):
        _ = storage.conn


@pytest.mark.asyncio
async def test_update_peers_skips_redundant_writes_and_keeps_same_batch_revert() -> None:
    storage = SQLiteStorage("test", Path(), in_memory=True)
    await storage.open()
    try:
        await storage.update_peers([(100, 111, "user", None)])
        assert (await storage.get_peer_by_id(100)).access_hash == 111

        # Counterexample: same peer_id updated twice in one batch where the final
        # entry reverts to the previously cached hash must still persist cleanly.
        await storage.update_peers([(100, 222, "user", None), (100, 111, "user", None)])
        row = storage.conn.execute(
            "SELECT access_hash FROM peers WHERE id = ?", (100,)
        ).fetchone()
        assert row == (111,)

        await storage.update_peers([(100, 333, "user", None)])
        assert (await storage.get_peer_by_id(100)).access_hash == 333
        row = storage.conn.execute(
            "SELECT access_hash FROM peers WHERE id = ?", (100,)
        ).fetchone()
        assert row == (333,)

        # Counterexample (P1): username transferred from peer 202 to previously cached
        # peer 101 must resolve to peer 101 even when peer 101's tuple was unchanged.
        import time as _time

        now_ts = int(_time.time())
        await storage.update_peers([(101, 1001, "user", None), (202, 2002, "user", None)])
        storage.conn.execute(
            "INSERT OR REPLACE INTO peers (id, access_hash, type, phone_number, last_update_on) VALUES (?, ?, ?, ?, ?)",
            (101, 1001, "user", None, now_ts - 120),
        )
        storage.conn.execute(
            "INSERT OR REPLACE INTO peers (id, access_hash, type, phone_number, last_update_on) VALUES (?, ?, ?, ?, ?)",
            (202, 2002, "user", None, now_ts - 60),
        )
        await storage.update_usernames([(202, ["shared_handle"])])
        storage.conn.execute(
            "INSERT OR REPLACE INTO peers (id, access_hash, type, phone_number, last_update_on) VALUES (?, ?, ?, ?, ?)",
            (202, 2002, "user", None, now_ts - 60),
        )
        # Peer 101 acquires @shared_handle with unchanged peer tuple (cache hit on update_peers)
        await storage.update_peers([(101, 1001, "user", None)])
        await storage.update_usernames([(101, ["shared_handle"])])
        resolved = await storage.get_peer_by_username("shared_handle")
        assert resolved.user_id == 101
    finally:
        await storage.close()
