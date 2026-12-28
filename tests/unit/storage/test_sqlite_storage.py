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

import sqlite3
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


@pytest.mark.asyncio
async def test_update_usernames_cache_skips_noop_and_survives_rollback_and_save(tmp_path) -> None:
    """Counterexample for Round-2 pitfall (a): conn.rollback(); await storage.save()
    must never promote or preserve stale cached usernames."""
    storage = SQLiteStorage("uname_rb", tmp_path, in_memory=False, use_wal=True, do_vacuum=False)
    await storage.open()
    try:
        await storage.update_peers([(101, 1001, "user", None), (202, 2002, "user", None)])
        await storage.update_usernames([(101, ["alice"])])
        await storage.save()

        # Steady-state repeat is a pure cache hit: zero SQL writes.
        changes_before = storage.conn.total_changes
        await storage.update_usernames([(101, ["alice"])])
        assert storage.conn.total_changes == changes_before

        # Uncommitted username write followed by direct conn.rollback() + save()
        # MUST invalidate the cache so re-applying writes to SQLite.
        await storage.update_usernames([(202, ["bob"])])
        storage.conn.rollback()
        await storage.save()

        with pytest.raises(KeyError):
            await storage.get_peer_by_username("bob")

        await storage.update_usernames([(202, ["bob"])])
        await storage.save()
        assert (await storage.get_peer_by_username("bob")).user_id == 202

        # Savepoint rollback must also invalidate cache.
        storage.conn.execute("SAVEPOINT sp1")
        await storage.update_usernames([(202, ["bob_v2"])])
        storage.conn.execute("ROLLBACK TO SAVEPOINT sp1")
        storage.conn.execute("RELEASE SAVEPOINT sp1")
        await storage.update_usernames([(202, ["bob_v2"])])
        await storage.save()
        assert (await storage.get_peer_by_username("bob_v2")).user_id == 202

        # Username transfer A -> B -> A and clearing to empty list.
        await storage.update_usernames([(101, ["shared"])])
        await storage.update_usernames([(202, ["shared"])])
        await storage.update_usernames([(101, ["shared"])])
        assert (await storage.get_peer_by_username("shared")).user_id == 101

        await storage.update_usernames([(101, [])])
        with pytest.raises(KeyError):
            await storage.get_peer_by_username("shared")

        # Direct raw SQL mutation on storage.conn followed by update_peers must
        # still invalidate username cache (no total_changes swallowing).
        await storage.update_usernames([(101, ["raw_test"])])
        await storage.save()
        storage.conn.execute("DELETE FROM usernames WHERE id = 101")
        storage.conn.commit()
        await storage.update_peers([(303, 3003, "user", None)])
        await storage.update_usernames([(101, ["raw_test"])])
        assert (await storage.get_peer_by_username("raw_test")).user_id == 101
    finally:
        await storage.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("use_wal", [True, False])
async def test_update_usernames_concurrent_external_write_does_not_adopt_stale_owner(
    tmp_path, monkeypatch, use_wal: bool
) -> None:
    """Counterexample for Round-2 pitfall (b): an external connection committing
    between PRAGMA data_version check and local write lock acquisition must clear
    the cache instead of adopting the newer data_version with a stale owner."""
    import sqlite3

    storage = SQLiteStorage(
        f"uname_ext_{use_wal}", tmp_path, in_memory=False, use_wal=use_wal, do_vacuum=False
    )
    await storage.open()
    ext = sqlite3.connect(str(storage.database), timeout=5.0)
    try:
        await storage.update_peers(
            [(101, 1001, "user", None), (202, 2002, "user", None), (303, 3003, "user", None)]
        )
        await storage.update_usernames([(101, ["alice"])])
        await storage.save()

        # Interleave an external commit stealing 'alice' to peer 303 right after
        # dv_before is read and right before local SQL acquires the write lock.
        injected = {"done": False}
        orig_write = storage._write_usernames_sql

        def race_external_write(entries):
            if not injected["done"]:
                injected["done"] = True
                ext.execute("DELETE FROM usernames WHERE username = 'alice'")
                ext.execute("INSERT INTO usernames (id, username) VALUES (303, 'alice')")
                ext.commit()
            return orig_write(entries)

        monkeypatch.setattr(storage, "_write_usernames_sql", race_external_write)

        # Local update touches peer 202 while external conn simultaneously stole 'alice'.
        await storage.update_usernames([(202, ["bob"])])
        await storage.save()
        assert injected["done"] is True
        # Cache must have been cleared (never adopted dv_after with stale 101->'alice').
        assert 101 not in storage._username_cache
        assert (await storage.get_peer_by_username("alice")).user_id == 303

        # Re-asserting 101 -> 'alice' MUST write back to SQLite instead of skipping as a hit.
        await storage.update_usernames([(101, ["alice"])])
        await storage.save()
        assert (await storage.get_peer_by_username("alice")).user_id == 101

        # Mixed-batch counterexample: 101->'alice' and 202->'oldbob' are both cached.
        # Calling update_usernames([(101, ['alice']), (202, ['bob'])]) skips 101 before
        # acquiring the write lock. If an external writer steals 'alice'->303 and 'bob'->404
        # right before our write lock, the locked dv_after != dv_before check MUST replay
        # the full authoritative batch so (alice, bob) resolve to (101, 202).
        await storage.update_usernames([(101, ["alice"]), (202, ["oldbob"])])
        await storage.save()
        ext.execute(
            "INSERT OR IGNORE INTO peers (id, access_hash, type, phone_number) VALUES (404, 404, 'user', '404')"
        )
        ext.commit()
        # Sync cache to current dv after adding peer 404.
        await storage.update_usernames([(101, ["alice"]), (202, ["oldbob"])])
        await storage.save()

        mixed_injected = {"done": False}

        def race_mixed_batch(entries):
            if not mixed_injected["done"]:
                mixed_injected["done"] = True
                ext.execute("DELETE FROM usernames WHERE username IN ('alice', 'bob')")
                ext.execute("INSERT INTO usernames (id, username) VALUES (303, 'alice')")
                ext.execute("INSERT INTO usernames (id, username) VALUES (404, 'bob')")
                ext.commit()
            return orig_write(entries)

        monkeypatch.setattr(storage, "_write_usernames_sql", race_mixed_batch)
        await storage.update_usernames([(101, ["alice"]), (202, ["bob"])])
        await storage.save()
        assert mixed_injected["done"] is True
        assert (await storage.get_peer_by_username("alice")).user_id == 101
        assert (await storage.get_peer_by_username("bob")).user_id == 202
    finally:
        ext.close()
        await storage.close()


@pytest.mark.asyncio
async def test_a_save_that_meets_a_reader_lock_keeps_the_writes(tmp_path: Path) -> None:
    storage = SQLiteStorage("locked", tmp_path)

    await storage.open()
    await storage.save()

    storage.conn.execute("PRAGMA busy_timeout = 0")
    await storage.update_peers([(42, 1, "user", None)])

    reader = sqlite3.connect(tmp_path / "locked.session", isolation_level=None)
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM peers").fetchone()

    try:
        with pytest.raises(sqlite3.OperationalError, match="database is locked"):
            await storage.save()
    finally:
        reader.execute("COMMIT")

    await storage.save()

    try:
        assert reader.execute("SELECT id FROM peers").fetchall() == [(42,)]
    finally:
        reader.close()
        await storage.close()
