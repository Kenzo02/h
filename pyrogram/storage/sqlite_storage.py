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

import base64
from collections import OrderedDict
import logging
import sqlite3
import struct
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pyrogram import raw

from .. import utils
from ..dc_options import get_dc_endpoint
from .storage import MISSING, Storage, UpdateState

if TYPE_CHECKING:
    from collections.abc import Iterable

log = logging.getLogger(__name__)


# language=SQLite
SCHEMA = """
CREATE TABLE sessions
(
    dc_id          INTEGER PRIMARY KEY,
    server_address TEXT,
    port           INTEGER,
    api_id         INTEGER,
    test_mode      INTEGER,
    auth_key       BLOB,
    date           INTEGER NOT NULL,
    user_id        INTEGER,
    is_bot         INTEGER
);

CREATE TABLE peers
(
    id             INTEGER PRIMARY KEY,
    access_hash    INTEGER,
    type           TEXT NOT NULL,
    phone_number   TEXT,
    last_update_on INTEGER NOT NULL DEFAULT (CAST(STRFTIME('%s', 'now') AS INTEGER))
);

CREATE TABLE usernames
(
    id       INTEGER,
    username TEXT,
    FOREIGN KEY (id) REFERENCES peers(id)
);

CREATE TABLE update_state
(
    id   INTEGER PRIMARY KEY,
    pts  INTEGER,
    qts  INTEGER,
    date INTEGER,
    seq  INTEGER
);

CREATE TABLE version
(
    number INTEGER PRIMARY KEY
);

CREATE INDEX idx_peers_id ON peers (id);
CREATE INDEX idx_peers_phone_number ON peers (phone_number);
CREATE INDEX idx_usernames_id ON usernames (id);
CREATE INDEX idx_usernames_username ON usernames (username);

CREATE TRIGGER trg_peers_last_update_on
    AFTER UPDATE
    ON peers
BEGIN
    UPDATE peers
    SET last_update_on = CAST(STRFTIME('%s', 'now') AS INTEGER)
    WHERE id = NEW.id;
END;
"""

USERNAMES_SCHEMA = """
CREATE TABLE usernames
(
    id       INTEGER,
    username TEXT,
    FOREIGN KEY (id) REFERENCES peers(id)
);

CREATE INDEX idx_usernames_username ON usernames (username);
"""

UPDATE_STATE_SCHEMA = """
CREATE TABLE update_state
(
    id   INTEGER PRIMARY KEY,
    pts  INTEGER,
    qts  INTEGER,
    date INTEGER,
    seq  INTEGER
);
"""


def get_input_peer(peer_id: int, access_hash: int, peer_type: str):
    if peer_type in {"user", "bot"}:
        return raw.types.InputPeerUser(user_id=peer_id, access_hash=access_hash)

    if peer_type == "group":
        return raw.types.InputPeerChat(chat_id=-peer_id)

    if peer_type in {"direct", "channel", "forum", "supergroup", "community"}:
        return raw.types.InputPeerChannel(
            channel_id=utils.get_channel_id(peer_id), access_hash=access_hash
        )

    raise ValueError(f"Invalid peer type: {peer_type}")


class SQLiteStorage(Storage):
    VERSION = 7
    USERNAME_TTL = 8 * 60 * 60
    FILE_EXTENSION = ".session"
    PEER_CACHE_MAX_SIZE = 50000
    PEER_SYNC_REFRESH_SECONDS = USERNAME_TTL // 4

    def __init__(
        self,
        name: str,
        workdir: Path,
        session_string: str | None = None,
        in_memory: bool = False,
        use_wal: bool = False,
        do_vacuum: bool = True,
    ):
        self.name = name
        self._conn: sqlite3.Connection | None = None
        # Bounded in-memory peer cache: peer_id -> (access_hash, type, phone_number, synced_at)
        self._peer_cache: OrderedDict[int, tuple[int, str, str | None, float | None]] = (
            OrderedDict()
        )
        # Bounded in-memory username cache: peer_id -> (usernames, mono_synced_at, wall_synced_at)
        self._username_cache: OrderedDict[int, tuple[tuple[str, ...], float, float]] = (
            OrderedDict()
        )
        self._username_owners: dict[str, int] = {}
        self._username_tx_ready: bool = False
        self._username_tx_gen: int = 0
        self._username_cache_data_version: int | None = None
        self._known_total_changes: int = 0

        self.session_string = session_string
        self.in_memory = in_memory
        self.use_wal = use_wal
        self.do_vacuum = do_vacuum

        if self.in_memory:
            self.database = ":memory:"
        else:
            self.database = workdir / (self.name + self.FILE_EXTENSION)

    @property
    def conn(self) -> sqlite3.Connection:
        # Every method below this point runs only after open() has set a real
        #  connection; raising here narrows the type once for all of them
        #  instead of repeating the same guard at every call site.
        if self._conn is None:
            msg = "`SQLiteStorage.conn` accessed before `open()`"
            raise RuntimeError(msg)

        return self._conn

    @conn.setter
    def conn(self, value: sqlite3.Connection | None) -> None:
        self._conn = value
        self._peer_cache.clear()
        self._clear_username_cache()
        self._username_tx_ready = False
        self._username_tx_gen = 0
        self._known_total_changes = value.total_changes if value is not None else 0

    def _clear_username_cache(self) -> None:
        self._username_cache.clear()
        self._username_owners.clear()
        self._username_cache_data_version = None

    def _init_username_tx_marker(self) -> bool:
        conn = self._conn
        if conn is None or conn.isolation_level is None or conn.in_transaction:
            return False
        try:
            with conn:
                conn.execute(
                    "CREATE TEMP TABLE IF NOT EXISTS _kg_uname_tx "
                    "(seq INTEGER PRIMARY KEY CHECK (seq = 1), gen INTEGER NOT NULL)"
                )
                conn.execute(
                    "INSERT OR IGNORE INTO temp._kg_uname_tx (seq, gen) VALUES (1, 0)"
                )
            row = conn.execute(
                "SELECT gen FROM temp._kg_uname_tx WHERE seq = 1"
            ).fetchone()
            if row is None:
                return False
            self._username_tx_gen = int(row[0])
            self._username_tx_ready = True
            self._known_total_changes = conn.total_changes
            return True
        except sqlite3.Error:
            self._username_tx_ready = False
            return False

    def _sync_known_changes_before_write(self) -> None:
        conn = self._conn
        if conn is not None and conn.total_changes != self._known_total_changes:
            self._clear_username_cache()

    def _record_known_changes_after_write(self) -> None:
        conn = self._conn
        if conn is not None:
            self._known_total_changes = conn.total_changes

    def _evict_cached_username_peer(self, peer_id: int) -> None:
        previous = self._username_cache.pop(peer_id, None)
        if previous is None:
            return
        for uname in previous[0]:
            if self._username_owners.get(uname) == peer_id:
                del self._username_owners[uname]

    def _cache_usernames_batch(
        self,
        written: list[tuple[int, tuple[str, ...]]],
        mono_now: float,
        wall_now: float,
    ) -> None:
        cache = self._username_cache
        owners = self._username_owners
        # First clear old ownership for every peer being rewritten and any
        # third-party peer whose username was reassigned to this batch.
        for peer_id, names in written:
            self._evict_cached_username_peer(peer_id)
            for uname in names:
                prev_owner = owners.get(uname)
                if prev_owner is not None and prev_owner != peer_id:
                    self._evict_cached_username_peer(prev_owner)
        for peer_id, names in written:
            cache[peer_id] = (names, mono_now, wall_now)
            cache.move_to_end(peer_id)
            for uname in names:
                owners[uname] = peer_id
            if len(cache) > self.PEER_CACHE_MAX_SIZE:
                evicted_id, evicted_entry = cache.popitem(last=False)
                for uname in evicted_entry[0]:
                    if owners.get(uname) == evicted_id:
                        del owners[uname]

    def _cache_peer(
        self,
        peer_id: int,
        access_hash: int,
        peer_type: str,
        phone_number: str | None,
        synced_at: float | None,
    ) -> None:
        cache = self._peer_cache
        cache[peer_id] = (access_hash, peer_type, phone_number, synced_at)
        cache.move_to_end(peer_id)
        if len(cache) > self.PEER_CACHE_MAX_SIZE:
            cache.popitem(last=False)

    async def update(self):
        version = await self.version()

        if version == 1:
            with self.conn:
                self.conn.execute("DELETE FROM peers;")

            version += 1

        if version == 2:
            with self.conn:
                self.conn.execute("ALTER TABLE sessions ADD api_id INTEGER;")

            version += 1

        if version == 3:
            with self.conn:
                self.conn.executescript(USERNAMES_SCHEMA)

            version += 1

        if version == 4:
            with self.conn:
                self.conn.executescript(UPDATE_STATE_SCHEMA)

            version += 1

        if version == 5:
            with self.conn:
                self.conn.execute("CREATE INDEX idx_usernames_id ON usernames (id);")

            version += 1

        if version == 6:
            address, port = get_dc_endpoint(await self.dc_id(), await self.test_mode())

            with self.conn:
                self.conn.execute("ALTER TABLE sessions ADD server_address TEXT;")
                self.conn.execute("ALTER TABLE sessions ADD port INTEGER;")

                self.conn.execute("UPDATE sessions SET server_address = ?;", (address,))
                self.conn.execute("UPDATE sessions SET port = ?;", (port,))

            version += 1

        await self.version(version)
        self._clear_username_cache()
        self._record_known_changes_after_write()

    async def create(self):
        with self.conn:
            self.conn.executescript(SCHEMA)

            self.conn.execute("INSERT INTO version VALUES (?)", (self.VERSION,))

            self.conn.execute(
                "INSERT INTO sessions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (2, "149.154.167.51", 443, None, None, None, 0, None, None),
            )
        self._clear_username_cache()
        self._record_known_changes_after_write()

    async def open(self):
        self._peer_cache.clear()
        if self.in_memory:
            self.conn = sqlite3.connect(":memory:", timeout=1, check_same_thread=False)
            await self.create()

            if self.session_string:
                # Old format
                if len(self.session_string) in [
                    self.SESSION_STRING_SIZE,
                    self.SESSION_STRING_SIZE_64,
                ]:
                    dc_id, test_mode, auth_key, user_id, is_bot = struct.unpack(
                        (
                            self.OLD_SESSION_STRING_FORMAT
                            if len(self.session_string) == self.SESSION_STRING_SIZE
                            else self.OLD_SESSION_STRING_FORMAT_64
                        ),
                        base64.urlsafe_b64decode(
                            self.session_string + "=" * (-len(self.session_string) % 4)
                        ),
                    )

                    await self.dc_id(dc_id)
                    await self.server_address(get_dc_endpoint(dc_id, test_mode)[0])
                    await self.port(get_dc_endpoint(dc_id, test_mode)[1])
                    await self.test_mode(test_mode)
                    await self.auth_key(auth_key)
                    await self.user_id(user_id)
                    await self.is_bot(is_bot)
                    await self.date(0)

                    log.warning(
                        "You are using an old session string format. Use export_session_string to update"
                    )
                    self._init_username_tx_marker()
                    return

                dc_id, api_id, test_mode, auth_key, user_id, is_bot = struct.unpack(
                    self.SESSION_STRING_FORMAT,
                    base64.urlsafe_b64decode(
                        self.session_string + "=" * (-len(self.session_string) % 4)
                    ),
                )

                await self.dc_id(dc_id)
                await self.server_address(get_dc_endpoint(dc_id, test_mode)[0])
                await self.port(get_dc_endpoint(dc_id, test_mode)[1])

                await self.api_id(api_id)
                await self.test_mode(test_mode)
                await self.auth_key(auth_key)
                await self.user_id(user_id)
                await self.is_bot(is_bot)
                await self.date(0)

            self._init_username_tx_marker()
            return

        path = self.database
        file_exists = isinstance(path, Path) and path.is_file()

        self.conn = sqlite3.connect(str(path), timeout=1, check_same_thread=False)

        if self.use_wal:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
        else:
            self.conn.execute("PRAGMA journal_mode=DELETE")

        if file_exists:
            await self.update()
        else:
            await self.create()

        if self.do_vacuum:
            with self.conn:
                self.conn.execute("VACUUM")

        self._init_username_tx_marker()

    async def save(self):
        # Not `self.date()`: its `with self.conn:` rolls back every pending write when the
        #  commit fails, while a bare `commit()` keeps them for the next save to retry.
        #  https://www.sqlite.org/lang_transaction.html
        self._sync_known_changes_before_write()
        self.conn.execute("UPDATE sessions SET date = ?", (int(time.time()),))
        self.conn.commit()
        self._record_known_changes_after_write()

    async def close(self):
        self._peer_cache.clear()
        self._clear_username_cache()
        self._username_tx_ready = False
        self._username_tx_gen = 0
        self.conn.close()

    async def delete(self):
        self._peer_cache.clear()
        self._clear_username_cache()
        self._username_tx_ready = False
        self._username_tx_gen = 0
        if not self.in_memory:
            Path(self.database).unlink()

    async def update_peers(self, peers: Iterable[tuple[int, int, str, str | None]]):
        # Keep the last entry per peer_id so duplicate IDs in one batch never
        # skip a reverting final value against a stale cache snapshot.
        latest_by_id: dict[int, tuple[int, int, str, str | None]] = {}
        for peer in peers:
            latest_by_id[peer[0]] = peer
        if not latest_by_id:
            return

        now = time.monotonic()
        cache = self._peer_cache
        refresh_window = self.PEER_SYNC_REFRESH_SECONDS
        to_write: list[tuple[int, int, str, str | None]] = []

        for peer_id, peer in latest_by_id.items():
            _, access_hash, peer_type, phone_number = peer
            cached = cache.get(peer_id)
            if (
                cached is not None
                and cached[3] is not None
                and cached[0] == access_hash
                and cached[1] == peer_type
                and cached[2] == phone_number
                and (now - cached[3]) < refresh_window
            ):
                cache.move_to_end(peer_id)
                continue
            to_write.append(peer)

        if not to_write:
            return

        self._sync_known_changes_before_write()
        try:
            self.conn.executemany(
                "REPLACE INTO peers (id, access_hash, type, phone_number) VALUES (?, ?, ?, ?)",
                to_write,
            )
        except BaseException:
            for peer in to_write:
                cache.pop(peer[0], None)
            self._clear_username_cache()
            raise
        self._record_known_changes_after_write()
        for peer_id, access_hash, peer_type, phone_number in to_write:
            self._cache_peer(peer_id, access_hash, peer_type, phone_number, now)

    def _write_usernames_sql(
        self,
        entries: list[tuple[int, list[str | None] | tuple[str, ...]]],
    ) -> None:
        ids = [id_ for id_, _ in entries]
        placeholders = ", ".join("?" for _ in ids)

        self.conn.execute(
            f"DELETE FROM usernames WHERE id IN ({placeholders})",
            ids,
        )

        rows = [
            (id_, username)
            for id_, names in entries
            for username in names
            if username is not None
        ]
        if rows:
            claimed_names = list({username for _, username in rows})
            name_placeholders = ", ".join("?" for _ in claimed_names)
            self.conn.execute(
                f"DELETE FROM usernames WHERE username IN ({name_placeholders})",
                claimed_names,
            )
            self.conn.executemany(
                "REPLACE INTO usernames (id, username) VALUES (?, ?)",
                rows,
            )
        # Keep peers.last_update_on fresh when usernames are reassigned even if
        # update_peers skipped a redundant write on unchanged (id, hash, type, phone).
        self.conn.execute(
            f"UPDATE peers SET last_update_on = CAST(STRFTIME('%s', 'now') AS INTEGER) "
            f"WHERE id IN ({placeholders})",
            ids,
        )

    async def update_usernames(self, usernames: Iterable[tuple[int, list[str | None]]]):
        usernames = list(usernames)

        if not usernames:
            return

        conn = self.conn
        use_cache = conn.isolation_level is not None
        if use_cache and not self._username_tx_ready:
            use_cache = self._init_username_tx_marker()

        dv_before: int | None = None
        current_gen = 0
        if use_cache:
            try:
                if self.in_memory:
                    row = conn.execute(
                        "SELECT gen FROM temp._kg_uname_tx WHERE seq = 1"
                    ).fetchone()
                    if row is None:
                        use_cache = False
                    else:
                        current_gen = int(row[0])
                else:
                    row = conn.execute(
                        "SELECT (SELECT data_version FROM pragma_data_version), gen "
                        "FROM temp._kg_uname_tx WHERE seq = 1"
                    ).fetchone()
                    if row is None:
                        use_cache = False
                    else:
                        dv_before = int(row[0])
                        current_gen = int(row[1])
            except sqlite3.Error:
                self._username_tx_ready = False
                self._clear_username_cache()
                use_cache = False

        if not use_cache:
            self._clear_username_cache()
            self._write_usernames_sql(usernames)
            self._record_known_changes_after_write()
            return

        # Invalidate on any local rollback (temp._kg_uname_tx.gen rolled back),
        # direct raw SQL write on self.conn (total_changes mismatch), or commit
        # by another connection (PRAGMA data_version mismatch).
        if (
            current_gen != self._username_tx_gen
            or conn.total_changes != self._known_total_changes
            or (not self.in_memory and dv_before != self._username_cache_data_version)
        ):
            self._clear_username_cache()
            self._username_tx_gen = current_gen
            self._known_total_changes = conn.total_changes
            if not self.in_memory:
                self._username_cache_data_version = dv_before

        # Degenerate batches (duplicate peer_id or conflicting username inside
        # one batch) bypass cache skipping so exact SQL semantics stay intact.
        seen_ids: set[int] = set()
        seen_names: set[str] = set()
        normalized: list[tuple[int, tuple[str, ...]]] = []
        has_intra_batch_conflict = False
        for peer_id, names in usernames:
            if peer_id in seen_ids:
                has_intra_batch_conflict = True
                break
            seen_ids.add(peer_id)
            clean: list[str] = []
            for uname in names:
                if uname is None:
                    continue
                if uname in seen_names:
                    has_intra_batch_conflict = True
                    break
                seen_names.add(uname)
                clean.append(uname)
            if has_intra_batch_conflict:
                break
            normalized.append((peer_id, tuple(clean)))

        if has_intra_batch_conflict:
            next_gen = current_gen + 1
            try:
                self._write_usernames_sql(usernames)
                conn.execute(
                    "UPDATE temp._kg_uname_tx SET gen = ? WHERE seq = 1",
                    (next_gen,),
                )
            except BaseException:
                self._clear_username_cache()
                raise
            self._clear_username_cache()
            self._username_tx_gen = next_gen
            self._known_total_changes = conn.total_changes
            return

        mono_now = time.monotonic()
        wall_now = time.time()
        refresh_window = self.PEER_SYNC_REFRESH_SECONDS
        cache = self._username_cache
        owners = self._username_owners
        to_write: list[tuple[int, tuple[str, ...]]] = []

        for peer_id, norm_names in normalized:
            cached = cache.get(peer_id)
            if (
                cached is not None
                and cached[0] == norm_names
                and (mono_now - cached[1]) < refresh_window
                and abs(wall_now - cached[2]) < refresh_window
                and all(owners.get(u) == peer_id for u in norm_names)
            ):
                cache.move_to_end(peer_id)
                continue
            to_write.append((peer_id, norm_names))

        if not to_write:
            return

        next_gen = current_gen + 1
        try:
            self._write_usernames_sql(to_write)
            conn.execute(
                "UPDATE temp._kg_uname_tx SET gen = ? WHERE seq = 1",
                (next_gen,),
            )
            # For file-backed DBs, re-read PRAGMA data_version while still inside
            # the write transaction (holding SQLite's RESERVED lock). If another
            # connection committed between dv_before and our write lock, replay
            # any cache-skipped peers from the current authoritative batch inside
            # the same locked transaction, then clear the cache rather than
            # adopting dv_after with stale peer owners.
            dv_after = (
                int(conn.execute("PRAGMA data_version").fetchone()[0])
                if not self.in_memory
                else None
            )
            if not self.in_memory and dv_after != dv_before and len(to_write) < len(normalized):
                self._write_usernames_sql(normalized)
                conn.execute(
                    "UPDATE temp._kg_uname_tx SET gen = ? WHERE seq = 1",
                    (next_gen,),
                )
        except BaseException:
            self._clear_username_cache()
            raise

        self._username_tx_gen = next_gen
        self._known_total_changes = conn.total_changes
        if not self.in_memory and dv_after != dv_before:
            self._clear_username_cache()
            return

        self._cache_usernames_batch(to_write, mono_now, wall_now)
        if not self.in_memory:
            self._username_cache_data_version = dv_before

    async def get_update_states(self, ids: int | Iterable[int] | None = None):
        query = "SELECT id, pts, qts, date, seq FROM update_state"

        if ids is not None:
            state_ids = (ids,) if isinstance(ids, int) else tuple(ids)

            if not state_ids:
                return []

            placeholders = ", ".join("?" for _ in state_ids)
            query += f" WHERE id IN ({placeholders})"
        else:
            state_ids = ()

        rows = self.conn.execute(query + " ORDER BY date ASC", state_ids).fetchall()
        return [UpdateState(*row) for row in rows]

    async def set_update_state(self, update_state: UpdateState | Iterable[UpdateState]):
        states = [update_state] if isinstance(update_state, UpdateState) else update_state

        self._sync_known_changes_before_write()
        self.conn.executemany(
            "INSERT INTO update_state (id, pts, qts, date, seq) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET "
            "pts = COALESCE(excluded.pts, update_state.pts), "
            "qts = COALESCE(excluded.qts, update_state.qts), "
            "date = COALESCE(excluded.date, update_state.date), "
            "seq = COALESCE(excluded.seq, update_state.seq)",
            [(state.id, state.pts, state.qts, state.date, state.seq) for state in states],
        )
        self._record_known_changes_after_write()

    async def delete_update_state(self, state_id):
        self._sync_known_changes_before_write()
        if isinstance(state_id, int):
            self.conn.execute(
                "DELETE FROM update_state WHERE id = ?",
                (state_id,),
            )
            self._record_known_changes_after_write()
            return

        state_ids = tuple(state_id)

        if not state_ids:
            return

        placeholders = ", ".join("?" for _ in state_ids)

        self.conn.execute(
            f"DELETE FROM update_state WHERE id IN ({placeholders})",
            state_ids,
        )
        self._record_known_changes_after_write()

    async def get_peer_by_id(self, peer_id: int):
        cached = self._peer_cache.get(peer_id)
        if cached is not None:
            self._peer_cache.move_to_end(peer_id)
            return get_input_peer(peer_id, cached[0], cached[1])

        r = self.conn.execute(
            "SELECT id, access_hash, type, phone_number FROM peers WHERE id = ?", (peer_id,)
        ).fetchone()

        if r is None:
            raise KeyError(f"ID not found: {peer_id}")

        self._cache_peer(r[0], r[1], r[2], r[3], None)
        return get_input_peer(r[0], r[1], r[2])

    async def get_peer_by_username(self, username: str):
        r = self.conn.execute(
            "SELECT p.id, p.access_hash, p.type, p.last_update_on FROM peers p "
            "JOIN usernames u ON p.id = u.id "
            "WHERE u.username = ? "
            "ORDER BY p.last_update_on DESC",
            (username,),
        ).fetchone()

        if r is None:
            raise KeyError(f"Username not found: {username}")

        if abs(time.time() - r[3]) > self.USERNAME_TTL:
            raise KeyError(f"Username expired: {username}")

        return get_input_peer(*r[:3])

    async def get_peer_by_phone_number(self, phone_number: str):
        r = self.conn.execute(
            "SELECT id, access_hash, type FROM peers WHERE phone_number = ?", (phone_number,)
        ).fetchone()

        if r is None:
            raise KeyError(f"Phone number not found: {phone_number}")

        return get_input_peer(*r)

    async def _get(self, table: str, attr: str):
        return self.conn.execute(f"SELECT {attr} FROM {table}").fetchone()[0]

    async def _set(self, table: str, attr: str, value: Any):
        self._sync_known_changes_before_write()
        with self.conn:
            self.conn.execute(f"UPDATE {table} SET {attr} = ?", (value,))
        self._record_known_changes_after_write()

    async def _accessor(self, table: str, attr: str, value: Any = MISSING):
        return (
            await self._get(table, attr)
            if value is MISSING
            else await self._set(table, attr, value)
        )

    async def dc_id(self, value: int | None | type[object] = MISSING) -> int | None:
        return await self._accessor("sessions", "dc_id", value)

    async def server_address(self, value: str | None | type[object] = MISSING) -> str | None:
        return await self._accessor("sessions", "server_address", value)

    async def port(self, value: int | None | type[object] = MISSING) -> int | None:
        return await self._accessor("sessions", "port", value)

    async def api_id(self, value: int | None | type[object] = MISSING) -> int | None:
        return await self._accessor("sessions", "api_id", value)

    async def test_mode(self, value: bool | None | type[object] = MISSING) -> bool | None:
        return await self._accessor("sessions", "test_mode", value)

    async def auth_key(self, value: bytes | None | type[object] = MISSING) -> bytes | None:
        return await self._accessor("sessions", "auth_key", value)

    async def date(self, value: int | None | type[object] = MISSING) -> int | None:
        return await self._accessor("sessions", "date", value)

    async def user_id(self, value: int | None | type[object] = MISSING) -> int | None:
        return await self._accessor("sessions", "user_id", value)

    async def is_bot(self, value: bool | None | type[object] = MISSING) -> bool | None:
        return await self._accessor("sessions", "is_bot", value)

    async def version(self, value: int | None | type[object] = MISSING) -> int | None:
        return await self._accessor("version", "number", value)
