"""An opt-in raw-only admission must retain protocol and raw delivery."""

from __future__ import annotations as _annotations

from types import SimpleNamespace

import pytest

from pyrogram import Client, raw, filters
from pyrogram.handlers import MessageHandler, RawUpdateHandler


def user(i, minimal=False):
    return raw.types.User(id=i, min=minimal, access_hash=22, first_name="Fixture")


def channel(i):
    return raw.types.Channel(
        id=i,
        access_hash=33,
        title="Fixture",
        date=1,
        photo=raw.types.ChatPhotoEmpty(),
        megagroup=True,
    )


def packet(i, channel_id=101):
    return raw.types.Updates(
        updates=[
            raw.types.UpdateNewChannelMessage(
                message=raw.types.Message(
                    id=i,
                    peer_id=raw.types.PeerChannel(channel_id=channel_id),
                    from_id=raw.types.PeerUser(user_id=1000 + i),
                    date=1,
                    message="fixture",
                    restriction_reason=[],
                ),
                pts=100 + i,
                pts_count=1,
            )
        ],
        users=[user(1000 + i, True)],
        chats=[channel(channel_id)],
        date=1,
        seq=i,
    )


@pytest.fixture
async def client():
    app = Client("raw-only-admission", in_memory=True, workers=1, skip_updates=True)
    await app.storage.open()
    app.is_connected = True
    app.dispatcher._accepting_updates = True
    app.case_calls, app.case_raw, app.case_parsed = [], [], []

    async def invoke(query, **kwargs):
        assert isinstance(query, raw.functions.updates.GetChannelDifference)
        mid = query.filter.ranges[0].min_id
        app.case_calls.append(mid)
        return raw.types.updates.ChannelDifference(
            pts=query.pts + 1,
            final=True,
            new_messages=[],
            other_updates=[],
            users=[user(1000 + mid)],
            chats=[channel(query.channel.channel_id)],
        )

    async def raw_handler(client, update, users, chats):
        app.case_raw.append((update.message.id, users[1000 + update.message.id].min))

    async def parsed_handler(client, message):
        app.case_parsed.append((message.id, message.from_user.first_name))

    app.session = SimpleNamespace(invoke=invoke)
    app.add_handler(RawUpdateHandler(raw_handler), group=-1)
    app.add_handler(MessageHandler(parsed_handler, filters.chat(-1000000000202)))
    await app.fetch_peers([channel(101), channel(202)])
    try:
        yield app
    finally:
        await app.storage.close()
        app.executor.shutdown(wait=True)


async def drain(app):
    app.dispatcher.updates_queue.put_nowait(None)
    await app.dispatcher.handler_worker()


async def test_unselected_cold_burst_keeps_raw_order_and_pts_without_hydration(client):
    client.update_parser_policy = lambda update: update.message.peer_id.channel_id == 202
    for i in range(1, 41):
        await client.handle_updates(packet(i))
    await client.handle_updates(packet(41, 202))
    await drain(client)
    assert client.case_calls == [41]
    assert [i for i, _ in client.case_raw] == list(range(1, 42))
    assert client.case_parsed == [(41, "Fixture")]
    assert (await client.storage.get_update_states(-1000000000101))[0].pts == 140
    assert (await client.storage.get_update_states(-1000000000202))[0].pts == 141


async def test_default_retains_hydration_and_parsed_metadata(client):
    await client.handle_updates(packet(1, 202))
    await drain(client)
    assert client.case_calls == [1]
    assert client.case_raw == [(1, False)]
    assert client.case_parsed == [(1, "Fixture")]


@pytest.mark.parametrize("value", [None, 0, "false", [], object()])
async def test_malformed_policy_result_preserves_full_delivery(client, value, caplog):
    client.update_parser_policy = lambda update: value
    await client.handle_updates(packet(1, 202))
    await drain(client)
    assert client.case_calls == [1]
    assert client.case_parsed == [(1, "Fixture")]
    assert "update_parser_policy_invalid" in caplog.text


async def test_policy_failure_fails_open_without_exception_payload(client, caplog):
    def broken(update):
        raise ValueError("synthetic-private-payload")

    client.update_parser_policy = broken
    await client.handle_updates(packet(1, 202))
    await drain(client)
    assert client.case_calls == [1]
    assert client.case_parsed == [(1, "Fixture")]
    assert "update_parser_policy_failed" in caplog.text
    assert "synthetic-private-payload" not in caplog.text


async def test_admission_decision_does_not_change_when_routes_change_before_dispatch(client):
    selected = set()
    client.update_parser_policy = lambda update: update.message.peer_id.channel_id in selected
    await client.handle_updates(packet(1, 202))
    selected.add(202)
    await client.handle_updates(packet(2, 202))
    await drain(client)
    assert client.case_calls == [2]
    assert [i for i, _ in client.case_raw] == [1, 2]
    assert client.case_parsed == [(2, "Fixture")]


async def test_mixed_container_retains_each_update_and_each_cursor(client):
    client.update_parser_policy = lambda update: update.message.peer_id.channel_id == 202
    first, second = packet(1), packet(2, 202)
    first.updates.extend(second.updates)
    first.users.extend(second.users)
    first.chats.extend(second.chats)
    await client.handle_updates(first)
    await drain(client)
    assert client.case_calls == [2]
    assert [i for i, _ in client.case_raw] == [1, 2]
    assert client.case_parsed == [(2, "Fixture")]
    assert (await client.storage.get_update_states(-1000000000101))[0].pts == 101
    assert (await client.storage.get_update_states(-1000000000202))[0].pts == 102


async def test_service_update_never_uses_raw_only_policy(client):
    called = []
    client.update_parser_policy = lambda update: called.append(update) or False
    incoming = packet(1, 202)
    incoming.updates[0].message = raw.types.MessageService(
        id=1,
        peer_id=raw.types.PeerChannel(channel_id=202),
        date=1,
        from_id=raw.types.PeerUser(user_id=1001),
        action=raw.types.MessageActionHistoryClear(),
    )
    await client.handle_updates(incoming)
    assert called == []
    assert client.case_calls == [1]
    update, users, chats = client.dispatcher.updates_queue.get_nowait()
    assert update is incoming.updates[0]
    assert users[1001].min is False


async def test_async_policy_is_rejected_without_unawaited_coroutine(client, caplog):
    async def accidental_async(update):
        return False

    client.update_parser_policy = accidental_async
    await client.handle_updates(packet(1, 202))
    await drain(client)
    assert client.case_calls == [1]
    assert client.case_parsed == [(1, "Fixture")]
    assert "result_type=coroutine action=hydrate_and_parse" in caplog.text


async def test_policy_gates_channel_edit_and_delete_updates_while_preserving_raw_and_pts(client):
    from pyrogram.handlers import DeletedMessagesHandler, EditedMessageHandler

    edited_parsed: list[int] = []
    deleted_parsed: list[list[int]] = []
    raw_seen: list[tuple[str, int]] = []

    async def raw_observer(_c, upd, _users, _chats):
        raw_seen.append((type(upd).__name__, getattr(upd, "pts", 0)))

    async def edit_cb(_c, msg):
        edited_parsed.append(msg.id)

    async def del_cb(_c, msgs):
        deleted_parsed.append([m.id for m in msgs])

    client.dispatcher.groups.clear()
    client.add_handler(RawUpdateHandler(raw_observer), group=-1)
    client.add_handler(EditedMessageHandler(edit_cb), group=0)
    client.add_handler(DeletedMessagesHandler(del_cb), group=0)

    def policy(upd):
        if isinstance(upd, raw.types.UpdateDeleteChannelMessages):
            return upd.channel_id == 202
        return upd.message.peer_id.channel_id == 202

    client.update_parser_policy = policy

    unwatched_edit = raw.types.Updates(
        updates=[
            raw.types.UpdateEditChannelMessage(
                message=raw.types.Message(
                    id=10,
                    peer_id=raw.types.PeerChannel(channel_id=101),
                    from_id=raw.types.PeerUser(user_id=1010),
                    date=1,
                    message="unwatched-edit",
                    restriction_reason=[],
                ),
                pts=201,
                pts_count=1,
            )
        ],
        users=[user(1010)],
        chats=[channel(101)],
        date=2,
        seq=10,
    )
    watched_edit = raw.types.Updates(
        updates=[
            raw.types.UpdateEditChannelMessage(
                message=raw.types.Message(
                    id=11,
                    peer_id=raw.types.PeerChannel(channel_id=202),
                    from_id=raw.types.PeerUser(user_id=1011),
                    date=1,
                    message="watched-edit",
                    restriction_reason=[],
                ),
                pts=202,
                pts_count=1,
            )
        ],
        users=[user(1011)],
        chats=[channel(202)],
        date=3,
        seq=11,
    )
    mixed_deletes = raw.types.Updates(
        updates=[
            raw.types.UpdateDeleteChannelMessages(channel_id=101, messages=[10], pts=203, pts_count=1),
            raw.types.UpdateDeleteChannelMessages(channel_id=202, messages=[11], pts=204, pts_count=1),
        ],
        users=[],
        chats=[channel(101), channel(202)],
        date=4,
        seq=12,
    )

    await client.handle_updates(unwatched_edit)
    await client.handle_updates(watched_edit)
    await client.handle_updates(mixed_deletes)
    await drain(client)

    assert edited_parsed == [11]
    assert deleted_parsed == [[11]]
    assert raw_seen == [
        ("UpdateEditChannelMessage", 201),
        ("UpdateEditChannelMessage", 202),
        ("UpdateDeleteChannelMessages", 203),
        ("UpdateDeleteChannelMessages", 204),
    ]
    assert (await client.storage.get_update_states(-1000000000101))[0].pts == 203
    assert (await client.storage.get_update_states(-1000000000202))[0].pts == 204


@pytest.mark.asyncio
async def test_dispatcher_handler_index_snapshot_stays_atomic_under_concurrent_add():
    import threading
    import pyrogram
    from pyrogram.dispatcher import Dispatcher, _RawOnlyPacket

    seen = []

    async def h1(_client, _update, _users, _chats):
        seen.append("first")
        raise pyrogram.ContinuePropagation

    async def h2(_client, _update, _users, _chats):
        seen.append("second")

    client = SimpleNamespace(executor=None, no_updates=False, workers=1, skip_updates=True)
    dispatcher = Dispatcher(client)
    dispatcher._accepting_updates = True
    dispatcher.add_handler(RawUpdateHandler(h1), group=0)

    # Interleave a concurrent add_handler while a worker enters _rebuild_handler_index
    # on a stale groups snapshot (simulating direct race between threads).
    stale_groups = dispatcher.groups
    entered = threading.Event()
    release = threading.Event()
    orig_build = dispatcher._build_handler_index

    def instrumented_build(groups):
        snap = orig_build(groups)
        if not entered.is_set() and len(groups.get(0, [])) == 1:
            entered.set()
            release.wait(timeout=2)
        return snap

    dispatcher._build_handler_index = instrumented_build

    def add_second():
        entered.wait(timeout=2)
        dispatcher.add_handler(RawUpdateHandler(h2), group=0)

    t = threading.Thread(target=add_second)
    t.start()
    try:
        # Directly call _rebuild_handler_index with the stale snapshot while add_second runs.
        worker_t = threading.Thread(target=dispatcher._rebuild_handler_index, args=(stale_groups,))
        worker_t.start()
        assert entered.wait(timeout=2)
        release.set()
        worker_t.join(timeout=2)
        t.join(timeout=2)
    finally:
        dispatcher._build_handler_index = orig_build

    # Snapshot MUST contain BOTH handlers and never lose h2 on subsequent raw-only packets.
    snap = dispatcher._handler_index_snapshot
    assert snap[0] is dispatcher.groups
    assert len(snap[4][0]) == 2
    pkt = _RawOnlyPacket((raw.types.UpdateDeleteChannelMessages(channel_id=101, messages=[1], pts=1, pts_count=1), {}, {}))
    dispatcher.updates_queue.put_nowait(pkt)
    dispatcher.updates_queue.put_nowait(None)
    await dispatcher.handler_worker()
    assert seen == ["first", "second"]


@pytest.mark.asyncio
async def test_batched_update_states_flush_on_exception_and_support_scalar_only_storage():
    from unittest.mock import AsyncMock
    from pyrogram.storage.storage import UpdateState

    # 1) Mid-container enqueue exception flushes already-enqueued update state.
    saved = []

    class _RetainingStorage:
        async def set_update_state(self, state):
            saved.append(state)

    client = Client.__new__(Client)
    client.storage = _RetainingStorage()
    client.fetch_peers = AsyncMock(return_value=False)
    calls = 0

    def flaky_enqueue(update, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("boom_on_second")

    client.dispatcher = SimpleNamespace(enqueue=flaky_enqueue)
    updates = raw.types.Updates(
        updates=[
            raw.types.UpdateDeleteChannelMessages(channel_id=101, messages=[1], pts=10, pts_count=1),
            raw.types.UpdateDeleteChannelMessages(channel_id=101, messages=[2], pts=11, pts_count=1),
        ],
        users=[],
        chats=[],
        date=100,
        seq=0,
    )
    with pytest.raises(RuntimeError, match="boom_on_second"):
        await client._handle_updates(updates)
    assert len(saved) == 1
    assert isinstance(saved[0], UpdateState) and saved[0].pts == 10

    # 2) Scalar-only custom storage falls back seamlessly and retains non-emptied values.
    scalar_pts = []

    class _ScalarOnlyStorage:
        async def set_update_state(self, state):
            # Access scalar attribute directly (raises AttributeError on tuple/list).
            scalar_pts.append(state.pts)

    client2 = Client.__new__(Client)
    client2.storage = _ScalarOnlyStorage()
    client2.fetch_peers = AsyncMock(return_value=False)
    client2.dispatcher = SimpleNamespace(enqueue=lambda *_a, **_kw: None)
    await client2._handle_updates(updates)
    assert scalar_pts == [10, 11, None]
