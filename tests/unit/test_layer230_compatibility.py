from __future__ import annotations as _annotations

from unittest.mock import AsyncMock

import pytest

from pyrogram import Client, enums, raw, types


@pytest.mark.asyncio
async def test_embedded_business_reply_is_preserved_without_reply_fetching():
    client = Client("business-reply", in_memory=True, fetch_replies=False, fetch_topics=False)
    client.get_messages = AsyncMock(side_effect=AssertionError("must not fetch replies"))
    peer = raw.types.PeerUser(user_id=7)
    reply = raw.types.Message(id=1, peer_id=peer, date=1, message="original", restriction_reason=[])
    message = raw.types.Message(
        id=2,
        peer_id=peer,
        date=2,
        message="answer",
        restriction_reason=[],
        reply_to=raw.types.MessageReplyHeader(reply_to_msg_id=1),
    )
    parsed = await types.Message._parse(
        client,
        message,
        users={7: raw.types.User(id=7, first_name="Example")},
        chats={},
        replies=0,
        raw_reply_to_message=reply,
        business_connection_id="connection",
    )
    assert parsed.reply_to_message.id == 1
    assert parsed.reply_to_message.text == "original"
    assert parsed.reply_to_message.business_connection_id == "connection"
    client.get_messages.assert_not_awaited()


@pytest.mark.asyncio
async def test_verification_description_preserves_text_and_entities():
    client = Client("verification", in_memory=True)
    verification = raw.types.BotVerification(
        bot_id=7,
        icon=123,
        description=raw.types.TextWithEntities(
            text="verified",
            entities=[raw.types.MessageEntityBold(offset=0, length=8)],
        ),
    )
    parsed = await types.BotVerification._parse(client, verification, users={})
    assert str(parsed.description) == "verified"
    assert parsed.description.text == "verified"
    assert parsed.description.entities is not None
    assert parsed.description.entities[0].type == enums.MessageEntityType.BOLD


def test_ton_exports_are_additive_and_do_not_change_client_defaults():
    client = Client("wallet-exports", in_memory=True)
    for method in (
        "create_user_wallet",
        "delete_ton_wallet",
        "get_address_ton_wallet",
        "get_ton_wallet_ownership_proof_challenge",
        "get_user_ton_wallet_addresses",
        "replace_ton_wallet",
    ):
        assert callable(getattr(client, method))
    assert types.RichTextTonAddress
    assert types.TonWalletTransfer
    assert types.TonConnectRequest
    assert raw.all.layer == 236
    assert raw.types.MessageEntityTonAddress(offset=0, length=1).write()


def test_lazy_base_type_checks_and_thread_safe_objects_lookup():
    import concurrent.futures

    upd = raw.types.UpdateUserStatus(
        user_id=1, status=raw.types.UserStatusOffline(was_online=1)
    )
    assert isinstance(upd, raw.base.Update)
    assert not isinstance(upd, raw.base.Message)
    assert issubclass(raw.types.UpdateUserStatus, raw.base.Update)

    # Single-constructor base type works with isinstance/issubclass too.
    rule = raw.types.AccessPointRule(
        phone_prefix_rules="1", dc_id=2, ips=[]
    )
    assert isinstance(rule, raw.base.AccessPointRule)

    # Subclass of a TL constructor still matches its base type.
    class CustomUpdate(raw.types.UpdateUserStatus):
        pass

    assert isinstance(
        CustomUpdate(user_id=2, status=raw.types.UserStatusOffline(was_online=2)),
        raw.base.Update,
    )

    # Counterexample: a non-TLObject spoofing QUALNAME must never match raw.base.Update.
    class Spoof:
        QUALNAME = "types.UpdateUserStatus"

    assert not isinstance(Spoof(), raw.base.Update)
    assert not issubclass(Spoof, raw.base.Update)

    # Counterexample: subclassing raw.base.Update inherits member checks without KeyError.
    class SubBaseUpdate(raw.base.Update):
        pass

    assert isinstance(upd, SubBaseUpdate)
    assert issubclass(raw.types.UpdateUserStatus, SubBaseUpdate)

    # LazyObjectsDict dict-protocol compatibility (==, |, setdefault).
    from pyrogram.raw.core.lazy_objects import LazyObjectsDict

    lazy = LazyObjectsDict({raw.types.UpdateUserStatus.ID: ("pyrogram.raw.types.update_user_status", "UpdateUserStatus")})
    assert lazy != {}
    assert lazy == {raw.types.UpdateUserStatus.ID: raw.types.UpdateUserStatus}
    lazy2 = LazyObjectsDict({raw.types.UpdateUserStatus.ID: ("pyrogram.raw.types.update_user_status", "UpdateUserStatus")})
    assert lazy2.setdefault(raw.types.UpdateUserStatus.ID, None) is raw.types.UpdateUserStatus
    assert (lazy2 | {1: "x"})[raw.types.UpdateUserStatus.ID] is raw.types.UpdateUserStatus

    # Concurrent lookup on lazy raw.all.objects resolves identical classes across threads.
    target_ids = [raw.types.UpdateUserStatus.ID, raw.types.MessageEntityTonAddress.ID]

    def fetch(cid: int):
        return raw.all.objects[cid]

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(fetch, cid) for cid in target_ids * 16]
        results = [f.result() for f in futs]
    assert all(r is raw.types.UpdateUserStatus for r in results[::2])
    assert all(r is raw.types.MessageEntityTonAddress for r in results[1::2])
