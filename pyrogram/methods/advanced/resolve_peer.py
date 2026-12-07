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

import re

import pyrogram
from pyrogram import enums, raw, utils
from pyrogram.errors import PeerIdInvalid


class ResolvePeer:
    async def _resolve_peer_from_message_cache(
        self: pyrogram.Client,
        peer_id: int,
    ) -> raw.types.InputPeerUserFromMessage | raw.types.InputPeerChannelFromMessage | None:
        for (_, message_id), parsed_message in self.message_cache._cache.items():
            if not parsed_message or parsed_message.chat is None or parsed_message.raw is None:
                continue

            if parsed_message.chat.type not in (
                enums.ChatType.GROUP,
                enums.ChatType.SUPERGROUP,
                enums.ChatType.FORUM,
            ):
                continue

            raw_message = parsed_message.raw

            source_peer = raw_message.peer_id
            sender_peer = raw_message.from_id or source_peer
            if not isinstance(sender_peer, (raw.types.PeerUser, raw.types.PeerChannel)):
                continue
            if utils.get_peer_id(sender_peer) != peer_id:
                continue

            if isinstance(source_peer, raw.types.PeerChat):
                input_peer = raw.types.InputPeerChat(
                    chat_id=source_peer.chat_id,
                )
            elif isinstance(source_peer, raw.types.PeerChannel):
                access_hash = getattr(parsed_message.chat.raw, "access_hash", None)
                if access_hash is None or parsed_message.chat.id != utils.get_peer_id(source_peer):
                    continue
                input_peer = raw.types.InputPeerChannel(
                    channel_id=source_peer.channel_id,
                    access_hash=access_hash,
                )
            else:
                continue

            if isinstance(sender_peer, raw.types.PeerUser):
                return raw.types.InputPeerUserFromMessage(
                    peer=input_peer, msg_id=message_id, user_id=sender_peer.user_id
                )
            return raw.types.InputPeerChannelFromMessage(
                peer=input_peer, msg_id=message_id, channel_id=sender_peer.channel_id
            )

        return None

    async def resolve_peer(self: pyrogram.Client, peer_id: int | str) -> raw.base.InputPeer | None:
        """Get the InputPeer of a known peer id. Useful whenever an InputPeer type is required.

        .. note::

            This is a utility method intended to be used **only** when working with raw
            :obj:`functions <pyrogram.raw.functions>` (i.e: a Telegram API method you wish to use which is not
            available yet in the Client class as an easy-to-use method).

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            peer_id (``int`` | ``str``):
                The peer id you want to extract the InputPeer from.
                Can be a direct id (int), a username (str), a link (str) or a phone number (str).

        Returns:
            :obj:`~pyrogram.raw.base.InputPeer` | ``None``: On success, the resolved peer id is returned in
            form of an InputPeer object, otherwise, in case *peer_id* is None, None is returned.

        Raises:
            KeyError: In case the peer doesn't exist in the internal database.
        """
        if not self.is_connected:
            raise ConnectionError("Client has not been started yet")

        if peer_id is None:
            return None

        if peer_id in ("self", "me"):
            return raw.types.InputPeerSelf()

        if peer_id == "empty":
            return raw.types.InputPeerEmpty()

        if isinstance(peer_id, int):
            try:
                return await self.storage.get_peer_by_id(peer_id)
            except KeyError:
                peer_type = utils.get_peer_type(peer_id)

                if peer_type == "user":
                    await self.fetch_peers(
                        await self.invoke(
                            raw.functions.users.GetUsers(
                                id=[
                                    raw.types.InputUser(
                                        user_id=utils.get_raw_peer_id(peer_id), access_hash=0
                                    )
                                ]
                            )
                        )
                    )
                elif peer_type == "chat":
                    await self.invoke(
                        raw.functions.messages.GetChats(id=[utils.get_raw_peer_id(peer_id)])
                    )
                else:
                    await self.invoke(
                        raw.functions.channels.GetChannels(
                            id=[
                                raw.types.InputChannel(
                                    channel_id=utils.get_raw_peer_id(peer_id), access_hash=0
                                )
                            ]
                        )
                    )

                try:
                    return await self.storage.get_peer_by_id(peer_id)
                except KeyError as e:
                    from_message = await self._resolve_peer_from_message_cache(peer_id=peer_id)

                    if from_message is not None:
                        return from_message

                    raise PeerIdInvalid from e
        elif isinstance(peer_id, str):
            phone = re.sub(r"[+()\s-]", "", peer_id)

            if phone.isdigit():
                try:
                    return await self.storage.get_peer_by_phone_number(phone)
                except KeyError:
                    r = await self.invoke(raw.functions.contacts.ResolvePhone(phone=phone))

                    try:
                        return await self.storage.get_peer_by_id(utils.get_peer_id(r.peer))
                    except KeyError as e:
                        from_message = await self._resolve_peer_from_message_cache(
                            peer_id=utils.get_peer_id(r.peer)
                        )

                        if from_message is not None:
                            return from_message

                        raise PeerIdInvalid from e
            else:
                username = None
                channel_id = None

                match = self.CHANNEL_MESSAGE_LINK_RE.match(peer_id.lower())

                if match:
                    try:
                        channel_id = utils.get_channel_id(int(match.group(1)))
                    except ValueError:
                        username = match.group(1)
                else:
                    username = re.sub(r"[@+\s]", "", peer_id.lower())

                if channel_id:
                    try:
                        return await self.storage.get_peer_by_id(channel_id)
                    except KeyError as e:
                        from_message = await self._resolve_peer_from_message_cache(
                            peer_id=channel_id
                        )

                        if from_message is not None:
                            return from_message

                        raise PeerIdInvalid from e
                elif username:
                    try:
                        return await self.storage.get_peer_by_username(username)
                    except KeyError:
                        r = await self.invoke(
                            raw.functions.contacts.ResolveUsername(username=username)
                        )

                        try:
                            return await self.storage.get_peer_by_id(utils.get_peer_id(r.peer))
                        except KeyError as e:
                            from_message = await self._resolve_peer_from_message_cache(
                                peer_id=utils.get_peer_id(r.peer)
                            )

                            if from_message is not None:
                                return from_message

                            raise PeerIdInvalid from e
                else:
                    raise PeerIdInvalid
        else:
            raise PeerIdInvalid
