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
import inspect
import logging
import threading
from typing import Any

import pyrogram
from pyrogram import raw, utils
from pyrogram.session.session import SessionCleanupError, _cleanup_caller, _finish_cleanup
from pyrogram.handlers import (
    BusinessConnectionHandler,
    BusinessMessageHandler,
    CallbackQueryHandler,
    ChatBoostHandler,
    ChatJoinRequestHandler,
    ChatMemberUpdatedHandler,
    ChosenInlineResultHandler,
    DeletedBusinessMessagesHandler,
    DeletedMessagesHandler,
    EditedBusinessMessageHandler,
    EditedMessageHandler,
    ErrorHandler,
    GuestMessageHandler,
    Handler,
    InlineQueryHandler,
    ManagedBotUpdatedHandler,
    MessageHandler,
    MessageReactionCountHandler,
    MessageReactionHandler,
    PollHandler,
    PreCheckoutQueryHandler,
    PurchasedPaidMediaHandler,
    RawUpdateHandler,
    SharedWidgetQueryHandler,
    ShippingQueryHandler,
    StoppedMessageGenerationHandler,
    StoryHandler,
    UserStatusHandler,
    WidgetQueryHandler,
)
from pyrogram.raw.types import (
    UpdateBotBusinessConnect,
    UpdateBotCallbackQuery,
    UpdateBotChatBoost,
    UpdateBotChatInviteRequester,
    UpdateBotDeleteBusinessMessage,
    UpdateBotEditBusinessMessage,
    UpdateBotGuestChatQuery,
    UpdateBotInlineQuery,
    UpdateBotInlineSend,
    UpdateBotMessageReaction,
    UpdateBotMessageReactions,
    UpdateBotNewBusinessMessage,
    UpdateBotPrecheckoutQuery,
    UpdateBotPurchasedPaidMedia,
    UpdateBotShippingQuery,
    UpdateBotWidgetCopyQuery,
    UpdateBotWidgetQuery,
    UpdateBusinessBotCallbackQuery,
    UpdateChannelParticipant,
    UpdateChannelUserTyping,
    UpdateChatParticipant,
    UpdateChatUserTyping,
    UpdateDeleteChannelMessages,
    UpdateDeleteEphemeralMessages,
    UpdateDeleteMessages,
    UpdateEditChannelMessage,
    UpdateEditEphemeralMessage,
    UpdateEditMessage,
    UpdateEphemeralBotCallbackQuery,
    UpdateInlineBotCallbackQuery,
    UpdateInlineBotWidgetQuery,
    UpdateManagedBot,
    UpdateMessagePoll,
    UpdateMessagePollVote,
    UpdateNewChannelMessage,
    UpdateNewEphemeralMessage,
    UpdateNewMessage,
    UpdateNewScheduledMessage,
    UpdateStory,
    UpdateUserStatus,
    UpdateUserTyping,
)

log = logging.getLogger(__name__)


class _RawOnlyPacket(tuple):
    """Keep the existing three-item queue shape and freeze admission intent."""

    __slots__ = ()


class Dispatcher:
    NEW_MESSAGE_UPDATES = (
        UpdateNewMessage,
        UpdateNewChannelMessage,
        UpdateNewScheduledMessage,
        UpdateNewEphemeralMessage,
    )
    EDIT_MESSAGE_UPDATES = (UpdateEditMessage, UpdateEditChannelMessage, UpdateEditEphemeralMessage)
    DELETE_MESSAGES_UPDATES = (
        UpdateDeleteMessages,
        UpdateDeleteChannelMessages,
        UpdateDeleteEphemeralMessages,
    )
    CALLBACK_QUERY_UPDATES = (
        UpdateBotCallbackQuery,
        UpdateInlineBotCallbackQuery,
        UpdateBusinessBotCallbackQuery,
        UpdateEphemeralBotCallbackQuery,
    )
    CHAT_MEMBER_UPDATES = (UpdateChatParticipant, UpdateChannelParticipant)
    USER_STATUS_UPDATES = (UpdateUserStatus,)
    BOT_INLINE_QUERY_UPDATES = (UpdateBotInlineQuery,)
    WIDGET_QUERY_UPDATES = (UpdateBotWidgetQuery, UpdateInlineBotWidgetQuery)
    SHARED_WIDGET_QUERY_UPDATES = (UpdateBotWidgetCopyQuery,)
    POLL_UPDATES = (UpdateMessagePoll, UpdateMessagePollVote)
    CHOSEN_INLINE_RESULT_UPDATES = (UpdateBotInlineSend,)
    CHAT_JOIN_REQUEST_UPDATES = (UpdateBotChatInviteRequester,)
    NEW_STORY_UPDATES = (UpdateStory,)
    PRE_CHECKOUT_QUERY_UPDATES = (UpdateBotPrecheckoutQuery,)
    SHIPPING_QUERY_UPDATES = (UpdateBotShippingQuery,)
    MESSAGE_REACTION_UPDATES = (UpdateBotMessageReaction,)
    MESSAGE_REACTION_COUNT_UPDATES = (UpdateBotMessageReactions,)
    CHAT_BOOST_UPDATES = (UpdateBotChatBoost,)
    PURCHASED_PAID_MEDIA_UPDATES = (UpdateBotPurchasedPaidMedia,)
    BUSINESS_CONNECTION_UPDATES = (UpdateBotBusinessConnect,)
    NEW_BUSINESS_MESSAGE_UPDATES = (UpdateBotNewBusinessMessage,)
    EDITED_BUSINESS_MESSAGE_UPDATES = (UpdateBotEditBusinessMessage,)
    DELETED_BUSINESS_MESSAGES_UPDATES = (UpdateBotDeleteBusinessMessage,)
    MANAGED_BOT_UPDATES = (UpdateManagedBot,)
    GUEST_MESSAGE_UPDATES = (UpdateBotGuestChatQuery,)
    USER_TYPING_UPDATES = (UpdateUserTyping, UpdateChatUserTyping, UpdateChannelUserTyping)

    def __init__(self, client: pyrogram.Client):
        self.client = client

        self.handler_worker_tasks: list[asyncio.Task[None]] = []

        self.updates_queue: asyncio.Queue[
            tuple[raw.base.Update, dict[int, raw.base.User], dict[int, raw.base.Chat]] | None
        ] = asyncio.Queue()
        self.groups: dict[int, list[Handler[Any]]] = {}

        # `add_handler` is called from whatever thread the caller happens to be on, and every
        #  writer below reads `groups`, copies it and rebinds the attribute. Without this two
        #  threads read the same mapping and the second rebind drops the first one's handler:
        #  two threads registering 500 each ended with 551 of 1000. A `threading.Lock` rather
        #  than an `asyncio` one because none of these methods is a coroutine and a loop need
        #  not exist yet.
        self._groups_lock = threading.Lock()

        self._accepting_updates: bool = False

        async def message_parser(update, users, chats):
            return (
                await pyrogram.types.Message._parse(
                    self.client,
                    update.message,
                    users,
                    chats,
                    is_scheduled=isinstance(update, UpdateNewScheduledMessage),
                    replies=0 if getattr(update, "connection_id", None) else 1,
                    business_connection_id=getattr(update, "connection_id", None),
                    guest_query_id=getattr(update, "query_id", None),
                    raw_reply_to_message=getattr(update, "reply_to_message", None),
                ),
                MessageHandler,
            )

        async def edited_message_parser(update, users, chats):
            # Edited messages are parsed the same way as new messages, but the handler is different
            parsed, _ = await message_parser(update, users, chats)

            return (parsed, EditedMessageHandler)

        async def deleted_messages_parser(update, users, chats):
            return (
                await utils.parse_deleted_messages(self.client, update, users, chats),
                DeletedMessagesHandler,
            )

        async def callback_query_parser(update, users, chats):
            return (
                await pyrogram.types.CallbackQuery._parse(self.client, update, users, chats),
                CallbackQueryHandler,
            )

        async def user_status_parser(update, users, chats):
            return (pyrogram.types.User._parse_user_status(self.client, update), UserStatusHandler)

        async def inline_query_parser(update, users, chats):
            return (
                await pyrogram.types.InlineQuery._parse(self.client, update, users),
                InlineQueryHandler,
            )

        async def widget_query_parser(update, users, chats):
            return (
                await pyrogram.types.WidgetQuery._parse(self.client, update, users, chats),
                WidgetQueryHandler,
            )

        async def shared_widget_query_parser(update, users, chats):
            return (
                await pyrogram.types.SharedWidgetQuery._parse(self.client, update, users, chats),
                SharedWidgetQueryHandler,
            )

        async def poll_parser(update, users, chats):
            return (
                await pyrogram.types.Poll._parse_update(self.client, update, users, chats),
                PollHandler,
            )

        async def chosen_inline_result_parser(update, users, chats):
            return (
                await pyrogram.types.ChosenInlineResult._parse(self.client, update, users),
                ChosenInlineResultHandler,
            )

        async def chat_member_updated_parser(update, users, chats):
            return (
                await pyrogram.types.ChatMemberUpdated._parse(self.client, update, users, chats),
                ChatMemberUpdatedHandler,
            )

        async def chat_join_request_parser(update, users, chats):
            return (
                await pyrogram.types.ChatJoinRequest._parse(self.client, update, users, chats),
                ChatJoinRequestHandler,
            )

        async def story_parser(update, users, chats):
            return (
                await pyrogram.types.Story._parse(
                    self.client, update.story, update.peer, users, chats
                ),
                StoryHandler,
            )

        async def pre_checkout_query_parser(update, users, chats):
            return (
                await pyrogram.types.PreCheckoutQuery._parse(self.client, update, users),
                PreCheckoutQueryHandler,
            )

        async def shipping_query_parser(update, users, chats):
            return (
                await pyrogram.types.ShippingQuery._parse(self.client, update, users),
                ShippingQueryHandler,
            )

        async def message_reaction_parser(update, users, chats):
            return (
                await pyrogram.types.MessageReactionUpdated._parse(
                    self.client, update, users, chats
                ),
                MessageReactionHandler,
            )

        async def message_reaction_count_parser(update, users, chats):
            return (
                await pyrogram.types.MessageReactionCountUpdated._parse(
                    self.client, update, users, chats
                ),
                MessageReactionCountHandler,
            )

        async def chat_boost_parser(update, users, chats):
            return (
                await pyrogram.types.ChatBoostUpdated._parse(self.client, update, users, chats),
                ChatBoostHandler,
            )

        async def purchased_paid_media_parser(update, users, chats):
            return (
                await pyrogram.types.PurchasedPaidMedia._parse(self.client, update, users),
                PurchasedPaidMediaHandler,
            )

        async def business_connection_parser(update, users, chats):
            return (
                await pyrogram.types.BusinessConnection._parse(self.client, update, users),
                BusinessConnectionHandler,
            )

        async def business_message_parser(update, users, chats):
            # Business messages are parsed the same way as regular messages, but the handler is different
            parsed, _ = await message_parser(update, users, chats)

            return (parsed, BusinessMessageHandler)

        async def edited_business_message_parser(update, users, chats):
            # Edited messages are parsed the same way as regular messages, but the handler is different
            parsed, _ = await message_parser(update, users, chats)

            return (parsed, EditedBusinessMessageHandler)

        async def deleted_business_messages_parser(update, users, chats):
            # Deleted messages are parsed the same way as regular messages, but the handler is different
            parsed, _ = await deleted_messages_parser(update, users, chats)

            return (
                parsed,
                DeletedBusinessMessagesHandler,
            )

        async def managed_bot_parser(update, users, chats):
            return (
                await pyrogram.types.ManagedBotUpdated._parse(self.client, update, users),
                ManagedBotUpdatedHandler,
            )

        async def guest_message_parser(update, users, chats):
            # Guest messages are parsed the same way as new messages, but the handler is different
            # Pre-parse referenced messages so they get cached before the main message
            for ref in update.reference_messages or []:
                await pyrogram.types.Message._parse(self.client, ref, users, chats)

            parsed, _ = await message_parser(update, users, chats)

            return (parsed, GuestMessageHandler)

        async def user_typing_parser(
            update: raw.types.UpdateUserTyping
            | raw.types.UpdateChatUserTyping
            | raw.types.UpdateChannelUserTyping,
            users: dict[int, raw.base.User],
            chats: dict[int, raw.base.User],
        ):
            if isinstance(update.action, raw.types.SendMessageStopDraftAction):
                return (
                    await pyrogram.types.MessageGenerationStopped._parse(
                        self.client, update, users, chats
                    ),
                    StoppedMessageGenerationHandler,
                )
            return (None, type(None))

        self.update_parsers = {
            Dispatcher.NEW_MESSAGE_UPDATES: message_parser,
            Dispatcher.EDIT_MESSAGE_UPDATES: edited_message_parser,
            Dispatcher.DELETE_MESSAGES_UPDATES: deleted_messages_parser,
            Dispatcher.CALLBACK_QUERY_UPDATES: callback_query_parser,
            Dispatcher.USER_STATUS_UPDATES: user_status_parser,
            Dispatcher.BOT_INLINE_QUERY_UPDATES: inline_query_parser,
            Dispatcher.WIDGET_QUERY_UPDATES: widget_query_parser,
            Dispatcher.SHARED_WIDGET_QUERY_UPDATES: shared_widget_query_parser,
            Dispatcher.POLL_UPDATES: poll_parser,
            Dispatcher.CHOSEN_INLINE_RESULT_UPDATES: chosen_inline_result_parser,
            Dispatcher.CHAT_MEMBER_UPDATES: chat_member_updated_parser,
            Dispatcher.CHAT_JOIN_REQUEST_UPDATES: chat_join_request_parser,
            Dispatcher.NEW_STORY_UPDATES: story_parser,
            Dispatcher.PRE_CHECKOUT_QUERY_UPDATES: pre_checkout_query_parser,
            Dispatcher.SHIPPING_QUERY_UPDATES: shipping_query_parser,
            Dispatcher.MESSAGE_REACTION_UPDATES: message_reaction_parser,
            Dispatcher.MESSAGE_REACTION_COUNT_UPDATES: message_reaction_count_parser,
            Dispatcher.CHAT_BOOST_UPDATES: chat_boost_parser,
            Dispatcher.PURCHASED_PAID_MEDIA_UPDATES: purchased_paid_media_parser,
            Dispatcher.BUSINESS_CONNECTION_UPDATES: business_connection_parser,
            Dispatcher.NEW_BUSINESS_MESSAGE_UPDATES: business_message_parser,
            Dispatcher.EDITED_BUSINESS_MESSAGE_UPDATES: edited_business_message_parser,
            Dispatcher.DELETED_BUSINESS_MESSAGES_UPDATES: deleted_business_messages_parser,
            Dispatcher.MANAGED_BOT_UPDATES: managed_bot_parser,
            Dispatcher.GUEST_MESSAGE_UPDATES: guest_message_parser,
            Dispatcher.USER_TYPING_UPDATES: user_typing_parser,
        }

        self.update_parsers = {
            key: value for key_tuple, value in self.update_parsers.items() for key in key_tuple
        }
        self._update_handler_types: dict[type, type] = {
            key: handler_cls
            for key_tuple, handler_cls in (
                (Dispatcher.NEW_MESSAGE_UPDATES, MessageHandler),
                (Dispatcher.EDIT_MESSAGE_UPDATES, EditedMessageHandler),
                (Dispatcher.DELETE_MESSAGES_UPDATES, DeletedMessagesHandler),
                (Dispatcher.CALLBACK_QUERY_UPDATES, CallbackQueryHandler),
                (Dispatcher.USER_STATUS_UPDATES, UserStatusHandler),
                (Dispatcher.BOT_INLINE_QUERY_UPDATES, InlineQueryHandler),
                (Dispatcher.WIDGET_QUERY_UPDATES, WidgetQueryHandler),
                (Dispatcher.SHARED_WIDGET_QUERY_UPDATES, SharedWidgetQueryHandler),
                (Dispatcher.POLL_UPDATES, PollHandler),
                (Dispatcher.CHOSEN_INLINE_RESULT_UPDATES, ChosenInlineResultHandler),
                (Dispatcher.CHAT_MEMBER_UPDATES, ChatMemberUpdatedHandler),
                (Dispatcher.CHAT_JOIN_REQUEST_UPDATES, ChatJoinRequestHandler),
                (Dispatcher.NEW_STORY_UPDATES, StoryHandler),
                (Dispatcher.PRE_CHECKOUT_QUERY_UPDATES, PreCheckoutQueryHandler),
                (Dispatcher.SHIPPING_QUERY_UPDATES, ShippingQueryHandler),
                (Dispatcher.MESSAGE_REACTION_UPDATES, MessageReactionHandler),
                (Dispatcher.MESSAGE_REACTION_COUNT_UPDATES, MessageReactionCountHandler),
                (Dispatcher.CHAT_BOOST_UPDATES, ChatBoostHandler),
                (Dispatcher.PURCHASED_PAID_MEDIA_UPDATES, PurchasedPaidMediaHandler),
                (Dispatcher.BUSINESS_CONNECTION_UPDATES, BusinessConnectionHandler),
                (Dispatcher.NEW_BUSINESS_MESSAGE_UPDATES, BusinessMessageHandler),
                (Dispatcher.EDITED_BUSINESS_MESSAGE_UPDATES, EditedBusinessMessageHandler),
                (Dispatcher.DELETED_BUSINESS_MESSAGES_UPDATES, DeletedBusinessMessagesHandler),
                (Dispatcher.MANAGED_BOT_UPDATES, ManagedBotUpdatedHandler),
                (Dispatcher.GUEST_MESSAGE_UPDATES, GuestMessageHandler),
                (Dispatcher.USER_TYPING_UPDATES, StoppedMessageGenerationHandler),
            )
            for key in key_tuple
        }
        self._active_parsed_updates: frozenset[type] = frozenset()
        self._has_raw_handler: bool = False
        self._handler_index_groups: dict[int, list[Handler[Any]]] | None = None
        self._handler_index_sig: tuple[tuple[int, int], ...] = ()

    @staticmethod
    def _groups_signature(groups: dict[int, list[Handler[Any]]]) -> tuple[tuple[int, int], ...]:
        return tuple((g, len(hs)) for g, hs in groups.items())

    def _rebuild_handler_index(self, groups: dict[int, list[Handler[Any]]]) -> tuple[frozenset[type], bool]:
        """Compute which raw update types actually have a registered parsed handler."""
        registered_types: set[type] = set()
        has_raw = False
        for handlers in groups.values():
            for handler in handlers:
                if isinstance(handler, ErrorHandler):
                    continue
                if isinstance(handler, RawUpdateHandler):
                    has_raw = True
                    continue
                registered_types.add(type(handler))
        if not registered_types:
            active = frozenset()
        else:
            active = frozenset(
                update_cls
                for update_cls, target_handler_cls in self._update_handler_types.items()
                if any(issubclass(reg_cls, target_handler_cls) or issubclass(target_handler_cls, reg_cls) for reg_cls in registered_types)
            )
        self._active_parsed_updates = active
        self._has_raw_handler = has_raw
        self._handler_index_groups = groups
        self._handler_index_sig = self._groups_signature(groups)
        return active, has_raw

    # Rebuilds the queue for the loop about to run it. Why, on
    #  `Client._rebuild_loop_bound_state`.
    def _rebuild_loop_bound_state(self) -> None:
        self.updates_queue = asyncio.Queue()

    async def start(self):
        self._rebuild_loop_bound_state()

        # Open before `start_handler`, not when the workers exist: an update arriving while it
        #  runs is delivered once they start, and its `pts` is already saved by then.
        self._accepting_updates = not self.client.no_updates

        if callable(self.client.start_handler):
            try:
                await self.client.start_handler(self.client)
            except Exception as e:
                log.exception(e)

        if not self.client.no_updates:
            for _ in range(self.client.workers):
                self.handler_worker_tasks.append(asyncio.create_task(self.handler_worker()))

            log.info("Started %s HandlerTasks", self.client.workers)

            if not self.client.skip_updates:
                await self.client.recover_gaps()

    async def stop(self, clear_handlers: bool = True):
        self._accepting_updates = False
        await _finish_cleanup(self._stop_workers(clear_handlers))

    async def _stop_workers(self, clear_handlers: bool):
        failures = []
        if callable(self.client.stop_handler):
            try:
                await self.client.stop_handler(self.client)
            except Exception as e:
                log.exception(e)
            except asyncio.CancelledError as error:
                failures.append(("stop-handler", error))

        if not self.client.no_updates:
            # Closed before the sentinels go in, so `enqueue` drops what arrives from here on
            #  instead of queueing it behind them for no worker.
            self._accepting_updates = False

            for _ in self.handler_worker_tasks:
                self.updates_queue.put_nowait(None)

            for index, handler_worker_task in enumerate(self.handler_worker_tasks):
                if handler_worker_task is _cleanup_caller():
                    failures.append(
                        (f"worker-{index}", RuntimeError("Dispatcher worker is still running"))
                    )
                    continue
                try:
                    await handler_worker_task
                except (Exception, asyncio.CancelledError) as error:
                    # A failed/cancelled worker is finished, not permission to
                    # abandon independent workers before their storage closes.
                    failures.append((f"worker-{index}", error))

            self.handler_worker_tasks[:] = [
                task for task in self.handler_worker_tasks if not task.done()
            ]

            if clear_handlers:
                with self._groups_lock:
                    self.groups = {}
                    self._rebuild_handler_index(self.groups)

            log.info("Stopped %s HandlerTasks", self.client.workers)

        if failures:
            raise SessionCleanupError(failures)

    def enqueue(
        self,
        update: raw.base.Update,
        *,
        users: dict[int, raw.base.User],
        chats: dict[int, raw.base.Chat],
        parse: bool = True,
    ) -> None:
        # Only `start()` spawns the workers that drain the queue, so a client that only called
        #  `connect()` queued every update forever. Nothing is lost by dropping: `start()`
        #  replaces the queue, so a packet put before it never reached a worker either.
        if not self._accepting_updates:
            return

        packet = (update, users, chats)
        self.updates_queue.put_nowait(packet if parse else _RawOnlyPacket(packet))

    def add_handler(self, handler: Handler[Any], group: int) -> None:
        with self._groups_lock:
            groups = self._copy_groups()
            groups.setdefault(group, []).append(handler)

            self.groups = dict(sorted(groups.items()))
            self._rebuild_handler_index(self.groups)

    def remove_handler(self, handler: Handler[Any], group: int) -> None:
        with self._groups_lock:
            if group not in self.groups:
                raise ValueError(f"Group {group} does not exist. Handler was not removed.")

            groups = self._copy_groups()
            groups[group].remove(handler)

            if not groups[group]:
                del groups[group]

            self.groups = groups
            self._rebuild_handler_index(self.groups)

    def _copy_groups(self) -> dict[int, list[Handler[Any]]]:
        """A copy the registration methods edit, so a dispatching worker keeps the old one."""
        return {group: list(handlers) for group, handlers in self.groups.items()}

    async def handler_worker(self) -> None:
        while True:
            packet = await self.updates_queue.get()

            if packet is None:
                break

            try:
                groups = self.groups
                if not groups:
                    continue
                if (
                    self._handler_index_groups is not groups
                    or self._groups_signature(groups) != self._handler_index_sig
                ):
                    active_parsed, has_raw = self._rebuild_handler_index(groups)
                else:
                    active_parsed = self._active_parsed_updates
                    has_raw = self._has_raw_handler

                update, users, chats = packet
                update_cls = type(update)
                if isinstance(packet, _RawOnlyPacket):
                    parser = None
                elif update_cls in active_parsed or update_cls not in self._update_handler_types:
                    parser = self.update_parsers.get(update_cls, None)
                else:
                    parser = None

                if parser is None and not has_raw:
                    continue

                parsed_update, handler_type = (
                    await parser(update, users, chats) if parser is not None else (None, type(None))
                )

                for group in groups.values():
                    for handler in group:
                        if isinstance(handler, ErrorHandler):
                            continue

                        args: tuple[Any, ...] | None = None

                        if isinstance(handler, handler_type):
                            try:
                                if await handler.check(self.client, parsed_update):
                                    args = (parsed_update,)
                            except Exception as e:
                                log.exception(e)
                                continue

                        elif isinstance(handler, RawUpdateHandler):
                            try:
                                if await handler.check(self.client, update):
                                    args = (update, users, chats)
                            except Exception as e:
                                log.exception(e)
                                continue

                        if args is None:
                            continue

                        try:
                            if inspect.iscoroutinefunction(handler.callback):
                                await handler.callback(self.client, *args)
                            else:
                                await asyncio.get_running_loop().run_in_executor(
                                    self.client.executor,
                                    handler.callback,
                                    self.client,
                                    *args,
                                )
                        except pyrogram.StopPropagation:
                            raise
                        except pyrogram.ContinuePropagation:
                            continue
                        except Exception as exc:
                            await self.handle_update_handler_exception(
                                exc,
                                handler,
                                update,
                                users,
                                chats,
                            )

                        break
            except pyrogram.StopPropagation:
                pass
            except Exception as e:
                log.exception(e)

    async def handle_update_handler_exception(
        self,
        exc: Exception,
        update_handler: Handler[Any],
        update: pyrogram.raw.base.Update,
        users: dict[int, pyrogram.raw.base.User],
        chats: dict[int, pyrogram.raw.base.Chat],
    ) -> None:
        handled = False
        try:
            for group in self.groups.values():
                for handler in group:
                    if not isinstance(handler, ErrorHandler):
                        continue

                    if not isinstance(exc, handler.exceptions):
                        continue

                    try:
                        if inspect.iscoroutinefunction(handler.callback):
                            await handler.callback(
                                self.client, exc, update_handler, update, users, chats
                            )
                        else:
                            await asyncio.get_running_loop().run_in_executor(
                                self.client.executor,
                                handler.callback,
                                self.client,
                                exc,
                                update_handler,
                                update,
                                users,
                                chats,
                            )
                    except pyrogram.StopPropagation:
                        handled = True
                        raise
                    except pyrogram.ContinuePropagation:
                        handled = True
                        continue
                    except Exception:
                        log.exception("Error handler raised an exception:")
                    else:
                        handled = True

                    break
        except pyrogram.StopPropagation:
            pass
        finally:
            if not handled:
                log.error(
                    f"Unexpected exception raised in {type(update_handler).__name__}:",
                    exc_info=(type(exc), exc, exc.__traceback__),
                )
