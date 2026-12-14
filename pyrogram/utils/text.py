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
from pyrogram import enums, raw, types
from pyrogram.types.messages_and_media.message import Str


async def parse_text_entities(
    client: pyrogram.Client,
    text: str,
    parse_mode: enums.ParseMode | None,
    entities: list[types.MessageEntity] | None,
) -> dict[str, str | list[raw.base.MessageEntity] | None]:
    if entities:
        # Inject the client instance because parsing user mentions requires it
        for entity in entities:
            entity._client = client

        raw_entities: list[raw.base.MessageEntity] | None = [
            await entity.write() for entity in entities
        ] or None
    else:
        text, raw_entities = (await client.parser.parse(text, parse_mode)).values()

    return {"message": text, "entities": raw_entities}


async def parse_text_with_entities(client, message: raw.types.TextWithEntities, users):
    entities = types.List(
        filter(
            lambda x: x is not None,
            [
                await types.MessageEntity._parse(client, entity, users)
                for entity in getattr(message, "entities", None) or []
            ],
        )
    )

    return {
        "text": Str(getattr(message, "text", "")).init(entities) or None,
        "entities": entities or None,
    }


def split_text(text: str, max_length: int = 4096) -> list[str]:
    """Split text into chunks no longer than max_length"""
    if len(text) <= max_length:
        return [text]

    chunks = []
    remaining = text

    while remaining:
        if len(remaining) <= max_length:
            chunks.append(remaining)
            break

        cut = remaining[:max_length]

        last_newline = cut.rfind("\n")

        if last_newline > 0:
            chunk = cut[:last_newline]
            remaining = remaining[last_newline + 1 :]
        else:
            last_space = cut.rfind(" ")

            if last_space > 0 and last_space > len(cut) // 2:
                chunk = cut[:last_space]
                remaining = remaining[last_space + 1 :]
            else:
                chunk = cut
                remaining = remaining[max_length:]

        if chunk:
            chunks.append(chunk)

    return chunks


_LEADING_TAG_WS_RE = re.compile(r"^\s*(<[\w<>=\s\"]*>)\s*")
_TRAILING_TAG_RE = re.compile(r"(</[\w</>]*>)$")
_FIRST_URL_RE = re.compile(
    r"(https?):\/\/([\w_-]+(?:(?:\.[\w_-]+)+))([\w.,@?^=%&:\/~+#-]*[\w@?^=%&\/~+#-])"
)


def strip_edge_tag_whitespace(text: str) -> str:
    if not text:
        return text
    if text[0] == "<" or text[0].isspace():
        text = _LEADING_TAG_WS_RE.sub(r"\1", text)
    stripped_right = text.rstrip()
    if stripped_right.endswith(">"):
        match = _TRAILING_TAG_RE.search(stripped_right)
        if match:
            text = stripped_right[: match.start()].rstrip() + match.group(1)
    return text


def get_first_url(text):
    if not text or "http" not in text:
        return None
    text = strip_edge_tag_whitespace(text)
    match = _FIRST_URL_RE.search(text)
    return f"{match.group(1)}://{match.group(2)}{match.group(3)}" if match else None
