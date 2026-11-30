import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import CopyMessage
from telethon import types

from app.repost_caption import can_copy_with_plain_caption
from app.send_intent import PublicationWriteUnavailable
from app.sender_botapi_copy_helpers import SenderBotApiCopyHelpers
from app.transport_policy import TransportRateLimited


def _message():
    photo = types.Photo(id=1, access_hash=2, file_reference=b"x", date=None, sizes=[], dc_id=1)
    return SimpleNamespace(media=types.MessageMediaPhoto(photo=photo))


def _caption(mode="copy_first"):
    return {"text": "Literal <b> & 🔥", "mode": mode, "entities": []}


def test_plain_media_only():
    assert can_copy_with_plain_caption(_message(), _caption())
    assert not can_copy_with_plain_caption(_message(), _caption("builder_first"))
    assert not can_copy_with_plain_caption(SimpleNamespace(media=None), _caption())
    msg = _message()
    msg.grouped_id = 1
    assert not can_copy_with_plain_caption(msg, _caption())
    msg.grouped_id = None
    msg.noforwards = True
    assert not can_copy_with_plain_caption(msg, _caption())


def _helper(exc=None):
    bot = SimpleNamespace(copy_message=AsyncMock(return_value=SimpleNamespace(message_id=42), side_effect=exc))
    owner = SimpleNamespace(bot=bot, _extract_sent_message_ids=lambda sent: [sent.message_id])
    return SenderBotApiCopyHelpers(owner), bot


def test_copy_caption_literal_and_thread():
    helper, bot = _helper()
    result = asyncio.run(helper.copy_single_via_bot(-1001, -1002, 3, 4, caption=_caption()["text"]))
    assert result["sent_ids"] == [42]
    bot.copy_message.assert_awaited_once_with(
        chat_id=-1002, from_chat_id=-1001, message_id=3, message_thread_id=4,
        caption=_caption()["text"], parse_mode=None, caption_entities=[],
    )


@pytest.mark.parametrize("error,definite", [
    (TelegramBadRequest, True), (TelegramForbiddenError, True), (TelegramNetworkError, False),
])
@pytest.mark.parametrize("caption", [None, "new"])
def test_copy_rejection_classification(error, definite, caption):
    helper, bot = _helper(error(method=CopyMessage(chat_id=1, from_chat_id=2, message_id=3), message="test"))
    result = asyncio.run(helper.copy_single_via_bot(2, 1, 3, None, caption=caption))
    assert result["definitely_rejected"] is definite
    assert result["attempted"]
    assert not result["sent_ids"]
    assert bot.copy_message.await_count == 1


def test_rate_limit_is_deferred():
    helper, _ = _helper(TelegramRetryAfter(
        method=CopyMessage(chat_id=1, from_chat_id=2, message_id=3), message="test", retry_after=10,
    ))
    with pytest.raises(TransportRateLimited):
        asyncio.run(helper.copy_single_via_bot(2, 1, 3, None, caption="new"))


@pytest.mark.parametrize("caption", [None, "new"])
def test_preflight_write_unavailable_is_not_an_uncertain_rpc(caption):
    helper, bot = _helper(PublicationWriteUnavailable("durable evidence unavailable"))
    with pytest.raises(PublicationWriteUnavailable):
        asyncio.run(helper.copy_single_via_bot(2, 1, 3, None, caption=caption))
    assert bot.copy_message.await_count == 1
