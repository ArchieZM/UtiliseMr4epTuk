__version__ = (1, 2, 5)

# meta developer: @Mr4epTuk
# scope: hikka_only

import re
import logging
from .. import loader, utils
from herokutl import TelegramClient
from herokutl.extensions import html as tl_html
from herokutl.tl.functions.messages import EditMessageRequest as TLEditMessage
from herokutl.types import Message
from herokutl.tl.types import (
    MessageEntityCustomEmoji,
    MessageEntityTextUrl,
    MessageEntityPre,
    MessageEntityCode,
    UpdateEditMessage,
    UpdateEditChannelMessage,
    InputPeerSelf,
    InputPeerUser,
)

logger = logging.getLogger(__name__)

_EMOJI_TAG_RE = re.compile(
    r'<emoji\s+document_id=["\x27]?(\d+)["\x27]?[^>]*>([^<]*)</emoji>'
)
_TG_EMOJI_TAG_RE = re.compile(
    r'<tg-emoji\s+emoji-id=["\x27]?(\d+)["\x27]?[^>]*>([^<]*)</tg-emoji>'
)

_CODE_BLOCK_RE = re.compile(r"(<pre\b[^>]*>.*?</pre>)", re.DOTALL)
_INLINE_CODE_RE = re.compile(r"(<code\b[^>]*>.*?</code>)", re.DOTALL)

_TOKEN_PREFIX = "EXEMOJI_BLK_"

_BOT_METHODS = (
    "send_message",
    "edit_message_text",
    "send_photo",
    "send_video",
    "send_document",
    "send_animation",
    "send_audio",
    "send_voice",
    "edit_message_caption",
    "edit_message_media",
    "send_media_group",
)

_TEXT_KEYS = ("text", "caption", "title")


@loader.tds
class ExteraEmojiMod(loader.Module):
    """Made for ExteraGram (AyuGram) users without Telegram Premium.

    How it works: Replaces ALL outgoing premium emoji with links
    tg://emoji?id=... BEFORE they leave Userbot. ExteraGram (AyuGram) users
    can see all the premium emoji that will be in Heroku even without
    a Premium subscription, and also supports modules."""

    strings = {
        "name": "ExteraEmoji",
        "cfg_enabled": "Enable replacement",
        "cfg_enabled_doc": "Enable/disable premium emoji → link conversion",
        "cfg_ignored": "Ignored chats",
        "cfg_ignored_doc": "Chat IDs where replacement is skipped (Saved Messages auto-ignored)",
        "_cls_doc": "Made for ExteraGram (AyuGram) users without Telegram Premium.\n\nHow it works: Replaces ALL outgoing premium emoji with links tg://emoji?id=... BEFORE they leave Userbot. ExteraGram (AyuGram) users can see all the premium emoji that will be in Heroku even without a Premium subscription, and also supports modules.",
        "toggled_on": "✅ <b>ExteraEmoji is now ON</b>\n\n<tg-emoji emoji-id=5463001519211161219>❤</tg-emoji><tg-emoji emoji-id=5463227726548707612>❤</tg-emoji><tg-emoji emoji-id=5463115636492217326>❤</tg-emoji><tg-emoji emoji-id=5463078158607591121>❤</tg-emoji> ← check",
        "toggled_off": "❌ <b>ExteraEmoji is now OFF</b>\n\n<tg-emoji emoji-id=5463001519211161219>❤</tg-emoji><tg-emoji emoji-id=5463227726548707612>❤</tg-emoji><tg-emoji emoji-id=5463115636492217326>❤</tg-emoji><tg-emoji emoji-id=5463078158607591121>❤</tg-emoji> ← check",
    }

    strings_ru = {
        "name": "ExteraEmoji",
        "cfg_enabled": "Включить замену",
        "cfg_enabled_doc": "Включить/выключить замену премиум-эмодзи на ссылки",
        "cfg_ignored": "Игнорируемые чаты",
        "cfg_ignored_doc": "ID чатов где замена не производится (Избранное авто-игнорируется)",
        "_cls_doc": "Сделано для пользователей ExteraGram (AyuGram) без Telegram Premium.\n\nКак работает: Заменяет ВСЕ исходящие премиум-эмоджи на ссылки tg://emoji?id=... ДО того, как они покинут Userbot'а. Пользователи ExteraGram (AyuGram) могут видеть все премиум эмодзи которые будут в Heroku даже без подписки Premium, а также поддерживает модули.",
        "toggled_on": "✅ <b>ExteraEmoji ВКЛЮЧЕН</b>\n\n<tg-emoji emoji-id=5463001519211161219>❤</tg-emoji><tg-emoji emoji-id=5463227726548707612>❤</tg-emoji><tg-emoji emoji-id=5463115636492217326>❤</tg-emoji><tg-emoji emoji-id=5463078158607591121>❤</tg-emoji> ← проверка",
        "toggled_off": "❌ <b>ExteraEmoji ВЫКЛЮЧЕН</b>\n\n<tg-emoji emoji-id=5463001519211161219>❤</tg-emoji><tg-emoji emoji-id=5463227726548707612>❤</tg-emoji><tg-emoji emoji-id=5463115636492217326>❤</tg-emoji><tg-emoji emoji-id=5463078158607591121>❤</tg-emoji> ← проверка",
    }
