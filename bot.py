# bot.py
# aiogram v3.x
#
# ВЕРСИЯ "БОЛЬШОГО" БОТА БЕЗ REVIEW_TOPIC_ID (без форумов/топиков)
#
# Что сделано:
# 1) УБРАН "Источник" из карточки найденного продукта.
# 2) В дневник и итоги добавлены Б/Ж/У (хранятся и суммируются).
# 3) Фото-режим: пользователь отправляет фото -> бот отправляет фото в обычную группу REVIEW_GROUP_ID
#    с RID и шаблоном. Вы отвечаете в группе командой:
#    /resolve RID name|grams|kcal100|p100|f100|c100; name2|grams|kcal100|p100|f100|c100
#    После этого бот:
#      - отправляет пользователю результат (как будто от бота)
#      - добавляет всё в дневник
# 4) REVIEW_TOPIC_ID полностью удалён и нигде не используется.
#
# .env минимум:
# BOT_TOKEN=...
# REVIEW_GROUP_ID=-1001234567890
#
# Опционально:
# HF_API_TOKEN=... (для подписи-caption к фото заявке, не обязательно)
# HF_MODEL=Salesforce/blip-image-captioning-base
# HF_TIMEOUT=25
# EDAMAM_APP_ID=...
# EDAMAM_APP_KEY=...
# USE_EDAMAM=1
# CHANNELS=@channel1,@channel2
# SUGGEST_CHAT=@Andreqq3
# BOT_TZ=Europe/Amsterdam
# DATA_DIR=./data

import asyncio
import json
import logging
import os
import random
import re
import sqlite3
import time
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timedelta
from difflib import SequenceMatcher
from io import BytesIO
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from aiogram import Bot, Dispatcher, F, types
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from dotenv import load_dotenv

try:
    from PIL import Image
except Exception:
    Image = None  # type: ignore

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None  # type: ignore


# =========================
# ENV / SETTINGS
# =========================
load_dotenv()

BOT_TOKEN = (os.getenv("BOT_TOKEN", "") or "").strip()
REVIEW_GROUP_ID = int((os.getenv("REVIEW_GROUP_ID", "0") or "0").strip())  # Обычная группа (НЕ форум)

HF_API_TOKEN = (os.getenv("HF_API_TOKEN", "") or "").strip()
HF_MODEL = (os.getenv("HF_MODEL", "Salesforce/blip-image-captioning-base") or "Salesforce/blip-image-captioning-base").strip()
HF_TIMEOUT = int((os.getenv("HF_TIMEOUT", "25") or "25").strip())

EDAMAM_APP_ID = (os.getenv("EDAMAM_APP_ID", "") or "").strip()
EDAMAM_APP_KEY = (os.getenv("EDAMAM_APP_KEY", "") or "").strip()
USE_EDAMAM = (os.getenv("USE_EDAMAM", "1") or "1").strip().lower() in ("1", "true", "yes")

CHANNELS_RAW = (os.getenv("CHANNELS", "") or "").strip()
CHANNELS = [c.strip() for c in CHANNELS_RAW.split(",") if c.strip()] if CHANNELS_RAW else []

SUGGEST_CHAT = (os.getenv("SUGGEST_CHAT", "@Andreqq3") or "@Andreqq3").strip()

BOT_TZ_NAME = (os.getenv("BOT_TZ", "Europe/Amsterdam") or "Europe/Amsterdam").strip()
BOT_TZ = ZoneInfo(BOT_TZ_NAME) if ZoneInfo else None

DATA_DIR = (os.getenv("DATA_DIR", "./data") or "./data").strip()

# JSON базы (совместимость со старыми названиями)
RU_JSON_PATH = os.path.join(DATA_DIR, "ru_food.json")
RU_JSON_PATH_OLD = os.path.join(DATA_DIR, "ru_foods.json")
EN_JSON_PATH = os.path.join(DATA_DIR, "en_food.json")
EN_JSON_PATH_OLD = os.path.join(DATA_DIR, "en_foods.json")

DB_PATH = os.path.join(DATA_DIR, "foods.sqlite")
USERS_DATA_PATH = os.path.join(DATA_DIR, "users_data.json")

DB_USER_VERSION = 2  # bump when schema changes


# =========================
# BOT INIT
# =========================
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher(storage=MemoryStorage())


# =========================
# FSM STATES
# =========================
class FoodStates(StatesGroup):
    waiting_for_food_name = State()
    waiting_for_pick_variant = State()
    waiting_for_food_weight = State()


class PhotoStates(StatesGroup):
    waiting_for_photo = State()


# =========================
# TIME HELPERS
# =========================
def now_local() -> datetime:
    return datetime.now(tz=BOT_TZ) if BOT_TZ else datetime.now()


def today_str() -> str:
    return now_local().strftime("%Y-%m-%d")


# =========================
# PERSISTENT USER DATA
# =========================
user_data: Dict[int, Dict[str, Any]] = {}
_user_data_lock = asyncio.Lock()
_save_task: Optional[asyncio.Task] = None


def _ensure_data_dir() -> None:
    os.makedirs(DATA_DIR, exist_ok=True)


def _load_users_data_sync() -> Dict[int, Dict[str, Any]]:
    _ensure_data_dir()
    if not os.path.exists(USERS_DATA_PATH):
        return {}
    try:
        with open(USERS_DATA_PATH, "r", encoding="utf-8") as f:
            raw = json.load(f)
        out: Dict[int, Dict[str, Any]] = {}
        for k, v in (raw or {}).items():
            try:
                out[int(k)] = v
            except Exception:
                continue
        return out
    except Exception:
        return {}


def _save_users_data_sync(data: Dict[int, Dict[str, Any]]) -> None:
    _ensure_data_dir()
    raw = {str(k): v for k, v in data.items()}
    tmp = USERS_DATA_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(raw, f, ensure_ascii=False, indent=2)
    os.replace(tmp, USERS_DATA_PATH)


async def schedule_save_users_data(delay: float = 0.4) -> None:
    global _save_task
    async with _user_data_lock:
        if _save_task and not _save_task.done():
            return

        async def _delayed():
            await asyncio.sleep(delay)
            async with _user_data_lock:
                await asyncio.to_thread(_save_users_data_sync, user_data)

        _save_task = asyncio.create_task(_delayed())


async def init_users_data() -> None:
    global user_data
    user_data = await asyncio.to_thread(_load_users_data_sync)


def _fresh_day_obj() -> Dict[str, Any]:
    return {
        "foods": [],
        "total_calories": 0.0,
        "total_p": 0.0,
        "total_f": 0.0,
        "total_c": 0.0,
        "date": today_str(),
        "daily_sent": False,
    }


def get_user_data(uid: int) -> Dict[str, Any]:
    if uid not in user_data:
        user_data[uid] = _fresh_day_obj()
        return user_data[uid]
    if user_data[uid].get("date") != today_str():
        user_data[uid] = _fresh_day_obj()

    # backward compat
    user_data[uid].setdefault("total_p", 0.0)
    user_data[uid].setdefault("total_f", 0.0)
    user_data[uid].setdefault("total_c", 0.0)
    return user_data[uid]


# =========================
# KEYBOARDS
# =========================
def kb_channels() -> InlineKeyboardMarkup:
    rows = []
    for ch in CHANNELS:
        uname = ch.replace("@", "")
        rows.append([InlineKeyboardButton(text=f"Подписаться на {ch}", url=f"https://t.me/{uname}")])
    rows.append([InlineKeyboardButton(text="✅ Я подписался", callback_data="check_subscription")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_main() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🍎 Добавить еду", callback_data="add_food")],
            [InlineKeyboardButton(text="📷 Еда по фото", callback_data="add_food_photo")],
            [InlineKeyboardButton(text="📊 Итоги за день", callback_data="show_stats")],
            [InlineKeyboardButton(text="🗑️ Очистить день", callback_data="clear_day")],
            [InlineKeyboardButton(text="❓ Помощь", callback_data="help")],
            [InlineKeyboardButton(text="💬 Поддержка", url=f"https://t.me/{SUGGEST_CHAT.replace('@','')}")],
        ]
    )


def kb_back_to_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="↩️ В меню", callback_data="main_menu")]])


def kb_weights() -> InlineKeyboardMarkup:
    weights = [50, 100, 150, 200, 250, 300]
    rows = []
    for i in range(0, len(weights), 2):
        row = []
        for w in weights[i : i + 2]:
            row.append(InlineKeyboardButton(text=f"{w}г", callback_data=f"w:{w}"))
        rows.append(row)
    rows.append([InlineKeyboardButton(text="📝 Другой вес", callback_data="custom_weight")])
    rows.append([InlineKeyboardButton(text="↩️ В меню", callback_data="main_menu")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def suggest_url(product_text: str) -> str:
    text = f"Хочу добавить продукт/блюдо: {product_text}"
    encoded = urllib.parse.quote(text[:300])
    return f"https://t.me/{SUGGEST_CHAT.replace('@','')}?text={encoded}"


def kb_not_found(query: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="💡 Предложить блюдо", url=suggest_url(query))],
            [InlineKeyboardButton(text="📷 Попробовать по фото", callback_data="add_food_photo")],
            [InlineKeyboardButton(text="🏠 В меню", callback_data="main_menu")],
        ]
    )


def kb_stats_menu(has_foods: bool) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="🍎 Добавить еду", callback_data="add_food")],
        [InlineKeyboardButton(text="📷 Еда по фото", callback_data="add_food_photo")],
    ]
    if has_foods:
        rows.insert(0, [InlineKeyboardButton(text="🗑️ Удалить один продукт", callback_data="delete_menu")])
    rows += [[InlineKeyboardButton(text="🏠 В меню", callback_data="main_menu")]]
    return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_delete_list(user_id: int) -> InlineKeyboardMarkup:
    foods = user_data.get(user_id, {}).get("foods", []) or []
    rows = []
    for idx, f in enumerate(foods):
        name = (f.get("name") or "Без названия")[:22]
        kcal = float(f.get("calories") or 0)
        rows.append([InlineKeyboardButton(text=f"❌ {idx+1}. {name} ({kcal:.0f}ккал)", callback_data=f"del:{idx}")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="show_stats")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def kb_variants(variants: List[Dict[str, Any]], title: str) -> InlineKeyboardMarkup:
    rows = []
    for i, v in enumerate(variants[:10]):
        t = (v.get("title_ru") or "").strip()
        if not t:
            continue
        rows.append([InlineKeyboardButton(text=f"🔎 {t[:40]}", callback_data=f"pick:{i}")])
    rows.append([InlineKeyboardButton(text="💡 Предложить блюдо", url=suggest_url(title))])
    rows.append([InlineKeyboardButton(text="🏠 В меню", callback_data="main_menu")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


# =========================
# SUBSCRIPTION CHECK
# =========================
async def is_subscribed(user_id: int) -> bool:
    if not CHANNELS:
        return True
    for ch in CHANNELS:
        try:
            member = await bot.get_chat_member(chat_id=ch, user_id=user_id)
            if member.status not in ("member", "administrator", "creator"):
                return False
        except Exception:
            return False
    return True


# =========================
# NORMALIZATION / LANG
# =========================
STOP_WORDS_RU = {
    "с", "без", "и", "на", "в", "из", "для", "или", "по", "со", "над", "под", "у", "к", "от", "до", "про", "за", "при",
    "как", "это", "тот", "эта", "эти",
    "сахаром", "молоком", "лимоном", "медом", "солью",
    "вареный", "вареная", "варёный", "варёная",
    "жареный", "жареная", "жарёный", "жарёная",
    "запеченный", "запеченная", "печеный", "печеная",
    "отварной", "отварная", "сырой", "сырая",
    "домашний", "домашняя", "классический", "классическая",
    "обычный", "обычная",
    "бутылка", "банка", "стакан", "чашка", "порция", "кусок", "ломтик", "тарелка", "миска",
}
_cyr_re = re.compile(r"[А-Яа-яЁё]")


def detect_lang(text: str) -> str:
    return "ru" if _cyr_re.search(text or "") else "en"


def normalize_ru(q: str) -> str:
    q = (q or "").lower().strip().replace("ё", "е")
    q = re.sub(r"[,;:()\"'`]+", " ", q)
    q = re.sub(r"\s+", " ", q)
    q = re.sub(r"\b\d+([.,]\d+)?\s*(г|гр|кг|мл|л|шт|штук|кус|кусок)\b", " ", q)
    q = re.sub(r"\b\d+([.,]\d+)?\b", " ", q)
    q = re.sub(r"\s+", " ", q).strip()
    parts = [w for w in q.split() if w and w not in STOP_WORDS_RU]
    return (" ".join(parts).strip()) or q


def normalize_en(q: str) -> str:
    q = (q or "").lower().strip()
    q = re.sub(r"[,;:()\"'`]+", " ", q)
    q = re.sub(r"\s+", " ", q).strip()
    return q


def _sim(a: str, b: str) -> float:
    return SequenceMatcher(None, a, b).ratio() if a and b else 0.0


# =========================
# RU->EN quick translation (optional)
# =========================
RU_LAT = {
    "а": "a", "б": "b", "в": "v", "г": "g", "д": "d", "е": "e", "ё": "e", "ж": "zh", "з": "z", "и": "i", "й": "y",
    "к": "k", "л": "l", "м": "m", "н": "n", "о": "o", "п": "p", "р": "r", "с": "s", "т": "t", "у": "u", "ф": "f",
    "х": "h", "ц": "ts", "ч": "ch", "ш": "sh", "щ": "sch", "ъ": "", "ы": "y", "ь": "", "э": "e", "ю": "yu", "я": "ya",
}


def translit_ru(s: str) -> str:
    s = (s or "").lower().strip().replace("ё", "е")
    return "".join(RU_LAT.get(ch, ch) for ch in s)


RU_EN_DICT: Dict[str, str] = {
    "авокадо": "avocado", "яблоко": "apple", "банан": "banana", "апельсин": "orange", "груша": "pear", "киви": "kiwi",
    "виноград": "grapes", "клубника": "strawberry", "малина": "raspberry", "черника": "blueberry", "арбуз": "watermelon",
    "дыня": "melon", "лимон": "lemon", "помидор": "tomato", "огурец": "cucumber", "перец": "bell pepper",
    "картофель": "potato", "рис": "rice", "гречка": "buckwheat", "овсянка": "oatmeal", "макароны": "pasta", "паста": "pasta",
    "хлеб": "bread", "сыр": "cheese", "творог": "cottage cheese", "йогурт": "yogurt", "молоко": "milk", "кефир": "kefir",
    "масло": "butter", "яйцо": "egg", "омлет": "omelet", "курица": "chicken", "индейка": "turkey", "говядина": "beef",
    "свинина": "pork", "рыба": "fish", "лосось": "salmon", "тунец": "tuna", "креветки": "shrimp", "суши": "sushi",
    "роллы": "sushi rolls", "пицца": "pizza", "бургер": "burger", "салат": "salad", "суп": "soup", "борщ": "borscht",
    "пельмени": "dumplings", "шоколад": "chocolate", "печенье": "cookies", "мороженое": "ice cream", "торт": "cake",
    "кофе": "coffee", "чай": "tea", "сок": "juice", "вода": "water",
}

_ARGOS_OK = False
try:
    from argostranslate import translate as argos_translate  # type: ignore

    _ARGOS_OK = True
except Exception:
    _ARGOS_OK = False

_translate_cache: Dict[str, str] = {}
_translate_cache_ts: Dict[str, float] = {}
_TRANSLATE_TTL = 60 * 60


def translate_ru_to_en(text: str) -> str:
    raw = (text or "").strip()
    if not raw:
        return ""
    key = raw.lower().strip()
    ts = _translate_cache_ts.get(key, 0)
    if ts and (time.time() - ts) < _TRANSLATE_TTL and key in _translate_cache:
        return _translate_cache[key]

    if detect_lang(raw) == "en":
        out = normalize_en(raw)
        _translate_cache[key] = out
        _translate_cache_ts[key] = time.time()
        return out

    if _ARGOS_OK:
        try:
            out = argos_translate.translate(raw, "ru", "en")  # type: ignore
            out = normalize_en(out)
            if out:
                _translate_cache[key] = out
                _translate_cache_ts[key] = time.time()
                return out
        except Exception:
            pass

    norm_ru = normalize_ru(raw)
    if norm_ru in RU_EN_DICT:
        out = normalize_en(RU_EN_DICT[norm_ru])
        _translate_cache[key] = out
        _translate_cache_ts[key] = time.time()
        return out

    words = [w for w in norm_ru.split() if w]
    mapped = [RU_EN_DICT.get(w, "") for w in words]
    joined = " ".join([x for x in mapped if x]).strip()
    if joined:
        out = normalize_en(joined)
        _translate_cache[key] = out
        _translate_cache_ts[key] = time.time()
        return out

    out = normalize_en(translit_ru(norm_ru))
    _translate_cache[key] = out
    _translate_cache_ts[key] = time.time()
    return out


# =========================
# DATA MODEL
# =========================
@dataclass
class FoodItem:
    name_ru: str
    kcal_per_100: float
    protein: float = 0.0
    fat: float = 0.0
    carbs: float = 0.0
    name_en: str = ""


def format_food_info(item: FoodItem) -> str:
    # ИСТОЧНИК УБРАН ПО ПРОСЬБЕ
    text = f"🍽 <b>{item.name_ru}</b>\n"
    text += f"🔥 <b>Калории:</b> {item.kcal_per_100:.1f} ккал/100г\n\n"
    text += "<b>📊 Состав на 100г:</b>\n"
    text += f"🥩 Белки: {item.protein:.1f}г\n"
    text += f"🥑 Жиры: {item.fat:.1f}г\n"
    text += f"🍚 Углеводы: {item.carbs:.1f}г\n"
    return text


GENERAL_TERMS_TO_CATEGORY: Dict[str, str] = {
    "салат": "salad",
    "суп": "soup",
    "сыр": "dairy",
    "хлеб": "bread",
    "каша": "grain",
    "паста": "grain",
    "макароны": "grain",
    "соус": "sauce",
    "пицца": "pizza",
    "бургер": "fastfood",
    "роллы": "sushi",
    "суши": "sushi",
    "десерт": "dessert",
    "печенье": "dessert",
    "шоколад": "dessert",
    "мороженое": "dessert",
    "йогурт": "dairy",
    "творог": "dairy",
    "колбаса": "meat",
    "рыба": "fish",
    "курица": "meat",
    "мясо": "meat",
}


# =========================
# LOCAL DB (SQLite + FTS5)
# =========================
def _db_connect() -> sqlite3.Connection:
    _ensure_data_dir()
    con = sqlite3.connect(DB_PATH, check_same_thread=False)
    con.row_factory = sqlite3.Row
    return con


def _db_get_user_version(con: sqlite3.Connection) -> int:
    cur = con.cursor()
    cur.execute("PRAGMA user_version;")
    r = cur.fetchone()
    return int(r[0]) if r else 0


def _db_set_user_version(con: sqlite3.Connection, v: int) -> None:
    cur = con.cursor()
    cur.execute(f"PRAGMA user_version={int(v)};")
    con.commit()


def _db_init_schema(con: sqlite3.Connection) -> None:
    """
    Versioned schema.
    If old schema detected -> recreate DB for predictable search quality.
    """
    uv = _db_get_user_version(con)
    if uv != DB_USER_VERSION:
        try:
            con.close()
        except Exception:
            pass
        try:
            if os.path.exists(DB_PATH):
                os.remove(DB_PATH)
        except Exception:
            pass
        con2 = _db_connect()
        con2.row_factory = sqlite3.Row
        cur2 = con2.cursor()
        cur2.execute(
            """
            CREATE TABLE IF NOT EXISTS foods (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name_ru TEXT NOT NULL,
                name_en TEXT DEFAULT '',
                aliases_ru TEXT DEFAULT '',
                aliases_en TEXT DEFAULT '',
                norm_ru TEXT DEFAULT '',
                norm_en TEXT DEFAULT '',
                kcal REAL NOT NULL,
                p REAL DEFAULT 0,
                f REAL DEFAULT 0,
                c REAL DEFAULT 0,
                category TEXT DEFAULT ''
            );
            """
        )
        cur2.execute(
            """
            CREATE VIRTUAL TABLE IF NOT EXISTS foods_fts_ru
            USING fts5(name_ru, aliases_ru, norm_ru, content='foods', content_rowid='id', tokenize='unicode61 remove_diacritics 2');
            """
        )
        cur2.execute(
            """
            CREATE VIRTUAL TABLE IF NOT EXISTS foods_fts_en
            USING fts5(name_en, aliases_en, norm_en, content='foods', content_rowid='id', tokenize='unicode61 remove_diacritics 2');
            """
        )
        con2.commit()
        _db_set_user_version(con2, DB_USER_VERSION)
        global DB_CON
        DB_CON = con2
        return

    cur = con.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS foods (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name_ru TEXT NOT NULL,
            name_en TEXT DEFAULT '',
            aliases_ru TEXT DEFAULT '',
            aliases_en TEXT DEFAULT '',
            norm_ru TEXT DEFAULT '',
            norm_en TEXT DEFAULT '',
            kcal REAL NOT NULL,
            p REAL DEFAULT 0,
            f REAL DEFAULT 0,
            c REAL DEFAULT 0,
            category TEXT DEFAULT ''
        );
        """
    )
    cur.execute(
        """
        CREATE VIRTUAL TABLE IF NOT EXISTS foods_fts_ru
        USING fts5(name_ru, aliases_ru, norm_ru, content='foods', content_rowid='id', tokenize='unicode61 remove_diacritics 2');
        """
    )
    cur.execute(
        """
        CREATE VIRTUAL TABLE IF NOT EXISTS foods_fts_en
        USING fts5(name_en, aliases_en, norm_en, content='foods', content_rowid='id', tokenize='unicode61 remove_diacritics 2');
        """
    )
    con.commit()


def _db_rebuild_fts(con: sqlite3.Connection) -> None:
    cur = con.cursor()
    cur.execute("INSERT INTO foods_fts_ru(foods_fts_ru) VALUES('rebuild');")
    cur.execute("INSERT INTO foods_fts_en(foods_fts_en) VALUES('rebuild');")
    con.commit()


def _load_json(path: str) -> List[Dict[str, Any]]:
    if not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f) or []
    except Exception:
        return []


def _write_json(path: str, data: List[Dict[str, Any]]) -> None:
    _ensure_data_dir()
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


# =========================
# RU FOOD SEED (упрощённый, но совместимый)
# =========================
def _ensure_ru_json_seed() -> None:
    """
    Создаёт data/ru_food.json если отсутствует.
    Если есть старый ru_foods.json — копирует/мигрирует.
    """
    _ensure_data_dir()
    if os.path.exists(RU_JSON_PATH):
        return

    old = _load_json(RU_JSON_PATH_OLD) if os.path.exists(RU_JSON_PATH_OLD) else []
    if old:
        out = []
        for r in old:
            name = str(r.get("name_ru") or r.get("name") or "").strip()
            if not name:
                continue
            out.append(
                {
                    "name_ru": name,
                    "name_en": str(r.get("name_en") or "").strip(),
                    "aliases_ru": r.get("aliases_ru") or r.get("aliases") or [],
                    "aliases_en": r.get("aliases_en") or [],
                    "kcal": float(r.get("kcal") or 0),
                    "p": float(r.get("p") or 0),
                    "f": float(r.get("f") or 0),
                    "c": float(r.get("c") or 0),
                    "category": str(r.get("category") or "").strip().lower(),
                }
            )
        _write_json(RU_JSON_PATH, out)
        return

    # минимальная сид-база (чтобы бот стартовал из коробки)
    base = [
        {"name_ru": "куриная грудка", "name_en": "chicken breast", "aliases_ru": ["грудка"], "kcal": 165, "p": 31, "f": 3.6, "c": 0, "category": "meat"},
        {"name_ru": "гречка вареная", "name_en": "buckwheat cooked", "aliases_ru": ["гречка", "гречневая каша"], "kcal": 110, "p": 3.6, "f": 1.5, "c": 20, "category": "grain"},
        {"name_ru": "рис вареный", "name_en": "cooked rice", "aliases_ru": ["рис"], "kcal": 130, "p": 2.7, "f": 0.3, "c": 28, "category": "grain"},
        {"name_ru": "яйцо куриное", "name_en": "egg", "aliases_ru": ["яйца", "яйцо"], "kcal": 143, "p": 12.6, "f": 9.5, "c": 0.7, "category": "protein"},
        {"name_ru": "яблоко", "name_en": "apple", "aliases_ru": ["яблоки"], "kcal": 52, "p": 0.3, "f": 0.2, "c": 14, "category": "fruit"},
        {"name_ru": "банан", "name_en": "banana", "aliases_ru": [], "kcal": 89, "p": 1.1, "f": 0.3, "c": 22.8, "category": "fruit"},
        {"name_ru": "лосось", "name_en": "salmon", "aliases_ru": ["семга", "сёмга"], "kcal": 208, "p": 20, "f": 13, "c": 0, "category": "fish"},
        {"name_ru": "йогурт натуральный", "name_en": "yogurt", "aliases_ru": ["йогурт"], "kcal": 60, "p": 3.5, "f": 3, "c": 4.7, "category": "dairy"},
    ]
    _write_json(RU_JSON_PATH, base)


def _db_import_json_if_empty(con: sqlite3.Connection, ru_items: List[Dict[str, Any]], en_items: List[Dict[str, Any]]) -> None:
    cur = con.cursor()
    cur.execute("SELECT COUNT(1) AS n FROM foods;")
    n = int(cur.fetchone()["n"])
    if n > 0:
        return

    def as_text_aliases(x: Any) -> str:
        if not x:
            return ""
        if isinstance(x, str):
            return x
        if isinstance(x, list):
            return " ".join([str(i).strip() for i in x if str(i).strip()])
        return str(x)

    def ins(rec: Dict[str, Any]) -> None:
        name_ru = str(rec.get("name_ru") or "").strip()
        name_en = str(rec.get("name_en") or "").strip()
        aliases_ru = as_text_aliases(rec.get("aliases_ru") or rec.get("aliases") or [])
        aliases_en = as_text_aliases(rec.get("aliases_en") or [])
        kcal = float(rec.get("kcal") or 0)
        p = float(rec.get("p") or 0)
        f_ = float(rec.get("f") or 0)
        c_ = float(rec.get("c") or 0)
        category = str(rec.get("category") or "").strip().lower()[:40]

        if not name_ru or kcal <= 0:
            return

        norm_ru = normalize_ru(name_ru)
        norm_en = normalize_en(name_en) if name_en else normalize_en(translit_ru(norm_ru))

        cur.execute(
            """
            INSERT INTO foods(name_ru, name_en, aliases_ru, aliases_en, norm_ru, norm_en, kcal, p, f, c, category)
            VALUES(?,?,?,?,?,?,?,?,?,?,?);
            """,
            (name_ru, name_en, aliases_ru, aliases_en, norm_ru, norm_en, kcal, p, f_, c_, category),
        )

    for r in ru_items:
        ins(r)
    for r in en_items:
        if float(r.get("kcal") or 0) <= 0:
            continue
        rr = dict(r)
        if not rr.get("name_ru"):
            rr["name_ru"] = rr.get("name_en") or "food"
        ins(rr)

    con.commit()
    _db_rebuild_fts(con)


def _db_get_by_id(con: sqlite3.Connection, food_id: int) -> Optional[FoodItem]:
    cur = con.cursor()
    cur.execute("SELECT * FROM foods WHERE id=?;", (food_id,))
    r = cur.fetchone()
    if not r:
        return None
    return FoodItem(
        name_ru=(r["name_ru"] or r["name_en"] or "Без названия"),
        name_en=(r["name_en"] or ""),
        kcal_per_100=float(r["kcal"] or 0),
        protein=float(r["p"] or 0),
        fat=float(r["f"] or 0),
        carbs=float(r["c"] or 0),
    )


_word_re = re.compile(r"[a-zA-Z0-9а-яА-ЯёЁ]+")


def _fts_escape_token(t: str) -> str:
    return "".join(_word_re.findall(t))


def _db_search_fts(con: sqlite3.Connection, query: str, lang: str, limit: int = 24) -> List[sqlite3.Row]:
    q = normalize_ru(query) if lang == "ru" else normalize_en(query)
    if not q:
        return []
    tokens = [t for t in q.split() if t.strip()]
    tokens = [_fts_escape_token(t) for t in tokens]
    tokens = [t for t in tokens if t]
    if not tokens:
        return []
    fts_q = " ".join([f"{t}*" for t in tokens])

    cur = con.cursor()
    if lang == "ru":
        cur.execute(
            """
            SELECT foods.*, bm25(foods_fts_ru) AS score
            FROM foods_fts_ru
            JOIN foods ON foods.id = foods_fts_ru.rowid
            WHERE foods_fts_ru MATCH ?
            ORDER BY score
            LIMIT ?;
            """,
            (fts_q, limit),
        )
    else:
        cur.execute(
            """
            SELECT foods.*, bm25(foods_fts_en) AS score
            FROM foods_fts_en
            JOIN foods ON foods.id = foods_fts_en.rowid
            WHERE foods_fts_en MATCH ?
            ORDER BY score
            LIMIT ?;
            """,
            (fts_q, limit),
        )
    return list(cur.fetchall())


def _db_search_like_fallback(con: sqlite3.Connection, query: str, lang: str, limit: int = 24) -> List[sqlite3.Row]:
    q = normalize_ru(query) if lang == "ru" else normalize_en(query)
    if not q:
        return []
    cur = con.cursor()
    if lang == "ru":
        cur.execute(
            """
            SELECT *, 9999.0 AS score
            FROM foods
            WHERE norm_ru LIKE ? OR name_ru LIKE ? OR aliases_ru LIKE ?
            LIMIT ?;
            """,
            (f"%{q}%", f"%{query.strip()}%", f"%{q}%", limit),
        )
    else:
        cur.execute(
            """
            SELECT *, 9999.0 AS score
            FROM foods
            WHERE norm_en LIKE ? OR name_en LIKE ? OR aliases_en LIKE ?
            LIMIT ?;
            """,
            (f"%{q}%", f"%{query.strip()}%", f"%{q}%", limit),
        )
    return list(cur.fetchall())


def _db_top_by_category(con: sqlite3.Connection, category: str, limit: int = 10) -> List[Dict[str, Any]]:
    cur = con.cursor()
    cur.execute(
        """
        SELECT id, name_ru, name_en, kcal
        FROM foods
        WHERE lower(category)=lower(?)
        ORDER BY kcal DESC
        LIMIT ?;
        """,
        (category, limit),
    )
    out = []
    for r in cur.fetchall():
        title = (r["name_ru"] or r["name_en"] or "").strip()
        if title:
            out.append({"food_id": int(r["id"]), "title_ru": title})
    return out


def _choose_best_or_variants(
    rows: List[sqlite3.Row],
    query: str,
    lang: str,
    pick_threshold: float = 0.90,
    variant_threshold: float = 0.60,
) -> Tuple[Optional[int], List[Dict[str, Any]]]:
    if not rows:
        return None, []

    qn = normalize_ru(query) if lang == "ru" else normalize_en(query)

    scored: List[Tuple[float, float, int, sqlite3.Row]] = []
    for r in rows:
        cand = str((r["norm_ru"] if lang == "ru" else r["norm_en"]) or "")
        sim = _sim(qn, cand) if cand else 0.0
        try:
            bm25 = float(r["score"])
        except Exception:
            bm25 = 9999.0
        scored.append((sim, -bm25, int(r["id"]), r))

    scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
    best_sim, _, best_id, _ = scored[0]

    if best_sim >= pick_threshold:
        return best_id, []

    variants: List[Dict[str, Any]] = []
    seen = set()
    for sim, _, fid, r in scored:
        if sim < variant_threshold:
            continue
        title = (r["name_ru"] or r["name_en"] or "").strip()
        if not title:
            continue
        key = normalize_ru(title)
        if key in seen:
            continue
        seen.add(key)
        variants.append({"food_id": fid, "title_ru": title})
        if len(variants) >= 10:
            break

    if len(variants) == 1 and best_sim >= 0.78:
        return best_id, []

    return None, variants


# =========================
# EDAMAM
# =========================
class EdamamClient:
    def __init__(self, app_id: str, app_key: str):
        self.app_id = app_id
        self.app_key = app_key

    async def search(self, session: aiohttp.ClientSession, query_en: str) -> Optional[FoodItem]:
        if not self.app_id or not self.app_key:
            return None
        q = (query_en or "").strip()
        if not q:
            return None

        url = "https://api.edamam.com/api/food-database/v2/parser"
        params = {"app_id": self.app_id, "app_key": self.app_key, "ingr": q, "nutrition-type": "cooking"}

        try:
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as r:
                if r.status != 200:
                    return None
                data = await r.json()
        except Exception:
            return None

        hints = data.get("hints") or []
        if not hints:
            return None

        food = hints[0].get("food") or {}
        nutrients = food.get("nutrients") or {}
        kcal = float(nutrients.get("ENERC_KCAL", 0) or 0)
        if kcal <= 0:
            return None

        return FoodItem(
            name_ru="",
            name_en=str(food.get("label") or q),
            kcal_per_100=kcal,
            protein=float(nutrients.get("PROCNT", 0) or 0),
            fat=float(nutrients.get("FAT", 0) or 0),
            carbs=float(nutrients.get("CHOCDF", 0) or 0),
        )


edamam = EdamamClient(EDAMAM_APP_ID, EDAMAM_APP_KEY)


# =========================
# HF caption (optional, only for group note)
# =========================
def _hf_endpoint() -> str:
    model = HF_MODEL or "Salesforce/blip-image-captioning-base"
    return f"https://router.huggingface.co/hf-inference/models/{model}"


def _hf_headers() -> Dict[str, str]:
    h = {"Accept": "application/json", "Content-Type": "application/octet-stream", "x-wait-for-model": "true"}
    if HF_API_TOKEN:
        h["Authorization"] = f"Bearer {HF_API_TOKEN}"
    return h


def resize_image_bytes_if_possible(image_bytes: bytes, max_side: int = 768) -> bytes:
    if Image is None:
        return image_bytes
    try:
        im = Image.open(BytesIO(image_bytes)).convert("RGB")
        w, h = im.size
        if max(w, h) <= max_side:
            out = BytesIO()
            im.save(out, format="JPEG", quality=72, optimize=True)
            return out.getvalue()
        scale = max_side / float(max(w, h))
        nw, nh = max(1, int(w * scale)), max(1, int(h * scale))
        im = im.resize((nw, nh))
        out = BytesIO()
        im.save(out, format="JPEG", quality=72, optimize=True)
        return out.getvalue()
    except Exception:
        return image_bytes


def pick_best_photo_size(photos: List[types.PhotoSize], target_max_side: int = 768) -> types.PhotoSize:
    if not photos:
        raise ValueError("No photos")
    best = photos[0]
    best_diff = 10**9
    for p in photos:
        w = getattr(p, "width", 0) or 0
        h = getattr(p, "height", 0) or 0
        mx = max(w, h)
        diff = abs(mx - target_max_side)
        if diff < best_diff:
            best, best_diff = p, diff
    return best


async def hf_caption_once(http: aiohttp.ClientSession, image_bytes: bytes) -> str:
    if not HF_MODEL:
        return ""
    url = _hf_endpoint()
    headers = _hf_headers()
    timeout = aiohttp.ClientTimeout(total=HF_TIMEOUT)

    try:
        async with http.post(url, data=image_bytes, headers=headers, timeout=timeout) as r:
            if r.status != 200:
                return ""
            raw_text = await r.text()
            try:
                data = json.loads(raw_text)
            except Exception:
                return ""
            caption = ""
            if isinstance(data, list) and data and isinstance(data[0], dict):
                caption = str(data[0].get("generated_text") or "").strip()
            elif isinstance(data, dict):
                caption = str(data.get("generated_text") or data.get("caption") or "").strip()
            caption = re.sub(r"\s+", " ", caption).strip()
            return caption[:180]
    except Exception:
        return ""


# =========================
# SEARCH PIPELINE (text)
# =========================
_search_cache: Dict[str, Tuple[Optional[FoodItem], List[Dict[str, Any]]]] = {}
_search_cache_ts: Dict[str, float] = {}
SEARCH_CACHE_TTL = 60 * 10


def _cache_get(key: str) -> Optional[Tuple[Optional[FoodItem], List[Dict[str, Any]]]]:
    ts = _search_cache_ts.get(key, 0)
    if ts and (time.time() - ts) < SEARCH_CACHE_TTL and key in _search_cache:
        return _search_cache[key]
    return None


def _cache_set(key: str, val: Tuple[Optional[FoodItem], List[Dict[str, Any]]]) -> None:
    _search_cache[key] = val
    _search_cache_ts[key] = time.time()


async def smart_food_search_text(query_raw: str, http: aiohttp.ClientSession, con: sqlite3.Connection) -> Tuple[Optional[FoodItem], List[Dict[str, Any]]]:
    q_raw = (query_raw or "").strip()
    if len(q_raw) < 2:
        return None, []

    lang = detect_lang(q_raw)
    q_key = normalize_ru(q_raw) if lang == "ru" else normalize_en(q_raw)
    cached = _cache_get(f"{lang}:{q_key}")
    if cached is not None:
        return cached

    if lang == "ru" and q_key in GENERAL_TERMS_TO_CATEGORY:
        cat = GENERAL_TERMS_TO_CATEGORY[q_key]
        opts = await asyncio.to_thread(_db_top_by_category, con, cat, 10)
        if opts:
            _cache_set(f"{lang}:{q_key}", (None, opts))
            return None, opts

    rows = await asyncio.to_thread(_db_search_fts, con, q_raw, lang, 28)
    if not rows:
        rows = await asyncio.to_thread(_db_search_like_fallback, con, q_raw, lang, 28)

    best_id, variants = await asyncio.to_thread(_choose_best_or_variants, rows, q_raw, lang, pick_threshold=0.90)
    if best_id:
        item = await asyncio.to_thread(_db_get_by_id, con, best_id)
        _cache_set(f"{lang}:{q_key}", (item, []))
        return item, []
    if variants:
        _cache_set(f"{lang}:{q_key}", (None, variants))
        return None, variants

    if lang == "ru":
        q_en = translate_ru_to_en(q_raw)
        tries = []
        if q_en and len(q_en) >= 3:
            tries.append(("en", q_en))
        tries.append(("en", translit_ru(q_key)))

        for l, q in tries:
            rows2 = await asyncio.to_thread(_db_search_fts, con, q, l, 24)
            if not rows2:
                rows2 = await asyncio.to_thread(_db_search_like_fallback, con, q, l, 24)
            best2, vars2 = await asyncio.to_thread(_choose_best_or_variants, rows2, q, l, pick_threshold=0.88)
            if best2:
                it = await asyncio.to_thread(_db_get_by_id, con, best2)
                if it:
                    if not it.name_ru:
                        it.name_ru = q_raw
                    _cache_set(f"{lang}:{q_key}", (it, []))
                    return it, []
            if vars2:
                _cache_set(f"{lang}:{q_key}", (None, vars2))
                return None, vars2

        if USE_EDAMAM and EDAMAM_APP_ID and EDAMAM_APP_KEY and q_en:
            ed = await edamam.search(http, q_en)
            if ed:
                ed.name_ru = q_raw
                _cache_set(f"{lang}:{q_key}", (ed, []))
                return ed, []

    if lang == "en" and USE_EDAMAM and EDAMAM_APP_ID and EDAMAM_APP_KEY:
        ed = await edamam.search(http, q_key)
        if ed:
            ed.name_ru = q_raw
            _cache_set(f"{lang}:{q_key}", (ed, []))
            return ed, []

    _cache_set(f"{lang}:{q_key}", (None, []))
    return None, []


# =========================
# PHOTO MODERATION PIPELINE (group)
# =========================
PENDING_TTL = 60 * 60  # 1 hour
_pending_photo: Dict[str, Dict[str, Any]] = {}
_pending_photo_ts: Dict[str, float] = {}


def _mk_rid() -> str:
    alphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
    return "".join(random.choice(alphabet) for _ in range(6))


def _cleanup_pending() -> None:
    now_ts = time.time()
    for rid in list(_pending_photo.keys()):
        if now_ts - _pending_photo_ts.get(rid, 0) > PENDING_TTL:
            _pending_photo.pop(rid, None)
            _pending_photo_ts.pop(rid, None)


def _review_template(rid: str, user_id: int, hf_caption: str = "") -> str:
    lines = []
    lines.append("🧾 <b>Фото-заявка</b>")
    lines.append(f"<b>RID:</b> <code>{rid}</code>")
    lines.append(f"<b>User:</b> <code>{user_id}</code>")
    if hf_caption:
        lines.append(f"\n<i>HF caption:</i> <code>{hf_caption}</code>")
    lines.append(
        "\n<b>Ответьте командой:</b>\n"
        "<code>/resolve RID name|grams|kcal100|p100|f100|c100; name2|grams|kcal100|p100|f100|c100</code>\n"
        "Пример:\n"
        "<code>/resolve 8F3K2A гречка вареная|250|110|3.6|1.5|20; куриная грудка|180|165|31|3.6|0</code>"
    )
    return "\n".join(lines)


def _parse_resolve_items(payload: str) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for raw_item in [x.strip() for x in (payload or "").split(";") if x.strip()]:
        parts = [p.strip() for p in raw_item.split("|")]
        if len(parts) < 3:
            continue
        name = parts[0][:80]
        try:
            grams = int(float(parts[1]))
        except Exception:
            grams = 0
        try:
            kcal100 = float(parts[2])
        except Exception:
            kcal100 = 0.0
        p100 = float(parts[3]) if len(parts) > 3 and parts[3] else 0.0
        f100 = float(parts[4]) if len(parts) > 4 and parts[4] else 0.0
        c100 = float(parts[5]) if len(parts) > 5 and parts[5] else 0.0

        grams = max(1, min(5000, grams))
        kcal100 = max(0.0, kcal100)
        out.append({"name": name, "grams": grams, "kcal100": kcal100, "p100": p100, "f100": f100, "c100": c100})
    return out[:12]


def _calc_item_totals(it: Dict[str, Any]) -> Dict[str, Any]:
    grams = float(it["grams"])
    kcal = float(it["kcal100"]) * grams / 100.0
    p = float(it["p100"]) * grams / 100.0
    f = float(it["f100"]) * grams / 100.0
    c = float(it["c100"]) * grams / 100.0
    return {**it, "kcal": kcal, "p": p, "f": f, "c": c}


def _photo_user_text(items: List[Dict[str, Any]]) -> str:
    total_kcal = sum(float(x["kcal"]) for x in items)
    total_p = sum(float(x["p"]) for x in items)
    total_f = sum(float(x["f"]) for x in items)
    total_c = sum(float(x["c"]) for x in items)

    lines = ["📷 <b>Результат по фото:</b>\n"]
    for i, x in enumerate(items, 1):
        lines.append(
            f"{i}. <b>{x['name']}</b> — {int(x['grams'])}г — {float(x['kcal']):.1f} ккал "
            f"(Б:{float(x['p']):.1f} Ж:{float(x['f']):.1f} У:{float(x['c']):.1f})"
        )
    lines.append(f"\n🔥 <b>Итого:</b> {total_kcal:.1f} ккал")
    lines.append(f"🥩 <b>Белки:</b> {total_p:.1f}г   🥑 <b>Жиры:</b> {total_f:.1f}г   🍚 <b>Углеводы:</b> {total_c:.1f}г")
    return "\n".join(lines)


# =========================
# DAILY SUMMARY
# =========================
def build_daily_report_from_ud(ud: Dict[str, Any], date_human: str) -> str:
    foods = ud.get("foods", []) or []
    total = float(ud.get("total_calories") or 0)
    tp = float(ud.get("total_p") or 0)
    tf = float(ud.get("total_f") or 0)
    tc = float(ud.get("total_c") or 0)

    if not foods:
        return f"📊 <b>Итоги за {date_human}</b>\n\nСегодня нет записей по еде."

    lines = [f"📊 <b>Итоги за {date_human}</b>\n"]
    for i, f in enumerate(foods, 1):
        lines.append(
            f"{i}. {f['name']} — {f['weight']}г ({f['calories']:.1f} ккал) "
            f"Б:{float(f.get('p') or 0):.1f} Ж:{float(f.get('f') or 0):.1f} У:{float(f.get('c') or 0):.1f} "
            f"в {f.get('time','')}".strip()
        )
    lines.append(f"\n🔥 <b>Всего:</b> {total:.1f} ккал")
    lines.append(f"🥩 <b>Белки:</b> {tp:.1f}г   🥑 <b>Жиры:</b> {tf:.1f}г   🍚 <b>Углеводы:</b> {tc:.1f}г")
    return "\n".join(lines)


async def daily_summary_loop():
    while True:
        try:
            now = now_local()
            target = now.replace(hour=21, minute=0, second=0, microsecond=0)
            if target <= now:
                target = target + timedelta(days=1)
            await asyncio.sleep(max(1, int((target - now).total_seconds())))

            for uid, ud in list(user_data.items()):
                try:
                    if ud.get("daily_sent") is True:
                        continue
                    try:
                        dt = datetime.strptime(ud.get("date", today_str()), "%Y-%m-%d")
                        date_human = dt.strftime("%d.%m.%Y")
                    except Exception:
                        date_human = now_local().strftime("%d.%m.%Y")

                    await bot.send_message(uid, build_daily_report_from_ud(ud, date_human), parse_mode="HTML", reply_markup=kb_main())
                    ud["daily_sent"] = True
                except Exception:
                    continue

            await schedule_save_users_data(0.1)
        except Exception as e:
            logging.error(f"Daily summary loop error: {e}")
            await asyncio.sleep(10)


# =========================
# UI TEXT
# =========================
def main_menu_text() -> str:
    warn = ""
    if not HF_API_TOKEN:
        warn += "\n\n⚠️ <i>HF_API_TOKEN не задан — caption к фото в группе может не появляться.</i>"
    if REVIEW_GROUP_ID == 0:
        warn += "\n\n⚠️ <i>REVIEW_GROUP_ID не задан — фото-режим выключен.</i>"

    return (
        "🍏 <b>Калькулятор калорий</b>\n"
        "━━━━━━━━━━━━━━\n"
        "1) Нажмите <b>«Добавить еду»</b> и введите название (RU/EN).\n"
        "2) Выберите вариант (если нужно) и укажите вес.\n"
        "3) В конце дня смотрите <b>итоги</b>.\n\n"
        "Итоги дня отправляю автоматически в <b>21:00</b>." + warn
    )


# =========================
# GLOBALS: DB + HTTP
# =========================
DB_CON: Optional[sqlite3.Connection] = None
HTTP: Optional[aiohttp.ClientSession] = None


# =========================
# HANDLERS
# =========================
@dp.message(Command("start"))
async def start_cmd(message: types.Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id

    if CHANNELS and not await is_subscribed(uid):
        await message.answer(
            "👋 <b>Добро пожаловать!</b>\n\nЧтобы пользоваться ботом — подпишитесь на канал(ы):",
            reply_markup=kb_channels(),
            parse_mode="HTML",
        )
        return

    get_user_data(uid)
    await schedule_save_users_data()
    await message.answer(main_menu_text(), reply_markup=kb_main(), parse_mode="HTML")


@dp.message(Command("chatid"))
async def chatid_cmd(message: types.Message):
    # Удобно, чтобы быстро получить id группы для REVIEW_GROUP_ID
    await message.answer(f"chat_id = <code>{message.chat.id}</code>", parse_mode="HTML")


@dp.callback_query(F.data == "check_subscription")
async def check_sub_cb(callback: types.CallbackQuery):
    await callback.answer()
    uid = callback.from_user.id
    if not await is_subscribed(uid):
        await callback.message.edit_text(
            "❌ <b>Вы ещё не подписались!</b>\n\nПодпишитесь и нажмите «Я подписался».",
            reply_markup=kb_channels(),
            parse_mode="HTML",
        )
        return
    get_user_data(uid)
    await schedule_save_users_data()
    await callback.message.edit_text(main_menu_text(), reply_markup=kb_main(), parse_mode="HTML")


@dp.callback_query(F.data == "main_menu")
async def main_menu(callback: types.CallbackQuery, state: FSMContext):
    await callback.answer()
    await state.clear()
    await callback.message.edit_text(main_menu_text(), reply_markup=kb_main(), parse_mode="HTML")


@dp.callback_query(F.data == "help")
async def help_cb(callback: types.CallbackQuery):
    await callback.answer()
    text = (
        "❓ <b>Помощь</b>\n\n"
        "• <b>Добавить еду</b> — введите название по-русски или по-английски.\n"
        "• Если найдено несколько вариантов — выберите подходящий.\n"
        "• <b>Еда по фото</b> — фото уходит в группу модерации и возвращается результат.\n\n"
        f"База: <code>{os.path.basename(RU_JSON_PATH)}</code>\n"
        f"SQLite: <code>{os.path.basename(DB_PATH)}</code>\n\n"
        "Для модерации в группе:\n"
        "<code>/resolve RID name|grams|kcal100|p100|f100|c100; ...</code>\n"
    )
    await callback.message.edit_text(text, reply_markup=kb_back_to_menu(), parse_mode="HTML")


@dp.callback_query(F.data == "add_food")
async def add_food_cb(callback: types.CallbackQuery, state: FSMContext):
    await callback.answer()
    uid = callback.from_user.id
    if CHANNELS and not await is_subscribed(uid):
        await callback.message.edit_text("❌ <b>Нет подписки.</b>\nПодпишитесь на канал:", reply_markup=kb_channels(), parse_mode="HTML")
        return
    await state.clear()
    await state.set_state(FoodStates.waiting_for_food_name)
    await callback.message.edit_text(
        "🔍 <b>Введите продукт или блюдо</b>\n\nПримеры: <code>куриная грудка</code>, <code>гречка вареная</code>, <code>avocado</code>.",
        reply_markup=kb_back_to_menu(),
        parse_mode="HTML",
    )


@dp.message(FoodStates.waiting_for_food_name, F.text)
async def food_name_msg(message: types.Message, state: FSMContext):
    query = (message.text or "").strip()
    if len(query) < 2:
        await message.answer("❌ Введите минимум 2 символа.")
        return

    assert HTTP is not None and DB_CON is not None

    wait = await message.answer("🔍 Ищу...")
    item, variants = await smart_food_search_text(query, HTTP, DB_CON)
    try:
        await wait.delete()
    except Exception:
        pass

    if not item:
        if variants:
            await state.set_state(FoodStates.waiting_for_pick_variant)
            await state.update_data(last_query=query, variants=variants)
            await message.answer(
                f"🤔 <b>Уточните:</b> <b>{query}</b>\n\nВыберите вариант:",
                parse_mode="HTML",
                reply_markup=kb_variants(variants, title=query),
            )
            return

        await state.clear()
        await message.answer(
            f"❌ Не нашёл: <b>{query}</b>\n\nМожете предложить блюдо:",
            parse_mode="HTML",
            reply_markup=kb_not_found(query),
        )
        return

    await state.update_data(
        food_name=item.name_ru or query,
        calories_per_100=float(item.kcal_per_100),
        p_per_100=float(item.protein or 0),
        f_per_100=float(item.fat or 0),
        c_per_100=float(item.carbs or 0),
    )
    await state.set_state(FoodStates.waiting_for_food_weight)

    text = "✅ <b>Найдено:</b>\n" + format_food_info(item) + "\nВыберите вес порции:"
    await message.answer(text, reply_markup=kb_weights(), parse_mode="HTML")


@dp.callback_query(FoodStates.waiting_for_pick_variant, F.data.startswith("pick:"))
async def pick_variant_cb(callback: types.CallbackQuery, state: FSMContext):
    await callback.answer()
    data = await state.get_data()
    variants = data.get("variants") or []
    last_query = data.get("last_query") or ""

    try:
        idx = int(callback.data.split(":")[1])
    except Exception:
        idx = -1

    if idx < 0 or idx >= len(variants):
        await state.clear()
        await callback.message.edit_text("❌ Вариант недоступен. Попробуйте ещё раз.", parse_mode="HTML", reply_markup=kb_main())
        return

    v = variants[idx]
    assert DB_CON is not None

    food_id = v.get("food_id")
    item: Optional[FoodItem] = None
    if isinstance(food_id, int) and food_id > 0:
        item = await asyncio.to_thread(_db_get_by_id, DB_CON, food_id)

    if not item:
        await state.clear()
        await callback.message.edit_text(
            f"❌ Не смог найти калории для выбранного варианта.\n\nЗапрос: <b>{last_query}</b>",
            parse_mode="HTML",
            reply_markup=kb_not_found(last_query),
        )
        return

    await state.set_state(FoodStates.waiting_for_food_weight)
    await state.update_data(
        food_name=item.name_ru or last_query,
        calories_per_100=float(item.kcal_per_100),
        p_per_100=float(item.protein or 0),
        f_per_100=float(item.fat or 0),
        c_per_100=float(item.carbs or 0),
    )

    text = "✅ <b>Найдено:</b>\n" + format_food_info(item) + "\nВыберите вес порции:"
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb_weights())


@dp.callback_query(FoodStates.waiting_for_food_weight, F.data.startswith("w:"))
async def weight_cb(callback: types.CallbackQuery, state: FSMContext):
    await callback.answer()
    w = int(callback.data.split(":")[1])
    data = await state.get_data()

    name = data.get("food_name")
    c100 = float(data.get("calories_per_100") or 0)
    p100 = float(data.get("p_per_100") or 0)
    f100 = float(data.get("f_per_100") or 0)
    ccarb100 = float(data.get("c_per_100") or 0)

    if not name or c100 <= 0:
        await state.clear()
        await callback.message.edit_text("❌ Ошибка данных. Начните заново.", reply_markup=kb_main())
        return

    kcal = c100 * w / 100.0
    p = p100 * w / 100.0
    ff = f100 * w / 100.0
    cc = ccarb100 * w / 100.0

    uid = callback.from_user.id
    ud = get_user_data(uid)
    ud["daily_sent"] = False
    ud["foods"].append({"name": name, "weight": w, "calories": kcal, "p": p, "f": ff, "c": cc, "time": now_local().strftime("%H:%M")})
    ud["total_calories"] = float(ud.get("total_calories") or 0) + kcal
    ud["total_p"] = float(ud.get("total_p") or 0) + p
    ud["total_f"] = float(ud.get("total_f") or 0) + ff
    ud["total_c"] = float(ud.get("total_c") or 0) + cc

    await schedule_save_users_data()
    await state.clear()

    await callback.message.edit_text(
        f"✅ <b>Добавлено!</b>\n\n🍽 <b>{name}</b>\n⚖️ {w} г\n🔥 {kcal:.1f} ккал\n"
        f"🥩 Б:{p:.1f}г  🥑 Ж:{ff:.1f}г  🍚 У:{cc:.1f}г\n\n"
        f"📊 Всего сегодня: {ud['total_calories']:.1f} ккал",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🍎 Добавить ещё", callback_data="add_food")],
                [InlineKeyboardButton(text="📷 Еда по фото", callback_data="add_food_photo")],
                [InlineKeyboardButton(text="📊 Итоги", callback_data="show_stats")],
                [InlineKeyboardButton(text="🏠 В меню", callback_data="main_menu")],
            ]
        ),
    )


@dp.callback_query(FoodStates.waiting_for_food_weight, F.data == "custom_weight")
async def custom_weight_cb(callback: types.CallbackQuery, state: FSMContext):
    await callback.answer()
    await callback.message.edit_text(
        "📝 <b>Введите вес в граммах</b>\n\nНапример: 175",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="↩️ Отмена", callback_data="main_menu")]]),
    )


@dp.message(FoodStates.waiting_for_food_weight, F.text)
async def custom_weight_msg(message: types.Message, state: FSMContext):
    t = (message.text or "").strip()
    if not t.isdigit():
        await message.answer("❌ Введите число, например 150.")
        return
    w = int(t)
    if w <= 0 or w > 5000:
        await message.answer("❌ Вес должен быть от 1 до 5000.")
        return

    data = await state.get_data()
    name = data.get("food_name")
    c100 = float(data.get("calories_per_100") or 0)
    p100 = float(data.get("p_per_100") or 0)
    f100 = float(data.get("f_per_100") or 0)
    ccarb100 = float(data.get("c_per_100") or 0)

    if not name or c100 <= 0:
        await state.clear()
        await message.answer("❌ Ошибка данных. Начните заново.")
        return

    kcal = c100 * w / 100.0
    p = p100 * w / 100.0
    ff = f100 * w / 100.0
    cc = ccarb100 * w / 100.0

    uid = message.from_user.id
    ud = get_user_data(uid)
    ud["daily_sent"] = False
    ud["foods"].append({"name": name, "weight": w, "calories": kcal, "p": p, "f": ff, "c": cc, "time": now_local().strftime("%H:%M")})
    ud["total_calories"] = float(ud.get("total_calories") or 0) + kcal
    ud["total_p"] = float(ud.get("total_p") or 0) + p
    ud["total_f"] = float(ud.get("total_f") or 0) + ff
    ud["total_c"] = float(ud.get("total_c") or 0) + cc

    await schedule_save_users_data()
    await state.clear()

    await message.answer(
        f"✅ <b>Добавлено!</b>\n\n🍽 <b>{name}</b>\n⚖️ {w} г\n🔥 {kcal:.1f} ккал\n"
        f"🥩 Б:{p:.1f}г  🥑 Ж:{ff:.1f}г  🍚 У:{cc:.1f}г\n\n"
        f"📊 Всего сегодня: {ud['total_calories']:.1f} ккал",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🍎 Добавить ещё", callback_data="add_food")],
                [InlineKeyboardButton(text="📷 Еда по фото", callback_data="add_food_photo")],
                [InlineKeyboardButton(text="📊 Итоги", callback_data="show_stats")],
                [InlineKeyboardButton(text="🏠 В меню", callback_data="main_menu")],
            ]
        ),
    )


# ---- PHOTO (moderation group)
@dp.callback_query(F.data == "add_food_photo")
async def add_food_photo_cb(callback: types.CallbackQuery, state: FSMContext):
    await callback.answer()
    uid = callback.from_user.id
    if CHANNELS and not await is_subscribed(uid):
        await callback.message.edit_text("❌ <b>Нет подписки.</b>\nПодпишитесь на канал:", reply_markup=kb_channels(), parse_mode="HTML")
        return

    if REVIEW_GROUP_ID == 0:
        await callback.message.edit_text(
            "❌ <b>Фото-режим временно недоступен.</b>\n(не задан REVIEW_GROUP_ID)",
            parse_mode="HTML",
            reply_markup=kb_back_to_menu(),
        )
        return

    await state.clear()
    await state.set_state(PhotoStates.waiting_for_photo)

    await callback.message.edit_text(
        "📷 <b>Отправьте фото еды</b>\n\n<i>Фото уйдёт на модерацию, затем я пришлю результат и добавлю в дневник.</i>",
        parse_mode="HTML",
        reply_markup=kb_back_to_menu(),
    )


@dp.message(PhotoStates.waiting_for_photo, F.photo)
async def photo_msg(message: types.Message, state: FSMContext):
    assert HTTP is not None

    if REVIEW_GROUP_ID == 0:
        await state.clear()
        await message.answer("❌ Фото-режим недоступен (не задан REVIEW_GROUP_ID)", parse_mode="HTML", reply_markup=kb_main())
        return

    _cleanup_pending()
    uid = message.from_user.id
    rid = _mk_rid()

    photo = pick_best_photo_size(message.photo, target_max_side=768)

    # опциональный caption для модератора (HF)
    cap = ""
    try:
        if HF_API_TOKEN:
            buf = BytesIO()
            await bot.download(photo.file_id, destination=buf)
            image_bytes = resize_image_bytes_if_possible(buf.getvalue(), max_side=768)
            cap = await hf_caption_once(HTTP, image_bytes)
    except Exception:
        cap = ""

    _pending_photo[rid] = {"user_id": uid, "user_chat_id": message.chat.id, "created_at": time.time()}
    _pending_photo_ts[rid] = time.time()

    try:
        await bot.send_photo(
            chat_id=REVIEW_GROUP_ID,
            photo=photo.file_id,
            caption=_review_template(rid, uid, cap),
            parse_mode="HTML",
        )
    except Exception as e:
        await state.clear()
        await message.answer(f"❌ Не удалось отправить фото в группу модерации: {e}", parse_mode="HTML", reply_markup=kb_main())
        return

    await state.clear()
    await message.answer("✅ Фото отправлено на проверку. Я пришлю результат, когда будет готов.", parse_mode="HTML", reply_markup=kb_main())


@dp.message(PhotoStates.waiting_for_photo)
async def photo_not_photo(message: types.Message):
    await message.answer("📷 Пожалуйста, отправьте именно <b>фото</b> еды.", parse_mode="HTML")


@dp.message(Command("resolve"))
async def resolve_cmd(message: types.Message):
    # Разрешаем resolve только в группе модерации
    if message.chat.id != REVIEW_GROUP_ID:
        return

    text = (message.text or "").strip()
    m = re.match(r"^/resolve\s+([A-Z0-9]{4,10})\s+(.+)$", text, flags=re.I | re.S)
    if not m:
        await message.reply(
            "❌ Формат:\n<code>/resolve RID name|grams|kcal100|p100|f100|c100; ...</code>",
            parse_mode="HTML",
        )
        return

    rid = m.group(1).upper()
    payload = m.group(2).strip()

    if rid not in _pending_photo:
        await message.reply("❌ RID не найден или истёк.", parse_mode="HTML")
        return

    items_raw = _parse_resolve_items(payload)
    if not items_raw:
        await message.reply("❌ Не смог распарсить items. Проверьте формат.", parse_mode="HTML")
        return

    items = [_calc_item_totals(x) for x in items_raw]

    pending = _pending_photo.get(rid) or {}
    user_chat_id = int(pending.get("user_chat_id") or 0)
    user_id = int(pending.get("user_id") or 0)

    if user_chat_id == 0 or user_id == 0:
        await message.reply("❌ В pending нет user_id/user_chat_id.", parse_mode="HTML")
        return

    ud = get_user_data(user_id)
    ud["daily_sent"] = False
    tm = now_local().strftime("%H:%M")

    for x in items:
        ud["foods"].append(
            {"name": x["name"], "weight": int(x["grams"]), "calories": float(x["kcal"]), "p": float(x["p"]), "f": float(x["f"]), "c": float(x["c"]), "time": tm}
        )
        ud["total_calories"] = float(ud.get("total_calories") or 0) + float(x["kcal"])
        ud["total_p"] = float(ud.get("total_p") or 0) + float(x["p"])
        ud["total_f"] = float(ud.get("total_f") or 0) + float(x["f"])
        ud["total_c"] = float(ud.get("total_c") or 0) + float(x["c"])

    await schedule_save_users_data()

    try:
        await bot.send_message(user_chat_id, _photo_user_text(items), parse_mode="HTML", reply_markup=kb_main())
        await bot.send_message(
            user_chat_id,
            f"📊 Добавлено в дневник.\n\nВсего сегодня: <b>{ud['total_calories']:.1f}</b> ккал "
            f"(Б:{ud['total_p']:.1f} Ж:{ud['total_f']:.1f} У:{ud['total_c']:.1f})",
            parse_mode="HTML",
            reply_markup=kb_main(),
        )
    except Exception as e:
        await message.reply(f"⚠️ Не смог отправить пользователю: {e}", parse_mode="HTML")

    _pending_photo.pop(rid, None)
    _pending_photo_ts.pop(rid, None)

    await message.reply("✅ Готово: отправлено пользователю и добавлено в дневник.", parse_mode="HTML")


# ---- STATS / DELETE / CLEAR
@dp.callback_query(F.data == "show_stats")
async def show_stats(callback: types.CallbackQuery):
    await callback.answer()
    uid = callback.from_user.id
    ud = get_user_data(uid)
    foods = ud.get("foods", []) or []
    total = float(ud.get("total_calories") or 0)
    tp = float(ud.get("total_p") or 0)
    tf = float(ud.get("total_f") or 0)
    tc = float(ud.get("total_c") or 0)
    date_human = now_local().strftime("%d.%m.%Y")

    if not foods:
        await callback.message.edit_text(f"📊 <b>Итоги за {date_human}</b>\n\nНет записей.", parse_mode="HTML", reply_markup=kb_stats_menu(False))
        return

    lines = [f"📊 <b>Итоги за {date_human}:</b>\n"]
    for i, f in enumerate(foods, 1):
        lines.append(
            f"{i}. {f['name']} — {f['weight']}г ({f['calories']:.1f} ккал) "
            f"Б:{float(f.get('p') or 0):.1f} Ж:{float(f.get('f') or 0):.1f} У:{float(f.get('c') or 0):.1f} "
            f"в {f.get('time','')}".strip()
        )
    lines.append(f"\n🔥 <b>Всего:</b> {total:.1f} ккал")
    lines.append(f"🥩 <b>Белки:</b> {tp:.1f}г   🥑 <b>Жиры:</b> {tf:.1f}г   🍚 <b>Углеводы:</b> {tc:.1f}г")
    await callback.message.edit_text("\n".join(lines), parse_mode="HTML", reply_markup=kb_stats_menu(True))


@dp.callback_query(F.data == "delete_menu")
async def delete_menu(callback: types.CallbackQuery):
    await callback.answer()
    uid = callback.from_user.id
    ud = get_user_data(uid)
    if not ud.get("foods"):
        await callback.message.edit_text("❌ Нет записей для удаления.", reply_markup=kb_stats_menu(False), parse_mode="HTML")
        return
    await callback.message.edit_text("🗑️ <b>Выберите продукт для удаления:</b>", parse_mode="HTML", reply_markup=kb_delete_list(uid))


@dp.callback_query(F.data.startswith("del:"))
async def delete_one(callback: types.CallbackQuery):
    await callback.answer()
    uid = callback.from_user.id
    ud = get_user_data(uid)
    try:
        idx = int(callback.data.split(":")[1])
    except Exception:
        await callback.message.edit_text("❌ Ошибка индекса.", parse_mode="HTML", reply_markup=kb_stats_menu(bool(ud.get("foods"))))
        return

    foods = ud.get("foods", []) or []
    if idx < 0 or idx >= len(foods):
        await callback.message.edit_text("❌ Запись не найдена.", parse_mode="HTML", reply_markup=kb_stats_menu(bool(foods)))
        return

    removed = foods.pop(idx)
    removed_kcal = float(removed.get("calories") or 0)
    removed_p = float(removed.get("p") or 0)
    removed_f = float(removed.get("f") or 0)
    removed_c = float(removed.get("c") or 0)

    ud["total_calories"] = max(0.0, float(ud.get("total_calories") or 0) - removed_kcal)
    ud["total_p"] = max(0.0, float(ud.get("total_p") or 0) - removed_p)
    ud["total_f"] = max(0.0, float(ud.get("total_f") or 0) - removed_f)
    ud["total_c"] = max(0.0, float(ud.get("total_c") or 0) - removed_c)

    await schedule_save_users_data()

    await callback.message.edit_text(
        f"✅ <b>Удалено:</b> {removed.get('name','')}\n🔥 {removed_kcal:.1f} ккал\n\n📊 Теперь всего: {ud['total_calories']:.1f} ккал",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🗑️ Удалить ещё", callback_data="delete_menu")],
                [InlineKeyboardButton(text="📊 Итоги", callback_data="show_stats")],
                [InlineKeyboardButton(text="🏠 В меню", callback_data="main_menu")],
            ]
        ),
    )


@dp.callback_query(F.data == "clear_day")
async def clear_day(callback: types.CallbackQuery):
    await callback.answer()
    uid = callback.from_user.id
    removed = float(get_user_data(uid).get("total_calories") or 0)
    user_data[uid] = _fresh_day_obj()
    await schedule_save_users_data()

    await callback.message.edit_text(
        f"🗑️ <b>День очищен!</b>\n\nУдалено: {removed:.1f} ккал",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🍎 Добавить еду", callback_data="add_food")],
                [InlineKeyboardButton(text="📷 Еда по фото", callback_data="add_food_photo")],
                [InlineKeyboardButton(text="🏠 В меню", callback_data="main_menu")],
            ]
        ),
    )


@dp.message(F.text)
async def catch_text(message: types.Message, state: FSMContext):
    if not message.text or message.text.startswith("/"):
        return
    if await state.get_state() is not None:
        return

    query = message.text.strip()
    if len(query) < 2:
        return

    assert HTTP is not None and DB_CON is not None

    wait = await message.answer("🔍 Ищу...")
    item, variants = await smart_food_search_text(query, HTTP, DB_CON)
    try:
        await wait.delete()
    except Exception:
        pass

    if not item:
        if variants:
            await state.set_state(FoodStates.waiting_for_pick_variant)
            await state.update_data(last_query=query, variants=variants)
            await message.answer(
                f"🤔 <b>Уточните:</b> <b>{query}</b>\n\nВыберите вариант:",
                parse_mode="HTML",
                reply_markup=kb_variants(variants, title=query),
            )
            return

        await message.answer(
            f"❌ Не нашёл: <b>{query}</b>\n\nМожете предложить блюдо:",
            parse_mode="HTML",
            reply_markup=kb_not_found(query),
        )
        return

    await state.set_state(FoodStates.waiting_for_food_weight)
    await state.update_data(
        food_name=item.name_ru or query,
        calories_per_100=float(item.kcal_per_100),
        p_per_100=float(item.protein or 0),
        f_per_100=float(item.fat or 0),
        c_per_100=float(item.carbs or 0),
    )
    await message.answer("✅ <b>Найдено:</b>\n" + format_food_info(item) + "\nВыберите вес:", parse_mode="HTML", reply_markup=kb_weights())


# =========================
# RUN
# =========================
async def main():
    global DB_CON, HTTP

    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

    if not BOT_TOKEN:
        print("❌ BOT_TOKEN пустой. Добавьте в .env: BOT_TOKEN=...")
        return

    _ensure_data_dir()
    _ensure_ru_json_seed()

    DB_CON = _db_connect()
    _db_init_schema(DB_CON)
    assert DB_CON is not None

    ru_items = _load_json(RU_JSON_PATH)
    en_items = _load_json(EN_JSON_PATH)
    if not en_items and os.path.exists(EN_JSON_PATH_OLD):
        en_items = _load_json(EN_JSON_PATH_OLD)

    _db_import_json_if_empty(DB_CON, ru_items, en_items)

    await init_users_data()

    HTTP = aiohttp.ClientSession()
    asyncio.create_task(daily_summary_loop())

    if REVIEW_GROUP_ID == 0:
        print("⚠️ REVIEW_GROUP_ID=0. Фото-режим будет выключен.")
    else:
        print(f"✅ REVIEW_GROUP_ID={REVIEW_GROUP_ID} (обычная группа, без форумов)")

    print(f"✅ DB: {DB_PATH}")
    print(f"✅ RU base: {RU_JSON_PATH} (rows: {len(ru_items)})")
    print(f"✅ HF endpoint: {_hf_endpoint()}")
    print("✅ Bot starting...")

    try:
        await dp.start_polling(bot)
    finally:
        try:
            if HTTP:
                await HTTP.close()
        except Exception:
            pass
        try:
            if DB_CON:
                DB_CON.close()
        except Exception:
            pass


if __name__ == "__main__":
    asyncio.run(main())
