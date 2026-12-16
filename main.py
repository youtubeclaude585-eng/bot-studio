import asyncio
import json
import os
from datetime import datetime, timedelta, timezone

import asyncpg
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message
from google import genai

DATABASE_URL = os.environ["DATABASE_URL"]
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"]
MAIN_BOT_TOKEN = os.environ["MAIN_BOT_TOKEN"]
SINOV_TOKENS = [
    os.environ[f"SINOV_{i}_TOKEN"]
    for i in range(1, 5)
    if os.environ.get(f"SINOV_{i}_TOKEN")
]

ai_client = genai.Client(api_key=GEMINI_API_KEY)
main_bot = Bot(token=MAIN_BOT_TOKEN)
dp = Dispatcher()
pool: asyncpg.Pool | None = None

# Foydalanuvchi suhbat tarixi (xotirada va bazada saqlanadi)
user_chats: dict[int, list[dict]] = {}


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


async def init_db(db: asyncpg.Pool):
    async with db.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id BIGSERIAL PRIMARY KEY,
                telegram_id BIGINT UNIQUE NOT NULL,
                full_name TEXT,
                balance NUMERIC(12, 2) DEFAULT 0.00,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS sandbox_pool (
                id SERIAL PRIMARY KEY,
                slot_index INT UNIQUE NOT NULL,
                bot_username TEXT,
                status TEXT DEFAULT 'FREE',
                current_telegram_id BIGINT,
                config_json JSONB,
                expires_at TIMESTAMPTZ
            );

            CREATE TABLE IF NOT EXISTS sandbox_queue (
                id BIGSERIAL PRIMARY KEY,
                telegram_id BIGINT UNIQUE NOT NULL,
                config_json JSONB NOT NULL,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );

            CREATE TABLE IF NOT EXISTS projects (
                id BIGSERIAL PRIMARY KEY,
                telegram_id BIGINT NOT NULL,
                bot_title TEXT,
                slug TEXT,
                config_json JSONB NOT NULL,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
        """)

        # 4 ta sinov bot slotini bazaga yozish va username'larini olish
        for idx, token in enumerate(SINOV_TOKENS, start=1):
            temp_bot = Bot(token=token)
            try:
                me = await temp_bot.get_me()
                username = f"@{me.username}"
            finally:
                await temp_bot.session.close()

            await conn.execute("""
                INSERT INTO sandbox_pool (slot_index, bot_username, status)
                VALUES ($1, $2, 'FREE')
                ON CONFLICT (slot_index) DO UPDATE SET bot_username = EXCLUDED.bot_username;
            """, idx, username)


async def ensure_user(telegram_id: int, full_name: str):
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO users (telegram_id, full_name)
            VALUES ($1, $2)
            ON CONFLICT (telegram_id) DO UPDATE SET full_name = EXCLUDED.full_name;
        """, telegram_id, full_name)


async def ask_ai_for_bot(telegram_id: int, user_text: str) -> tuple[str, dict | None]:
    history = user_chats.setdefault(telegram_id, [])
    history.append({"role": "user", "text": user_text})

    prompt_text = (
        "Sen Telegram bot loyihalovchi aqlli AI yordamchisan. "
        "Foydalanuvchi qanday bot yasamoqchi ekanini (masalan, kino bot, do'kon bot, kurs bot) "
        "do'stona va sodda o'zbek tilida aniqlashtir. "
        "Yetishmayotgan mayda detallarni (majburiy obuna, qidiruv/kod, admin, menyular) "
        "qisqa qilib so'ra. "
        "Agar struktura yetarlicha aniq bo'lsa, javob oxiriga maxsus blok qo'sh:\n"
        "---CONFIG_JSON---\n"
        '{"bot_title":"...","slug":"...","bot_type":"...","features":["..."],"welcome_text":"..."}\n'
        "---END_JSON---\n"
        "Suhbat tarixi:\n"
        + "\n".join(f"{m['role']}: {m['text']}" for m in history[-8:])
    )

    resp = await asyncio.to_thread(
        ai_client.models.generate_content,
        model="gemini-2.5-flash",
        contents=prompt_text,
    )
    reply = resp.text or "Tushundim, yana biroz batafsilroq aytib bera olasizmi?"

    config_data = None
    if "---CONFIG_JSON---" in reply and "---END_JSON---" in reply:
        try:
            raw_json = reply.split("---CONFIG_JSON---", 1)[1].split("---END_JSON---", 1)[0].strip()
            config_data = json.loads(raw_json)
            reply = reply.split("---CONFIG_JSON---", 1)[0].strip()
        except Exception:
            config_data = None

    history.append({"role": "assistant", "text": reply})
    return reply, config_data


async def assign_sandbox_or_queue(telegram_id: int, config_data: dict) -> str:
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("""
                SELECT id, slot_index, bot_username
                FROM sandbox_pool
                WHERE status = 'FREE'
                ORDER BY slot_index ASC
                FOR UPDATE SKIP LOCKED
                LIMIT 1;
            """)
            if row:
                expires = now_utc() + timedelta(minutes=5)
                await conn.execute("""
                    UPDATE sandbox_pool
                    SET status = 'BUSY',
                        current_telegram_id = $1,
                        config_json = $2::jsonb,
                        expires_at = $3
                    WHERE id = $4;
                """, telegram_id, json.dumps(config_data), expires, row["id"])

                slug = config_data.get("slug", "my-bot")
                return (
                    f"Botingiz strukturasi tayyorlandi!\n\n"
                    f"Sinov bot: {row['bot_username']}\n"
                    f"Muddat: 5 daqiqa (keyin avtomatik tozalanadi)\n"
                    f"Sayt havolasi (namuna): https://botstudio.uz/b/{slug}\n\n"
                    f"{row['bot_username']} ga kirib /start bosing va ko'rinishini sinab ko'ring."
                )

            await conn.execute("""
                INSERT INTO sandbox_queue (telegram_id, config_json)
                VALUES ($1, $2::jsonb)
                ON CONFLICT (telegram_id) DO UPDATE SET config_json = EXCLUDED.config_json;
            """, telegram_id, json.dumps(config_data))

            pos = await conn.fetchval("SELECT COUNT(*) FROM sandbox_queue;")
            return (
                f"Hozir barcha sinov botlarimiz band!\n"
                f"Siz navbatga qo'shildingiz (navbatdagi o'rningiz: #{pos}). "
                f"Sinov bot bo'shashi bilanoq sizga xabar beraman."
            )


async def cleanup_expired_sandboxes():
    while True:
        await asyncio.sleep(10)
        if not pool:
            continue
        async with pool.acquire() as conn:
            async with conn.transaction():
                expired_rows = await conn.fetch("""
                    SELECT id, slot_index, bot_username, current_telegram_id
                    FROM sandbox_pool
                    WHERE status = 'BUSY' AND expires_at <= NOW()
                    FOR UPDATE SKIP LOCKED;
                """)

                for slot in expired_rows:
                    old_user = slot["current_telegram_id"]
                    await conn.execute("""
                        UPDATE sandbox_pool
                        SET status = 'CLEANING',
                            current_telegram_id = NULL,
                            config_json = NULL,
                            expires_at = NULL
                        WHERE id = $1;
                    """, slot["id"])

                    if old_user:
                        try:
                            await main_bot.send_message(
                                old_user,
                                f"{slot['bot_username']} uchun 5 daqiqalik sinov vaqti tugadi va ma'lumotlar tozalandi. "
                                "Yana sinamoqchi bo'lsangiz, bot g'oyasini yozing."
                            )
                        except Exception:
                            pass

                    next_q = await conn.fetchrow("""
                        DELETE FROM sandbox_queue
                        WHERE id = (
                            SELECT id FROM sandbox_queue
                            ORDER BY created_at ASC
                            FOR UPDATE SKIP LOCKED
                            LIMIT 1
                        )
                        RETURNING telegram_id, config_json;
                    """)

                    if next_q:
                        expires = now_utc() + timedelta(minutes=5)
                        await conn.execute("""
                            UPDATE sandbox_pool
                            SET status = 'BUSY',
                                current_telegram_id = $1,
                                config_json = $2::jsonb,
                                expires_at = $3
                            WHERE id = $4;
                        """, next_q["telegram_id"], next_q["config_json"], expires, slot["id"])

                        try:
                            await main_bot.send_message(
                                next_q["telegram_id"],
                                f"Sinov bot bo'shadi! Botingiz {slot['bot_username']} ga yuklandi. "
                                "5 daqiqa ichida kirib sinab ko'ring."
                            )
                        except Exception:
                            pass
                    else:
                        await conn.execute("""
                            UPDATE sandbox_pool SET status = 'FREE' WHERE id = $1;
                        """, slot["id"])


@dp.message(CommandStart())
async def cmd_start(message: Message):
    await ensure_user(message.from_user.id, message.from_user.full_name)
    user_chats[message.from_user.id] = []
    await message.answer(
        "Salom! Men Telegram bot yasab beradigan AI studiyaman.\n\n"
        "Qanday bot yasamoqchisiz? Masalan:\n"
        "«Menga majburiy obunali va kod orqali kino topadigan kino bot kerak»"
    )


@dp.message(F.text)
async def handle_text(message: Message):
    uid = message.from_user.id
    await ensure_user(uid, message.from_user.full_name)

    ai_reply, config_data = await ask_ai_for_bot(uid, message.text)
    await message.answer(ai_reply)

    if config_data:
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO projects (telegram_id, bot_title, slug, config_json)
                VALUES ($1, $2, $3, $4::jsonb);
            """, uid, config_data.get("bot_title", "Yangi Bot"), config_data.get("slug", "new-bot"), json.dumps(config_data))

        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="Sinov botga yuklash", callback_data="send_sandbox")]
        ])
        await message.answer(
            "Struktura tayyor! Uni sinov botga yuklab, ko'rinishini tekshirib ko'ramizmi?",
            reply_markup=kb
        )


@dp.callback_query(F.data == "send_sandbox")
async def on_send_sandbox(callback: CallbackQuery):
    uid = callback.from_user.id
    async with pool.acquire() as conn:
        proj = await conn.fetchrow("""
            SELECT config_json FROM projects
            WHERE telegram_id = $1
            ORDER BY id DESC LIMIT 1;
        """, uid)

    if not proj:
        await callback.answer("Avval bot g'oyasini yozing.", show_alert=True)
        return

    cfg = json.loads(proj["config_json"]) if isinstance(proj["config_json"], str) else proj["config_json"]
    msg_text = await assign_sandbox_or_queue(uid, cfg)
    await callback.message.answer(msg_text)
    await callback.answer()


from aiohttp import web


async def start_http_server():
    app = web.Application()
    app.router.add_get("/", lambda request: web.Response(text="Bot Studio OK"))
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", 10000))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()


async def main():
    global pool
    await start_http_server()
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    await init_db(pool)
    asyncio.create_task(cleanup_expired_sandboxes())
    await dp.start_polling(main_bot)



if __name__ == "__main__":
    asyncio.run(main())
