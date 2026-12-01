
import os
import sys
import asyncio
import tempfile
from pathlib import Path
from urllib.parse import urlparse

from telegram import Update
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    ContextTypes,
    filters,
)

TOKEN = os.getenv("BOT_TOKEN")
MAX_SIZE = 49 * 1024 * 1024
DOWNLOAD_TIMEOUT = 240

ALLOWED_DOMAINS = (
    "youtube.com",
    "youtu.be",
    "tiktok.com",
    "instagram.com",
    "vk.com",
    "vkvideo.ru",
    "ok.ru",
    "rutube.ru",
    "dailymotion.com",
    "reddit.com",
    "twitch.tv",
    "x.com",
    "twitter.com",
)

download_lock = asyncio.Semaphore(1)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🎬 Добро пожаловать в ReelsMaster AI — Шаран!\n\n"
        "Отправь ссылку на общедоступное видео. "
        "Я попробую скачать его и вернуть тебе файлом."
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "📥 Как скачать видео:\n\n"
        "1. Скопируй ссылку на видео.\n"
        "2. Отправь её мне.\n"
        "3. Дождись готового файла.\n\n"
        "Поддерживаются доступные для скачивания видео "
        "с популярных площадок."
    )


async def about_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "ReelsMaster AI — Шаран.\n"
        "Первая задача проекта — скачивание доступных видео по ссылкам."
    )


def valid_video_url(url):
    parsed = urlparse(url)

    if parsed.scheme not in ("http", "https"):
        return False

    if not parsed.hostname or parsed.username or parsed.password:
        return False

    host = parsed.hostname.lower().rstrip(".")

    return any(
        host == domain or host.endswith("." + domain)
        for domain in ALLOWED_DOMAINS
    )


async def download_video(update: Update, context: ContextTypes.DEFAULT_TYPE):
    url = update.message.text.strip()

    if not valid_video_url(url):
        await update.message.reply_text(
            "❌ Пока поддерживаются ссылки с популярных видеоплощадок: "
            "YouTube, TikTok, Instagram, VK, OK и других."
        )
        return

    status = await update.message.reply_text("🔎 Проверяю ссылку...")

    async with download_lock:
        try:
            await status.edit_text("📥 Пытаюсь скачать видео...")

            with tempfile.TemporaryDirectory() as temp_dir:
                output = str(Path(temp_dir) / "%(id)s.%(ext)s")

                process = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "yt_dlp",
                    "--no-playlist",
                    "--no-warnings",
                    "--socket-timeout", "20",
                    "--retries", "1",
                    "--fragment-retries", "1",
                    "--max-filesize", "49M",
                    "-f", "best[ext=mp4]/best",
                    "--print", "after_move:filepath",
                    "-o", output,
                    url,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )

                try:
                    stdout, stderr = await asyncio.wait_for(
                        process.communicate(),
                        timeout=DOWNLOAD_TIMEOUT
                    )
                except asyncio.TimeoutError:
                    process.kill()
                    await process.communicate()
                    await status.edit_text(
                        "⌛ Скачивание заняло слишком много времени."
                    )
                    return

                if process.returncode != 0:
                    await status.edit_text(
                        "❌ Не удалось скачать видео. "
                        "Возможно, оно закрыто или площадка требует авторизацию."
                    )
                    return

                lines = stdout.decode(errors="replace").strip().splitlines()

                if not lines:
                    await status.edit_text("❌ Не удалось найти скачанный файл.")
                    return

                filepath = Path(lines[-1])

                if not filepath.is_file():
                    await status.edit_text("❌ Видео не найдено после скачивания.")
                    return

                if filepath.stat().st_size > MAX_SIZE:
                    await status.edit_text(
                        "⚠️ Видео слишком большое. Максимум — примерно 49 МБ."
                    )
                    return

                await status.edit_text("📤 Отправляю видео...")

                with filepath.open("rb") as video:
                    if filepath.suffix.lower() == ".mp4":
                        await update.message.reply_video(
                            video=video,
                            caption="🎬 ReelsMaster AI — Шаран"
                        )
                    else:
                        await update.message.reply_document(
                            document=video,
                            caption="🎬 ReelsMaster AI — Шаран"
                        )

                await status.delete()

        except Exception:
            await status.edit_text(
                "❌ Ошибка при обработке ссылки. Попробуй другую."
            )


async def health_check(reader, writer):
    try:
        await reader.read(1024)
        response = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/plain\r\n"
            "Content-Length: 2\r\n"
            "Connection: close\r\n\r\n"
            "OK"
        )
        writer.write(response.encode())
        await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def main():
    if not TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN в настройках сервера.")

    port = int(os.environ.get("PORT", "10000"))
    server = await asyncio.start_server(
        health_check,
        "0.0.0.0",
        port
    )

    app = Application.builder().token(TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("about", about_command))
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, download_video)
    )

    try:
        await app.initialize()
        await app.start()
        await app.updater.start_polling()

        print("ReelsMaster AI запущен!")

        async with server:
            await server.serve_forever()

    finally:
        server.close()
        await server.wait_closed()
        await app.updater.stop()
        await app.stop()
        await app.shutdown()


if __name__ == "__main__":
    asyncio.run(main())

