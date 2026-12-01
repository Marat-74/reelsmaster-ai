
import os
import re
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

download_lock = asyncio.Semaphore(1)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🎬 Добро пожаловать в ReelsMaster AI — Шаран!\n\n"
        "Отправь ссылку на общедоступное видео.\n"
        "Я попробую скачать его и вернуть тебе файлом."
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "📥 Как скачать видео:\n\n"
        "1. Скопируй ссылку на видео.\n"
        "2. Отправь её мне.\n"
        "3. Дождись готового файла.\n\n"
        "Поддерживаются только доступные для скачивания видео."
    )


async def download_video(update: Update, context: ContextTypes.DEFAULT_TYPE):
    url = update.message.text.strip()

    parsed = urlparse(url)

    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        await update.message.reply_text("Пришли правильную ссылку, начинающуюся с http:// или https://")
        return

    if parsed.username or parsed.password:
        await update.message.reply_text("Такие ссылки не поддерживаются.")
        return

    status = await update.message.reply_text("🔎 Проверяю ссылку...")

    async with download_lock:
        await status.edit_text("📥 Пытаюсь скачать видео...")

        try:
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
                    "--merge-output-format", "mp4",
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
                    await status.edit_text("⌛ Скачивание заняло слишком много времени.")
                    return

                if process.returncode != 0:
                    await status.edit_text(
                        "❌ Не удалось скачать видео.\n"
                        "Возможно, площадка не поддерживается "
                        "или видео недоступно."
                    )
                    return

                filepath = Path(stdout.decode(errors="replace").strip().splitlines()[-1])

                if not filepath.is_file():
                    await status.edit_text("❌ Видео не найдено после скачивания.")
                    return

                if filepath.stat().st_size > MAX_SIZE:
                    await status.edit_text(
                        "⚠️ Видео слишком большое для первой версии бота. "
                        "Максимум — примерно 49 МБ."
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
                "❌ Произошла ошибка при обработке ссылки. Попробуй другую."
            )


async def main():
    if not TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN в настройках сервера.")

    app = Application.builder().token(TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, download_video)
    )

    print("ReelsMaster AI запущен!")

    await app.initialize()
    await app.start()
    await app.updater.start_polling()

    try:
        await asyncio.Event().wait()
    finally:
        await app.updater.stop()
        await app.stop()
        await app.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
