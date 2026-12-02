import os
import sys
import re
import asyncio
import tempfile
import logging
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
MAX_SIZE = 49_000_000
DOWNLOAD_TIMEOUT = 240

ALLOWED_DOMAINS = (
    "youtube.com", "youtu.be",
    "tiktok.com",
    "instagram.com",
    "vk.com", "vkvideo.ru",
    "ok.ru",
    "rutube.ru",
    "dailymotion.com",
    "reddit.com",
    "twitch.tv",
    "x.com", "twitter.com",
)

VIDEO_EXTENSIONS = {
    ".mp4", ".m4v", ".mov", ".webm",
    ".mkv", ".avi", ".mpeg", ".mpg",
    ".3gp", ".ts",
}

download_lock = asyncio.Semaphore(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger("ReelsMaster")


def redact_urls(value):
    return re.sub(
        r"https?://\S+",
        "[ссылка скрыта]",
        value or "",
    )


def valid_video_url(url):
    try:
        parsed = urlparse(url)

        if parsed.scheme not in ("http", "https"):
            return False

        if not parsed.hostname:
            return False

        if parsed.username or parsed.password:
            return False

        host = parsed.hostname.lower().rstrip(".")

        return any(
            host == domain or host.endswith("." + domain)
            for domain in ALLOWED_DOMAINS
        )

    except Exception:
        return False


async def safe_edit(message, text):
    try:
        await message.edit_text(text)
    except Exception:
        logger.exception("Не удалось обновить сообщение")


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🎬 Добро пожаловать в ReelsMaster AI — Шаран!\n\n"
        "Отправь ссылку на общедоступное видео, "
        "которое разрешено скачивать.\n\n"
        "Поддерживаются YouTube, TikTok, Instagram, "
        "VK, OK, Rutube, Reddit, Twitch, X и Dailymotion.\n\n"
        "Команды:\n"
        "/start — начать\n"
        "/help — помощь\n"
        "/about — о проекте"
    )


async def help_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    await update.message.reply_text(
        "📥 Как пользоваться ботом:\n\n"
        "1. Скопируй ссылку на видео.\n"
        "2. Отправь её мне.\n"
        "3. Дождись результата.\n\n"
        "Закрытые видео и материалы, требующие авторизации, "
        "не скачиваются.\n\n"
        "Фотоальбомы вместо видео бот не отправляет."
    )


async def about_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    await update.message.reply_text(
        "🎬 ReelsMaster AI — Шаран.\n\n"
        "Бот помогает получать доступные видеофайлы "
        "для дальнейшего монтажа."
    )


async def download_video(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    url = update.message.text.strip()

    if not valid_video_url(url):
        await update.message.reply_text(
            "❌ Не удалось распознать ссылку.\n"
            "Отправь ссылку на общедоступное видео "
            "с поддерживаемой площадки."
        )
        return

    status = await update.message.reply_text(
        "🔎 Проверяю ссылку...\n"
        "Если очередь занята, дождись своей загрузки."
    )

    context.application.create_task(
        process_download(update, url, status),
        update=update,
    )


async def process_download(update, url, status):
    async with download_lock:
        await safe_edit(
            status,
            "📥 Начинаю скачивание видео...",
        )

        try:
            with tempfile.TemporaryDirectory() as temp_dir:
                temp_path = Path(temp_dir)
                output = str(temp_path / "%(id)s.%(ext)s")

                command = [
                    sys.executable,
                    "-m",
                    "yt_dlp",

                    "--no-playlist",
                    "--no-progress",
                    "--no-warnings",

                    "--socket-timeout", "20",
                    "--retries", "2",
                    "--fragment-retries", "2",

                    "--max-filesize", str(MAX_SIZE),

                    "-f",
                    "best[height>0][ext=mp4]/"
                    "best[height>0]/best",

                    "--print",
                    "after_move:filepath",

                    "-o",
                    output,

                    url,
                ]

                logger.info("Запускаю yt-dlp.")

                process = await asyncio.create_subprocess_exec(
                    *command,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )

                try:
                    stdout, stderr = await asyncio.wait_for(
                        process.communicate(),
                        timeout=DOWNLOAD_TIMEOUT,
                    )

                except asyncio.TimeoutError:
                    process.kill()
                    await process.communicate()

                    await safe_edit(
                        status,
                        "⌛ Скачивание заняло слишком много времени.\n"
                        "Попробуй другую ссылку или повтори позже.",
                    )

                    logger.error("Превышено время ожидания yt-dlp.")
                    return

                stdout_text = stdout.decode(
                    errors="replace"
                ).strip()

                stderr_text = stderr.decode(
                    errors="replace"
                ).strip()

                logger.info(
                    "yt-dlp завершился. Код: %s.",
                    process.returncode,
                )

                if process.returncode != 0:
                    logger.error(
                        "Ошибка yt-dlp: %s",
                        redact_urls(
                            (stderr_text or stdout_text)[-5000:]
                        ),
                    )

                    await safe_edit(
                        status,
                        "❌ Не удалось получить видео.\n\n"
                        "Возможно, площадка ограничивает скачивание, "
                        "видео закрыто или формат недоступен.\n"
                        "Попробуй другую общедоступную ссылку.",
                    )
                    return

                filepath = None

                for line in reversed(stdout_text.splitlines()):
                    candidate = Path(
                        line.strip().strip('"')
                    )

                    if candidate.is_file():
                        filepath = candidate
                        break

                all_files = [
                    item
                    for item in temp_path.rglob("*")
                    if item.is_file()
                ]

                video_files = [
                    item
                    for item in all_files
                    if item.suffix.lower() in VIDEO_EXTENSIONS
                ]

                if filepath is None and video_files:
                    filepath = max(
                        video_files,
                        key=lambda item: item.stat().st_mtime,
                    )

                if filepath is None:
                    logger.error(
                        "Видео не найдено. Код: %s. "
                        "stdout: %s. stderr: %s. Файлы: %s",
                        process.returncode,
                        redact_urls(stdout_text[-2000:]) or "[пусто]",
                        redact_urls(stderr_text[-3000:]) or "[пусто]",
                        ", ".join(
                            item.name for item in all_files
                        ) or "[нет файлов]",
                    )

                    await safe_edit(
                        status,
                        "❌ Площадка не вернула видеофайл.\n"
                        "Возможно, ссылка ведёт на фотографии "
                        "или площадка не отдаёт видео.",
                    )
                    return

                if not filepath.is_file():
                    await safe_edit(
                        status,
                        "❌ Скачанный файл не найден.",
                    )
                    return

                extension = filepath.suffix.lower()

                if extension not in VIDEO_EXTENSIONS:
                    logger.warning(
                        "Получен файл неподдерживаемого типа: %s",
                        extension,
                    )

                    await safe_edit(
                        status,
                        "❌ Вместо видео площадка вернула "
                        "фотографию или другой файл.\n"
                        "Отправь ссылку именно на видео.",
                    )
                    return

                file_size = filepath.stat().st_size

                if file_size == 0:
                    await safe_edit(
                        status,
                        "❌ Получен пустой файл.",
                    )
                    return

                if file_size > MAX_SIZE:
                    await safe_edit(
                        status,
                        "⚠️ Видео слишком большое.\n"
                        "Максимальный размер — 49 МБ.",
                    )
                    return

                await safe_edit(
                    status,
                    "📤 Видео скачано. Отправляю в Telegram...",
                )

                with filepath.open("rb") as video:
                    if extension == ".mp4":
                        await update.message.reply_video(
                            video=video,
                            caption="🎬 ReelsMaster AI — Шаран",
                            read_timeout=120,
                            write_timeout=120,
                            connect_timeout=30,
                        )
                    else:
                        await update.message.reply_document(
                            document=video,
                            filename=filepath.name,
                            caption="🎬 ReelsMaster AI — Шаран",
                            read_timeout=120,
                            write_timeout=120,
                            connect_timeout=30,
                        )

                await safe_edit(
                    status,
                    "✅ Готово! Видео отправлено.",
                )

                logger.info(
                    "Видео отправлено. Формат: %s, размер: %s",
                    extension,
                    file_size,
                )

        except Exception:
            logger.exception("Ошибка обработки видео")

            await safe_edit(
                status,
                "❌ Произошла ошибка при обработке видео.\n"
                "Попробуй ещё раз немного позже.",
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

    except Exception:
        logger.exception("Ошибка health check")

    finally:
        writer.close()

        try:
            await writer.wait_closed()
        except Exception:
            pass


async def main():
    if not TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN в настройках Render."
        )

    port = int(os.environ.get("PORT", "10000"))

    server = await asyncio.start_server(
        health_check,
        "0.0.0.0",
        port,
    )

    app = Application.builder().token(TOKEN).build()

    app.add_handler(
        CommandHandler("start", start)
    )

    app.add_handler(
        CommandHandler("help", help_command)
    )

    app.add_handler(
        CommandHandler("about", about_command)
    )

    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            download_video,
        )
    )

    try:
        await app.initialize()
        await app.start()
        await app.updater.start_polling()

        logger.info("ReelsMaster AI запущен!")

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
