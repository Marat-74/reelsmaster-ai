
import os
import sys
import re
import asyncio
import tempfile
import logging
import time
from pathlib import Path
from urllib.parse import urlparse

from telegram import Update
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    ContextTypes,
    ExtBot,
    filters,
)

TOKEN = os.getenv("BOT_TOKEN")
MAX_SIZE = 49_000_000
DOWNLOAD_TIMEOUT = 90
UPLOAD_TIMEOUT = 90
PORT = int(os.environ.get("PORT", "10000"))
POLLING_STALE_SECONDS = 75

ALLOWED_DOMAINS = (
    "youtube.com", "youtu.be", "tiktok.com", "instagram.com",
    "vk.com", "vkvideo.ru", "ok.ru", "rutube.ru",
    "dailymotion.com", "reddit.com", "twitch.tv", "x.com", "twitter.com",
)

VIDEO_EXTENSIONS = {
    ".mp4", ".m4v", ".mov", ".webm", ".mkv", ".avi",
    ".mpeg", ".mpg", ".3gp", ".ts",
}

download_lock = asyncio.Semaphore(1)
polling_heartbeat = 0.0
health_updater = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger("ReelsMaster")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)


def redact_urls(value):
    return re.sub(r"https?://\S+", "[ссылка скрыта]", str(value or ""))


class MonitoringBot(ExtBot):
    """Отслеживает успешные ответы Telegram getUpdates."""

    async def get_updates(self, *args, **kwargs):
        global polling_heartbeat

        result = await super().get_updates(*args, **kwargs)

        # Обновляем heartbeat только после успешного ответа Telegram.
        polling_heartbeat = time.monotonic()

        return result


def valid_video_url(url):
    try:
        parsed = urlparse(url)

        if parsed.scheme not in ("http", "https") or not parsed.hostname:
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
    except Exception as error:
        logger.warning(
            "Не удалось обновить сообщение: %s",
            redact_urls(error),
        )


async def stop_process(process):
    if process is None or process.returncode is not None:
        return

    try:
        process.kill()
    except ProcessLookupError:
        pass
    except Exception as error:
        logger.warning(
            "Ошибка остановки процесса: %s",
            redact_urls(error),
        )

    try:
        await asyncio.wait_for(process.wait(), timeout=5)
    except Exception as error:
        logger.warning(
            "Ошибка ожидания процесса: %s",
            redact_urls(error),
        )


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "🎬 Добро пожаловать в ReelsMaster AI!\n\n"
        "Отправь ссылку на общедоступное видео.\n"
        "Поддерживаются YouTube, TikTok, Instagram, VK, OK, Rutube, "
        "Reddit, Twitch, X и Dailymotion.\n\n"
        "/start — начать\n"
        "/help — помощь\n"
        "/about — о проекте"
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "📥 Скопируй ссылку на общедоступное видео и отправь её мне.\n\n"
        "Закрытые видео и материалы, требующие авторизации, могут быть недоступны.\n"
        "Максимальный размер файла — 49 МБ."
    )


async def about_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "🎬 ReelsMaster AI помогает получать доступные видеофайлы "
        "для дальнейшего монтажа."
    )


async def download_video(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    url = (message.text or "").strip()

    logger.info("Получена новая ссылка")

    if not valid_video_url(url):
        await message.reply_text(
            "❌ Не удалось распознать ссылку на поддерживаемую площадку."
        )
        return

    status = await message.reply_text("🔎 Проверяю ссылку...")

    context.application.create_task(
        process_download(message, url, status),
        update=update,
    )


async def process_download(message, url, status):
    async with download_lock:
        process = None

        try:
            await safe_edit(status, "📥 Начинаю скачивание видео...")

            with tempfile.TemporaryDirectory() as temp_dir:
                temp_path = Path(temp_dir)
                output = str(temp_path / "%(extractor)s_%(id)s.%(ext)s")

                command = [
                    sys.executable,
                    "-m",
                    "yt_dlp",
                    "--no-playlist",
                    "--no-progress",
                    "--no-warnings",
                    "--socket-timeout",
                    "15",
                    "--retries",
                    "1",
                    "--fragment-retries",
                    "1",
                    "--max-filesize",
                    str(MAX_SIZE),
                    "-f",
                    "best[height>0][ext=mp4]/best[height>0]/best",
                    "--print",
                    "after_move:filepath",
                    "-o",
                    output,
                    url,
                ]

                logger.info("Запускаю yt-dlp")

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
                    await stop_process(process)

                    await safe_edit(
                        status,
                        "⌛ Не удалось скачать видео за 90 секунд. "
                        "Задача отменена. Попробуй другую ссылку.",
                    )
                    return

                stdout_text = stdout.decode(errors="replace").strip()
                stderr_text = stderr.decode(errors="replace").strip()

                logger.info(
                    "yt-dlp завершился с кодом %s",
                    process.returncode,
                )

                if process.returncode != 0:
                    error_text = stderr_text or stdout_text

                    logger.error(
                        "Ошибка yt-dlp: %s",
                        redact_urls(error_text)[-3000:],
                    )

                    if (
                        "Sign in to confirm" in error_text
                        or "not a bot" in error_text.lower()
                    ):
                        reply = (
                            "⚠️ YouTube требует подтверждения аккаунта. "
                            "Сейчас загрузить это видео не удалось."
                        )
                    else:
                        reply = (
                            "❌ Не удалось получить видео. Площадка могла "
                            "ограничить загрузку, видео может быть закрытым "
                            "или формат недоступен."
                        )

                    await safe_edit(status, reply)
                    return

                filepath = None

                for line in reversed(stdout_text.splitlines()):
                    candidate = Path(line.strip().strip('"'))

                    if candidate.is_file():
                        filepath = candidate
                        break

                files = [
                    path for path in temp_path.rglob("*")
                    if path.is_file()
                ]

                videos = [
                    path for path in files
                    if path.suffix.lower() in VIDEO_EXTENSIONS
                    and not path.name.endswith(".part")
                ]

                if filepath is None and videos:
                    filepath = max(
                        videos,
                        key=lambda path: path.stat().st_size,
                    )

                if filepath is None:
                    logger.error(
                        "Видео не найдено. Файлы: %s",
                        [path.name for path in files],
                    )

                    await safe_edit(
                        status,
                        "❌ Загрузка завершилась, но видеофайл не найден.",
                    )
                    return

                extension = filepath.suffix.lower()
                file_size = filepath.stat().st_size

                if extension not in VIDEO_EXTENSIONS or file_size <= 0:
                    await safe_edit(
                        status,
                        "❌ Площадка вернула пустой файл или не видео.",
                    )
                    return

                if file_size > MAX_SIZE:
                    await safe_edit(
                        status,
                        "⚠️ Видео слишком большое. Максимальный размер — 49 МБ.",
                    )
                    return

                await safe_edit(
                    status,
                    "📤 Видео скачано. Отправляю в Telegram...",
                )

                try:
                    with filepath.open("rb") as video:
                        if extension == ".mp4":
                            await asyncio.wait_for(
                                message.reply_video(
                                    video=video,
                                    caption="🎬 ReelsMaster AI",
                                    read_timeout=UPLOAD_TIMEOUT,
                                    write_timeout=UPLOAD_TIMEOUT,
                                    connect_timeout=30,
                                ),
                                timeout=UPLOAD_TIMEOUT,
                            )
                        else:
                            await asyncio.wait_for(
                                message.reply_document(
                                    document=video,
                                    filename=filepath.name,
                                    caption="🎬 ReelsMaster AI",
                                    read_timeout=UPLOAD_TIMEOUT,
                                    write_timeout=UPLOAD_TIMEOUT,
                                    connect_timeout=30,
                                ),
                                timeout=UPLOAD_TIMEOUT,
                            )

                except asyncio.TimeoutError:
                    await safe_edit(
                        status,
                        "⌛ Не удалось отправить видео за 90 секунд. "
                        "Попробуй позже.",
                    )
                    return

                await safe_edit(status, "✅ Готово! Видео отправлено.")
                logger.info("Видео успешно отправлено")

        except asyncio.CancelledError:
            logger.warning("Задача загрузки отменена")
            raise

        except Exception as error:
            logger.error(
                "Ошибка обработки видео: %s",
                redact_urls(error),
            )

            await safe_edit(
                status,
                "❌ Произошла ошибка при обработке видео. "
                "Попробуй ещё раз позже.",
            )

        finally:
            await stop_process(process)


async def error_handler(update, context: ContextTypes.DEFAULT_TYPE):
    logger.error(
        "Ошибка обработки Telegram update: %s",
        redact_urls(context.error),
    )


def polling_error(error):
    logger.error(
        "Ошибка Telegram polling: %s",
        redact_urls(error),
    )


async def health_check(reader, writer):
    try:
        await reader.read(1024)

        updater_ok = (
            health_updater is not None
            and health_updater.running
        )

        heartbeat_ok = (
            polling_heartbeat > 0
            and time.monotonic() - polling_heartbeat
            <= POLLING_STALE_SECONDS
        )

        healthy = updater_ok and heartbeat_ok

        if healthy:
            status = "200 OK"
            body = b"OK"
        else:
            status = "503 Service Unavailable"
            body = b"Telegram polling unhealthy"

        response = (
            f"HTTP/1.1 {status}\r\n"
            "Content-Type: text/plain; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode() + body

        writer.write(response)
        await writer.drain()

    except Exception as error:
        logger.warning(
            "Health check: %s",
            redact_urls(error),
        )

    finally:
        writer.close()

        try:
            await writer.wait_closed()
        except Exception:
            pass


async def main():
    global polling_heartbeat, health_updater

    if not TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN в Render Environment"
        )

    bot = MonitoringBot(token=TOKEN)

    app = (
        Application.builder()
        .bot(bot)
        .concurrent_updates(4)
        .build()
    )

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("about", about_command))

    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            download_video,
        )
    )

    app.add_error_handler(error_handler)

    server = None

    try:
        await app.initialize()

        health_updater = app.updater
        polling_heartbeat = 0.0

        server = await asyncio.start_server(
            health_check,
            "0.0.0.0",
            PORT,
        )

        await app.start()

        await app.updater.start_polling(
            drop_pending_updates=False,
            allowed_updates=Update.ALL_TYPES,
            error_callback=polling_error,
        )

        logger.info(
            "ReelsMaster AI запущен. Контроль Telegram polling активен."
        )

        async with server:
            await server.serve_forever()

    finally:
        if app.updater and app.updater.running:
            await app.updater.stop()

        if app.running:
            await app.stop()

        await app.shutdown()

        if server:
            server.close()
            await server.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())
