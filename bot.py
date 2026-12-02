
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

# Максимальное время одной загрузки — 90 секунд.
DOWNLOAD_TIMEOUT = 90

# Максимальное время отправки видео в Telegram.
UPLOAD_TIMEOUT = 90

PORT = int(os.environ.get("PORT", "10000"))

ALLOWED_DOMAINS = (
    "youtube.com", "youtu.be",
    "tiktok.com", "instagram.com",
    "vk.com", "vkvideo.ru",
    "ok.ru", "rutube.ru",
    "dailymotion.com", "reddit.com",
    "twitch.tv", "x.com", "twitter.com",
)

VIDEO_EXTENSIONS = {
    ".mp4", ".m4v", ".mov", ".webm",
    ".mkv", ".avi", ".mpeg", ".mpg",
    ".3gp", ".ts",
}

# Одна загрузка одновременно — бережём память Render Free.
download_lock = asyncio.Semaphore(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger("ReelsMaster")

logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)


def redact_urls(value):
    return re.sub(
        r"https?://\S+",
        "[ссылка скрыта]",
        str(value or ""),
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
    except Exception as error:
        logger.warning(
            "Не удалось обновить сообщение: %s",
            redact_urls(error),
        )


async def stop_process(process):
    """Надёжно завершает yt-dlp, если он ещё работает."""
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
    except asyncio.TimeoutError:
        logger.error("Процесс yt-dlp не завершился после остановки")
    except Exception as error:
        logger.warning(
            "Ошибка ожидания процесса: %s",
            redact_urls(error),
        )


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "🎬 Добро пожаловать в ReelsMaster AI — Шаран!\n\n"
        "Отправь ссылку на общедоступное видео.\n\n"
        "Поддерживаются YouTube, TikTok, Instagram, "
        "VK, OK, Rutube, Reddit, Twitch, X и Dailymotion.\n\n"
        "/start — начать\n"
        "/help — помощь\n"
        "/about — о проекте"
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "📥 Как пользоваться ботом:\n\n"
        "1. Скопируй ссылку на видео.\n"
        "2. Отправь её мне.\n"
        "3. Дождись результата.\n\n"
        "Закрытые видео и материалы, требующие авторизации, "
        "могут быть недоступны.\n\n"
        "Максимальный размер файла — 49 МБ."
    )


async def about_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "🎬 ReelsMaster AI — Шаран.\n\n"
        "Бот помогает получать доступные видеофайлы "
        "для дальнейшего монтажа."
    )


async def download_video(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    url = message.text.strip()

    logger.info("Получена новая ссылка")

    if not valid_video_url(url):
        await message.reply_text(
            "❌ Не удалось распознать ссылку.\n"
            "Отправь ссылку на общедоступное видео "
            "с поддерживаемой площадки."
        )
        return

    if download_lock.locked():
        status = await message.reply_text(
            "⏳ Сейчас выполняется другая загрузка.\n"
            "Твоя ссылка поставлена в очередь. "
            "Она будет обработана после освобождения."
        )
    else:
        status = await message.reply_text(
            "🔎 Проверяю ссылку..."
        )

    context.application.create_task(
        process_download(message, url, status),
        update=update,
    )


async def process_download(message, url, status):
    async with download_lock:
        process = None

        try:
            await safe_edit(
                status,
                "📥 Начинаю скачивание видео..."
            )

            with tempfile.TemporaryDirectory() as temp_dir:
                temp_path = Path(temp_dir)
                output = str(
                    temp_path / "%(extractor)s_%(id)s.%(ext)s"
                )

                command = [
                    sys.executable,
                    "-m", "yt_dlp",
                    "--no-playlist",
                    "--no-progress",
                    "--no-warnings",
                    "--socket-timeout", "15",
                    "--retries", "1",
                    "--fragment-retries", "1",
                    "--max-filesize", str(MAX_SIZE),
                    "-f",
                    "best[height>0][ext=mp4]/best[height>0]/best",
                    "--print", "after_move:filepath",
                    "-o", output,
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
                    logger.warning(
                        "Истекли 90 секунд. Отменяю загрузку."
                    )

                    await stop_process(process)

                    await safe_edit(
                        status,
                        "⌛ Не удалось скачать видео за 90 секунд.\n\n"
                        "Задача отменена. Очередь освобождена. "
                        "Попробуй другую ссылку."
                    )
                    return

                stdout_text = stdout.decode(
                    errors="replace"
                ).strip()

                stderr_text = stderr.decode(
                    errors="replace"
                ).strip()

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
                        await safe_edit(
                            status,
                            "⚠️ YouTube требует подтверждения аккаунта.\n\n"
                            "Сейчас загрузить это видео не удалось. "
                            "Попробуй другую общедоступную ссылку."
                        )
                    else:
                        await safe_edit(
                            status,
                            "❌ Не удалось получить видео.\n\n"
                            "Площадка могла ограничить загрузку, "
                            "видео может быть закрытым "
                            "или формат недоступен."
                        )

                    return

                filepath = None

                for line in reversed(stdout_text.splitlines()):
                    candidate = Path(line.strip().strip('"'))

                    if candidate.is_file():
                        filepath = candidate
                        break

                all_files = [
                    item for item in temp_path.rglob("*")
                    if item.is_file()
                ]

                video_files = [
                    item for item in all_files
                    if item.suffix.lower() in VIDEO_EXTENSIONS
                    and not item.name.endswith(".part")
                ]

                if filepath is None and video_files:
                    filepath = max(
                        video_files,
                        key=lambda item: item.stat().st_size,
                    )

                if filepath is None:
                    logger.error(
                        "Видео не найдено. Файлы: %s",
                        [item.name for item in all_files],
                    )

                    await safe_edit(
                        status,
                        "❌ Загрузка завершилась, "
                        "но видеофайл не найден.\n"
                        "Попробуй другую ссылку."
                    )
                    return

                extension = filepath.suffix.lower()

                if extension not in VIDEO_EXTENSIONS:
                    await safe_edit(
                        status,
                        "❌ Площадка вернула не видеофайл."
                    )
                    return

                file_size = filepath.stat().st_size

                if file_size == 0:
                    await safe_edit(
                        status,
                        "❌ Получен пустой файл."
                    )
                    return

                if file_size > MAX_SIZE:
                    await safe_edit(
                        status,
                        "⚠️ Видео слишком большое.\n"
                        "Максимальный размер — 49 МБ."
                    )
                    return

                await safe_edit(
                    status,
                    "📤 Видео скачано. Отправляю в Telegram..."
                )

                try:
                    with filepath.open("rb") as video:
                        if extension == ".mp4":
                            await asyncio.wait_for(
                                message.reply_video(
                                    video=video,
                                    caption="🎬 ReelsMaster AI — Шаран",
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
                                    caption="🎬 ReelsMaster AI — Шаран",
                                    read_timeout=UPLOAD_TIMEOUT,
                                    write_timeout=UPLOAD_TIMEOUT,
                                    connect_timeout=30,
                                ),
                                timeout=UPLOAD_TIMEOUT,
                            )

                except asyncio.TimeoutError:
                    logger.warning(
                        "Истекло время отправки видео в Telegram"
                    )
                    await safe_edit(
                        status,
                        "⌛ Не удалось отправить видео за 90 секунд.\n"
                        "Попробуй позже."
                    )
                    return

                await safe_edit(
                    status,
                    "✅ Готово! Видео отправлено."
                )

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
                "❌ Произошла ошибка при обработке видео.\n"
                "Попробуй ещё раз позже."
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

        response = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: text/plain\r\n"
            "Content-Length: 2\r\n"
            "Connection: close\r\n\r\n"
            "OK"
        )

        writer.write(response.encode())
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
    if not TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN в Render Environment"
        )

    server = await asyncio.start_server(
        health_check,
        "0.0.0.0",
        PORT,
    )

    app = (
        Application.builder()
        .token(TOKEN)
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

    try:
        await app.initialize()
        await app.start()

        await app.updater.start_polling(
            drop_pending_updates=False,
            allowed_updates=Update.ALL_TYPES,
            error_callback=polling_error,
        )

        logger.info(
            "ReelsMaster AI запущен. Telegram polling работает."
        )

        async with server:
            await server.serve_forever()

    finally:
        if app.updater.running:
            await app.updater.stop()

        if app.running:
            await app.stop()

        await app.shutdown()

        server.close()
        await server.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())
