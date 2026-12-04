
import os
import sys
import re
import json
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
DOWNLOAD_TIMEOUT = 120
CONVERT_TIMEOUT = 180
UPLOAD_TIMEOUT = 120
PORT = int(os.environ.get("PORT", "10000"))
POLLING_STALE_SECONDS = 75

ALLOWED_DOMAINS = (
    "youtube.com", "youtu.be", "tiktok.com", "instagram.com",
    "facebook.com", "fb.watch", "vk.com", "vkvideo.ru",
    "ok.ru", "rutube.ru", "dailymotion.com", "reddit.com",
    "twitch.tv", "x.com", "twitter.com",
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
    async def get_updates(self, *args, **kwargs):
        global polling_heartbeat
        result = await super().get_updates(*args, **kwargs)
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
        logger.warning("Не удалось обновить сообщение: %s", redact_urls(error))


async def run_process(command, timeout):
    process = await asyncio.create_subprocess_exec(
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(
            process.communicate(), timeout=timeout
        )
        return process.returncode, stdout, stderr
    except asyncio.TimeoutError:
        if process.returncode is None:
            process.kill()
            await process.wait()
        raise


async def stop_process(process):
    if process is None or process.returncode is not None:
        return
    try:
        process.kill()
        await asyncio.wait_for(process.wait(), timeout=5)
    except Exception:
        pass


async def probe_video(filepath):
    command = [
        "ffprobe",
        "-v", "error",
        "-show_entries",
        "format=duration:stream=codec_type,codec_name,width,height",
        "-of", "json",
        str(filepath),
    ]

    code, stdout, stderr = await run_process(command, 30)
    if code != 0:
        raise RuntimeError("FFprobe не смог прочитать видео")

    data = json.loads(stdout.decode("utf-8", errors="replace"))
    streams = data.get("streams", [])
    video_streams = [
        stream for stream in streams
        if stream.get("codec_type") == "video"
    ]

    if not video_streams:
        raise RuntimeError("В файле отсутствует видеодорожка")

    duration = float(data.get("format", {}).get("duration", 0) or 0)
    if duration <= 0:
        raise RuntimeError("Не удалось определить длительность видео")

    return duration, video_streams[0]


async def convert_video(source, destination, duration):
    # Рассчитываем битрейт, чтобы готовый файл помещался в лимит Telegram.
    target_kbps = int((MAX_SIZE * 8 / duration / 1000) - 180)
    target_kbps = max(250, min(target_kbps, 5000))

    command = [
        "ffmpeg",
        "-y",
        "-i", str(source),
        "-map", "0:v:0",
        "-map", "0:a?",
        "-sn",
        "-dn",
        "-c:v", "libx264",
        "-preset", "veryfast",
        "-b:v", f"{target_kbps}k",
        "-maxrate", f"{target_kbps}k",
        "-bufsize", f"{target_kbps * 2}k",
        "-pix_fmt", "yuv420p",
        "-c:a", "aac",
        "-b:a", "96k",
        "-ac", "2",
        "-movflags", "+faststart",
        "-max_muxing_queue_size", "2048",
        str(destination),
    ]

    code, stdout, stderr = await run_process(command, CONVERT_TIMEOUT)
    if code != 0 or not destination.is_file():
        logger.error(
            "Ошибка FFmpeg: %s",
            redact_urls(stderr.decode(errors="replace"))[-2000:],
        )
        raise RuntimeError("Не удалось преобразовать видео")

    if destination.stat().st_size <= 0:
        raise RuntimeError("После преобразования получен пустой файл")

    if destination.stat().st_size > MAX_SIZE:
        raise RuntimeError("Видео после преобразования превышает лимит 49 МБ")

    # Повторная проверка уже готового MP4.
    await probe_video(destination)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "🎬 Добро пожаловать в ReelsMaster AI!\n\n"
        "Отправь ссылку на общедоступное видео.\n"
        "Поддерживаются YouTube, TikTok, Instagram, Facebook, "
        "VK, OK, Rutube, Reddit, Twitch, X и Dailymotion.\n\n"
        "/start — начать\n"
        "/help — помощь\n"
        "/about — о проекте"
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "📥 Скопируй ссылку на общедоступное видео и отправь её мне.\n\n"
        "Закрытые видео и материалы, требующие авторизации, могут быть недоступны.\n"
        "Максимальный размер готового видео — 49 МБ."
    )


async def about_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "🎬 ReelsMaster AI помогает получать доступные видеофайлы "
        "для дальнейшего монтажа."
    )


async def download_video(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    url = (message.text or "").strip()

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
        try:
            await safe_edit(status, "📥 Скачиваю видео...")

            with tempfile.TemporaryDirectory() as temp_dir:
                temp_path = Path(temp_dir)
                output = str(temp_path / "%(extractor)s_%(id)s.%(ext)s")

                command = [
                    sys.executable, "-m", "yt_dlp",
                    "--no-playlist",
                    "--no-progress",
                    "--no-warnings",
                    "--socket-timeout", "20",
                    "--retries", "2",
                    "--fragment-retries", "2",
                    "--max-filesize", str(MAX_SIZE),
                    "--merge-output-format", "mp4",
                    "-f", "bv*+ba/b",
                    "--print", "after_move:filepath",
                    "-o", output,
                    url,
                ]

                code, stdout, stderr = await run_process(
                    command, DOWNLOAD_TIMEOUT
                )

                stdout_text = stdout.decode(errors="replace").strip()
                stderr_text = stderr.decode(errors="replace").strip()

                if code != 0:
                    error_text = stderr_text or stdout_text
                    logger.error(
                        "Ошибка yt-dlp: %s",
                        redact_urls(error_text)[-2500:],
                    )

                    if (
                        "Sign in to confirm" in error_text
                        or "not a bot" in error_text.lower()
                    ):
                        reply = (
                            "⚠️ Площадка требует подтверждения аккаунта. "
                            "Сейчас скачать видео не удалось."
                        )
                    else:
                        reply = (
                            "❌ Не удалось получить видео. Возможно, "
                            "площадка ограничила загрузку или видео закрыто."
                        )
                    await safe_edit(status, reply)
                    return

                filepath = None
                for line in reversed(stdout_text.splitlines()):
                    candidate = Path(line.strip().strip('"'))
                    if candidate.is_file():
                        filepath = candidate
                        break

                if filepath is None:
                    candidates = [
                        p for p in temp_path.rglob("*")
                        if p.is_file()
                        and p.suffix.lower() in VIDEO_EXTENSIONS
                        and not p.name.endswith(".part")
                    ]
                    if candidates:
                        filepath = max(
                            candidates, key=lambda p: p.stat().st_size
                        )

                if filepath is None or filepath.stat().st_size <= 0:
                    await safe_edit(
                        status,
                        "❌ Настоящий видеофайл не найден. Полученный материал не отправлен.",
                    )
                    return

                await safe_edit(status, "🔍 Проверяю видеодорожку...")

                try:
                    duration, stream = await probe_video(filepath)
                except Exception as error:
                    logger.warning("Проверка видео не пройдена: %s", error)
                    await safe_edit(
                        status,
                        "❌ Файл не прошёл проверку: внутри нет пригодного видео. "
                        "Картинку вместо ролика отправлять не буду.",
                    )
                    return

                await safe_edit(
                    status,
                    "🎞 Преобразую видео в совместимый MP4...",
                )

                converted = temp_path / "reelsmaster_ready.mp4"
                await convert_video(filepath, converted, duration)

                await safe_edit(status, "📤 Отправляю готовое видео...")

                try:
                    with converted.open("rb") as video:
                        await asyncio.wait_for(
                            message.reply_video(
                                video=video,
                                filename="ReelsMaster.mp4",
                                caption="🎬 ReelsMaster AI",
                                supports_streaming=True,
                                read_timeout=UPLOAD_TIMEOUT,
                                write_timeout=UPLOAD_TIMEOUT,
                                connect_timeout=30,
                            ),
                            timeout=UPLOAD_TIMEOUT,
                        )
                except asyncio.TimeoutError:
                    await safe_edit(
                        status,
                        "⌛ Не удалось отправить видео вовремя. Попробуй позже.",
                    )
                    return

                await safe_edit(status, "✅ Готово! Видео проверено и отправлено.")
                logger.info(
                    "Видео проверено и отправлено. Длительность: %.2f сек.",
                    duration,
                )

        except asyncio.CancelledError:
            logger.warning("Задача загрузки отменена")
            raise

        except FileNotFoundError as error:
            logger.error("Не найдена системная программа: %s", error)
            await safe_edit(
                status,
                "⚠️ На сервере не найден FFmpeg. Проверь установку apt.txt.",
            )

        except Exception as error:
            logger.error(
                "Ошибка обработки видео: %s",
                redact_urls(error),
            )
            await safe_edit(
                status,
                "❌ Ошибка обработки видео. Попробуй ещё раз позже.",
            )


async def error_handler(update, context: ContextTypes.DEFAULT_TYPE):
    logger.error(
        "Ошибка обработки Telegram update: %s",
        redact_urls(context.error),
    )


def polling_error(error):
    logger.error("Ошибка Telegram polling: %s", redact_urls(error))


async def health_check(reader, writer):
    try:
        await reader.read(1024)

        updater_ok = (
            health_updater is not None and health_updater.running
        )
        heartbeat_ok = (
            polling_heartbeat > 0
            and time.monotonic() - polling_heartbeat <= POLLING_STALE_SECONDS
        )

        healthy = updater_ok and heartbeat_ok
        status = "200 OK" if healthy else "503 Service Unavailable"
        body = b"OK" if healthy else b"Telegram polling unhealthy"

        response = (
            f"HTTP/1.1 {status}\r\n"
            "Content-Type: text/plain; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode() + body

        writer.write(response)
        await writer.drain()

    except Exception as error:
        logger.warning("Health check: %s", redact_urls(error))
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def main():
    global polling_heartbeat, health_updater

    if not TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN в Render Environment")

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
        MessageHandler(filters.TEXT & ~filters.COMMAND, download_video)
    )
    app.add_error_handler(error_handler)

    server = None

    try:
        await app.initialize()
        health_updater = app.updater
        polling_heartbeat = 0.0

        server = await asyncio.start_server(
            health_check, "0.0.0.0", PORT
        )

        await app.start()
        await app.updater.start_polling(
            drop_pending_updates=False,
            allowed_updates=Update.ALL_TYPES,
            error_callback=polling_error,
        )

        logger.info("ReelsMaster AI запущен.")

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

  

