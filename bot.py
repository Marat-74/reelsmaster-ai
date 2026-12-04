"""ReelsMaster AI: Telegram-бот, который скачивает публичные видео и отдаёт их в MP4.

Рассчитан на Render (512 МБ ОЗУ): yt-dlp и FFmpeg запускаются отдельными
процессами, их память освобождается после каждой задачи, а зависший процесс
можно принудительно завершить. Видео нигде не читается в память целиком.
"""

import asyncio
import ipaddress
import json
import logging
import os
import re
import shutil
import signal
import sys
import tempfile
import threading
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from telegram import InputFile, Message, Update
from telegram.constants import ChatAction
from telegram.error import BadRequest, Conflict, NetworkError, TelegramError, TimedOut
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

logging.basicConfig(
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    level=logging.INFO,
    stream=sys.stdout,
)
# httpx на уровне INFO пишет в лог URL запросов вместе с токеном бота.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("reelsmaster")


# ---------------------------------------------------------------- настройки

def env_int(name: str, default: int, minimum: int, maximum: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        log.warning("%s=%r не число, использую %s", name, raw, default)
        return default
    return max(minimum, min(value, maximum))


def env_ids(name: str) -> frozenset:
    return frozenset(
        int(part) for part in re.split(r"[,\s]+", os.getenv(name, ""))
        if part.lstrip("-").isdigit()
    )


MB = 1024 * 1024
# Облачный Bot API принимает от бота файлы до 50 МБ. 49 МБ - запас.
MAX_UPLOAD_BYTES = 49 * MB
MAX_CONCURRENT = env_int("MAX_CONCURRENT", 1, 1, 2)
MAX_QUEUE = env_int("MAX_QUEUE", 5, 0, 20)
MAX_DURATION_SEC = env_int("MAX_DURATION_SEC", 900, 30, 7200)
MAX_TRANSCODE_SEC = env_int("MAX_TRANSCODE_SEC", 180, 0, 900)
MAX_DOWNLOAD_BYTES = env_int("MAX_DOWNLOAD_MB", 200, 50, 500) * MB
DOWNLOAD_TIMEOUT_SEC = env_int("DOWNLOAD_TIMEOUT_SEC", 300, 60, 1800)
TRANSCODE_TIMEOUT_SEC = env_int("TRANSCODE_TIMEOUT_SEC", 900, 60, 3600)
ALLOWED_USER_IDS = env_ids("ALLOWED_USER_IDS")

TMP_PREFIX = "reelsmaster-"
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
VIDEO_SUFFIXES = {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".flv", ".ts", ".3gp"}


class UserError(Exception):
    """Ошибка с готовым понятным текстом для пользователя."""


class TooLargeError(UserError):
    def __init__(self) -> None:
        super().__init__(
            "📦 Видео слишком большое: Telegram разрешает ботам отправлять файлы "
            "до 50 МБ, а уложить это видео в лимит не получилось. "
            "Попробуйте ролик покороче."
        )


# ---------------------------------------------------------------- ссылки

def extract_url(text: str):
    match = URL_RE.search(text or "")
    if not match:
        return None
    return match.group(0).rstrip(".,;:!?)]}»")


def validate_url(url: str) -> str:
    """Пропускает только обычные веб-адреса, без внутренних и локальных."""
    bad = UserError("🔗 Эта ссылка не подходит. Пришлите обычную публичную ссылку на видео.")
    if len(url) > 2048:
        raise bad
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").rstrip(".").lower()
        port = parts.port
    except ValueError:
        raise bad from None
    if parts.scheme.lower() not in ("http", "https") or parts.username or parts.password:
        raise bad
    if port not in (None, 80, 443) or "." not in host:
        raise bad
    if host == "localhost" or host.endswith((".localhost", ".local", ".internal")):
        raise bad
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return url
    raise bad


# ---------------------------------------------------------------- процессы

def dir_size(path: Path) -> int:
    total = 0
    for item in path.rglob("*"):
        try:
            if item.is_file():
                total += item.stat().st_size
        except OSError:
            pass  # файл переименовали или удалили во время обхода
    return total


def read_tail(path: Path, limit: int = 16000) -> str:
    with path.open("rb") as handle:
        handle.seek(0, os.SEEK_END)
        handle.seek(max(0, handle.tell() - limit))
        return handle.read().decode("utf-8", errors="replace")


def kill_group(process: asyncio.subprocess.Process) -> None:
    """Завершает процесс вместе с дочерними (FFmpeg, Deno)."""
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


async def run_process(cmd: list, workdir: Path, timeout: int, size_limit=None):
    """Запускает команду. Вывод идёт в файл, а не копится в памяти.

    Возвращает (код возврата, конец вывода).
    """
    log_path = workdir.parent / f"{workdir.name}.log"
    # Токен бота дочерним процессам не нужен.
    env = {k: v for k, v in os.environ.items() if k not in ("BOT_TOKEN", "TELEGRAM_BOT_TOKEN")}
    with log_path.open("wb") as output:
        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=output,
            stderr=asyncio.subprocess.STDOUT,
            cwd=workdir,
            env=env,
            start_new_session=True,
        )
        waiter = asyncio.ensure_future(process.wait())
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        try:
            while not waiter.done():
                await asyncio.wait({waiter}, timeout=1)
                if size_limit and dir_size(workdir) > size_limit:
                    raise TooLargeError()
                if not waiter.done() and loop.time() > deadline:
                    raise UserError(
                        "⏳ Обработка заняла слишком много времени и была остановлена. "
                        "Попробуйте позже или пришлите ролик покороче."
                    )
        finally:
            if process.returncode is None:
                kill_group(process)
            await waiter
    return process.returncode, read_tail(log_path)


# ---------------------------------------------------------------- yt-dlp

def js_runtime_args() -> list:
    """YouTube требует JavaScript-движок. Deno ставится из requirements.txt."""
    args = []
    try:
        import deno

        args += ["--js-runtimes", f"deno:{deno.find_deno_bin()}"]
    except (ImportError, FileNotFoundError):
        log.warning("Пакет deno не найден: YouTube может не работать")
    if shutil.which("node"):
        args += ["--js-runtimes", "node"]
    return args


def build_ytdlp_command(url: str, workdir: Path, height: int) -> list:
    return [
        sys.executable, "-m", "yt_dlp",
        "--ignore-config",
        "--no-cache-dir",
        "--no-progress",
        "--no-playlist",
        "--playlist-items", "1",
        # Универсальный экстрактор выключен: бот не ходит по произвольным адресам.
        "--use-extractors", "default,-generic",
        "--match-filters", f"!is_live & duration<=?{MAX_DURATION_SEC}",
        "--format", "bv*+ba/b",
        # res - это меньшая сторона кадра, поэтому вертикальные 720x1280 тоже "720".
        "--format-sort", f"res:{height},vcodec:h264,acodec:aac,ext:mp4:m4a",
        "--merge-output-format", "mp4/mkv",
        "--max-filesize", str(MAX_DOWNLOAD_BYTES),
        "--socket-timeout", "30",
        "--retries", "3",
        "--fragment-retries", "3",
        "--abort-on-unavailable-fragments",
        "--concurrent-fragments", "1",
        "--buffer-size", "64K",
        *js_runtime_args(),
        "--paths", str(workdir),
        "--output", "video.%(ext)s",
        "--",
        url,
    ]


ERROR_RULES = (
    (("drm protect", "drm-protect", "use of drm"), "🔒 Видео защищено DRM. Такие видео бот не скачивает."),
    (("not a bot", "captcha"),
     "🤖 Площадка запросила проверку «вы не робот» для сервера бота. "
     "Обходить её бот не будет. Попробуйте позже или другую площадку."),
    (("private", "login required", "log in", "logged-in", "sign in", "--cookies",
      "authentication", "members-only", "members only", "registered users",
      "confirm your age", "age-restricted"),
     "🔒 Видео недоступно без входа в аккаунт: оно закрытое, с возрастным "
     "ограничением или площадка требует авторизацию. Бот работает только "
     "с открытыми видео."),
    (("geo restrict", "geo-restrict", "not available in your country",
      "not available from your location", "blocked it in your country"),
     "🌍 Видео недоступно в регионе, где работает сервер бота."),
    (("http error 429", "too many requests", "rate-limit", "rate limit"),
     "🚦 Площадка временно ограничила запросы с сервера бота. Попробуйте позже."),
    (("unsupported url", "no suitable extractor"),
     "🔗 Эта ссылка или площадка не поддерживается. Пришлите прямую ссылку на страницу видео."),
    (("http error 404", "video unavailable", "has been removed", "does not exist",
      "not found", "no longer available", "video is unavailable"),
     "❌ Видео не найдено: возможно, оно удалено или ссылка неверна."),
    (("http error 403", "forbidden", "ip address is blocked"),
     "⛔ Площадка отказала серверу бота в доступе к этому видео."),
    (("no video formats", "no video could be found", "there is no video"),
     "🖼 По этой ссылке не нашлось видео (возможно, это фото или текст)."),
    (("no space left",), "💾 На сервере временно закончилось место. Попробуйте позже."),
    (("timed out", "connection reset", "temporary failure", "unable to download"),
     "📡 Не удалось связаться с площадкой. Попробуйте ещё раз через пару минут."),
)


def explain_ytdlp_error(output: str) -> str:
    errors = [line for line in output.splitlines() if line.startswith("ERROR:")]
    text = "\n".join(errors).lower()
    for needles, message in ERROR_RULES:
        if any(needle in text for needle in needles):
            return message
    return (
        "⚠️ Не удалось скачать это видео. Возможно, оно недоступно "
        "или площадка изменила свой сайт."
    )


def find_download(workdir: Path):
    for item in sorted(workdir.glob("video.*")):
        # Только итоговый файл video.<ext>, без фрагментов вида video.f137.mp4.
        if item.is_file() and item.name.count(".") == 1 and item.suffix.lower() in VIDEO_SUFFIXES:
            return item
    return None


async def download(url: str, workdir: Path, height: int) -> Path:
    code, output = await run_process(
        build_ytdlp_command(url, workdir, height),
        workdir,
        DOWNLOAD_TIMEOUT_SEC,
        size_limit=MAX_DOWNLOAD_BYTES,
    )
    if "File is larger than max-filesize" in output:
        raise TooLargeError()
    if "does not pass filter" in output:
        raise UserError(
            f"⏱ Прямые трансляции и видео длиннее {MAX_DURATION_SEC // 60} мин не поддерживаются."
        )
    if code != 0:
        log.error("yt-dlp завершился с кодом %s:\n%s", code, output[-4000:])
        raise UserError(explain_ytdlp_error(output))
    result = find_download(workdir)
    if result is None or result.stat().st_size == 0:
        log.error("yt-dlp не создал видеофайл:\n%s", output[-4000:])
        raise UserError("🖼 По этой ссылке не получилось получить видеофайл.")
    return result


# ---------------------------------------------------------------- FFmpeg

@dataclass
class MediaInfo:
    video_codec: str
    pixel_format: str
    audio_codec: str  # пустая строка, если звука нет
    width: int
    height: int
    duration: float  # 0, если неизвестна


async def probe(path: Path, workdir: Path) -> MediaInfo:
    code, output = await run_process(
        ["ffprobe", "-v", "error", "-of", "json", "-show_format", "-show_streams", str(path)],
        workdir,
        60,
    )
    if code != 0:
        log.error("ffprobe завершился с кодом %s: %s", code, output)
        raise UserError("⚠️ Скачанный файл повреждён или имеет неизвестный формат.")
    data = json.loads(output[output.index("{"):output.rindex("}") + 1])
    streams = data.get("streams", [])
    video = next(
        (s for s in streams
         if s.get("codec_type") == "video"
         and not s.get("disposition", {}).get("attached_pic")),
        None,
    )
    if video is None:
        raise UserError("🖼 В скачанном файле нет видеоряда (только звук или картинка).")
    audio = next((s for s in streams if s.get("codec_type") == "audio"), {})
    try:
        duration = float(data.get("format", {}).get("duration", 0))
    except (TypeError, ValueError):
        duration = 0.0
    width, height = int(video.get("width", 0)), int(video.get("height", 0))
    rotation = next(
        (d["rotation"] for d in video.get("side_data_list", []) if "rotation" in d), 0
    )
    if abs(int(rotation)) % 180 == 90:
        width, height = height, width
    return MediaInfo(
        video_codec=video.get("codec_name", ""),
        pixel_format=video.get("pix_fmt", ""),
        audio_codec=audio.get("codec_name", ""),
        width=width,
        height=height,
        duration=duration,
    )


def can_copy_video(info: MediaInfo, size: int) -> bool:
    return (
        info.video_codec == "h264"
        and info.pixel_format in ("yuv420p", "yuvj420p")
        and size <= MAX_UPLOAD_BYTES
    )


def build_ffmpeg_command(source: Path, target: Path, info: MediaInfo, copy_video: bool) -> list:
    cmd = [
        "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "error", "-y",
        "-threads", "1", "-i", str(source),
        "-map", "0:V:0", "-map", "0:a:0?", "-sn", "-dn",
    ]
    if copy_video:
        cmd += ["-c:v", "copy"]
    else:
        total_bitrate = int(MAX_UPLOAD_BYTES * 8 * 0.90 / info.duration)
        video_bitrate = min(total_bitrate - 96_000, 2_500_000)
        if video_bitrate < 200_000:
            raise TooLargeError()
        side = 720 if video_bitrate >= 1_000_000 else 480
        scale = (
            f"scale=w='if(gt(iw,ih),-2,trunc(min({side},iw)/2)*2)':"
            f"h='if(gt(iw,ih),trunc(min({side},ih)/2)*2,-2)'"
        )
        cmd += [
            "-filter_threads", "1",
            "-vf", scale,
            "-c:v", "libx264", "-preset", "superfast", "-pix_fmt", "yuv420p",
            "-b:v", str(video_bitrate),
            "-maxrate", str(video_bitrate),
            "-bufsize", str(video_bitrate * 2),
            "-threads", "1",
        ]
    if copy_video and info.audio_codec in ("aac", ""):
        cmd += ["-c:a", "copy"]
    else:
        cmd += ["-c:a", "aac", "-b:a", "96k", "-ac", "2"]
    cmd += ["-max_muxing_queue_size", "1024", "-movflags", "+faststart", str(target)]
    return cmd


async def make_mp4(source: Path, info: MediaInfo, workdir: Path):
    copy_video = can_copy_video(info, source.stat().st_size)
    if not copy_video and not 0 < info.duration <= MAX_TRANSCODE_SEC:
        if source.stat().st_size > MAX_UPLOAD_BYTES:
            raise TooLargeError()
        raise UserError(
            "🎞 Это видео нужно перекодировать, но для бесплатных ресурсов сервера "
            "оно слишком длинное. Пришлите ролик покороче."
        )
    target = workdir / "result.mp4"
    code, output = await run_process(
        build_ffmpeg_command(source, target, info, copy_video),
        workdir,
        TRANSCODE_TIMEOUT_SEC,
    )
    if code != 0:
        log.error("FFmpeg завершился с кодом %s: %s", code, output[-4000:])
        if code == -signal.SIGKILL:
            raise UserError("💾 Серверу не хватило памяти на это видео.")
        raise UserError("⚠️ Не удалось преобразовать видео в MP4.")
    if target.stat().st_size > MAX_UPLOAD_BYTES:
        raise TooLargeError()
    source.unlink(missing_ok=True)
    final_info = info if copy_video else await probe(target, workdir)
    return target, final_info


async def prepare_video(url: str, workdir: Path, notify):
    """Скачивает в 720p, а если не помещается в лимиты, то в 360p."""
    for height in (720, 360):
        attempt = workdir / str(height)
        attempt.mkdir()
        try:
            await notify(f"⬇️ Скачиваю видео (до {height}p)…")
            try:
                source = await download(url, attempt, height)
            except TooLargeError:
                continue
            info = await probe(source, attempt)
            too_big = source.stat().st_size > MAX_UPLOAD_BYTES
            if too_big and not 0 < info.duration <= MAX_TRANSCODE_SEC:
                continue
            await notify("🎞 Готовлю MP4…")
            try:
                result, final_info = await make_mp4(source, info, attempt)
            except TooLargeError:
                continue
            return result.rename(workdir / "reelsmaster.mp4"), final_info
        finally:
            shutil.rmtree(attempt, ignore_errors=True)
            (workdir / f"{height}.log").unlink(missing_ok=True)
    raise TooLargeError()


# ---------------------------------------------------------------- Telegram

class JobLimiter:
    """Одна задача на пользователя, ограниченная очередь и семафор."""

    def __init__(self, concurrent: int, queue: int) -> None:
        self.semaphore = asyncio.Semaphore(concurrent)
        self.capacity = concurrent + queue
        self.users = set()

    def reserve(self, user_id: int) -> None:
        if user_id in self.users:
            raise UserError("⏳ Ваше предыдущее видео ещё обрабатывается. Дождитесь результата.")
        if len(self.users) >= self.capacity:
            raise UserError("🚦 Бот сейчас занят. Пришлите ссылку ещё раз через несколько минут.")
        self.users.add(user_id)

    def release(self, user_id: int) -> None:
        self.users.discard(user_id)


limiter = JobLimiter(MAX_CONCURRENT, MAX_QUEUE)


def is_allowed(update: Update) -> bool:
    if not ALLOWED_USER_IDS:
        return True
    user = update.effective_user
    return bool(user and user.id in ALLOWED_USER_IDS)


async def safe_edit(status: Message, text: str) -> None:
    try:
        await status.edit_text(text)
    except TelegramError as error:
        log.debug("Не удалось обновить статус: %r", error)


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_allowed(update):
        await update.effective_message.reply_text("Этот бот закрыт для посторонних.")
        return
    await update.effective_message.reply_text(
        "👋 Это ReelsMaster AI.\n\n"
        "Пришлите ссылку на публичное видео (Instagram Reels, TikTok, YouTube Shorts, "
        "VK, Rutube и другие площадки), и я верну его в MP4.\n\n"
        f"Ограничения: файл до 50 МБ, длительность до {MAX_DURATION_SEC // 60} мин. "
        "Закрытые и защищённые видео не скачиваются. "
        "Скачивайте только то, на что у вас есть право."
    )


async def send_result(message: Message, path: Path, info: MediaInfo) -> None:
    with path.open("rb") as handle:
        # read_file_handle=False: файл уходит потоком, а не читается в память целиком.
        await message.reply_video(
            video=InputFile(handle, filename="reelsmaster.mp4", read_file_handle=False),
            duration=int(info.duration) or None,
            width=info.width or None,
            height=info.height or None,
            supports_streaming=True,
            caption="✅ Готово!",
        )


async def handle_link(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if message is None or user is None:
        return
    private = update.effective_chat.type == "private"
    url = extract_url(message.text or message.caption or "")
    if not is_allowed(update):
        if private:
            await message.reply_text("Этот бот закрыт для посторонних.")
        return
    if url is None:
        if private:
            await message.reply_text("Пришлите ссылку на видео, начинающуюся с http:// или https://")
        return
    try:
        url = validate_url(url)
        limiter.reserve(user.id)
    except UserError as error:
        await message.reply_text(str(error))
        return

    status = None
    error_id = uuid.uuid4().hex[:8]
    try:
        status = await message.reply_text("🕐 Ссылка принята, жду своей очереди…")
        async with limiter.semaphore:
            with tempfile.TemporaryDirectory(prefix=TMP_PREFIX) as temp:
                path, info = await prepare_video(
                    url, Path(temp), lambda text: safe_edit(status, text)
                )
                await safe_edit(status, "📤 Отправляю видео…")
                try:
                    await message.chat.send_action(ChatAction.UPLOAD_VIDEO)
                except TelegramError:
                    pass
                await send_result(message, path, info)
        try:
            await status.delete()
        except TelegramError:
            pass
    except UserError as error:
        if status:
            await safe_edit(status, str(error))
    except TimedOut:
        log.exception("[%s] Тайм-аут Telegram", error_id)
        if status:
            await safe_edit(
                status,
                "⏳ Telegram долго не отвечает. Подождите минуту: если видео не появится, "
                "пришлите ссылку ещё раз.",
            )
    except BadRequest as error:
        log.exception("[%s] Telegram отклонил запрос: %r", error_id, error)
        if status:
            await safe_edit(status, f"⚠️ Telegram не принял файл. Код ошибки: {error_id}")
    except NetworkError as error:
        log.exception("[%s] Сетевая ошибка Telegram: %r", error_id, error)
        if status:
            await safe_edit(status, f"📡 Сбой связи с Telegram. Повторите позже. Код: {error_id}")
    except Exception as error:
        # repr и имя типа: у части исключений str() пустой, и в логе не видно причины.
        log.exception("[%s] Ошибка обработки видео: %s %r", error_id, type(error).__name__, error)
        if status:
            await safe_edit(status, f"⚠️ Внутренняя ошибка. Код: {error_id}")
    finally:
        limiter.release(user.id)


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    error = context.error
    if isinstance(error, Conflict):
        log.warning(
            "Conflict: с этим токеном работает ещё одна копия бота. "
            "Во время деплоя это нормально и проходит само."
        )
        return
    log.error("Необработанная ошибка: %r", error, exc_info=error)


# ---------------------------------------------------------------- запуск

class HealthHandler(BaseHTTPRequestHandler):
    def _respond(self, with_body: bool) -> None:
        found = self.path.split("?")[0] in ("/", "/healthz")
        body = b"ok" if found else b"not found"
        self.send_response(200 if found else 404)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if with_body:
            self.wfile.write(body)

    def do_GET(self) -> None:
        self._respond(True)

    def do_HEAD(self) -> None:
        self._respond(False)

    def log_message(self, *args) -> None:
        pass


def start_health_server(port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log.info("Health-check слушает порт %s", server.server_address[1])
    return server


def cleanup_leftovers() -> None:
    for item in Path(tempfile.gettempdir()).glob(f"{TMP_PREFIX}*"):
        shutil.rmtree(item, ignore_errors=True)


def build_application(token: str) -> Application:
    application = (
        ApplicationBuilder()
        .token(token)
        # Обновления обрабатываются параллельно; тяжёлую работу ограничивает семафор.
        .concurrent_updates(16)
        .connect_timeout(30)
        .read_timeout(120)
        .write_timeout(120)
        .media_write_timeout(600)
        .pool_timeout(30)
        .connection_pool_size(32)
        .build()
    )
    application.add_handler(CommandHandler(["start", "help"], start_command))
    application.add_handler(
        MessageHandler(
            filters.UpdateType.MESSAGE & (filters.TEXT | filters.CAPTION) & ~filters.COMMAND,
            handle_link,
        )
    )
    application.add_error_handler(error_handler)
    return application


def main() -> None:
    token = (os.getenv("BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
    if not token:
        sys.exit("Не задана переменная окружения BOT_TOKEN")
    missing = [tool for tool in ("ffmpeg", "ffprobe") if not shutil.which(tool)]
    if missing:
        sys.exit(f"Не найдены программы: {', '.join(missing)}")

    cleanup_leftovers()
    health = start_health_server(env_int("PORT", 10000, 0, 65535))
    try:
        build_application(token).run_polling(
            allowed_updates=[Update.MESSAGE],
            bootstrap_retries=-1,
        )
    finally:
        health.shutdown()
        health.server_close()
        cleanup_leftovers()


if __name__ == "__main__":
    main()
