"""ReelsMaster AI: Telegram-бот, который скачивает публичные видео и отдаёт их в MP4.

Рассчитан на Render Free (512 МБ ОЗУ, слабый процессор):
- ролики обрабатываются строго по одному;
- yt-dlp и FFmpeg работают отдельными процессами в своей группе, поэтому
  зависший процесс завершается вместе со всеми дочерними;
- каждые 10 секунд в логи пишется состояние процесса;
- если видео уже в H.264, оно не перекодируется, а только перепаковывается;
- видео нигде не читается в память целиком.
"""

import asyncio
import contextvars
import hashlib
import ipaddress
import json
import logging
import os
import re
import shlex
import shutil
import signal
import sys
import tempfile
import threading
import uuid
from collections import deque
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from telegram import InputFile, Message, Update
from telegram.constants import ChatAction
from telegram.error import (
    BadRequest,
    Conflict,
    NetworkError,
    RetryAfter,
    TelegramError,
    TimedOut,
)
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

try:
    import fcntl
except ImportError:  # Windows: локальный запуск без блокировки второй копии
    fcntl = None


# ---------------------------------------------------------------- логирование

job_id_var = contextvars.ContextVar("job_id", default="-")


class JobIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.job = job_id_var.get()
        return True


_handler = logging.StreamHandler(sys.stdout)
_handler.addFilter(JobIdFilter())
logging.basicConfig(
    format="%(asctime)s %(levelname)s %(name)s [%(job)s]: %(message)s",
    level=logging.INFO,
    handlers=[_handler],
)
# httpx на уровне INFO пишет в лог URL запросов вместе с токеном бота.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("reelsmaster")

TOKEN_RE = re.compile(r"\d{6,}:[A-Za-z0-9_-]{30,}")
QUERY_RE = re.compile(r"(https?://[^\s?\"']+)\?[^\s\"']+")


def redact(text: str) -> str:
    """Убирает из логов токен бота и параметры ссылок (в них бывают подписи)."""
    return QUERY_RE.sub(r"\1?…", TOKEN_RE.sub("<token>", text))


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
    clamped = max(minimum, min(value, maximum))
    if clamped != value:
        log.warning("%s=%s вне диапазона %s..%s, использую %s",
                    name, value, minimum, maximum, clamped)
    return clamped


def env_ids(name: str) -> frozenset:
    return frozenset(
        int(part) for part in re.split(r"[,\s]+", os.getenv(name, ""))
        if part.lstrip("-").isdigit()
    )


MB = 1024 * 1024
# Облачный Bot API принимает от бота файлы до 50 МБ. 48 000 000 байт - с запасом.
MAX_UPLOAD_BYTES = 48_000_000
# На 512 МБ две параллельные обработки не помещаются, поэтому всегда одна.
MAX_CONCURRENT = env_int("MAX_CONCURRENT", 1, 1, 1)
MAX_QUEUE = env_int("MAX_QUEUE", 5, 0, 20)
MAX_DURATION_SEC = env_int("MAX_DURATION_SEC", 900, 30, 7200)
MAX_TRANSCODE_SEC = env_int("MAX_TRANSCODE_SEC", 180, 0, 900)
MAX_DOWNLOAD_BYTES = env_int("MAX_DOWNLOAD_MB", 150, 50, 500) * MB
DOWNLOAD_TIMEOUT_SEC = env_int("DOWNLOAD_TIMEOUT_SEC", 300, 60, 1800)
TRANSCODE_TIMEOUT_SEC = env_int("TRANSCODE_TIMEOUT_SEC", 900, 60, 3600)
# Столько секунд FFmpeg может не продвигаться, прежде чем считается зависшим.
STALL_TIMEOUT_SEC = env_int("STALL_TIMEOUT_SEC", 120, 30, 900)
# Суммарная память бота и дочернего процесса, при превышении задача прерывается.
MEMORY_LIMIT_MB = env_int("MEMORY_LIMIT_MB", 410, 256, 16000)
ALLOWED_USER_IDS = env_ids("ALLOWED_USER_IDS")

HEARTBEAT_SEC = 10
# Шаг цикла наблюдения: тайм-ауты и прогресс FFmpeg.
POLL_SEC = 0.5
# Обход /proc и обход папки заметно нагружают слабый процессор, поэтому реже.
MEMORY_CHECK_SEC = 1.0
SIZE_CHECK_SEC = 3.0
STATUS_UPDATE_SEC = 20
PROBE_TIMEOUT_SEC = 90
REMUX_TIMEOUT_SEC = 240
UPLOAD_TIMEOUT_SEC = 660
KILL_GRACE_SEC = 3
# Декодирование кадров крупнее 2560x1440 не помещается в 512 МБ.
MAX_SOURCE_PIXELS = 2560 * 1440
TAIL_LINES = 80
LINE_LIMIT = 1000

TMP_PREFIX = "reelsmaster-"
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
VIDEO_SUFFIXES = {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".flv", ".ts", ".3gp"}


class UserError(Exception):
    """Ошибка с готовым понятным текстом для пользователя."""


class TooLargeError(UserError):
    def __init__(self) -> None:
        super().__init__(
            "📦 Видео слишком большое: бот отправляет файлы до 48 МБ, "
            "а уложить это видео в лимит не получилось. "
            "Попробуйте ролик покороче."
        )


class TooHeavyError(UserError):
    """Видео нельзя перекодировать на этом сервере (длинное или крупное)."""


class NoSuitableFormat(UserError):
    def __init__(self, height: int) -> None:
        super().__init__(
            f"🖼 Не нашлось варианта этого видео не выше {height}p: площадка отдаёт "
            "только более крупные версии или не отдала серверу видеоформаты."
        )


class ProcessTimeout(UserError):
    def __init__(self) -> None:
        super().__init__(
            "⏳ Обработка заняла слишком много времени и была остановлена. "
            "Попробуйте позже или пришлите ролик покороче."
        )


class MemoryExceeded(UserError):
    during_transcode = False  # True: памяти не хватило при перекодировании

    def __init__(self) -> None:
        super().__init__(
            "💾 Серверу не хватает памяти на это видео. Пришлите ролик покороче "
            "или с меньшим разрешением."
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
    try:
        for item in path.rglob("*"):
            try:
                if item.is_file():
                    total += item.stat().st_size
            except OSError:
                pass  # файл переименовали или удалили во время обхода
    except OSError:
        pass
    return total


def file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def rss_mb(pid) -> float:
    try:
        with open(f"/proc/{pid}/status", encoding="ascii", errors="replace") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except (OSError, ValueError, IndexError):
        pass
    return 0.0


def group_members(pgid: int) -> list:
    """PID живых (не зомби) процессов группы. None, если /proc недоступен."""
    try:
        entries = os.listdir("/proc")
    except OSError:
        return None
    members = []
    for entry in entries:
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat", "rb") as handle:
                fields = handle.read().rsplit(b")", 1)[1].split()
            if int(fields[2]) == pgid and fields[0] not in (b"Z", b"X"):
                members.append(int(entry))
        except (OSError, ValueError, IndexError):
            pass  # процесс уже завершился
    return members


def group_rss_mb(pgid: int) -> float:
    """Память всех процессов группы (yt-dlp, Deno, FFmpeg). Только Linux."""
    return sum(rss_mb(pid) for pid in group_members(pgid) or ())


def signal_group(pid: int, sig: int) -> None:
    try:
        os.killpg(pid, sig)
    except (ProcessLookupError, PermissionError):
        pass


async def stop_process(process, waiter, graceful: bool) -> None:
    """Дожидается конца процесса и убирает оставшихся потомков его группы.

    Если процесс штатно завершился и никого после себя не оставил, никакие
    сигналы не посылаются.
    """
    try:
        if graceful and process.returncode is None:
            log.warning("Останавливаю группу процессов %s (SIGTERM)", process.pid)
            signal_group(process.pid, signal.SIGTERM)
            await asyncio.wait({waiter}, timeout=KILL_GRACE_SEC)
    finally:
        # Выполняется, даже если во время ожидания пришла отмена задачи.
        members = group_members(process.pid)
        if process.returncode is None or members is None or members:
            log.warning("Принудительно завершаю группу %s (SIGKILL), процессы: %s",
                        process.pid, members)
            signal_group(process.pid, signal.SIGKILL)
    done, _ = await asyncio.wait({waiter}, timeout=10)
    if not done:
        log.error("Процесс %s не завершился даже после SIGKILL", process.pid)
        waiter.cancel()


async def spawn_process(cmd: list, **options):
    """Запускает процесс в своей группе; отмена во время запуска его не теряет."""
    spawn = asyncio.ensure_future(
        asyncio.create_subprocess_exec(*cmd, start_new_session=True, **options)
    )
    try:
        return await asyncio.shield(spawn)
    except asyncio.CancelledError:
        process = await spawn
        signal_group(process.pid, signal.SIGKILL)
        await asyncio.wait_for(process.communicate(), timeout=10)
        raise


async def read_lines(stream, on_line) -> None:
    """Читает поток кусками, не накапливая в памяти длинные строки."""
    pending = b""
    while True:
        chunk = await stream.read(4096)
        if not chunk:
            break
        parts = re.split(rb"[\r\n]+", pending + chunk)
        pending = parts.pop()[-LINE_LIMIT:]
        for part in parts:
            if part:
                on_line(part[:LINE_LIMIT].decode("utf-8", errors="replace"))
    if pending:
        on_line(pending.decode("utf-8", errors="replace"))


@dataclass
class ProcessResult:
    code: int
    stdout: str  # заполняется только при capture_stdout=True
    tail: str    # последние строки вывода


def describe_exit(code: int) -> str:
    if code >= 0:
        return f"код {code}"
    try:
        name = signal.Signals(-code).name
    except ValueError:
        name = "неизвестный сигнал"
    return f"код {code} ({name})"


async def run_process(
    label: str,
    cmd: list,
    workdir: Path,
    timeout: float,
    *,
    size_check=None,
    capture_stdout: bool = False,
    progress: dict = None,
    stall_timeout: float = None,
    on_progress=None,
) -> ProcessResult:
    """Запускает команду под наблюдением.

    Следит за общим тайм-аутом, зависанием (по прогрессу FFmpeg), размером
    файлов и памятью; пишет в лог состояние каждые HEARTBEAT_SEC секунд.
    При любом неуспехе последние строки вывода попадают в лог.
    """
    # Токен бота дочерним процессам не нужен.
    env = {k: v for k, v in os.environ.items() if k not in ("BOT_TOKEN", "TELEGRAM_BOT_TOKEN")}
    env.update(TMPDIR=str(workdir), MALLOC_ARENA_MAX="2", PYTHONUNBUFFERED="1")
    tail = deque(maxlen=TAIL_LINES)
    captured = bytearray()

    log.info("%s: запуск (тайм-аут %.0f с): %s", label, timeout, redact(shlex.join(cmd)))
    process = await spawn_process(
        cmd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=workdir,
        env=env,
    )
    log.info("%s: процесс запущен, PID %s", label, process.pid)

    def on_stdout(line: str) -> None:
        if progress is not None:
            key, sep, value = line.partition("=")
            if sep and re.fullmatch(r"[a-z0-9_]+", key):
                progress[key] = value.strip()
                return
        tail.append(line)

    async def capture(stream) -> None:
        while True:
            chunk = await stream.read(4096)
            if not chunk:
                return
            if len(captured) < 2 * MB:
                captured.extend(chunk)

    readers = [
        asyncio.ensure_future(
            capture(process.stdout) if capture_stdout else read_lines(process.stdout, on_stdout)
        ),
        asyncio.ensure_future(read_lines(process.stderr, tail.append)),
    ]
    waiter = asyncio.ensure_future(process.wait())
    loop = asyncio.get_running_loop()
    started = loop.time()
    next_beat = started + HEARTBEAT_SEC
    last_marker, last_advance = None, started
    exited_at = None
    failure = None
    peak_mb = child_mb = total_mb = 0.0
    files_bytes = 0
    next_memory = next_size = started
    report_task = None
    try:
        while not waiter.done():
            await asyncio.wait({waiter}, timeout=POLL_SEC)
            if waiter.done():
                break
            now = loop.time()
            if process.returncode is not None:
                # Процесс вышел, но его потомок держит каналы вывода открытыми.
                exited_at = exited_at or now
                if now - exited_at > KILL_GRACE_SEC:
                    signal_group(process.pid, signal.SIGKILL)
                    if now - exited_at > 3 * KILL_GRACE_SEC:
                        break
                continue

            if now >= next_memory:
                next_memory = now + MEMORY_CHECK_SEC
                child_mb = group_rss_mb(process.pid)
                total_mb = child_mb + rss_mb(os.getpid())
                peak_mb = max(peak_mb, total_mb)
            size_exceeded = False
            if now >= next_size:
                next_size = now + SIZE_CHECK_SEC
                files_bytes = dir_size(workdir)
                size_exceeded = size_check is not None and size_check(files_bytes)
            if progress is not None:
                marker = (progress.get("frame"), progress.get("out_time_us"),
                          progress.get("total_size"))
                if marker != last_marker:
                    last_marker, last_advance = marker, now

            if now >= next_beat:
                next_beat = now + HEARTBEAT_SEC
                details = ""
                if progress is not None:
                    details = (
                        f", кадр={progress.get('frame', '?')}"
                        f", позиция={progress.get('out_time', '?')}"
                        f", fps={progress.get('fps', '?')}"
                        f", скорость={progress.get('speed', '?')}"
                        f", без прогресса {now - last_advance:.0f} с"
                    )
                log.info(
                    "%s: работает %.0f с, PID %s, память процесса %.0f МБ "
                    "(всего %.0f МБ), файлы %.1f МБ%s",
                    label, now - started, process.pid, child_mb, total_mb,
                    files_bytes / MB, details,
                )
                # Отдельной задачей: медленный Telegram не должен тормозить контроль.
                if on_progress is not None and (report_task is None or report_task.done()):
                    report_task = asyncio.ensure_future(on_progress(now - started))

            if total_mb > MEMORY_LIMIT_MB:
                log.error("%s: память %.0f МБ выше предела %s МБ", label, total_mb, MEMORY_LIMIT_MB)
                failure = MemoryExceeded()
            elif size_exceeded:
                log.error("%s: превышен предел размера файлов", label)
                failure = TooLargeError()
            elif now - started > timeout:
                log.error("%s: превышен тайм-аут %.0f с", label, timeout)
                failure = ProcessTimeout()
            elif stall_timeout and now - last_advance > stall_timeout:
                log.error("%s: нет прогресса %.0f с, процесс считается зависшим",
                          label, now - last_advance)
                failure = ProcessTimeout()
            if failure is not None:
                break
    except asyncio.CancelledError:
        failure = "cancelled"
        log.warning("%s: задача отменена, завершаю процесс %s", label, process.pid)
        raise
    except BaseException as error:
        failure = "crashed"
        log.error("%s: сбой наблюдения за процессом: %r", label, error)
        raise
    finally:
        # Отменяем отчёт сразу, чтобы запоздалый процент не перезаписал следующий статус.
        if report_task is not None:
            report_task.cancel()
        # При нехватке памяти и отмене ждать нельзя: сразу SIGKILL.
        graceful = isinstance(failure, (ProcessTimeout, TooLargeError))
        try:
            await stop_process(process, waiter, graceful=graceful)
        finally:
            # Дожидаемся всех фоновых задач, даже если пришла повторная отмена.
            _, unfinished = await asyncio.wait(readers, timeout=5)
            for reader in unfinished:
                reader.cancel()
            background = [*readers, waiter]
            if report_task is not None:
                background.append(report_task)
            for item in await asyncio.gather(*background, return_exceptions=True):
                if isinstance(item, Exception):
                    log.warning("%s: ошибка фоновой задачи: %r", label, item)
        code = process.returncode if process.returncode is not None else -signal.SIGKILL
        elapsed = loop.time() - started
        log.info("%s: завершён за %.1f с, %s, пик памяти %.0f МБ",
                 label, elapsed, describe_exit(code), peak_mb)
        if failure is not None or code != 0:
            log_tail(label, tail)

    if failure is not None:
        raise failure
    return ProcessResult(code, captured.decode("utf-8", errors="replace"), "\n".join(tail))


def log_tail(label: str, tail) -> None:
    if not tail:
        log.error("%s: процесс ничего не вывел", label)
        return
    log.error("%s: последние строки вывода (%d):", label, len(tail))
    for line in tail:
        log.error("%s | %s", label, redact(line))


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


def build_format_selector(limit: int) -> str:
    """Жёсткий предел по меньшей стороне кадра (720p и для 720x1280, и для 1280x720).

    Форматы крупнее предела не выбираются вовсе. Форматы, о размере которых
    площадка не сообщает, берутся только когда ничего другого нет.
    """
    within = (f"[aspect_ratio<1][width<={limit}]", f"[aspect_ratio>=1][height<={limit}]")
    # Сначала ищем готовый H.264: его не нужно перекодировать на слабом процессоре.
    h264 = "[vcodec~='^(avc|h264)'][width>=?360][height>=?360]"
    filters_by_priority = [h264 + bound for bound in within]
    filters_by_priority += list(within)
    filters_by_priority += [
        f"[width<=?0][height<={limit}]",  # известна только высота
        f"[height<=?0][width<={limit}]",  # известна только ширина
        "[width<=?0][height<=?0]",        # размер неизвестен
    ]
    return "/".join(f"bv*{f}+ba/b{f}/bv*{f}" for f in filters_by_priority)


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
        "--format", build_format_selector(height),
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
    (("drm protect", "drm-protect", "use of drm"),
     "🔒 Видео защищено DRM. Такие видео бот не скачивает."),
    (("not a bot", "captcha"),
     "🤖 Площадка запросила проверку «вы не робот» для сервера бота. "
     "Обходить её бот не будет. Попробуйте позже или другую площадку."),
    (("rate-limit reached or login required", "empty media response"),
     "🔒 Площадка не отдала видео без входа в аккаунт: ролик закрыт или запросы "
     "с сервера бота временно ограничены. Попробуйте позже."),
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
     "🚦 Площадка временно ограничила запросы с сервера бота (429). Попробуйте позже."),
    (("unsupported url", "no suitable extractor"),
     "🔗 Эта ссылка или площадка не поддерживается. Пришлите прямую ссылку на страницу видео."),
    (("http error 403", "forbidden", "ip address is blocked"),
     "⛔ Площадка отказала серверу бота в доступе к этому видео (403)."),
    (("no video formats", "no video could be found", "there is no video",
      "requested format is not available"),
     "🖼 По этой ссылке не нашлось подходящего видео (возможно, это фото или текст)."),
    (("http error 404", "video unavailable", "has been removed", "does not exist",
      "not found", "no longer available", "video is unavailable", "video not available"),
     "❌ Видео не найдено: возможно, оно удалено или ссылка неверна."),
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
    result = await run_process(
        "yt-dlp",
        build_ytdlp_command(url, workdir, height),
        workdir,
        DOWNLOAD_TIMEOUT_SEC,
        # Запас на склейку: во время неё на диске лежат и дорожки, и результат.
        size_check=lambda total: total > 2 * MAX_DOWNLOAD_BYTES,
    )
    if "File is larger than max-filesize" in result.tail:
        raise TooLargeError()
    if "does not pass filter" in result.tail:
        raise UserError(
            f"⏱ Прямые трансляции и видео длиннее {MAX_DURATION_SEC // 60} мин не поддерживаются."
        )
    if result.code == -signal.SIGKILL:
        raise MemoryExceeded()
    if result.code != 0:
        if "requested format is not available" in result.tail.lower():
            raise NoSuitableFormat(height)
        raise UserError(explain_ytdlp_error(result.tail))
    source = find_download(workdir)
    if source is None or file_size(source) == 0:
        log_tail("yt-dlp (нет видеофайла)", result.tail.splitlines())
        raise UserError("🖼 По этой ссылке не получилось получить видеофайл.")
    if file_size(source) > MAX_DOWNLOAD_BYTES:
        raise TooLargeError()
    log.info("Скачано: %s, %.1f МБ", source.name, file_size(source) / MB)
    return source


# ---------------------------------------------------------------- FFmpeg

@dataclass
class MediaInfo:
    video_codec: str
    pixel_format: str
    audio_codec: str  # пустая строка, если звука нет
    width: int
    height: int
    duration: float  # 0, если неизвестна
    fps: float = 0.0


def parse_fps(value: str) -> float:
    try:
        top, _, bottom = str(value).partition("/")
        return float(top) / float(bottom or 1)
    except (ValueError, ZeroDivisionError):
        return 0.0


def parse_probe(text: str) -> MediaInfo:
    data = json.loads(text)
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
    if abs(int(float(rotation))) % 180 == 90:
        width, height = height, width
    return MediaInfo(
        video_codec=video.get("codec_name", ""),
        pixel_format=video.get("pix_fmt", ""),
        audio_codec=audio.get("codec_name", ""),
        width=width,
        height=height,
        duration=duration,
        fps=parse_fps(video.get("avg_frame_rate", "")),
    )


async def probe(path: Path, workdir: Path) -> MediaInfo:
    broken = UserError("⚠️ Скачанный файл повреждён или имеет неизвестный формат.")
    result = await run_process(
        "ffprobe",
        ["ffprobe", "-v", "error", "-of", "json", "-show_format", "-show_streams", str(path)],
        workdir,
        PROBE_TIMEOUT_SEC,
        capture_stdout=True,
    )
    if result.code != 0:
        raise broken
    try:
        info = parse_probe(result.stdout)
    except (ValueError, TypeError, KeyError) as error:
        log.error("Не удалось разобрать ответ ffprobe: %r", error)
        raise broken from None
    log.info(
        "Проверка: видео=%s/%s, звук=%s, %sx%s, %.1f с, %.1f кадр/с",
        info.video_codec, info.pixel_format, info.audio_codec or "нет",
        info.width, info.height, info.duration, info.fps,
    )
    return info


def is_h264_ready(info: MediaInfo) -> bool:
    """Видеодорожку можно скопировать в MP4 без перекодирования."""
    return (
        info.video_codec == "h264"
        and info.pixel_format in ("yuv420p", "yuvj420p")
        and min(info.width, info.height) <= 1080
    )


def can_copy_video(info: MediaInfo, size: int) -> bool:
    return is_h264_ready(info) and size <= MAX_UPLOAD_BYTES


def duration_fits_transcode(info: MediaInfo) -> bool:
    return 0 < info.duration <= MAX_TRANSCODE_SEC


def check_can_transcode(info: MediaInfo) -> None:
    if info.width * info.height > MAX_SOURCE_PIXELS:
        raise TooHeavyError(
            "🎞 Разрешение этого видео слишком большое для перекодирования "
            "на бесплатном сервере."
        )
    if not duration_fits_transcode(info):
        length = f"{info.duration:.0f} с" if info.duration else "неизвестна"
        raise TooHeavyError(
            "🎞 Это видео нужно перекодировать, но для бесплатных ресурсов сервера "
            f"оно слишком длинное (длительность: {length}, предел: {MAX_TRANSCODE_SEC} с). "
            "Пришлите ролик покороче."
        )


def transcode_timeout(duration: float) -> float:
    """Чем короче ролик, тем меньше ждём; не дольше TRANSCODE_TIMEOUT_SEC."""
    return min(float(TRANSCODE_TIMEOUT_SEC), max(300.0, 120 + duration * 8))


def build_ffmpeg_command(source: Path, target: Path, info: MediaInfo, copy_video: bool) -> list:
    cmd = [
        "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "warning", "-y",
        "-nostats", "-progress", "pipe:1",
        "-threads", "1", "-i", str(source),
        "-map", "0:V:0", "-map", "0:a:0?", "-sn", "-dn",
    ]
    if copy_video:
        cmd += ["-c:v", "copy"]
    else:
        total_bitrate = int(MAX_UPLOAD_BYTES * 8 * 0.90 / info.duration)
        available = total_bitrate - 96_000
        if available < 200_000:
            raise TooLargeError()
        # 720p только для коротких роликов: на слабом процессоре 480p заметно быстрее.
        side = 720 if info.duration <= 60 and available >= 1_000_000 else 480
        bitrate = min(available, 2_500_000 if side == 720 else 1_200_000)
        chain = [
            f"scale=w='if(gt(iw,ih),-2,trunc(min({side},iw)/2)*2)':"
            f"h='if(gt(iw,ih),trunc(min({side},ih)/2)*2,-2)'"
        ]
        if info.fps > 31 or info.fps <= 0:
            chain.insert(0, "fps=30")
        cmd += [
            "-filter_threads", "1",
            "-vf", ",".join(chain),
            "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
            "-crf", "26",
            "-maxrate", str(bitrate),
            "-bufsize", str(bitrate * 2),
            "-threads", "1",
        ]
    if info.audio_codec in ("aac", "") and (copy_video or not info.audio_codec):
        cmd += ["-c:a", "copy"]
    else:
        cmd += ["-c:a", "aac", "-b:a", "96k", "-ac", "2"]
    cmd += ["-max_muxing_queue_size", "1024", "-movflags", "+faststart", str(target)]
    return cmd


async def run_ffmpeg(source, target, info, copy_video, workdir, notify) -> int:
    mode = "перепаковка без перекодирования" if copy_video else "перекодирование в H.264"
    timeout = REMUX_TIMEOUT_SEC if copy_video else transcode_timeout(info.duration)
    title = "📦 Упаковываю в MP4" if copy_video else "🎞 Конвертирую в совместимый MP4"
    log.info("Конвертация: %s", mode)
    await notify(f"{title}…")
    progress = {}
    last_update = 0.0

    async def report(elapsed: float) -> None:
        nonlocal last_update
        if elapsed - last_update < STATUS_UPDATE_SEC:
            return
        last_update = elapsed
        try:
            done = int(progress.get("out_time_us", "")) / 1_000_000
        except ValueError:
            done = 0.0
        percent = f" {min(99, int(done * 100 / info.duration))}%" if info.duration > 0 else ""
        await notify(f"{title}…{percent}\nПрошло {int(elapsed)} с. На бесплатном сервере это небыстро.")

    result = await run_process(
        "FFmpeg",
        build_ffmpeg_command(source, target, info, copy_video),
        workdir,
        timeout,
        size_check=lambda _total: file_size(target) > MAX_UPLOAD_BYTES * 1.05,
        progress=progress,
        stall_timeout=STALL_TIMEOUT_SEC,
        on_progress=report,
    )
    return result.code


async def transcode(source, target, info, workdir, notify) -> int:
    """Перекодирование; нехватка памяти помечается, чтобы попробовать 360p."""
    try:
        code = await run_ffmpeg(source, target, info, False, workdir, notify)
        if code == -signal.SIGKILL:
            # SIGKILL не от бота - обычно это нехватка памяти.
            raise MemoryExceeded()
    except MemoryExceeded as error:
        error.during_transcode = True
        raise
    return code


async def make_mp4(source: Path, info: MediaInfo, workdir: Path, notify):
    target = workdir / "result.mp4"
    copy_video = can_copy_video(info, file_size(source))
    if copy_video:
        try:
            code = await run_ffmpeg(source, target, info, True, workdir, notify)
        except TooLargeError:
            code = None
        if code == -signal.SIGKILL:
            raise MemoryExceeded()
        if code != 0 or file_size(target) > MAX_UPLOAD_BYTES:
            fits = duration_fits_transcode(info) and info.width * info.height <= MAX_SOURCE_PIXELS
            if code in (None, 0) and not fits:
                raise TooLargeError()
            log.warning("Перепаковка не подошла, пробую перекодировать")
            target.unlink(missing_ok=True)
            copy_video = False
    if not copy_video:
        check_can_transcode(info)
        code = await transcode(source, target, info, workdir, notify)
    if code != 0:
        raise UserError("⚠️ Не удалось преобразовать видео в MP4.")
    if file_size(target) == 0:
        raise UserError("⚠️ После преобразования получился пустой файл.")
    if file_size(target) > MAX_UPLOAD_BYTES:
        raise TooLargeError()
    source.unlink(missing_ok=True)
    await notify("🔍 Проверяю готовый файл…")
    final_info = await probe(target, workdir)
    log.info("Готовый MP4: %s байт", file_size(target))
    return target, final_info


def lower_quality_may_help(error: UserError, info: MediaInfo, size: int) -> bool:
    """Есть ли смысл скачивать то же видео заново в 360p после этой ошибки."""
    if 0 < min(info.width, info.height) <= 360:
        return False  # меньшей версии ждать неоткуда
    if isinstance(error, MemoryExceeded):
        return error.during_transcode
    if is_h264_ready(info):
        # Меньший H.264 можно просто скопировать, даже если ролик длинный.
        return isinstance(error, TooLargeError) or size > MAX_UPLOAD_BYTES
    # Нужно перекодирование: для слишком длинного ролика 360p ничего не изменит.
    return isinstance(error, TooLargeError) and duration_fits_transcode(info)


async def prepare_video(url: str, workdir: Path, notify):
    """Скачивает в 720p; в 360p - только если меньшая версия может помочь."""
    problem = None
    for height in (720, 360):
        attempt = workdir / str(height)
        attempt.mkdir()
        try:
            await notify(f"⬇️ Скачиваю видео (до {height}p)…")
            try:
                source = await download(url, attempt, height)
            except TooLargeError as error:
                log.warning("Вариант %sp превысил лимит размера при скачивании", height)
                problem = error
                continue
            except NoSuitableFormat:
                if problem is None:
                    raise
                # Меньшей версии нет: пользователю важна причина отказа от первой.
                break
            await notify("🔍 Проверяю видео…")
            info = await probe(source, attempt)
            if info.duration > MAX_DURATION_SEC + 1:
                raise UserError(
                    f"⏱ Видео длиннее {MAX_DURATION_SEC // 60} мин не поддерживаются."
                )
            size = file_size(source)
            try:
                result, final_info = await make_mp4(source, info, attempt, notify)
            except (TooLargeError, TooHeavyError, MemoryExceeded) as error:
                retry = height > 360 and lower_quality_may_help(error, info, size)
                log.warning(
                    "Вариант %sp не подошёл: %s (длительность %.1f с, %s, %s байт). %s",
                    height, type(error).__name__, info.duration, info.video_codec, size,
                    "Пробую 360p" if retry else "Повторная загрузка не поможет",
                )
                if not retry:
                    raise
                problem = error
                continue
            return result.rename(workdir / "reelsmaster.mp4"), final_info
        finally:
            shutil.rmtree(attempt, ignore_errors=True)
    raise problem or TooLargeError()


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
active_jobs = set()


def is_allowed(update: Update) -> bool:
    if not ALLOWED_USER_IDS:
        return True
    user = update.effective_user
    return bool(user and user.id in ALLOWED_USER_IDS)


async def safe_edit(status: Message, text: str, timeout: float = 30) -> None:
    """Обновляет статус. Сбой Telegram здесь не должен прерывать обработку."""
    try:
        await asyncio.wait_for(
            status.edit_text(text, read_timeout=15, write_timeout=15, connect_timeout=10),
            timeout=timeout,
        )
    except (TelegramError, asyncio.TimeoutError) as error:
        log.warning("Не удалось обновить статус: %s", redact(repr(error)))


async def safe_reply(message: Message, text: str):
    try:
        return await message.reply_text(text)
    except TelegramError as error:
        log.warning("Не удалось отправить сообщение: %s", redact(repr(error)))
        return None


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    if message is None:
        return
    if not is_allowed(update):
        await safe_reply(message, "Этот бот закрыт для посторонних.")
        return
    await safe_reply(
        message,
        "👋 Это ReelsMaster AI.\n\n"
        "Пришлите ссылку на публичное видео (Instagram Reels, TikTok, YouTube Shorts, "
        "VK, Rutube и другие площадки), и я верну его в MP4.\n\n"
        f"Ограничения: готовый файл до {MAX_UPLOAD_BYTES // 1_000_000} МБ, длительность до {MAX_DURATION_SEC // 60} мин; "
        f"если нужно перекодирование, то до {MAX_TRANSCODE_SEC} с. "
        "Закрытые и защищённые видео не скачиваются. "
        "Скачивайте только то, на что у вас есть право.",
    )


async def keep_alive_log(label: str) -> None:
    waited = 0
    while True:
        await asyncio.sleep(HEARTBEAT_SEC)
        waited += HEARTBEAT_SEC
        log.info("%s: идёт %s с", label, waited)


async def send_result(message: Message, path: Path, info: MediaInfo) -> None:
    async def send_once() -> None:
        with path.open("rb") as handle:
            # read_file_handle=False: файл уходит потоком, а не читается в память целиком.
            await message.reply_video(
                video=InputFile(handle, filename="reelsmaster.mp4", read_file_handle=False),
                duration=int(info.duration) or None,
                width=info.width or None,
                height=info.height or None,
                supports_streaming=True,
                caption="✅ Готово!",
                read_timeout=120,
                write_timeout=600,
                connect_timeout=30,
            )

    size = file_size(path)
    if size == 0:
        raise UserError("⚠️ Готовый файл пуст или пропал. Пришлите ссылку ещё раз.")
    if size > MAX_UPLOAD_BYTES:
        log.error("Файл %s байт больше предела %s, не отправляю", size, MAX_UPLOAD_BYTES)
        raise TooLargeError()
    log.info("Отправка в Telegram: %s байт (предел %s)", size, MAX_UPLOAD_BYTES)
    beat = asyncio.ensure_future(keep_alive_log("Отправка в Telegram"))
    try:
        try:
            await asyncio.wait_for(send_once(), UPLOAD_TIMEOUT_SEC)
        except RetryAfter as error:
            delay = error.retry_after
            delay = delay.total_seconds() if hasattr(delay, "total_seconds") else float(delay)
            if delay > 120:
                raise
            log.warning("Telegram просит подождать %.0f с, затем повторю", delay)
            await asyncio.sleep(delay + 1)
            await asyncio.wait_for(send_once(), UPLOAD_TIMEOUT_SEC)
    finally:
        beat.cancel()
        await asyncio.gather(beat, return_exceptions=True)
    log.info("Видео отправлено")


async def process_job(message: Message, user_id: int, url: str, job_id: str) -> None:
    job_id_var.set(job_id)
    status = None
    try:
        log.info("Новая задача, площадка: %s", urlsplit(url).hostname)
        status = await safe_reply(message, "🕐 Ссылка принята, жду своей очереди…")
        if status is None:
            return

        async def notify(text: str) -> None:
            await safe_edit(status, text)

        async with limiter.semaphore:
            with tempfile.TemporaryDirectory(prefix=TMP_PREFIX, ignore_cleanup_errors=True) as temp:
                path, info = await prepare_video(url, Path(temp), notify)
                await notify("📤 Отправляю видео…")
                try:
                    await message.chat.send_action(ChatAction.UPLOAD_VIDEO)
                except TelegramError:
                    pass
                await send_result(message, path, info)
            log.info("Временные файлы удалены")
        try:
            await status.delete()
        except TelegramError:
            pass
        log.info("Задача выполнена")
    except asyncio.CancelledError:
        log.warning("Задача отменена")
        if status:
            await safe_edit(
                status, "🔄 Бот перезапускается. Пришлите ссылку ещё раз через пару минут.",
                timeout=5,
            )
        raise
    except UserError as error:
        log.warning("Задача не выполнена (%s): %s", type(error).__name__, error)
        if status:
            await safe_edit(status, str(error))
    except (TimedOut, asyncio.TimeoutError):
        log.exception("Тайм-аут Telegram")
        if status:
            await safe_edit(
                status,
                "⏳ Telegram долго не отвечает. Подождите минуту: если видео не появится, "
                "пришлите ссылку ещё раз.",
            )
    except BadRequest as error:
        # BadRequest - подкласс NetworkError, поэтому проверяется раньше него.
        log.exception("Telegram отклонил запрос: %r", error)
        if status:
            await safe_edit(status, f"⚠️ Telegram не принял файл. Код ошибки: {job_id}")
    except NetworkError as error:
        log.exception("Сетевая ошибка Telegram: %s", redact(repr(error)))
        if status:
            await safe_edit(status, f"📡 Сбой связи с Telegram. Повторите позже. Код: {job_id}")
    except Exception as error:
        # repr и имя типа: у части исключений str() пустой, и в логе не видно причины.
        log.exception("Ошибка обработки видео: %s %s", type(error).__name__, redact(repr(error)))
        if status:
            await safe_edit(status, f"⚠️ Внутренняя ошибка. Код: {job_id}")
    finally:
        limiter.release(user_id)


async def handle_link(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    user = update.effective_user
    if message is None or user is None:
        return
    private = update.effective_chat.type == "private"
    url = extract_url(message.text or message.caption or "")
    if not is_allowed(update):
        if private:
            await safe_reply(message, "Этот бот закрыт для посторонних.")
        return
    if url is None:
        if private:
            await safe_reply(message, "Пришлите ссылку на видео, начинающуюся с http:// или https://")
        return
    try:
        url = validate_url(url)
        limiter.reserve(user.id)
    except UserError as error:
        await safe_reply(message, str(error))
        return
    # Своя задача вместо долгого обработчика: при остановке бота её можно отменить.
    task = asyncio.create_task(process_job(message, user.id, url, uuid.uuid4().hex[:8]))
    active_jobs.add(task)

    def finished(done: asyncio.Task) -> None:
        active_jobs.discard(done)
        # Если задачу отменили до запуска, её finally не выполнялся.
        if done.cancelled():
            limiter.release(user.id)

    task.add_done_callback(finished)


async def cancel_jobs(application: Application) -> None:
    jobs = list(active_jobs)
    if not jobs:
        return
    log.warning("Остановка: отменяю задачи (%d)", len(jobs))
    for task in jobs:
        task.cancel()
    _, unfinished = await asyncio.wait(jobs, timeout=15)
    if unfinished:
        log.error("Не успели завершиться задачи: %d", len(unfinished))


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    error = context.error
    if isinstance(error, Conflict):
        log.warning(
            "Conflict: с этим токеном работает ещё одна копия бота. "
            "Во время деплоя это нормально и проходит само. Если повторяется "
            "дольше пары минут, остановите вторую копию."
        )
        return
    if isinstance(error, NetworkError) and not isinstance(error, BadRequest):
        log.warning("Временная сетевая ошибка Telegram: %s", redact(repr(error)))
        return
    log.error("Необработанная ошибка: %s", redact(repr(error)), exc_info=error)


# ---------------------------------------------------------------- запуск

class HealthHandler(BaseHTTPRequestHandler):
    timeout = 10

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


def acquire_instance_lock(token: str):
    """Не даёт запустить на этой машине вторую копию с тем же токеном."""
    if fcntl is None:
        return None
    digest = hashlib.sha256(token.encode()).hexdigest()[:16]
    handle = open(Path(tempfile.gettempdir()) / f"reelsmaster_{digest}.lock", "w")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        sys.exit("Бот с этим токеном уже запущен на этой машине")
    return handle


def cleanup_leftovers() -> None:
    for item in Path(tempfile.gettempdir()).glob(f"{TMP_PREFIX}*"):
        shutil.rmtree(item, ignore_errors=True)


def build_application(token: str) -> Application:
    application = (
        ApplicationBuilder()
        .token(token)
        .concurrent_updates(8)
        .connect_timeout(30)
        .read_timeout(120)
        .write_timeout(120)
        .media_write_timeout(600)
        .pool_timeout(30)
        .connection_pool_size(16)
        .post_stop(cancel_jobs)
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

    lock = acquire_instance_lock(token)
    cleanup_leftovers()
    log.info(
        "Запуск ReelsMaster AI: commit=%s, очередь=%s, перекодирование до %s с, "
        "тайм-аут FFmpeg %s с, скачивание до %s МБ, предел памяти %s МБ",
        os.getenv("RENDER_GIT_COMMIT", "?")[:7], MAX_QUEUE, MAX_TRANSCODE_SEC,
        TRANSCODE_TIMEOUT_SEC, MAX_DOWNLOAD_BYTES // MB, MEMORY_LIMIT_MB,
    )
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
        if lock:
            lock.close()
        log.info("Бот остановлен")


if __name__ == "__main__":
    main()
