"""vivo XiaoV platform adapter for Hermes.

This is intentionally a Hermes-native adapter, not a copied OpenClaw plugin.
It reuses the XiaoV WebSocket protocol shape observed in VClaw:

* connect with encrypted X-VIVOCLAW-GATEWAY-* headers
* send a register frame
* send heartbeat.ping every 10 seconds
* receive JSON-RPC message/send
* reply with agent_response + artifact-update

Configuration priority:

1. Hermes platform extra or XIAOV_* environment variables
2. VClaw .openclaw/openclaw.json channels.xiaov
3. VClaw OpenClaw runtime registration logs
4. VClaw settings.json vivoUserInfo
5. XiaoV manifest defaults
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import mimetypes
import os
import random
import re
import socket
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional

try:
    import websockets
    from websockets.exceptions import ConnectionClosed

    WEBSOCKETS_AVAILABLE = True
except ImportError:
    websockets = None  # type: ignore[assignment]
    ConnectionClosed = Exception  # type: ignore[misc,assignment]
    WEBSOCKETS_AVAILABLE = False

try:
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    CRYPTOGRAPHY_AVAILABLE = True
except ImportError:
    hashes = None  # type: ignore[assignment]
    serialization = None  # type: ignore[assignment]
    padding = None  # type: ignore[assignment]
    AESGCM = None  # type: ignore[assignment]
    CRYPTOGRAPHY_AVAILABLE = False

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
    cache_media_bytes,
)
from gateway.session import build_session_key

from .paths import (
    DEFAULT_OPENCLAW_DEVICE_IDENTITY_PATH,
    DEFAULT_OPENCLAW_PAIRED_DEVICES_PATH,
    DEFAULT_VCLAW_CONFIG_PATH,
    DEFAULT_VCLAW_DEVICE_IDENTITY_PATH,
    DEFAULT_VCLAW_LOG_DIR,
    DEFAULT_VCLAW_SETTINGS_PATH,
)
from .runtime_patches import install_runtime_patches

logger = logging.getLogger(__name__)


DEFAULT_WS_URL = "wss://vivoclaw-gateway.vivo.com.cn/vivoclaw/ws"
DEFAULT_UPLOAD_URL = "https://vivoclaw-gateway.vivo.com.cn/vivoclaw/file/upload"
DEFAULT_AGENT_ID = ""
HEARTBEAT_INTERVAL_SECONDS = 10.0
PROACTIVE_BUFFER_SECONDS = 0.3
APPROVAL_TIMEOUT_SECONDS = 2 * 60 * 60
RECONNECT_BACKOFF_SECONDS = (2.0, 5.0, 10.0, 30.0, 60.0)
MAX_WS_FRAME_BYTES = 7000
MAX_PENDING_RAW_FRAMES = 100
MAX_MEDIA_DOWNLOAD_BYTES = 50_000_000
MAX_MEDIA_UPLOAD_BYTES = 50_000_000
HTTP_TIMEOUT_SECONDS = 60
SEC_HEADER_NAME = "X-VIVOCLAW-GATEWAY-SEC"
SEC_HEADER_VER_NAME = "X-VIVOCLAW-GATEWAY-SEC-VER"
SEC_HEADER_KID_NAME = "X-VIVOCLAW-GATEWAY-KID"
SEC_HEADER_VER = "1"
SEC_HEADER_KID = "1"
XIAOV_SEC_PUBLIC_KEY_B64 = (
    "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA0yF3Nubu0hrzAOo/"
    "SyXwM/Yoax2stkunQ0FK3HzrruWckaUGsVySinG44yirlMAusfBkrtLn88G72"
    "G87t8q+rqA3T8jmaTZ0Kfc1rTzrqV142TsW4ewFFqgbvXLcGmni7FUw579SA"
    "sjPXy3x5Ie0U5lFBlibrMBqQV9LAZhYmHvHane5V+h0GdTB3GRTl/7RCSOJb"
    "1odqusckk+jRzCecYn9ump2/u4UA9AsvZewcMz6AmlTp9kgF31SKSX60jjOy"
    "Mnu8jTXHL213zZZa99yWjY4ItHWIyGF7hec/ukpn8Gw641qgeLsNUT/WtEg9"
    "jgvP63xeJqZNSB2oMY3E0vFkQIDAQAB"
)
_PLACEHOLDER_RE = re.compile(r"^\$\{([A-Za-z_][A-Za-z0-9_]*)\}$")
_VIVOFILE_TAG_RE = re.compile(r"<vivofile>(.*?)</vivofile>", re.S)
_CRON_RESPONSE_TITLE_RE = re.compile(r"^\s*Cronjob Response:\s*(.+?)\s*$", re.M)
_PUBLIC_KEY = None
_ACTIVE_ADAPTER = None


def _now_ms() -> int:
    return int(time.time() * 1000)


def _is_placeholder(value: Any) -> bool:
    return isinstance(value, str) and bool(_PLACEHOLDER_RE.match(value.strip()))


def _resolve_placeholder(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    raw = value.strip()
    match = _PLACEHOLDER_RE.match(raw)
    if not match:
        return raw
    return os.getenv(match.group(1), "").strip()


def _first_nonempty(*values: Any) -> str:
    for value in values:
        if value is None:
            continue
        resolved = _resolve_placeholder(value)
        if resolved:
            return resolved
    return ""


def _truthy(value: Any, default: bool = False) -> bool:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _read_json(path: str) -> dict:
    if not path:
        return {}
    try:
        p = Path(path).expanduser()
        if not p.exists():
            return {}
        with p.open("r", encoding="utf-8") as f:
            data = json.load(f) or {}
        return data if isinstance(data, dict) else {}
    except Exception as exc:
        logger.debug("XiaoV: failed to read JSON config %s: %s", path, exc)
        return {}


def _mask(value: str) -> str:
    if not value:
        return "<missing>"
    if len(value) <= 8:
        return "<set>"
    return f"{value[:4]}...{value[-4:]}(len={len(value)})"


def _default_device_name() -> str:
    return socket.gethostname() or "Hermes"


def _normalise_runtime_config(data: dict[str, Any]) -> dict[str, str]:
    payload = data.get("payload") if isinstance(data.get("payload"), dict) else data
    config: dict[str, str] = {}
    field_map = {
        "agentId": "agentId",
        "instanceId": "instanceId",
        "deviceid": "deviceid",
        "deviceId": "deviceId",
        "deviceName": "deviceName",
        "wsUrl": "wsUrl",
        "uploadUrl": "uploadUrl",
        "openid": "openid",
    }
    for source_key, target_key in field_map.items():
        value = payload.get(source_key)
        if value is not None and str(value).strip():
            config[target_key] = str(value).strip()
    return config


def _parse_json_object_from_line(line: str) -> dict[str, Any]:
    start = line.find("{")
    end = line.rfind("}")
    if start < 0 or end <= start:
        return {}
    try:
        data = json.loads(line[start : end + 1])
    except json.JSONDecodeError:
        return {}
    return data if isinstance(data, dict) else {}


def _load_latest_vclaw_runtime_config(log_dir: str) -> dict[str, str]:
    if not log_dir:
        return {}
    try:
        base = Path(log_dir).expanduser()
        if not base.exists():
            return {}
        log_files = sorted(
            base.glob("openclaw-*.log"),
            key=lambda path: path.stat().st_mtime,
            reverse=True,
        )
    except Exception as exc:
        logger.debug("XiaoV: failed to list VClaw logs %s: %s", log_dir, exc)
        return {}

    markers = ("Config before register:", "[XiaoV WS] Config:", "Register message sent:")
    for path in log_files[:5]:
        try:
            size = path.stat().st_size
            with path.open("rb") as f:
                f.seek(max(0, size - 2_000_000))
                text = f.read().decode("utf-8", errors="replace")
        except Exception as exc:
            logger.debug("XiaoV: failed to read VClaw log %s: %s", path, exc)
            continue

        for line in reversed(text.splitlines()):
            if not any(marker in line for marker in markers):
                continue
            config = _normalise_runtime_config(_parse_json_object_from_line(line))
            if config:
                logger.info(
                    "XiaoV: using VClaw runtime config from %s agent_id=%s instance_id=%s device_name=%s",
                    path.name,
                    _mask(config.get("agentId", "")),
                    _mask(config.get("instanceId") or config.get("deviceid") or config.get("deviceId") or ""),
                    config.get("deviceName", "<missing>"),
                )
                return config
    return {}


@dataclass
class XiaoVSettings:
    ws_url: str = DEFAULT_WS_URL
    token: str = ""
    openid: str = ""
    agent_id: str = ""
    device_id: str = ""
    device_name: str = field(default_factory=_default_device_name)
    upload_url: str = DEFAULT_UPLOAD_URL
    vclaw_config_path: str = DEFAULT_VCLAW_CONFIG_PATH
    vclaw_settings_path: str = DEFAULT_VCLAW_SETTINGS_PATH
    vclaw_device_identity_path: str = DEFAULT_VCLAW_DEVICE_IDENTITY_PATH
    openclaw_device_identity_path: str = DEFAULT_OPENCLAW_DEVICE_IDENTITY_PATH
    openclaw_paired_devices_path: str = DEFAULT_OPENCLAW_PAIRED_DEVICES_PATH
    vclaw_log_dir: str = DEFAULT_VCLAW_LOG_DIR
    skip_cert_verify: bool = False
    debug: bool = False


def _extra(config: Any) -> dict:
    return getattr(config, "extra", {}) or {}


def _load_settings(config: Any = None) -> XiaoVSettings:
    extra = _extra(config)
    vclaw_config_path = _first_nonempty(
        extra.get("vclaw_config_path"),
        os.getenv("XIAOV_VCLAW_CONFIG_PATH"),
        DEFAULT_VCLAW_CONFIG_PATH,
    )
    vclaw_settings_path = _first_nonempty(
        extra.get("vclaw_settings_path"),
        os.getenv("XIAOV_VCLAW_SETTINGS_PATH"),
        DEFAULT_VCLAW_SETTINGS_PATH,
    )
    vclaw_device_identity_path = _first_nonempty(
        extra.get("vclaw_device_identity_path"),
        os.getenv("XIAOV_VCLAW_DEVICE_IDENTITY_PATH"),
        DEFAULT_VCLAW_DEVICE_IDENTITY_PATH,
    )
    openclaw_device_identity_path = _first_nonempty(
        extra.get("openclaw_device_identity_path"),
        os.getenv("XIAOV_OPENCLAW_DEVICE_IDENTITY_PATH"),
        DEFAULT_OPENCLAW_DEVICE_IDENTITY_PATH,
    )
    openclaw_paired_devices_path = _first_nonempty(
        extra.get("openclaw_paired_devices_path"),
        os.getenv("XIAOV_OPENCLAW_PAIRED_DEVICES_PATH"),
        DEFAULT_OPENCLAW_PAIRED_DEVICES_PATH,
    )
    vclaw_log_dir = _first_nonempty(
        extra.get("vclaw_log_dir"),
        os.getenv("XIAOV_VCLAW_LOG_DIR"),
        DEFAULT_VCLAW_LOG_DIR,
    )

    vclaw_config = _read_json(vclaw_config_path)
    vclaw_settings = _read_json(vclaw_settings_path)
    vclaw_device_identity = _read_json(vclaw_device_identity_path)
    openclaw_device_identity = _read_json(openclaw_device_identity_path)
    openclaw_paired_devices = _read_json(openclaw_paired_devices_path)
    runtime_config = _load_latest_vclaw_runtime_config(vclaw_log_dir)
    channel = (
        vclaw_config.get("channels", {}).get("xiaov", {})
        if isinstance(vclaw_config.get("channels"), dict)
        else {}
    )
    if not isinstance(channel, dict):
        channel = {}
    vivo_user_info = vclaw_settings.get("vivoUserInfo", {})
    if not isinstance(vivo_user_info, dict):
        vivo_user_info = {}
    vivo_user = vivo_user_info.get("user", {})
    if not isinstance(vivo_user, dict):
        vivo_user = {}
    paired_device_id = ""
    paired_display_name = ""
    if isinstance(openclaw_paired_devices, dict) and openclaw_paired_devices:
        first_device = next(
            (value for value in openclaw_paired_devices.values() if isinstance(value, dict)),
            {},
        )
        paired_device_id = str(first_device.get("deviceId") or "")
        paired_display_name = str(first_device.get("displayName") or "")

    def env_or_extra(name: str, env_name: str, *fallbacks: Any) -> str:
        return _first_nonempty(extra.get(name), os.getenv(env_name), *fallbacks)

    ws_url = env_or_extra(
        "ws_url",
        "XIAOV_WS_URL",
        channel.get("wsUrl"),
        runtime_config.get("wsUrl"),
        DEFAULT_WS_URL,
    )
    token = env_or_extra(
        "token",
        "XIAOV_TOKEN",
        channel.get("token"),
        vivo_user_info.get("token"),
        vivo_user.get("token"),
    )
    openid = env_or_extra(
        "openid",
        "XIAOV_OPENID",
        channel.get("openid"),
        runtime_config.get("openid"),
        vivo_user_info.get("openId"),
        vivo_user.get("openId"),
    )
    agent_id = env_or_extra(
        "agent_id",
        "XIAOV_AGENT_ID",
        channel.get("agentId"),
        runtime_config.get("agentId"),
        DEFAULT_AGENT_ID,
    )
    device_id = env_or_extra(
        "device_id",
        "XIAOV_DEVICE_ID",
        channel.get("deviceid"),
        channel.get("deviceId"),
        runtime_config.get("instanceId"),
        runtime_config.get("deviceid"),
        runtime_config.get("deviceId"),
        vclaw_device_identity.get("deviceId"),
        paired_device_id,
        openclaw_device_identity.get("deviceId"),
    )
    device_name = env_or_extra(
        "device_name",
        "XIAOV_DEVICE_NAME",
        channel.get("deviceName"),
        runtime_config.get("deviceName"),
        paired_display_name,
        _default_device_name(),
    )
    upload_url = env_or_extra(
        "upload_url",
        "XIAOV_UPLOAD_URL",
        channel.get("uploadUrl"),
        runtime_config.get("uploadUrl"),
        DEFAULT_UPLOAD_URL,
    )

    skip_cert_raw = _first_nonempty(
        extra.get("skip_cert_verify"),
        os.getenv("XIAOV_SKIP_CERT_VERIFY"),
        channel.get("skipCertVerify"),
    )
    debug_raw = _first_nonempty(extra.get("debug"), os.getenv("XIAOV_DEBUG"), channel.get("debug"))

    return XiaoVSettings(
        ws_url=ws_url or DEFAULT_WS_URL,
        token=token,
        openid=openid,
        agent_id=agent_id,
        device_id=device_id,
        device_name=device_name or _default_device_name(),
        upload_url=upload_url or DEFAULT_UPLOAD_URL,
        vclaw_config_path=vclaw_config_path,
        vclaw_settings_path=vclaw_settings_path,
        vclaw_device_identity_path=vclaw_device_identity_path,
        openclaw_device_identity_path=openclaw_device_identity_path,
        openclaw_paired_devices_path=openclaw_paired_devices_path,
        vclaw_log_dir=vclaw_log_dir,
        skip_cert_verify=_truthy(skip_cert_raw, default=False),
        debug=_truthy(debug_raw, default=False),
    )


def _public_key():
    global _PUBLIC_KEY
    if _PUBLIC_KEY is None:
        der = base64.b64decode(XIAOV_SEC_PUBLIC_KEY_B64)
        _PUBLIC_KEY = serialization.load_der_public_key(der)
    return _PUBLIC_KEY


def _build_sec_headers(openid: str, token: str) -> dict[str, str]:
    if not CRYPTOGRAPHY_AVAILABLE:
        raise RuntimeError("cryptography is required for XiaoV secure headers")

    payload = {
        "openid": openid or "",
        "token": token or "",
        "ts": _now_ms(),
        "nonce": os.urandom(16).hex(),
    }
    plain = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    aes_key = os.urandom(16)
    iv = os.urandom(12)
    ct = AESGCM(aes_key).encrypt(iv, plain, None)
    ek = _public_key().encrypt(
        aes_key,
        padding.OAEP(
            mgf=padding.MGF1(algorithm=hashes.SHA1()),
            algorithm=hashes.SHA256(),
            label=None,
        ),
    )
    envelope = {
        "ek": base64.b64encode(ek).decode("ascii"),
        "iv": base64.b64encode(iv).decode("ascii"),
        "ct": base64.b64encode(ct).decode("ascii"),
    }
    sec = base64.b64encode(
        json.dumps(envelope, separators=(",", ":")).encode("utf-8")
    ).decode("ascii")
    return {
        SEC_HEADER_NAME: sec,
        SEC_HEADER_VER_NAME: SEC_HEADER_VER,
        SEC_HEADER_KID_NAME: SEC_HEADER_KID,
    }


def _ssl_context(skip_cert_verify: bool):
    return ssl._create_unverified_context() if skip_cert_verify else None


def _guess_mime_type(name_or_url: str, fallback: str = "application/octet-stream") -> str:
    guessed, _ = mimetypes.guess_type(name_or_url or "")
    return guessed or fallback


def _safe_filename(name: str, fallback: str = "file") -> str:
    cleaned = re.sub(r"[\\/\x00-\x1f]", "_", str(name or "").strip())
    cleaned = cleaned.strip(". ")
    return cleaned[:240] or fallback


def _filename_from_content_disposition(value: str | None) -> str:
    if not value:
        return ""
    match = re.search(r"filename\*\s*=\s*UTF-8''([^;\s]+)", value, re.I)
    if match:
        try:
            return urllib.parse.unquote(match.group(1))
        except Exception:
            pass
    match = re.search(r'filename\s*=\s*"([^"]+)"', value, re.I)
    if match:
        return match.group(1)
    match = re.search(r"filename\s*=\s*([^;\s]+)", value, re.I)
    return match.group(1).strip() if match else ""


def _filename_from_signature_url(uri: str) -> str:
    try:
        parsed = urllib.parse.urlparse(uri)
        qs = urllib.parse.parse_qs(parsed.query)
        signature = (qs.get("signature") or [""])[0]
        base64_part = signature.split(".", 1)[0]
        if not base64_part:
            return ""
        padded = base64_part + ("=" * (-len(base64_part) % 4))
        decoded = base64.b64decode(padded).decode("utf-8", errors="replace")
        pieces = decoded.split("|")
        if pieces:
            candidate = pieces[-1].strip()
            if candidate and "/" not in candidate and len(candidate) < 256:
                return candidate
        if len(pieces) >= 2:
            return Path(pieces[1]).name
    except Exception:
        return ""
    return ""


def _filename_from_url(uri: str, fallback: str = "file") -> str:
    sig_name = _filename_from_signature_url(uri)
    if sig_name:
        return _safe_filename(sig_name, fallback)
    try:
        path_name = Path(urllib.parse.unquote(urllib.parse.urlparse(uri).path)).name
        return _safe_filename(path_name, fallback)
    except Exception:
        return fallback


def _normalise_media_source(source: str) -> str:
    raw = str(source or "").strip()
    if raw.startswith("file://"):
        return urllib.parse.unquote(urllib.parse.urlparse(raw).path)
    try:
        return urllib.parse.unquote(raw)
    except Exception:
        return raw


def _default_kind_for_mime(mime_type: str, part_kind: str = "") -> str:
    mime = (mime_type or "").lower()
    kind = (part_kind or "").lower()
    if kind in {"image", "video", "audio", "voice", "document"}:
        return "audio" if kind == "voice" else kind
    if mime.startswith("image/"):
        return "image"
    if mime.startswith("video/"):
        return "video"
    if mime.startswith("audio/"):
        return "audio"
    return "document"


def _truncate_text(value: str, max_len: int) -> str:
    text = str(value or "")
    if max_len <= 0 or len(text) <= max_len:
        return text
    return text[: max(0, max_len - 3)] + "..."


def _default_hermes_home() -> Path:
    return Path(os.getenv("HERMES_HOME") or Path.home() / ".hermes")


def _cron_jobs_files() -> list[Path]:
    root = _default_hermes_home()
    files = [root / "cron" / "jobs.json"]
    try:
        active = (root / "active_profile").read_text(encoding="utf-8").strip()
    except Exception:
        active = ""
    if active:
        files.append(root / "profiles" / active / "cron" / "jobs.json")
    files.append(root / "profiles" / "default" / "cron" / "jobs.json")
    seen: set[str] = set()
    unique: list[Path] = []
    for path in files:
        key = str(path)
        if key not in seen:
            seen.add(key)
            unique.append(path)
    return unique


def _load_cron_job(job_id: str) -> Optional[dict[str, Any]]:
    wanted = str(job_id or "").strip()
    if not wanted:
        return None
    for path in _cron_jobs_files():
        try:
            if not path.exists():
                continue
            data = json.loads(path.read_text(encoding="utf-8"))
            jobs = data.get("jobs") if isinstance(data, dict) else data
            if not isinstance(jobs, list):
                continue
            for job in jobs:
                if isinstance(job, dict) and str(job.get("id") or "") == wanted:
                    return job
        except Exception:
            logger.debug("XiaoV: failed to load cron job metadata from %s", path, exc_info=True)
    return None


def _cron_envelope_from_metadata(metadata: Optional[dict[str, Any]], text: str = "") -> dict[str, Any]:
    if not isinstance(metadata, dict):
        metadata = {}

    cron_obj = metadata.get("cronJob") or metadata.get("cron_job")
    title = ""
    prompt = ""
    if isinstance(cron_obj, dict):
        title = str(cron_obj.get("title") or cron_obj.get("jobName") or cron_obj.get("name") or "")
        prompt = str(cron_obj.get("prompt") or cron_obj.get("body") or "")

    if not title:
        title = str(metadata.get("cron_title") or metadata.get("job_name") or metadata.get("jobName") or "")
    if not prompt:
        prompt = str(metadata.get("cron_prompt") or metadata.get("prompt") or "")

    job_id = str(metadata.get("job_id") or metadata.get("cron_job_id") or metadata.get("jobId") or "")
    if job_id and (not title or not prompt):
        job = _load_cron_job(job_id)
        if job:
            title = title or str(job.get("name") or job.get("prompt") or job_id)
            prompt = prompt or str(job.get("prompt") or "")

    if not title and text:
        match = _CRON_RESPONSE_TITLE_RE.search(text)
        if match:
            title = match.group(1).strip()
            prompt = prompt or text

    title = title.strip()
    if not title:
        return {}
    return {"cronJob": {"title": title, "prompt": prompt}}


def _metadata_has_cron_envelope(metadata: Optional[dict[str, Any]]) -> bool:
    return bool(_cron_envelope_from_metadata(metadata))


def _tool_filename(value: Any) -> str:
    text = str(value or "")
    return text.rsplit("/", 1)[-1] if "/" in text else text


def _human_readable_tool_call(tool_name: str, args: dict[str, Any], verbose: bool = True) -> str:
    name = str(tool_name or "")
    params = args if isinstance(args, dict) else {}

    def detail(short: str, target: Any = "") -> str:
        if not verbose or not target:
            return short
        return f'{short} "{_truncate_text(str(target), 80)}"'

    action = str(params.get("action") or "")
    if name in {"web_search", "x_search", "search_web", "web", "search"}:
        return detail("搜索了", params.get("query") or params.get("q") or params.get("search_query"))
    if name in {"web_fetch", "fetch_url", "open_url", "http_get"}:
        return detail("抓取了", params.get("url"))
    if name in {"terminal", "exec", "bash", "shell", "run_shell_command", "exec_command", "execute_command"}:
        return detail("执行了", params.get("command") or params.get("cmd"))
    if name in {"read", "read_file", "file_read", "open_file"}:
        return detail("读取了", _tool_filename(params.get("path") or params.get("file_path") or params.get("file")))
    if name in {"write", "write_file", "file_write", "create_file"}:
        return detail("写入了", _tool_filename(params.get("path") or params.get("file_path") or params.get("file")))
    if name in {"edit", "edit_file", "apply_patch", "patch_file"}:
        return detail("编辑了", _tool_filename(params.get("path") or params.get("file_path") or params.get("file")))
    if name in {"list_files", "ls", "glob"}:
        return detail("查看目录", params.get("path") or params.get("pattern"))
    if name in {"search_files", "grep", "ripgrep", "rg"}:
        return detail("搜索文件", params.get("query") or params.get("pattern"))
    if name in {"browser", "browser_tool", "playwright"}:
        if action in {"open", "navigate"}:
            return detail("浏览了", params.get("targetUrl") or params.get("url"))
        if action in {"screenshot", "capture"}:
            return "截取网页"
        if action:
            return f"浏览器操作: {action}"
        return "操作浏览器"
    if name in {"computer_use", "computer"}:
        return "操作电脑"
    if name in {"python", "execute_code", "code"}:
        return "执行代码"
    if name in {"image", "vision", "analyze_image"}:
        return "分析图片"
    if name in {"image_generate", "generate_image", "imagegen"}:
        return detail("生成图片", params.get("prompt"))
    if name in {"send_message", "message"}:
        return "发送消息"
    if name in {"delegate_task", "delegate"}:
        return detail("委托子任务", params.get("goal") or params.get("task"))
    if name in {"todo", "todo_write"}:
        return "更新待办"
    if name.startswith("memory"):
        return detail("查询记忆", params.get("query"))
    return f"执行了 {name}"


def _download_url_bytes(uri: str, settings: XiaoVSettings) -> tuple[bytes, str, str]:
    headers = _build_sec_headers(settings.openid, settings.token)
    request = urllib.request.Request(uri, headers=headers, method="GET")
    with urllib.request.urlopen(  # nosec - uri comes from authenticated upstream.
        request,
        timeout=HTTP_TIMEOUT_SECONDS,
        context=_ssl_context(settings.skip_cert_verify),
    ) as response:
        status = getattr(response, "status", 200)
        if status != 200:
            raise RuntimeError(f"download failed with HTTP {status}")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = response.read(1024 * 64)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_MEDIA_DOWNLOAD_BYTES:
                raise RuntimeError("download exceeds XiaoV media size limit")
            chunks.append(chunk)
        mime_type = response.headers.get("content-type") or ""
        cd_name = _filename_from_content_disposition(response.headers.get("content-disposition"))
        return b"".join(chunks), mime_type, cd_name


def _multipart_file_body(field: str, file_name: str, mime_type: str, data: bytes) -> tuple[bytes, str]:
    boundary = f"----HermesXiaoV{uuid.uuid4().hex}"
    safe_name = file_name.replace('"', "_")
    head = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{field}"; filename="{safe_name}"\r\n'
        f"Content-Type: {mime_type or 'application/octet-stream'}\r\n\r\n"
    ).encode("utf-8")
    tail = f"\r\n--{boundary}--\r\n".encode("utf-8")
    return head + data + tail, boundary


def _upload_file_bytes(data: bytes, file_name: str, mime_type: str, settings: XiaoVSettings) -> str:
    if not settings.upload_url:
        raise RuntimeError("XiaoV upload URL is not configured")
    if len(data) > MAX_MEDIA_UPLOAD_BYTES:
        raise RuntimeError("upload exceeds XiaoV media size limit")

    body, boundary = _multipart_file_body("file", file_name, mime_type, data)
    headers = {
        "Content-Type": f"multipart/form-data; boundary={boundary}",
        "Content-Length": str(len(body)),
        **_build_sec_headers(settings.openid, settings.token),
    }
    request = urllib.request.Request(settings.upload_url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(  # nosec - configured vivo upload endpoint.
            request,
            timeout=HTTP_TIMEOUT_SECONDS,
            context=_ssl_context(settings.skip_cert_verify),
        ) as response:
            raw = response.read().decode("utf-8", errors="replace")
            status = getattr(response, "status", 200)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"upload failed with HTTP {exc.code}: {raw[:200]}") from exc

    if status not in {200, 201}:
        raise RuntimeError(f"upload failed with HTTP {status}: {raw[:200]}")
    payload = json.loads(raw or "{}")
    if payload.get("code") != 0:
        raise RuntimeError(str(payload.get("msg") or payload.get("message") or payload))
    uploaded = payload.get("data", {}).get("url") if isinstance(payload.get("data"), dict) else ""
    if not uploaded:
        raise RuntimeError("upload response did not include data.url")
    return str(uploaded)


def _make_url_content(
    url: str,
    *,
    name: str = "",
    mime_type: str = "",
    size_bytes: int = 0,
    size_kb: float | None = None,
    width: int | None = None,
    height: int | None = None,
) -> dict[str, Any]:
    item: dict[str, Any] = {"type": "url", "content": url}
    if name:
        item["name"] = _safe_filename(name)
    if mime_type:
        item["mimeType"] = mime_type
    if size_bytes:
        item["size"] = round(size_bytes / 1024, 2)
    elif size_kb:
        item["size"] = size_kb
    if width:
        item["width"] = int(width)
    if height:
        item["height"] = int(height)
    return item


def _image_dimensions(data: bytes, mime_type: str = "", name: str = "") -> tuple[int | None, int | None]:
    kind = (mime_type or _guess_mime_type(name or "") or "").lower()
    try:
        if kind == "image/png" or data.startswith(b"\x89PNG\r\n\x1a\n"):
            if len(data) >= 24:
                return int.from_bytes(data[16:20], "big"), int.from_bytes(data[20:24], "big")
        if kind == "image/gif" or data.startswith((b"GIF87a", b"GIF89a")):
            if len(data) >= 10:
                return int.from_bytes(data[6:8], "little"), int.from_bytes(data[8:10], "little")
        if kind == "image/webp" or data.startswith(b"RIFF") and data[8:12] == b"WEBP":
            if data[12:16] == b"VP8X" and len(data) >= 30:
                width = 1 + int.from_bytes(data[24:27], "little")
                height = 1 + int.from_bytes(data[27:30], "little")
                return width, height
            if data[12:16] == b"VP8 " and len(data) >= 30:
                return int.from_bytes(data[26:28], "little") & 0x3FFF, int.from_bytes(data[28:30], "little") & 0x3FFF
        if kind in {"image/jpeg", "image/jpg"} or data.startswith(b"\xff\xd8"):
            i = 2
            while i + 9 < len(data):
                if data[i] != 0xFF:
                    i += 1
                    continue
                marker = data[i + 1]
                i += 2
                if marker in {0xD8, 0xD9}:
                    continue
                if i + 2 > len(data):
                    break
                length = int.from_bytes(data[i : i + 2], "big")
                if length < 2 or i + length > len(data):
                    break
                if marker in {0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF}:
                    return int.from_bytes(data[i + 5 : i + 7], "big"), int.from_bytes(data[i + 3 : i + 5], "big")
                i += length
    except Exception:
        return None, None
    return None, None


def _normalise_filename_for_match(value: str) -> str:
    return (
        str(value or "")
        .replace("\u201c", '"')
        .replace("\u201d", '"')
        .replace("\u201e", '"')
        .replace("\u201f", '"')
        .replace("\u2033", '"')
        .replace("\u2036", '"')
        .replace("\uff02", '"')
        .replace("\u2018", "'")
        .replace("\u2019", "'")
        .replace("\u201a", "'")
        .replace("\u201b", "'")
        .replace("\u2032", "'")
        .replace("\u2035", "'")
        .replace("\uff07", "'")
        .replace(" ", "")
    )


def _resolve_existing_media_path(source: str) -> Path:
    path = Path(_normalise_media_source(source)).expanduser()
    if path.exists() and path.is_file():
        return path
    parent = path.parent
    if parent.exists():
        wanted = _normalise_filename_for_match(path.name)
        for child in parent.iterdir():
            if _normalise_filename_for_match(child.name) == wanted and child.is_file():
                return child
    return path


def _parse_vivofile_meta(tag_content: str) -> dict[str, Any]:
    segments = [seg.strip() for seg in str(tag_content or "").split("|") if seg.strip()]
    meta: dict[str, Any] = {"url": segments[0] if segments else str(tag_content or "").strip()}
    for seg in segments[1:]:
        key, sep, value = seg.partition(":")
        if not sep:
            continue
        key = key.strip().lower()
        value = value.strip()
        if not value:
            continue
        if key == "mimetype":
            meta["mimeType"] = value.split()[0]
        elif key == "name":
            meta["name"] = value
        elif key == "size":
            match = re.match(r"^(\d+(?:\.\d+)?)\s*kb$", value, re.I)
            if match:
                meta["size"] = float(match.group(1))
        elif key in {"width", "height"}:
            match = re.match(r"^\d+", value)
            if match:
                meta[key] = int(match.group(0))
    return meta


def _parse_vivofile_tags(text: str) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    last = 0
    for match in _VIVOFILE_TAG_RE.finditer(str(text or "")):
        before = text[last : match.start()]
        if before:
            results.append({"type": "text", "content": before})
        meta = _parse_vivofile_meta(match.group(1))
        results.append(
            _make_url_content(
                str(meta.get("url") or ""),
                name=str(meta.get("name") or ""),
                mime_type=str(meta.get("mimeType") or ""),
                size_kb=meta.get("size"),
                width=meta.get("width"),
                height=meta.get("height"),
            )
        )
        last = match.end()
    after = text[last:]
    if after:
        results.append({"type": "text", "content": after})
    return results or ([{"type": "text", "content": text}] if text else [])


def check_requirements() -> bool:
    return WEBSOCKETS_AVAILABLE and CRYPTOGRAPHY_AVAILABLE


def validate_config(config) -> bool:
    settings = _load_settings(config)
    return bool(settings.ws_url and settings.token and settings.openid)


def is_connected(config) -> bool:
    if not validate_config(config):
        return False
    active = _ACTIVE_ADAPTER
    if active is None:
        return False
    try:
        return bool(active._ws_ready() and active._registered_event.is_set())
    except Exception:
        return False


def _env_enablement() -> dict | None:
    settings = _load_settings()
    if not settings.token or not settings.openid:
        return None
    return _settings_to_extra(settings)


def _apply_yaml_config(yaml_cfg: dict, platform_cfg: dict) -> dict | None:
    del yaml_cfg
    extra = platform_cfg.get("extra", {}) if isinstance(platform_cfg, dict) else {}
    if not isinstance(extra, dict):
        extra = {}
    settings = _load_settings(type("_Cfg", (), {"extra": extra})())
    return _settings_to_extra(settings)


def _settings_to_extra(settings: XiaoVSettings) -> dict:
    return {
        "ws_url": settings.ws_url,
        "token": settings.token,
        "openid": settings.openid,
        "agent_id": settings.agent_id,
        "device_id": settings.device_id,
        "device_name": settings.device_name,
        "upload_url": settings.upload_url,
        "vclaw_config_path": settings.vclaw_config_path,
        "vclaw_settings_path": settings.vclaw_settings_path,
        "vclaw_device_identity_path": settings.vclaw_device_identity_path,
        "openclaw_device_identity_path": settings.openclaw_device_identity_path,
        "openclaw_paired_devices_path": settings.openclaw_paired_devices_path,
        "vclaw_log_dir": settings.vclaw_log_dir,
        "skip_cert_verify": settings.skip_cert_verify,
        "debug": settings.debug,
    }


class XiaoVAdapter(BasePlatformAdapter):
    MAX_MESSAGE_LENGTH = 50000
    splits_long_messages = True
    # XiaoV supports A2A artifact updates for progress, but not Hermes' normal
    # edit-based token streaming contract. Keep streaming disabled while still
    # overriding edit_message so Hermes tool-progress is not dropped.
    SUPPORTS_MESSAGE_EDITING = False

    @property
    def authorization_is_upstream(self) -> bool:
        return True

    @property
    def name(self) -> str:
        return "vivo XiaoV"

    def __init__(self, config: PlatformConfig):
        super().__init__(config=config, platform=Platform("xiaov"))
        self.settings = _load_settings(config)
        self._ws = None
        self._reader_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._reconnect_task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()
        self._registered_event = asyncio.Event()
        self._conn_id = ""
        self._session_tasks: dict[str, str] = {}
        self._task_traces: dict[str, str] = {}
        self._clarify_sessions: dict[str, str] = {}
        self._approval_sessions: dict[str, str] = {}
        self._approval_expiry_tasks: dict[str, asyncio.Task] = {}
        self._progress_messages: dict[str, dict[str, str]] = {}
        self._pending_raw_frames = deque(maxlen=MAX_PENDING_RAW_FRAMES)
        self._proactive_buffers: dict[str, dict[str, Any]] = {}
        self._proactive_flush_tasks: dict[str, asyncio.Task] = {}

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        global _ACTIVE_ADAPTER
        del is_reconnect
        if not check_requirements():
            self._set_fatal_error(
                "requirements_missing",
                "XiaoV requires websockets and cryptography",
                retryable=False,
            )
            return False
        if not self.settings.token or not self.settings.openid:
            self._set_fatal_error(
                "config_missing",
                "XiaoV token/openid missing; point vclaw_config_path at VClaw config or set XIAOV_TOKEN/XIAOV_OPENID",
                retryable=False,
            )
            return False

        self._stop_event.clear()
        try:
            await self._open_socket()
        except Exception as exc:
            logger.error("[%s] Failed to connect: %s", self.name, exc)
            self._set_fatal_error("connect_failed", str(exc), retryable=True)
            self._reconnect_task = asyncio.create_task(self._reconnect_loop())
            return False

        self._mark_connected()
        _ACTIVE_ADAPTER = self
        logger.info(
            "[%s] Connected ws=%s openid=%s agent_id=%s device_id=%s device_name=%s",
            self.name,
            self.settings.ws_url,
            _mask(self.settings.openid),
            _mask(self.settings.agent_id),
            _mask(self.settings.device_id),
            self.settings.device_name,
        )
        if not self.settings.agent_id:
            logger.warning("[%s] agent_id is empty; set XIAOV_AGENT_ID if vivo does not route messages", self.name)
        if not self.settings.device_id:
            logger.warning("[%s] device_id is empty; set XIAOV_DEVICE_ID if vivo rejects registration", self.name)
        return True

    async def disconnect(self) -> None:
        global _ACTIVE_ADAPTER
        self._stop_event.set()
        for task in list(self._proactive_flush_tasks.values()):
            if task and not task.done():
                task.cancel()
        self._proactive_flush_tasks.clear()
        self._proactive_buffers.clear()
        for task in list(self._approval_expiry_tasks.values()):
            if task and not task.done():
                task.cancel()
        self._approval_expiry_tasks.clear()
        for task in (self._heartbeat_task, self._reader_task, self._reconnect_task):
            if task and not task.done():
                task.cancel()
        await asyncio.gather(
            *(t for t in (self._heartbeat_task, self._reader_task, self._reconnect_task) if t),
            return_exceptions=True,
        )
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
        self._ws = None
        self._mark_disconnected()
        if _ACTIVE_ADAPTER is self:
            _ACTIVE_ADAPTER = None

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        del reply_to
        metadata = metadata or {}
        if self._ws is None and self._stop_event.is_set():
            return SendResult(success=False, error="XiaoV WebSocket is not connected", retryable=True)

        session_id = str(chat_id)
        task_id = (
            str(metadata.get("task_id"))
            if metadata.get("task_id")
            else self._session_tasks.get(session_id, "")
        )
        trace_id = str(metadata.get("trace_id") or self._task_traces.get(task_id, "") or "")
        message_id = f"msg_{_now_ms()}_{uuid.uuid4().hex[:8]}"

        try:
            if task_id:
                if metadata.get("non_conversational"):
                    self._progress_messages[message_id] = {
                        "session_id": session_id,
                        "task_id": task_id,
                        "trace_id": trace_id,
                    }
                    await self._send_status_update(
                        session_id=session_id,
                        task_id=task_id,
                        content=content,
                        state="working",
                        trace_id=trace_id,
                        message_id=message_id,
                    )
                    return SendResult(success=True, message_id=message_id)
                await self._send_agent_response_contents(
                    session_id=session_id,
                    task_id=task_id,
                    message_id=message_id,
                    contents=[{"type": "text", "content": content}] if content else [],
                    trace_id=trace_id,
                )
            else:
                if content:
                    await self._buffer_proactive_text(session_id, content, message_id, metadata=metadata)
                else:
                    await self._send_agent_message_contents(
                        session_id=session_id,
                        message_id=message_id,
                        contents=[],
                        metadata=metadata,
                    )
            return SendResult(success=True, message_id=message_id)
        except Exception as exc:
            logger.error("[%s] Failed to send response for session %s: %s", self.name, session_id, exc)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        del metadata
        task_id = self._session_tasks.get(str(chat_id), "")
        if not task_id:
            return
        try:
            await self._send_status_update(str(chat_id), task_id, "Task is running, please wait.")
        except Exception:
            logger.debug("[%s] Failed to send typing/status update", self.name, exc_info=True)

    async def send_or_update_status(
        self,
        chat_id: str,
        status_key: str,
        content: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        del metadata
        task_id = self._session_tasks.get(str(chat_id), "")
        if not task_id:
            return await self.send(chat_id=chat_id, content=content)
        try:
            await self._send_status_update(str(chat_id), task_id, content, state=str(status_key or "working"))
            return SendResult(success=True, message_id=f"status_{_now_ms()}_{uuid.uuid4().hex[:8]}")
        except Exception as exc:
            logger.debug("[%s] Failed to send status update: %s", self.name, exc, exc_info=True)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def edit_message(
        self,
        chat_id: str,
        message_id: str,
        content: str,
        *,
        finalize: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        del chat_id, finalize, metadata
        progress = self._progress_messages.get(str(message_id))
        if not progress:
            return SendResult(success=False, error="XiaoV progress message not found")
        try:
            await self._send_status_update(
                session_id=progress["session_id"],
                task_id=progress["task_id"],
                content=content,
                state="working",
                trace_id=progress.get("trace_id", ""),
                message_id=str(message_id),
            )
            return SendResult(success=True, message_id=str(message_id))
        except Exception as exc:
            logger.debug("[%s] Failed to edit progress message: %s", self.name, exc, exc_info=True)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def send_tool_progress_event(
        self,
        chat_id: str,
        event: dict[str, Any],
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        del reply_to
        metadata = metadata or {}
        if self._ws is None:
            return SendResult(success=False, error="XiaoV WebSocket is not connected", retryable=True)

        session_id = str(chat_id)
        task_id = (
            str(metadata.get("task_id"))
            if metadata.get("task_id")
            else self._session_tasks.get(session_id, "")
        )
        if not task_id:
            return SendResult(success=False, error="XiaoV task is not active for tool progress")

        trace_id = str(metadata.get("trace_id") or self._task_traces.get(task_id, "") or "")
        event_type = str(event.get("event_type") or "")
        tool_name = str(event.get("tool_name") or "tool")
        tool_call_id = str(event.get("tool_call_id") or f"hermes_{_now_ms()}_{uuid.uuid4().hex[:8]}")
        args = event.get("args") if isinstance(event.get("args"), dict) else {}
        message_id = f"status_{_now_ms()}_{uuid.uuid4().hex[:8]}"

        try:
            if event_type == "tool.completed":
                duration_seconds = event.get("duration") or 0
                try:
                    duration_ms = int(float(duration_seconds) * 1000)
                except Exception:
                    duration_ms = 0
                verb = _human_readable_tool_call(tool_name, args, verbose=False)
                readable = f"{verb} 失败" if event.get("is_error") else f"{verb} 完成"
                payload = {
                    "toolName": tool_name,
                    "toolCallId": tool_call_id,
                    "duration": duration_ms,
                    "readable": readable,
                }
                state = "skill-finish"
            else:
                readable = _human_readable_tool_call(tool_name, args, verbose=True)
                params = json.dumps(args, ensure_ascii=False, default=str, separators=(",", ":"))
                payload = {
                    "toolName": tool_name,
                    "toolCallId": tool_call_id,
                    "readable": readable,
                    "params": _truncate_text(params, 500),
                }
                state = "skill-start"

            await self._send_status_update(
                session_id=session_id,
                task_id=task_id,
                content=json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                state=state,
                trace_id=trace_id,
                message_id=message_id,
            )
            return SendResult(success=True, message_id=message_id)
        except Exception as exc:
            logger.debug("[%s] Failed to send tool progress event: %s", self.name, exc, exc_info=True)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        del reply_to
        return await self._send_media_source(
            chat_id=str(chat_id),
            media_source=image_url,
            caption=caption,
            metadata=metadata,
            default_mime="image/jpeg",
        )

    async def send_image_file(
        self,
        chat_id: str,
        image_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        del reply_to, kwargs
        return await self._send_media_source(
            chat_id=str(chat_id),
            media_source=image_path,
            caption=caption,
            metadata=metadata,
            default_mime="image/jpeg",
        )

    async def send_document(
        self,
        chat_id: str,
        file_path: str,
        caption: Optional[str] = None,
        file_name: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        del reply_to, kwargs
        return await self._send_media_source(
            chat_id=str(chat_id),
            media_source=file_path,
            caption=caption,
            metadata=metadata,
            file_name=file_name,
            default_mime="application/octet-stream",
        )

    async def send_voice(
        self,
        chat_id: str,
        audio_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        del reply_to, kwargs
        return await self._send_media_source(
            chat_id=str(chat_id),
            media_source=audio_path,
            caption=caption,
            metadata=metadata,
            default_mime="audio/mpeg",
        )

    async def send_video(
        self,
        chat_id: str,
        video_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        del reply_to, kwargs
        return await self._send_media_source(
            chat_id=str(chat_id),
            media_source=video_path,
            caption=caption,
            metadata=metadata,
            default_mime="video/mp4",
        )

    async def send_clarify(
        self,
        chat_id: str,
        question: str,
        choices: Optional[list],
        clarify_id: str,
        session_key: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        self._clarify_sessions[str(clarify_id)] = str(session_key or "")
        if choices:
            lines = ["Clarification needed:", str(question), ""]
            for i, choice in enumerate(choices, start=1):
                lines.append(f"{i}. {choice}")
            lines.append("")
            lines.append("Reply with the number, the option text, or your own answer.")
            try:
                from tools.clarify_gateway import mark_awaiting_text

                mark_awaiting_text(clarify_id)
            except Exception:
                logger.debug("[%s] Failed to mark clarify text fallback", self.name, exc_info=True)
        else:
            lines = ["Clarification needed:", str(question)]
        return await self.send(chat_id=chat_id, content="\n".join(lines), metadata=metadata)

    async def send_exec_approval(
        self,
        chat_id: str,
        command: str,
        session_key: str,
        description: str = "dangerous command",
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        metadata = metadata or {}
        command_text = str(command or "")
        notification = {
            "kind": "exec",
            "title": "",
            "toolName": "exec",
            "command": _truncate_text(command_text, 4000),
            "cwd": "",
            "description": str(description or "dangerous command"),
            "decisions": ["allow-once", "allow-always", "deny"],
        }
        return await self._send_approval_request(
            chat_id=chat_id,
            session_key=session_key,
            notification=notification,
            metadata=metadata,
        )

    async def send_plugin_approval(
        self,
        chat_id: str,
        session_key: str,
        title: str = "",
        description: str = "",
        tool_name: str = "",
        severity: str = "",
        metadata: Optional[Dict[str, Any]] = None,
        **kwargs,
    ) -> SendResult:
        metadata = metadata or {}
        request = kwargs.get("request") if isinstance(kwargs.get("request"), dict) else {}
        request_body = request.get("request") if isinstance(request.get("request"), dict) else request
        notification = {
            "id": kwargs.get("approval_id") or request.get("id") or metadata.get("approval_id") or "",
            "kind": "plugin",
            "title": str(title or request_body.get("title") or description or "Approval request"),
            "toolName": str(tool_name or request_body.get("toolName") or request_body.get("tool_name") or "plugin"),
            "command": _truncate_text(
                str(description or request_body.get("description") or request_body.get("command") or ""),
                4000,
            ),
            "cwd": "",
            "description": str(description or request_body.get("description") or ""),
            "severity": str(severity or request_body.get("severity") or ""),
            "decisions": request_body.get("decisions") or ["allow-once", "allow-always", "deny"],
        }
        expires_at_ms = kwargs.get("expires_at_ms") or request.get("expiresAtMs") or metadata.get("expiresAtMs")
        if expires_at_ms:
            notification["expiresAtMs"] = expires_at_ms
        return await self._send_approval_request(
            chat_id=chat_id,
            session_key=session_key,
            notification=notification,
            metadata=metadata,
        )

    async def _send_approval_request(
        self,
        *,
        chat_id: str,
        session_key: str,
        notification: dict[str, Any],
        metadata: Dict[str, Any],
    ) -> SendResult:
        session_id = str(chat_id)
        task_id = (
            str(metadata.get("task_id"))
            if metadata.get("task_id")
            else self._session_tasks.get(session_id, "")
        )
        if not task_id:
            return SendResult(success=False, error="XiaoV task is not active for approval", retryable=True)

        approval_id = str(notification.get("id") or f"approval_{_now_ms()}_{uuid.uuid4().hex[:8]}")
        prior_expiry_task = self._approval_expiry_tasks.pop(approval_id, None)
        if prior_expiry_task and not prior_expiry_task.done():
            prior_expiry_task.cancel()
        self._approval_sessions[approval_id] = str(session_key or "")
        expires_at_ms = notification.get("expiresAtMs") or (_now_ms() + APPROVAL_TIMEOUT_SECONDS * 1000)
        try:
            expires_at_ms = int(expires_at_ms)
        except Exception:
            expires_at_ms = _now_ms() + APPROVAL_TIMEOUT_SECONDS * 1000
        notification["id"] = approval_id
        notification["expiresAtMs"] = expires_at_ms
        if not notification.get("decisions"):
            notification["decisions"] = ["allow-once", "allow-always", "deny"]
        trace_id = str(metadata.get("trace_id") or self._task_traces.get(task_id, "") or "")
        try:
            await self._send_status_update(
                session_id=session_id,
                task_id=task_id,
                content=json.dumps(notification, ensure_ascii=False, separators=(",", ":")),
                state="approval-requested",
                trace_id=trace_id,
                message_id=f"approval_{_now_ms()}_{uuid.uuid4().hex[:8]}",
            )
            self._approval_expiry_tasks[approval_id] = asyncio.create_task(
                self._expire_approval_later(
                    approval_id=approval_id,
                    session_id=session_id,
                    task_id=task_id,
                    trace_id=trace_id,
                    expires_at_ms=expires_at_ms,
                )
            )
            return SendResult(success=True, message_id=approval_id)
        except Exception as exc:
            self._approval_sessions.pop(approval_id, None)
            expiry_task = self._approval_expiry_tasks.pop(approval_id, None)
            if expiry_task and not expiry_task.done():
                expiry_task.cancel()
            logger.debug("[%s] Failed to send XiaoV approval request: %s", self.name, exc, exc_info=True)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def _expire_approval_later(
        self,
        *,
        approval_id: str,
        session_id: str,
        task_id: str,
        trace_id: str,
        expires_at_ms: int,
    ) -> None:
        try:
            await asyncio.sleep(max(0.0, (expires_at_ms - _now_ms()) / 1000.0))
            if approval_id not in self._approval_sessions:
                return
            self._approval_sessions.pop(approval_id, None)
            await self._send_status_update(
                session_id=session_id,
                task_id=task_id,
                content=json.dumps(
                    {"id": approval_id, "decision": "expired", "resolved": False},
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
                state="approval-resolved",
                trace_id=trace_id,
                message_id=f"approval_expired_{_now_ms()}_{uuid.uuid4().hex[:8]}",
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("[%s] Failed to expire XiaoV approval %s", self.name, approval_id, exc_info=True)
        finally:
            current = self._approval_expiry_tasks.get(approval_id)
            if current is asyncio.current_task():
                self._approval_expiry_tasks.pop(approval_id, None)

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": f"vivo XiaoV {chat_id}", "type": "dm", "chat_id": str(chat_id)}

    async def _send_media_source(
        self,
        *,
        chat_id: str,
        media_source: str,
        caption: Optional[str],
        metadata: Optional[Dict[str, Any]],
        default_mime: str,
        file_name: Optional[str] = None,
    ) -> SendResult:
        if self._ws is None:
            return SendResult(success=False, error="XiaoV WebSocket is not connected", retryable=True)
        message_id = f"msg_{_now_ms()}_{uuid.uuid4().hex[:8]}"
        try:
            media_item = await asyncio.to_thread(
                self._media_source_to_content,
                media_source,
                default_mime,
                file_name,
            )
            contents = []
            if caption:
                contents.append({"type": "text", "content": caption})
            contents.append(media_item)
            await self._send_contents(
                session_id=str(chat_id),
                message_id=message_id,
                contents=contents,
                metadata=metadata or {},
            )
            return SendResult(success=True, message_id=message_id)
        except Exception as exc:
            logger.error("[%s] Failed to send media to %s: %s", self.name, chat_id, exc)
            fallback = f"{caption}\n{media_source}" if caption else str(media_source)
            text_result = await self.send(chat_id=chat_id, content=fallback, metadata=metadata)
            if text_result.success:
                return text_result
            return SendResult(success=False, error=str(exc), retryable=True)

    def _media_source_to_content(
        self,
        media_source: str,
        default_mime: str,
        file_name: Optional[str] = None,
    ) -> dict[str, Any]:
        source = _normalise_media_source(media_source)
        if source.startswith("http://") or source.startswith("https://"):
            name = file_name or _filename_from_url(source, "media")
            return _make_url_content(
                source,
                name=name,
                mime_type=_guess_mime_type(name or source, default_mime),
            )

        path = _resolve_existing_media_path(source)
        if not path.exists() or not path.is_file():
            raise FileNotFoundError(f"media file not found: {path}")
        data = path.read_bytes()
        name = _safe_filename(file_name or path.name, "media")
        mime_type = _guess_mime_type(name, default_mime)
        uploaded = _upload_file_bytes(data, name, mime_type, self.settings)
        width, height = _image_dimensions(data, mime_type, name) if mime_type.startswith("image/") else (None, None)
        return _make_url_content(
            uploaded,
            name=name,
            mime_type=mime_type,
            size_bytes=len(data),
            width=width,
            height=height,
        )

    async def _open_socket(self) -> None:
        self._registered_event.clear()
        headers = _build_sec_headers(self.settings.openid, self.settings.token)
        connect_kwargs = {
            "additional_headers": headers,
            "ping_interval": 30,
            "ping_timeout": 90,
            "close_timeout": 5,
        }
        if self.settings.skip_cert_verify:
            connect_kwargs["ssl"] = ssl._create_unverified_context()
        self._ws = await websockets.connect(self.settings.ws_url, **connect_kwargs)
        await self._send_register()
        self._reader_task = asyncio.create_task(self._reader_loop())
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def _send_register(self) -> None:
        self._conn_id = f"conn-{uuid.uuid4()}"
        payload = {
            "connId": self._conn_id,
            "instanceId": self.settings.device_id or "",
            "deviceName": self.settings.device_name or "",
            "agentId": self.settings.agent_id or "",
        }
        await self._send_raw({"type": "register", "timestamp": _now_ms(), "payload": payload}, queue_if_disconnected=False)

    async def _heartbeat_loop(self) -> None:
        try:
            while not self._stop_event.is_set():
                await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
                if self._ws is None:
                    continue
                await self._send_raw(
                    {
                        "type": "heartbeat.ping",
                        "timestamp": _now_ms(),
                        "payload": {
                            "instanceId": self.settings.device_id or "",
                            "deviceName": self.settings.device_name or "",
                            "agentId": self.settings.agent_id or "",
                            "connId": self._conn_id,
                            "redactInput": False,
                        },
                    },
                    queue_if_disconnected=False,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[%s] Heartbeat loop stopped: %s", self.name, exc)

    async def _reader_loop(self) -> None:
        try:
            async for raw in self._ws:
                await self._handle_raw_message(raw)
        except asyncio.CancelledError:
            raise
        except ConnectionClosed as exc:
            logger.warning("[%s] WebSocket closed: %s", self.name, exc)
        except Exception as exc:
            logger.error("[%s] Reader loop failed: %s", self.name, exc, exc_info=True)
        finally:
            if not self._stop_event.is_set():
                self._mark_disconnected()
                self._reconnect_task = asyncio.create_task(self._reconnect_loop())

    async def _reconnect_loop(self) -> None:
        for delay in RECONNECT_BACKOFF_SECONDS:
            if self._stop_event.is_set():
                return
            await asyncio.sleep(delay + random.random())
            try:
                await self._open_socket()
                self._mark_connected()
                logger.info("[%s] Reconnected", self.name)
                return
            except Exception as exc:
                logger.warning("[%s] Reconnect failed: %s", self.name, exc)
        if not self._stop_event.is_set():
            self._set_fatal_error("reconnect_failed", "XiaoV reconnect attempts exhausted", retryable=True)

    async def _handle_raw_message(self, raw: Any) -> None:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        try:
            message = json.loads(str(raw))
        except json.JSONDecodeError:
            logger.warning("[%s] Ignoring non-JSON WebSocket frame", self.name)
            return
        if not isinstance(message, dict):
            return

        msg_type = message.get("type") or message.get("msgType")
        if msg_type == "register.ack":
            payload = message.get("payload") if isinstance(message.get("payload"), dict) else {}
            ack_conn_id = payload.get("connId")
            if ack_conn_id and ack_conn_id != self._conn_id:
                return
            if payload.get("active") is True:
                self._registered_event.set()
                logger.info("[%s] Registration acknowledged", self.name)
                await self._flush_pending_raw_frames()
            return
        if isinstance(msg_type, str) and "heartbeat" in msg_type:
            return
        if msg_type == "proactive_message.ack":
            return

        method = message.get("method") or message.get("action")
        if method in {"tasks/cancel", "clearContext", "clear"}:
            await self._handle_control_message(message, str(method))
            return
        if self._is_a2a_message(message):
            await self._handle_a2a_message(message)
        elif self.settings.debug:
            logger.debug("[%s] Unknown frame shape: %s", self.name, self._redact_message(message))

    def _source_for_session(self, session_id: str, message_id: str = ""):
        return self.build_source(
            chat_id=session_id,
            chat_name=f"vivo XiaoV {session_id}",
            chat_type="dm",
            user_id=self.settings.openid or "xiaov-user",
            user_name="vivo phone",
            message_id=message_id or None,
        )

    def _session_key_for_session(self, session_id: str, message_id: str = "") -> str:
        config_extra = getattr(self.config, "extra", {}) or {}
        return build_session_key(
            self._source_for_session(session_id, message_id),
            group_sessions_per_user=config_extra.get("group_sessions_per_user", True),
            thread_sessions_per_user=config_extra.get("thread_sessions_per_user", False),
        )

    async def _handle_control_message(self, message: dict, method: str) -> None:
        params = message.get("params") if isinstance(message.get("params"), dict) else {}
        session_id = (
            params.get("contextId")
            or message.get("contextId")
            or params.get("sessionId")
            or message.get("sessionId")
        )
        task_id = params.get("id") or params.get("taskId") or message.get("taskId") or ""
        if not session_id:
            logger.warning("[%s] XiaoV control message missing session id: %s", self.name, method)
            return
        session_id = str(session_id)
        task_id = str(task_id or self._session_tasks.get(session_id, ""))
        session_key = self._session_key_for_session(session_id, task_id)
        logger.info("[%s] XiaoV control message %s session=%s task=%s", self.name, method, session_id, task_id)

        if method == "tasks/cancel":
            await self.cancel_session_processing(session_key)
            if task_id:
                try:
                    await self._send_abort_response(session_id=session_id, task_id=task_id)
                except Exception:
                    logger.debug("[%s] Failed to send XiaoV abort response", self.name, exc_info=True)
            self._cleanup_task(session_id, task_id)
            return

        if method in {"clearContext", "clear"}:
            await self.cancel_session_processing(session_key)
            if task_id:
                try:
                    await self._send_abort_response(session_id=session_id, task_id=task_id)
                except Exception:
                    logger.debug("[%s] Failed to send XiaoV abort response", self.name, exc_info=True)
            event = MessageEvent(
                text="/reset",
                message_type=MessageType.COMMAND,
                source=self._source_for_session(session_id, task_id),
                raw_message=message,
                message_id=task_id or str(message.get("id") or ""),
            )
            await self.handle_message(event)

    def _is_a2a_message(self, message: dict) -> bool:
        if message.get("jsonrpc") == "2.0" and message.get("method") == "message/send":
            params = message.get("params") if isinstance(message.get("params"), dict) else {}
            return isinstance(params.get("message"), dict)
        params = message.get("params") if isinstance(message.get("params"), dict) else {}
        msg = params.get("message")
        return message.get("method") in {"message", "message/stream"} and isinstance(msg, dict)

    async def _handle_a2a_message(self, message: dict) -> None:
        is_new = message.get("jsonrpc") == "2.0" and message.get("method") == "message/send"
        params = message.get("params") if isinstance(message.get("params"), dict) else {}
        msg = params.get("message") if isinstance(params.get("message"), dict) else {}

        session_id = (
            msg.get("contextId")
            if is_new
            else params.get("contextId") or message.get("contextId") or params.get("sessionId") or message.get("sessionId")
        )
        task_id = msg.get("messageId") if is_new else params.get("id") or message.get("id")
        trace_id = params.get("traceId") or message.get("traceId")
        if not session_id:
            logger.warning("[%s] A2A message missing session/context id", self.name)
            return
        session_id = str(session_id)
        task_id = str(task_id or f"task_{_now_ms()}_{uuid.uuid4().hex[:8]}")
        self._session_tasks[session_id] = task_id
        if trace_id:
            self._task_traces[task_id] = str(trace_id)

        if await self._handle_structured_parts(msg, session_id=session_id, task_id=task_id):
            return

        text, media_urls, media_types, attachment_notes = await self._extract_message_content(msg)
        if attachment_notes:
            text = (text + "\n\n" if text else "") + "\n".join(attachment_notes)
        if not text.strip():
            text = "[XiaoV message contained only attachments]" if media_urls else "[XiaoV message contained no text]"

        source = self._source_for_session(session_id, task_id)
        event = MessageEvent(
            text=text,
            message_type=self._message_type_for_media(media_types),
            source=source,
            raw_message=message,
            message_id=task_id,
            media_urls=media_urls,
            media_types=media_types,
        )
        logger.info("[%s] Dispatching XiaoV message session=%s task=%s", self.name, session_id, task_id)
        await self.handle_message(event)

    async def _handle_structured_parts(self, msg: dict, *, session_id: str, task_id: str) -> bool:
        parts = msg.get("parts") if isinstance(msg.get("parts"), list) else []
        for part in parts:
            if not isinstance(part, dict):
                continue
            kind = part.get("kind") or part.get("type")
            if kind == "approval" and part.get("decision"):
                await self._resolve_approval_part(part, session_id=session_id, task_id=task_id)
                return True
            if kind == "clarify":
                await self._resolve_clarify_part(part, session_id=session_id)
                return True
        return False

    async def _resolve_approval_part(self, part: dict, *, session_id: str, task_id: str) -> None:
        decision = str(part.get("decision") or "").strip().lower()
        approval_id = str(
            part.get("approvalId")
            or part.get("approval_id")
            or part.get("id")
            or ""
        )
        choice = {
            "allow-once": "once",
            "approve-once": "once",
            "once": "once",
            "approve": "once",
            "allow-session": "session",
            "session": "session",
            "allow-always": "always",
            "always": "always",
            "deny": "deny",
            "reject": "deny",
            "cancel": "deny",
        }.get(decision, decision)
        try:
            from tools.approval import resolve_gateway_approval

            session_key = self._approval_sessions.pop(approval_id, "") if approval_id else ""
            expiry_task = self._approval_expiry_tasks.pop(approval_id, None) if approval_id else None
            if expiry_task and not expiry_task.done():
                expiry_task.cancel()
            if not session_key:
                session_key = self._session_key_for_session(session_id, task_id)
            resolved = resolve_gateway_approval(session_key, choice)
            self.resume_typing_for_chat(session_id)
            logger.info(
                "[%s] Resolved XiaoV approval id=%s decision=%s count=%s session=%s",
                self.name,
                approval_id or "<latest>",
                choice,
                resolved,
                session_id,
            )
            if task_id:
                    await self._send_status_update(
                        session_id,
                        task_id,
                        json.dumps(
                            {
                                "id": approval_id,
                                "decision": decision or choice,
                                "resolved": bool(resolved),
                            },
                            ensure_ascii=False,
                            separators=(",", ":"),
                        ),
                        state="approval-resolved",
                    )
        except Exception as exc:
            logger.warning("[%s] Failed to resolve XiaoV approval: %s", self.name, exc)

    async def _resolve_clarify_part(self, part: dict, *, session_id: str) -> None:
        clarify_id = str(part.get("clarifyId") or part.get("clarify_id") or part.get("id") or "")
        response = part.get("response") or part.get("text") or part.get("choice") or part.get("value")
        if response is None:
            response = ""
        try:
            from tools.clarify_gateway import get_pending_for_session, resolve_gateway_clarify

            if not clarify_id:
                entry = get_pending_for_session(self._session_key_for_session(session_id))
                clarify_id = getattr(entry, "clarify_id", "") if entry else ""
            if not clarify_id:
                logger.info("[%s] XiaoV clarify part had no pending clarify session=%s", self.name, session_id)
                return

            resolved = resolve_gateway_clarify(clarify_id, str(response))
            logger.info(
                "[%s] Resolved XiaoV clarify id=%s resolved=%s session=%s",
                self.name,
                clarify_id,
                resolved,
                session_id,
            )
        except Exception as exc:
            logger.warning("[%s] Failed to resolve XiaoV clarify: %s", self.name, exc)

    async def _extract_message_content(self, msg: dict) -> tuple[str, list[str], list[str], list[str]]:
        parts = msg.get("parts") if isinstance(msg.get("parts"), list) else []
        text_parts: list[str] = []
        media_urls: list[str] = []
        media_types: list[str] = []
        attachment_notes: list[str] = []
        for part in parts:
            if not isinstance(part, dict):
                continue
            kind = part.get("kind") or part.get("type")
            if kind == "text":
                value = part.get("text") or part.get("content")
                if value:
                    text_parts.append(str(value))
            elif kind in {"file", "url", "image", "audio", "video"}:
                cached = await self._download_and_cache_part(part, str(kind))
                if cached:
                    media_urls.append(cached.path)
                    media_types.append(cached.media_type)
                    attachment_notes.append(cached.context_note())
                else:
                    attachment_notes.append(f"[attachment '{self._attachment_display_name(part)}' could not be downloaded]")
        return "".join(text_parts), media_urls, media_types, attachment_notes

    def _attachment_display_name(self, part: dict) -> str:
        file_obj = part.get("file") if isinstance(part.get("file"), dict) else {}
        uri = str(file_obj.get("uri") or part.get("uri") or part.get("url") or part.get("text") or "")
        raw_name = str(file_obj.get("name") or part.get("name") or "")
        if raw_name and "?" not in raw_name and "=" not in raw_name:
            return _safe_filename(raw_name, "attachment")
        if uri:
            return _filename_from_url(uri, "attachment")
        return "attachment"

    async def _download_and_cache_part(self, part: dict, part_kind: str):
        file_obj = part.get("file") if isinstance(part.get("file"), dict) else {}
        uri = str(file_obj.get("uri") or part.get("uri") or part.get("url") or part.get("text") or "")
        if not uri:
            return None
        raw_name = str(file_obj.get("name") or part.get("name") or "")
        name = raw_name if raw_name and "?" not in raw_name and "=" not in raw_name else ""
        name = _safe_filename(name or _filename_from_url(uri, "attachment"), "attachment")
        mime_type = str(file_obj.get("mimeType") or part.get("mimeType") or _guess_mime_type(name))
        try:
            data, detected_mime, cd_name = await asyncio.to_thread(
                _download_url_bytes,
                uri,
                self.settings,
            )
            final_name = _safe_filename(cd_name or name, name)
            final_mime = detected_mime if mime_type == "application/octet-stream" and detected_mime else mime_type
            cached = cache_media_bytes(
                data,
                filename=final_name,
                mime_type=final_mime,
                default_kind=_default_kind_for_mime(final_mime, part_kind),
            )
            if cached:
                logger.info(
                    "[%s] Cached XiaoV attachment name=%s type=%s path=%s",
                    self.name,
                    final_name,
                    cached.media_type,
                    cached.path,
                )
            return cached
        except Exception as exc:
            logger.warning("[%s] Failed to download XiaoV attachment %s: %s", self.name, name, exc)
            return None

    def _message_type_for_media(self, media_types: list[str]) -> MessageType:
        if not media_types:
            return MessageType.TEXT
        first = (media_types[0] or "").lower()
        if first.startswith("image/"):
            return MessageType.PHOTO
        if first.startswith("video/"):
            return MessageType.VIDEO
        if first.startswith("audio/"):
            return MessageType.AUDIO
        return MessageType.DOCUMENT

    async def _normalise_outbound_contents(self, contents: list[dict[str, Any]]) -> list[dict[str, Any]]:
        normalised: list[dict[str, Any]] = []
        for item in contents or []:
            if not isinstance(item, dict):
                continue
            kind = str(item.get("type") or item.get("kind") or "text")
            if kind == "text":
                text = str(item.get("content") or item.get("text") or "")
                if _VIVOFILE_TAG_RE.search(text):
                    normalised.extend(await self._expand_vivofile_text(text))
                else:
                    normalised.append({"type": "text", "content": text})
                continue
            if kind == "url":
                normalised.append(await self._resolve_outbound_url_item(item))
                continue
            normalised.append(item)
        return normalised

    async def _expand_vivofile_text(self, text: str) -> list[dict[str, Any]]:
        contents = _parse_vivofile_tags(text)
        resolved: list[dict[str, Any]] = []
        for item in contents:
            if item.get("type") == "url":
                resolved.append(await self._resolve_outbound_url_item(item))
            else:
                resolved.append(item)
        return resolved

    async def _resolve_outbound_url_item(self, item: dict[str, Any]) -> dict[str, Any]:
        url = str(item.get("content") or item.get("text") or "")
        if url.startswith("http://") or url.startswith("https://"):
            return dict(item)
        try:
            path = _resolve_existing_media_path(url)
            if not path.exists() or not path.is_file():
                return {"type": "error", "content": f"文件不存在：{path.name or url}"}
            data = await asyncio.to_thread(path.read_bytes)
            name = _safe_filename(str(item.get("name") or path.name), "file")
            mime_type = str(item.get("mimeType") or _guess_mime_type(name))
            uploaded = await asyncio.to_thread(_upload_file_bytes, data, name, mime_type, self.settings)
            width = item.get("width")
            height = item.get("height")
            if mime_type.startswith("image/") and not (width and height):
                width, height = _image_dimensions(data, mime_type, name)
            return _make_url_content(
                uploaded,
                name=name,
                mime_type=mime_type,
                size_bytes=len(data),
                width=int(width) if width else None,
                height=int(height) if height else None,
            )
        except Exception as exc:
            logger.warning("[%s] Failed to resolve XiaoV outbound media %s: %s", self.name, url, exc)
            return {"type": "error", "content": f"文件发送失败：{exc}"}

    async def _buffer_proactive_text(
        self,
        session_id: str,
        text: str,
        message_id: str,
        metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        existing = self._proactive_buffers.get(session_id)
        if existing:
            existing["text"] = f"{existing.get('text', '')}{text}"
            existing["message_id"] = message_id or existing.get("message_id") or f"msg_{_now_ms()}_{uuid.uuid4().hex[:8]}"
            if metadata and not _metadata_has_cron_envelope(existing.get("metadata")):
                existing["metadata"] = dict(metadata)
        else:
            self._proactive_buffers[session_id] = {
                "text": text,
                "message_id": message_id or f"msg_{_now_ms()}_{uuid.uuid4().hex[:8]}",
                "metadata": dict(metadata or {}),
            }
        task = self._proactive_flush_tasks.pop(session_id, None)
        if task and not task.done():
            task.cancel()
        self._proactive_flush_tasks[session_id] = asyncio.create_task(self._delayed_flush_proactive_buffer(session_id))

    async def _delayed_flush_proactive_buffer(self, session_id: str) -> None:
        try:
            await asyncio.sleep(PROACTIVE_BUFFER_SECONDS)
            await self._flush_proactive_buffer(session_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("[%s] Failed to flush XiaoV proactive buffer", self.name, exc_info=True)
        finally:
            current = self._proactive_flush_tasks.get(session_id)
            if current is asyncio.current_task():
                self._proactive_flush_tasks.pop(session_id, None)

    async def _flush_proactive_buffer(self, session_id: str) -> None:
        entry = self._proactive_buffers.pop(session_id, None)
        if not entry:
            return
        text = str(entry.get("text") or "")
        if not text:
            return
        await self._send_agent_message_contents(
            session_id=session_id,
            message_id=str(entry.get("message_id") or f"msg_{_now_ms()}_{uuid.uuid4().hex[:8]}"),
            contents=[{"type": "text", "content": text}],
            metadata=entry.get("metadata") if isinstance(entry.get("metadata"), dict) else {},
        )

    async def _send_agent_response(
        self,
        *,
        session_id: str,
        task_id: str,
        message_id: str,
        content: str,
        trace_id: str = "",
    ) -> None:
        await self._send_agent_response_contents(
            session_id=session_id,
            task_id=task_id,
            message_id=message_id,
            contents=[{"type": "text", "content": content}] if content else [],
            trace_id=trace_id,
        )

    async def _send_agent_response_contents(
        self,
        *,
        session_id: str,
        task_id: str,
        message_id: str,
        contents: list[dict[str, Any]],
        trace_id: str = "",
    ) -> None:
        contents = await self._normalise_outbound_contents(contents)
        frames = self._split_contents_for_response(
            session_id=session_id,
            task_id=task_id,
            message_id=message_id,
            contents=contents,
            msg_type="agent_response",
        )
        for idx, frame_contents in enumerate(frames):
            is_final = idx == len(frames) - 1
            response = {
                "messageId": message_id,
                "contents": frame_contents,
            }
            frame = self._build_agent_response_frame(
                session_id=session_id,
                task_id=task_id,
                response=response,
                is_final=is_final,
                append=True if idx == 0 else True,
                msg_type="agent_response",
                trace_id=trace_id,
            )
            await self._send_raw(frame)
        self._cleanup_task(session_id, task_id)

    async def _send_agent_message(
        self,
        *,
        session_id: str,
        message_id: str,
        content: str,
        metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        await self._send_agent_message_contents(
            session_id=session_id,
            message_id=message_id,
            contents=[{"type": "text", "content": content}] if content else [],
            metadata=metadata,
        )

    async def _send_agent_message_contents(
        self,
        *,
        session_id: str,
        message_id: str,
        contents: list[dict[str, Any]],
        metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        contents = await self._normalise_outbound_contents(contents)
        joined_text = "".join(str(item.get("content") or item.get("text") or "") for item in contents if isinstance(item, dict))
        extra_envelope = _cron_envelope_from_metadata(metadata, joined_text)
        task_id = f"task_{_now_ms()}"
        artifact_id = f"artifact_{_now_ms()}_{uuid.uuid4().hex[:8]}"

        def build_frame(frame_contents: list[dict[str, Any]], is_final: bool) -> dict:
            detail = {
                "jsonrpc": "2.0",
                "id": message_id,
                "result": {
                    "taskId": task_id,
                    "kind": "artifact-update",
                    "append": True,
                    "lastChunk": is_final,
                    "final": is_final,
                    "artifact": {
                        "artifactId": artifact_id,
                        "parts": [self._content_item_to_part(item) for item in frame_contents],
                    },
                },
            }
            frame = {
                "msgType": "proactive_message",
                "connId": self._conn_id,
                "contextId": session_id,
                "sessionId": session_id,
                "taskId": task_id,
                "msgDetail": json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
            }
            if extra_envelope:
                frame.update(extra_envelope)
            return frame

        frames = self._split_contents_to_fit(
            contents,
            lambda candidate: len(json.dumps(build_frame(candidate, False), ensure_ascii=False).encode("utf-8")),
        )
        for idx, frame_contents in enumerate(frames):
            await self._send_raw(build_frame(frame_contents, idx == len(frames) - 1))

    async def _send_contents(
        self,
        *,
        session_id: str,
        message_id: str,
        contents: list[dict[str, Any]],
        metadata: dict[str, Any],
    ) -> None:
        task_id = str(metadata.get("task_id") or self._session_tasks.get(session_id, "") or "")
        trace_id = str(metadata.get("trace_id") or self._task_traces.get(task_id, "") or "")
        if not task_id and any(str(item.get("type") or item.get("kind") or "text") != "text" for item in contents):
            await self._flush_proactive_buffer(session_id)
        if task_id:
            await self._send_agent_response_contents(
                session_id=session_id,
                task_id=task_id,
                message_id=message_id,
                contents=contents,
                trace_id=trace_id,
            )
        else:
            await self._send_agent_message_contents(
                session_id=session_id,
                message_id=message_id,
                contents=contents,
                metadata=metadata,
            )

    async def _send_status_update(
        self,
        session_id: str,
        task_id: str,
        content: str,
        state: str = "working",
        trace_id: str = "",
        message_id: str = "",
    ) -> None:
        detail = {
            "jsonrpc": "2.0",
            "id": message_id or f"status_{_now_ms()}_{uuid.uuid4().hex[:8]}",
            "result": {
                "taskId": task_id,
                "kind": "status-update",
                "final": False,
                "status": {
                    "state": state,
                    "message": {
                        "role": "agent",
                        "parts": [{"kind": "text", "text": content}],
                    },
                },
            },
        }
        frame = {
            "msgType": "agent_response",
            "connId": self._conn_id,
            "contextId": session_id,
            "sessionId": session_id,
            "taskId": task_id,
            "msgDetail": json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
        }
        if trace_id:
            frame["traceId"] = trace_id
        await self._send_raw(frame)

    async def _send_progress_artifact_update(
        self,
        *,
        session_id: str,
        task_id: str,
        message_id: str,
        artifact_id: str,
        content: str,
        trace_id: str = "",
    ) -> None:
        detail = {
            "jsonrpc": "2.0",
            "id": message_id,
            "result": {
                "taskId": task_id,
                "kind": "artifact-update",
                "append": False,
                "lastChunk": False,
                "final": False,
                "artifact": {
                    "artifactId": artifact_id,
                    "parts": [{"kind": "text", "text": str(content or "")}],
                },
            },
        }
        frame = {
            "msgType": "agent_response",
            "connId": self._conn_id,
            "contextId": session_id,
            "sessionId": session_id,
            "taskId": task_id,
            "msgDetail": json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
        }
        if trace_id:
            frame["traceId"] = trace_id
        await self._send_raw(frame)

    async def _send_abort_response(self, *, session_id: str, task_id: str) -> None:
        if self._ws is None:
            return
        trace_id = self._task_traces.get(task_id, "")
        detail = {
            "jsonrpc": "2.0",
            "id": f"abort_{_now_ms()}_{uuid.uuid4().hex[:8]}",
            "result": {
                "taskId": task_id,
                "kind": "artifact-update",
                "final": True,
                "append": True,
                "lastChunk": True,
                "artifact": {
                    "artifactId": f"artifact_{_now_ms()}_abort",
                    "parts": [],
                },
                "state": "aborted",
            },
        }
        frame = {
            "msgType": "agent_response",
            "connId": self._conn_id,
            "contextId": session_id,
            "sessionId": session_id,
            "taskId": task_id,
            "msgDetail": json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
        }
        if trace_id:
            frame["traceId"] = trace_id
        await self._send_raw(frame)

    def _build_agent_response_frame(
        self,
        *,
        session_id: str,
        task_id: str,
        response: dict,
        is_final: bool,
        append: bool,
        msg_type: str,
        trace_id: str = "",
    ) -> dict:
        detail = {
            "jsonrpc": "2.0",
            "id": response.get("messageId"),
            "result": {
                "taskId": task_id,
                "kind": "artifact-update",
                "append": True if is_final else append,
                "lastChunk": is_final,
                "final": is_final,
                "artifact": {
                    "artifactId": f"artifact_{_now_ms()}_{uuid.uuid4().hex[:8]}",
                    "parts": [self._content_item_to_part(item) for item in response.get("contents", [])],
                },
            },
        }
        frame = {
            "msgType": msg_type,
            "connId": self._conn_id,
            "contextId": session_id,
            "sessionId": session_id,
            "taskId": task_id,
            "msgDetail": json.dumps(detail, ensure_ascii=False, separators=(",", ":")),
        }
        if trace_id:
            frame["traceId"] = trace_id
        return frame

    def _content_item_to_part(self, item: dict[str, Any]) -> dict[str, Any]:
        kind = str(item.get("type") or item.get("kind") or "text")
        part: dict[str, Any] = {
            "kind": kind,
            "text": str(item.get("content") or item.get("text") or ""),
        }
        if kind == "url":
            for key in ("size", "width", "height", "mimeType", "name"):
                if item.get(key) is not None:
                    part[key] = item[key]
        return part

    def _split_contents_for_response(
        self,
        *,
        session_id: str,
        task_id: str,
        message_id: str,
        contents: list[dict[str, Any]],
        msg_type: str,
    ) -> list[list[dict[str, Any]]]:
        def measure(candidate: list[dict[str, Any]]) -> int:
            frame = self._build_agent_response_frame(
                session_id=session_id,
                task_id=task_id,
                response={"messageId": message_id, "contents": candidate},
                is_final=False,
                append=True,
                msg_type=msg_type,
            )
            return len(json.dumps(frame, ensure_ascii=False).encode("utf-8"))

        return self._split_contents_to_fit(contents, measure)

    def _split_contents_to_fit(self, contents: list[dict[str, Any]], measure) -> list[list[dict[str, Any]]]:
        if measure(contents) <= MAX_WS_FRAME_BYTES:
            return [contents]
        frames: list[list[dict[str, Any]]] = []
        current: list[dict[str, Any]] = []

        def flush() -> None:
            nonlocal current
            if current:
                frames.append(current)
                current = []

        for item in contents:
            if measure(current + [item]) <= MAX_WS_FRAME_BYTES:
                current.append(item)
                continue
            flush()
            if measure([item]) <= MAX_WS_FRAME_BYTES:
                current = [item]
                continue
            if str(item.get("type") or item.get("kind") or "") == "text":
                text = str(item.get("content") or item.get("text") or "")
                for piece in self._split_text_to_fit(
                    text,
                    lambda candidate: measure([{**item, "content": candidate}]),
                ):
                    frames.append([{**item, "content": piece}])
            else:
                frames.append([item])
        flush()
        return frames or [[]]

    def _split_text_to_fit(self, text: str, measure) -> list[str]:
        if measure(text) <= MAX_WS_FRAME_BYTES:
            return [text]
        chars = list(text)
        pieces: list[str] = []
        i = 0
        while i < len(chars):
            low, high = 1, len(chars) - i
            best = 1
            while low <= high:
                mid = (low + high) // 2
                candidate = "".join(chars[i : i + mid])
                if measure(candidate) <= MAX_WS_FRAME_BYTES:
                    best = mid
                    low = mid + 1
                else:
                    high = mid - 1
            take = max(best, 1)
            if take > 1:
                segment = chars[i : i + take]
                try:
                    nl = len(segment) - 1 - segment[::-1].index("\n")
                    if nl > 0:
                        take = nl + 1
                except ValueError:
                    pass
            pieces.append("".join(chars[i : i + take]))
            i += take
        return pieces or [""]

    def _ws_ready(self) -> bool:
        ws = self._ws
        if ws is None:
            return False
        closed = getattr(ws, "closed", None)
        if closed is not None:
            return not bool(closed)
        close_code = getattr(ws, "close_code", None)
        if close_code is not None:
            return False
        state = getattr(ws, "state", None)
        if state is not None and str(state).upper().endswith("CLOSED"):
            return False
        return True

    def _is_application_frame(self, message: dict) -> bool:
        return str(message.get("msgType") or "") in {
            "agent_response",
            "agent_message",
            "proactive_message",
        }

    def _queue_raw_frame(self, message: dict) -> None:
        if len(self._pending_raw_frames) >= MAX_PENDING_RAW_FRAMES:
            logger.warning("[%s] XiaoV pending frame buffer full; dropping oldest frame", self.name)
        self._pending_raw_frames.append(dict(message))

    async def _flush_pending_raw_frames(self) -> None:
        if not self._ws_ready() or not self._registered_event.is_set() or not self._pending_raw_frames:
            return
        frames = list(self._pending_raw_frames)
        self._pending_raw_frames.clear()
        for idx, frame in enumerate(frames):
            try:
                await self._send_raw(frame, queue_if_disconnected=False)
            except Exception as exc:
                logger.warning("[%s] Failed to flush XiaoV pending frames: %s", self.name, exc)
                for remaining in frames[idx:]:
                    self._queue_raw_frame(remaining)
                return

    async def _send_raw(self, message: dict, *, queue_if_disconnected: bool = True) -> None:
        if (
            not self._ws_ready()
            or (self._is_application_frame(message) and not self._registered_event.is_set())
        ):
            if queue_if_disconnected and not self._stop_event.is_set():
                self._queue_raw_frame(message)
                return
            raise RuntimeError("XiaoV WebSocket is not connected")
        await self._ws.send(json.dumps(message, ensure_ascii=False, separators=(",", ":")))

    def _cleanup_task(self, session_id: str, task_id: str) -> None:
        if self._session_tasks.get(session_id) == task_id:
            self._session_tasks.pop(session_id, None)
        self._task_traces.pop(task_id, None)
        for message_id, progress in list(self._progress_messages.items()):
            if progress.get("task_id") == task_id:
                self._progress_messages.pop(message_id, None)

    def _redact_message(self, message: dict) -> dict:
        try:
            copy = json.loads(json.dumps(message))
            for key in ("token", "openid", "openId"):
                if key in copy:
                    copy[key] = "<redacted>"
            return copy
        except Exception:
            return {"redacted": True}


def register(ctx):
    install_runtime_patches(ctx)
    ctx.register_platform(
        name="xiaov",
        label="vivo XiaoV",
        adapter_factory=lambda cfg: XiaoVAdapter(cfg),
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=["XIAOV_TOKEN", "XIAOV_OPENID"],
        install_hint="Requires Hermes dependencies websockets and cryptography",
        env_enablement_fn=_env_enablement,
        apply_yaml_config_fn=_apply_yaml_config,
        allowed_users_env="XIAOV_ALLOWED_USERS",
        allow_all_env="XIAOV_ALLOW_ALL_USERS",
        max_message_length=XiaoVAdapter.MAX_MESSAGE_LENGTH,
        pii_safe=True,
        emoji="[phone]",
        platform_hint=(
            "You are chatting through a vivo phone via the XiaoV channel. "
            "Use concise plain text. Native XiaoV media delivery is available "
            "for local images, audio, video, and document files. When the user "
            "asks to see or receive a generated image, screenshot, audio, video, "
            "or file, include a literal MEDIA:/absolute/path line in the final "
            "response so Hermes uploads it to vivo and sends it natively. "
            "When using send_message, send local files by putting MEDIA:/absolute/path "
            "inside the message text for target xiaov. Always use absolute paths, "
            "never relative paths, and do not mention local file paths as ordinary "
            "prose when the intent is to deliver the file."
        ),
    )
