"""Runtime integration hooks for Hermes features around the XiaoV adapter."""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path
from typing import Any

from gateway.config import Platform
from gateway.platforms.base import BasePlatformAdapter


logger = logging.getLogger(__name__)

_SEND_MESSAGE_PATCHED = False
_TOOL_PROGRESS_SEQ = 0


def _now_ms() -> int:
    return int(time.time() * 1000)


def _env_bool(value: str) -> bool | None:
    raw = value.strip().lower()
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    return None


def _configured_native_tool_progress() -> bool | None:
    try:
        from hermes_cli.config import load_config

        cfg = load_config() or {}
        display = cfg.get("display") if isinstance(cfg, dict) else {}
        platforms = display.get("platforms") if isinstance(display, dict) else {}
        xiaov = platforms.get("xiaov") if isinstance(platforms, dict) else {}
        if not isinstance(xiaov, dict) or "native_tool_progress" not in xiaov:
            return None
        value = xiaov.get("native_tool_progress")
        if isinstance(value, bool):
            return value
        if value is None:
            return None
        parsed = _env_bool(str(value))
        return parsed if parsed is not None else bool(value)
    except Exception:
        logger.debug("XiaoV: failed to read native_tool_progress config", exc_info=True)
        return None


def native_tool_progress_enabled() -> bool:
    env_value = _env_bool(os.getenv("XIAOV_NATIVE_TOOL_PROGRESS", ""))
    if env_value is not None:
        return env_value
    configured = _configured_native_tool_progress()
    if configured is not None:
        return configured
    return True


async def _send_xiaov_media_via_live_adapter(
    platform,
    pconfig,
    chat_id,
    message,
    *,
    thread_id=None,
    media_files=None,
    force_document=False,
) -> dict:
    del pconfig
    try:
        from gateway.platforms.base import should_send_media_as_audio
        from gateway.run import _gateway_runner_ref

        runner = _gateway_runner_ref()
        adapter = None
        if runner is not None:
            try:
                adapter = runner.adapters.get(platform) or runner.adapters.get(Platform("xiaov"))
            except Exception:
                adapter = None
        if adapter is None:
            return {"error": "XiaoV live adapter is not available for media delivery"}

        metadata = {"thread_id": thread_id} if thread_id else None
        max_len = getattr(adapter, "MAX_MESSAGE_LENGTH", 0) or 50000
        chunks = BasePlatformAdapter.truncate_message(str(message or ""), max_len) if max_len else [str(message or "")]
        if not chunks:
            chunks = [""]

        last_result = None
        media_files = media_files or []
        for idx, chunk in enumerate(chunks):
            is_last = idx == len(chunks) - 1
            if chunk.strip():
                last_result = await adapter.send(chat_id=chat_id, content=chunk, metadata=metadata)
                if not getattr(last_result, "success", False):
                    return {"error": f"Adapter send failed: {getattr(last_result, 'error', 'unknown error')}"}
            if not is_last:
                continue
            for media_path, is_voice in media_files:
                ext = Path(str(media_path)).suffix.lower()
                if should_send_media_as_audio(platform, ext, is_voice=is_voice):
                    last_result = await adapter.send_voice(chat_id=chat_id, audio_path=media_path, metadata=metadata)
                elif ext in {".mp4", ".mov", ".avi", ".mkv", ".webm", ".3gp"}:
                    last_result = await adapter.send_video(chat_id=chat_id, video_path=media_path, metadata=metadata)
                elif ext in {".jpg", ".jpeg", ".png", ".webp", ".gif"} and not force_document:
                    last_result = await adapter.send_image_file(chat_id=chat_id, image_path=media_path, metadata=metadata)
                else:
                    last_result = await adapter.send_document(chat_id=chat_id, file_path=media_path, metadata=metadata)
                if not getattr(last_result, "success", False):
                    return {"error": f"Adapter media send failed: {getattr(last_result, 'error', 'unknown error')}"}
        return {"success": True, "message_id": getattr(last_result, "message_id", None)}
    except Exception as exc:
        logger.debug("XiaoV media delivery patch failed", exc_info=True)
        return {"error": f"XiaoV media delivery failed: {exc}"}


def patch_send_message_media() -> None:
    global _SEND_MESSAGE_PATCHED
    if _SEND_MESSAGE_PATCHED:
        return
    try:
        from tools import send_message_tool as smt
    except Exception:
        logger.debug("XiaoV: send_message_tool not available for media patch", exc_info=True)
        return
    original = getattr(smt, "_send_to_platform", None)
    if not callable(original):
        return
    if getattr(original, "_xiaov_media_patched", False):
        _SEND_MESSAGE_PATCHED = True
        return

    async def patched_send_to_platform(
        platform,
        pconfig,
        chat_id,
        message,
        thread_id=None,
        media_files=None,
        force_document=False,
    ):
        platform_value = str(getattr(platform, "value", platform)).lower()
        if platform_value == "xiaov" and media_files:
            return await _send_xiaov_media_via_live_adapter(
                platform,
                pconfig,
                chat_id,
                message,
                thread_id=thread_id,
                media_files=media_files,
                force_document=force_document,
            )
        return await original(
            platform,
            pconfig,
            chat_id,
            message,
            thread_id=thread_id,
            media_files=media_files,
            force_document=force_document,
        )

    patched_send_to_platform._xiaov_media_patched = True  # type: ignore[attr-defined]
    patched_send_to_platform._xiaov_original = original  # type: ignore[attr-defined]
    smt._send_to_platform = patched_send_to_platform
    _SEND_MESSAGE_PATCHED = True
    logger.info("XiaoV: installed send_message MEDIA patch")


def _schedule_xiaov_tool_progress(event: dict[str, Any]) -> None:
    if not native_tool_progress_enabled():
        return
    try:
        from agent.async_utils import safe_schedule_threadsafe
        from gateway.run import _gateway_runner_ref
        from gateway.session_context import get_session_env

        platform = get_session_env("HERMES_SESSION_PLATFORM", "").strip().lower()
        if platform != "xiaov":
            return
        chat_id = get_session_env("HERMES_SESSION_CHAT_ID", "").strip()
        if not chat_id:
            return
        runner = _gateway_runner_ref()
        if runner is None:
            return
        adapter = runner.adapters.get(Platform("xiaov"))
        sender = getattr(adapter, "send_tool_progress_event", None)
        if adapter is None or not callable(sender):
            return
        if not getattr(adapter, "_session_tasks", {}).get(str(chat_id)):
            return
        loop = getattr(runner, "_gateway_loop", None)
        if loop is None:
            return
        safe_schedule_threadsafe(
            sender(chat_id=str(chat_id), event=event, metadata={}),
            loop,
            logger=logger,
            log_message="XiaoV tool progress scheduling error",
        )
    except Exception:
        logger.debug("XiaoV: failed to schedule tool progress", exc_info=True)


def _on_pre_tool_call(**kwargs: Any) -> None:
    global _TOOL_PROGRESS_SEQ
    _TOOL_PROGRESS_SEQ += 1
    tool_call_id = str(kwargs.get("tool_call_id") or f"xiaov_hook_{_now_ms()}_{_TOOL_PROGRESS_SEQ}")
    _schedule_xiaov_tool_progress(
        {
            "event_type": "tool.started",
            "tool_name": kwargs.get("tool_name") or "tool",
            "tool_call_id": tool_call_id,
            "args": kwargs.get("args") if isinstance(kwargs.get("args"), dict) else {},
        }
    )


def _on_post_tool_call(**kwargs: Any) -> None:
    duration_ms = kwargs.get("duration_ms") or 0
    try:
        duration = float(duration_ms) / 1000.0
    except Exception:
        duration = 0.0
    _schedule_xiaov_tool_progress(
        {
            "event_type": "tool.completed",
            "tool_name": kwargs.get("tool_name") or "tool",
            "tool_call_id": str(kwargs.get("tool_call_id") or f"xiaov_hook_{_now_ms()}_done"),
            "args": kwargs.get("args") if isinstance(kwargs.get("args"), dict) else {},
            "duration": duration,
            "is_error": str(kwargs.get("status") or "").lower() == "error",
        }
    )


def install_runtime_patches(ctx: Any) -> None:
    patch_send_message_media()
    try:
        ctx.register_hook("pre_tool_call", _on_pre_tool_call)
        ctx.register_hook("post_tool_call", _on_post_tool_call)
    except Exception:
        logger.debug("XiaoV: failed to register tool progress hooks", exc_info=True)
