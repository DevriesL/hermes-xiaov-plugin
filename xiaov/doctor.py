"""Diagnostics for a local XiaoV plugin installation."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any


def _load_adapter_module():
    try:
        from . import adapter

        return adapter
    except ImportError:
        root = Path(__file__).resolve().parent.parent
        if str(root) not in sys.path:
            sys.path.insert(0, str(root))
        from xiaov import adapter

        return adapter


def _load_runtime_patches_module():
    try:
        from . import runtime_patches

        return runtime_patches
    except ImportError:
        root = Path(__file__).resolve().parent.parent
        if str(root) not in sys.path:
            sys.path.insert(0, str(root))
        from xiaov import runtime_patches

        return runtime_patches


def _path_status(path: str) -> dict[str, Any]:
    value = Path(path).expanduser()
    return {
        "path": str(value),
        "exists": value.exists(),
        "is_file": value.is_file(),
        "is_dir": value.is_dir(),
    }


def _display_config() -> dict[str, Any]:
    try:
        from hermes_cli.config import load_config

        cfg = load_config() or {}
    except Exception:
        return {}
    display = cfg.get("display") if isinstance(cfg, dict) else {}
    platforms = display.get("platforms") if isinstance(display, dict) else {}
    xiaov = platforms.get("xiaov") if isinstance(platforms, dict) else {}
    return xiaov if isinstance(xiaov, dict) else {}


def check_config(config: Any = None) -> dict[str, Any]:
    adapter = _load_adapter_module()
    runtime_patches = _load_runtime_patches_module()
    settings = adapter._load_settings(config)
    requirements_ok = bool(adapter.check_requirements())
    requirements = {
        "ok": requirements_ok,
        "websockets": bool(getattr(adapter, "WEBSOCKETS_AVAILABLE", False)),
        "cryptography": bool(getattr(adapter, "CRYPTOGRAPHY_AVAILABLE", False)),
    }
    display = _display_config()
    has_credentials = bool(settings.token and settings.openid)

    paths = {
        "vclaw_config": _path_status(settings.vclaw_config_path),
        "vclaw_settings": _path_status(settings.vclaw_settings_path),
        "vclaw_device_identity": _path_status(settings.vclaw_device_identity_path),
        "openclaw_device_identity": _path_status(settings.openclaw_device_identity_path),
        "openclaw_paired_devices": _path_status(settings.openclaw_paired_devices_path),
        "vclaw_log_dir": _path_status(settings.vclaw_log_dir),
    }
    send_message_tool_available = False
    media_patch_installed = False
    try:
        from tools import send_message_tool as smt

        send_message_tool_available = True
        media_patch_installed = bool(getattr(getattr(smt, "_send_to_platform", None), "_xiaov_media_patched", False))
    except Exception:
        send_message_tool_available = False
        media_patch_installed = False

    warnings: list[str] = []
    if display.get("tool_progress") not in (None, False, "off"):
        warnings.append("display.platforms.xiaov.tool_progress should usually be off when native_tool_progress is enabled")
    if not has_credentials:
        warnings.append("token/openid were not resolved from Hermes config, environment, or VClaw files")

    return {
        "ok": bool(requirements_ok and has_credentials),
        "requirements": requirements,
        "credentials": {
            "token": adapter._mask(settings.token),
            "openid": adapter._mask(settings.openid),
            "agent_id": adapter._mask(settings.agent_id),
            "device_id": adapter._mask(settings.device_id),
            "device_name": settings.device_name,
        },
        "endpoints": {
            "ws_url": settings.ws_url,
            "upload_url": settings.upload_url,
        },
        "paths": paths,
        "display": {
            "native_tool_progress": runtime_patches.native_tool_progress_enabled(),
            "tool_progress": display.get("tool_progress"),
            "streaming": display.get("streaming"),
            "interim_assistant_messages": display.get("interim_assistant_messages"),
        },
        "runtime_patches": {
            "send_message_tool_available": send_message_tool_available,
            "send_message_media_patch_installed_in_process": media_patch_installed,
        },
        "warnings": warnings,
    }


def _print_human(report: dict[str, Any]) -> None:
    status = "ok" if report.get("ok") else "needs attention"
    print(f"XiaoV plugin doctor: {status}")
    print(f"requirements: {json.dumps(report.get('requirements', {}), ensure_ascii=False)}")
    print(f"credentials: {json.dumps(report.get('credentials', {}), ensure_ascii=False)}")
    print(f"display: {json.dumps(report.get('display', {}), ensure_ascii=False)}")
    print("paths:")
    for name, info in report.get("paths", {}).items():
        mark = "ok" if info.get("exists") else "missing"
        print(f"  {name}: {mark} {info.get('path')}")
    if report.get("warnings"):
        print("warnings:")
        for warning in report["warnings"]:
            print(f"  - {warning}")


def main(argv: list[str] | None = None) -> int:
    argv = argv or sys.argv[1:]
    report = check_config()
    if "--json" in argv:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        _print_human(report)
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
