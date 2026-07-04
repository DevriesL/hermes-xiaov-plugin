"""Default local paths used by the XiaoV plugin.

The plugin can run on machines that only have the vivo PC suite installed, so
path discovery must not assume the developer's absolute home directory.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path


def _first_existing(candidates: list[Path], fallback: Path) -> Path:
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return fallback


def _env_path(name: str) -> Path | None:
    value = os.getenv(name, "").strip()
    if not value:
        return None
    return Path(value).expanduser()


def default_vclaw_home() -> Path:
    override = _env_path("XIAOV_VCLAW_HOME")
    if override is not None:
        return override

    home = Path.home()
    if sys.platform == "darwin":
        return home / "Library" / "Application Support" / "VClaw"
    if sys.platform.startswith("win"):
        appdata = _env_path("APPDATA") or home / "AppData" / "Roaming"
        local_appdata = _env_path("LOCALAPPDATA") or home / "AppData" / "Local"
        return _first_existing(
            [
                appdata / "VClaw",
                local_appdata / "VClaw",
                home / "AppData" / "Roaming" / "VClaw",
            ],
            appdata / "VClaw",
        )

    xdg_config = _env_path("XDG_CONFIG_HOME") or home / ".config"
    return _first_existing([xdg_config / "VClaw", home / ".VClaw"], xdg_config / "VClaw")


def default_pcsuite_home() -> Path:
    override = _env_path("XIAOV_PCSUITE_HOME")
    if override is not None:
        return override

    home = Path.home()
    if sys.platform == "darwin":
        return home / "Library" / "Application Support" / "pcsuite"
    if sys.platform.startswith("win"):
        local_appdata = _env_path("LOCALAPPDATA") or home / "AppData" / "Local"
        appdata = _env_path("APPDATA") or home / "AppData" / "Roaming"
        return _first_existing(
            [
                local_appdata / "pcsuite",
                appdata / "pcsuite",
                local_appdata / "vivo" / "pcsuite",
                appdata / "vivo" / "pcsuite",
            ],
            local_appdata / "pcsuite",
        )

    xdg_state = _env_path("XDG_STATE_HOME") or home / ".local" / "state"
    xdg_config = _env_path("XDG_CONFIG_HOME") or home / ".config"
    return _first_existing([xdg_state / "pcsuite", xdg_config / "pcsuite"], xdg_state / "pcsuite")


DEFAULT_VCLAW_HOME = default_vclaw_home()
DEFAULT_PCSUITE_HOME = default_pcsuite_home()
DEFAULT_VCLAW_CONFIG_PATH = str(DEFAULT_VCLAW_HOME / ".openclaw" / "openclaw.json")
DEFAULT_VCLAW_SETTINGS_PATH = str(DEFAULT_VCLAW_HOME / "settings.json")
DEFAULT_VCLAW_DEVICE_IDENTITY_PATH = str(DEFAULT_VCLAW_HOME / "VClaw-device-identity.json")
DEFAULT_OPENCLAW_DEVICE_IDENTITY_PATH = str(DEFAULT_VCLAW_HOME / ".openclaw" / "identity" / "device.json")
DEFAULT_OPENCLAW_PAIRED_DEVICES_PATH = str(DEFAULT_VCLAW_HOME / ".openclaw" / "devices" / "paired.json")
DEFAULT_VCLAW_LOG_DIR = str(DEFAULT_PCSUITE_HOME / "log" / "VClaw" / "claw")
