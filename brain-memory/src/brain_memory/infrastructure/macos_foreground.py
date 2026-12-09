"""Constant AppKit probe: application identifier only, never window contents."""

from __future__ import annotations

import platform
import subprocess
from typing import TYPE_CHECKING

from pydantic import ValidationError

from brain_memory.domain.desktop import DesktopError, ForegroundSample

if TYPE_CHECKING:
    from collections.abc import Callable

_SCRIPT = """
ObjC.import("AppKit");
const app = $.NSWorkspace.sharedWorkspace.frontmostApplication;
JSON.stringify({bundle_id: app.isNil() ? null : ObjC.unwrap(app.bundleIdentifier)});
"""


def appkit_probe() -> bytes:
    """Query one frontmost application using the fixed system executable.

    Raises:
        DesktopError: Unsupported OS, timeout, failed query or oversized output.
    """
    if platform.system() != "Darwin":
        raise DesktopError("unavailable")
    try:
        result = subprocess.run(  # noqa: S603 -- fixed system argv; no external input.
            ["/usr/bin/osascript", "-l", "JavaScript", "-e", _SCRIPT],
            capture_output=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise DesktopError("unavailable") from error
    if result.returncode:
        raise DesktopError("unavailable")
    if len(result.stdout) > 4096:
        raise DesktopError("invalid_probe")
    return result.stdout


class MacOSForeground:
    """Translate an optional AppKit bundle identifier to a closed observation."""

    def __init__(self, probe: Callable[[], bytes] = appkit_probe) -> None:
        """Allow test injection at the process boundary, without shell input."""
        self.probe = probe

    def sample(self) -> ForegroundSample:
        """Validate bounded output; never expose raw OS content in an exception.

        Raises:
            DesktopError: OS unavailable or invalid/oversized structured output.
        """
        raw = self.probe()
        if len(raw) > 4096:
            raise DesktopError("invalid_probe")
        try:
            return ForegroundSample.model_validate_json(raw)
        except ValidationError:
            raise DesktopError("invalid_probe") from None
