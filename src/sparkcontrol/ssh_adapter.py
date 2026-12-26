"""Subprocess-based :class:`SshClient` adapter (deployment wiring).

Wraps the system ``ssh`` binary — no asyncssh dependency. Reuses the host's
``~/.ssh/config`` (aliases, keys, known_hosts), so nothing about credentials
passes through this code. BatchMode keeps it non-interactive: auth failures
surface immediately instead of hanging for a password prompt.

Contract (matches ``SshClient`` in lifecycle):
- returns :class:`CommandResult` with the remote exit code / output
- raises ``ConnectionError`` when ssh itself fails (exit 255: unreachable
  host, refused, or key auth rejected) — recipes map that to UNREACHABLE
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import tempfile
from pathlib import Path

from .lifecycle import CommandResult

_SSH_BASE = ("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10")


def _default_control_dir() -> Path:
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    base = Path(runtime) if runtime and os.path.isdir(runtime) else Path(tempfile.gettempdir())
    ctl_dir = base / f"sparkcontrol-ssh-{os.getuid()}"
    ctl_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    return ctl_dir


class SubprocessSshClient:
    """Run commands on a host via the system ssh binary (async wrapper).

    Enables OpenSSH ``ControlMaster=auto`` multiplexing by default so repeated
    status/docker polls reuse an existing TCP+SSH session instead of paying a
    full handshake on every call. Falls back to a direct (non-multiplexed)
    connection once if a multiplexed call exits 255 (e.g. stale socket).
    """

    def __init__(
        self,
        *,
        multiplex: bool = True,
        control_persist: str = "60",
        control_dir: Path | None = None,
    ) -> None:
        self._multiplex = multiplex
        self._control_persist = control_persist
        self._control_dir = control_dir

    def _build_argv(self, host: str, command: str, *, use_mux: bool) -> list[str]:
        if use_mux:
            ctl_dir = self._control_dir or _default_control_dir()
            ctl_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            ctl_path = str(ctl_dir / "cm-%C")
            return [
                *_SSH_BASE,
                "-o",
                "ControlMaster=auto",
                "-o",
                f"ControlPersist={self._control_persist}",
                "-o",
                f"ControlPath={ctl_path}",
                host,
                command,
            ]
        return [
            *_SSH_BASE,
            "-o",
            "ControlMaster=no",
            "-o",
            "ControlPath=none",
            host,
            command,
        ]

    async def run(self, host: str, command: str, timeout: float = 60.0) -> CommandResult:
        def blocking(argv: list[str]) -> subprocess.CompletedProcess[str]:
            return subprocess.run(  # noqa: S603 - fixed argv, host from config
                argv,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )

        argv = self._build_argv(host, command, use_mux=self._multiplex)
        try:
            proc = await asyncio.to_thread(blocking, argv)
        except subprocess.TimeoutExpired as exc:
            raise TimeoutError(f"ssh command timed out after {timeout}s: {command}") from exc

        if proc.returncode == 255 and self._multiplex:
            # Retry once without multiplexing in case a stale control socket broke.
            fallback_argv = self._build_argv(host, command, use_mux=False)
            try:
                proc = await asyncio.to_thread(blocking, fallback_argv)
            except subprocess.TimeoutExpired as exc:
                raise TimeoutError(f"ssh command timed out after {timeout}s: {command}") from exc

        if proc.returncode == 255:
            # ssh-level failure (unreachable/refused/auth) — never a script result
            raise ConnectionError(
                f"ssh to {host} failed (exit 255): {(proc.stderr or '').strip()[:200]}"
            )
        return CommandResult(
            exit_code=proc.returncode, stdout=proc.stdout, stderr=proc.stderr
        )
