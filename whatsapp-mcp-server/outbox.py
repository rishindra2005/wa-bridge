"""Stage local files into the bridge outbox so /api/send accepts them.

The bridge only reads media from its allowed roots. `stage` validates a
user-chosen file and copies it to `outbox/<uuid hex>/<sanitized name>`
(dir 0700, file 0600); `cleanup` removes such a staged copy again.
"""

import os
import re
import shutil
import uuid
from pathlib import Path

MAX_STAGE_BYTES = 2 * 1024**3

# ".bridge-token" is the bridge's own list; the rest are common credential
# files that must never be uploaded by accident.
SECRET_NAMES = {
    ".bridge-token",
    ".env",
    ".netrc",
    ".pgpass",
    "id_rsa",
    "id_dsa",
    "id_ecdsa",
    "id_ed25519",
}

_UUID_HEX = re.compile(r"^[0-9a-f]{32}$")


def outbox_dir() -> Path:
    roots = os.environ.get("WHATSAPP_MEDIA_ROOTS", "")
    first = roots.split(":")[0].strip() if roots else ""
    if first:
        p = Path(first)
        if not p.is_absolute():
            raise ValueError("WHATSAPP_MEDIA_ROOTS entries must be absolute paths")
        return p
    return Path.home() / ".local" / "share" / "whatsapp-mcp" / "outbox"


def _looks_like_db(name: str) -> bool:
    n = name.lower()
    return n.endswith(".db") or ".db-" in n or n.endswith(".sqlite") or n.endswith(".sqlite3")


def _sanitize_file_name(name: str) -> str:
    base = re.split(r"[/\\]", name)[-1]
    cleaned = "".join("_" if (c.isprintable() is False or c in '<>:"|?*') else c for c in base)
    cleaned = cleaned.strip().strip(".")
    return cleaned[:180] if cleaned else "file"


def _is_inside(path: str, root: Path) -> bool:
    try:
        Path(path).relative_to(os.path.realpath(root))
        return True
    except ValueError:
        return False


def stage(src: str) -> str:
    """Return an absolute path the bridge will accept for `src`."""
    if not src:
        raise ValueError("file path must be provided")
    expanded = os.path.expanduser(src)
    real = os.path.realpath(expanded)
    if not os.path.exists(real):
        raise ValueError(f"file not found: {src}")
    if not os.path.isfile(real):
        raise ValueError("attachment must be a regular file (not a folder, device or pipe)")
    if os.path.getsize(real) > MAX_STAGE_BYTES:
        raise ValueError("attachment is larger than 2 GiB")
    real_name = os.path.basename(real)
    if real_name in SECRET_NAMES or _looks_like_db(real_name):
        raise ValueError("refusing to send a secret or database file")
    out = outbox_dir()
    if _is_inside(real, out):
        return real
    name = _sanitize_file_name(os.path.basename(expanded) or real_name)
    # The name the user gave must not smuggle a secret either.
    if name in SECRET_NAMES or _looks_like_db(name):
        raise ValueError("refusing to send a secret or database file")
    out.mkdir(parents=True, exist_ok=True, mode=0o700)
    dest_dir = out / uuid.uuid4().hex
    dest_dir.mkdir(mode=0o700)
    dest = dest_dir / name
    try:
        shutil.copyfile(real, dest)
        os.chmod(dest, 0o600)
    except OSError as e:
        shutil.rmtree(dest_dir, ignore_errors=True)
        raise ValueError(f"could not copy file into the outbox: {e}") from e
    return str(dest.resolve())


def cleanup(staged: str) -> None:
    """Remove a file made by `stage` and its uuid dir; ignore everything else."""
    try:
        real = os.path.realpath(staged)
        parent = Path(real).parent
        if not _UUID_HEX.match(parent.name):
            return
        if not _is_inside(real, outbox_dir()) or parent == Path(os.path.realpath(outbox_dir())):
            return
        os.unlink(real)
        os.rmdir(parent)
    except OSError:
        pass
