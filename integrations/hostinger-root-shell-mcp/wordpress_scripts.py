"""Load trusted, image-bundled WordPress scripts for the existing WP-CLI adapter.

The transport sends the exact PHP body to wp eval. Script names are selected
by server code, not by clients. Missing or malformed package data fails closed.
"""
from pathlib import Path

_DIRECTORY = Path(__file__).resolve().parent / "application_scripts" / "wordpress"
_SCRIPTS = frozenset({"template_read.php", "template_write.php",
                      "url_options_write.php", "content_inventory.php",
                      "row_reconcile.php"})


def script_body(name):
    if name not in _SCRIPTS:
        raise ValueError("wordpress_script_not_registered")
    path = _DIRECTORY / name
    if path.is_symlink() or not path.is_file():
        raise ValueError("wordpress_script_missing")
    raw = path.read_bytes()
    if not raw.startswith(b"<?php\n") or not raw.endswith(b"\n"):
        raise ValueError("wordpress_script_invalid")
    return raw[5:].decode("utf-8")
