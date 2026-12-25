"""Best-effort Linux cross-process wake hints for the durable job store.

No message contains job data or grants authority. Only persisted receipts and
coordinator locks determine execution state. Unsupported or unavailable
notifications leave the existing periodic scheduler fallback in place.
"""
import ctypes
import os
import struct
import sys

_ATTRIB = 0x00000004
_MOVE_SELF = 0x00000800
_DELETE_SELF = 0x00000400
_OVERFLOW = 0x00004000
_IGNORED = 0x00008000
_ONLYDIR = 0x01000000
_DONT_FOLLOW = 0x02000000
_HEADER = struct.Struct("iIII")


def notify(root):
    """Touch the existing store directory after publishing evidence."""
    try:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.utime(fd, None)
        finally:
            os.close(fd)
        return True
    except (OSError, NotImplementedError, AttributeError, ValueError):
        return False


class StoreWake:
    """One nonblocking inotify descriptor per service, no worker or socket."""

    def __init__(self, root, loop, callback):
        self.root = root
        self.loop = loop
        self.callback = callback
        self.fd = None

    def start(self):
        if self.fd is not None:
            return True
        if not sys.platform.startswith("linux"):
            return False
        fd = None
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            init = libc.inotify_init1
            init.argtypes = [ctypes.c_int]
            init.restype = ctypes.c_int
            add = libc.inotify_add_watch
            add.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
            add.restype = ctypes.c_int
            fd = init(os.O_NONBLOCK | os.O_CLOEXEC)
            if fd < 0:
                return False
            mask = _ATTRIB | _MOVE_SELF | _DELETE_SELF | _ONLYDIR | _DONT_FOLLOW
            if add(fd, os.fsencode(self.root), mask) < 0:
                return False
            self.loop.add_reader(fd, self._ready)
            self.fd = fd
            fd = None
            return True
        except (OSError, AttributeError, NotImplementedError, RuntimeError, ValueError):
            return False
        finally:
            if fd is not None and fd >= 0:
                os.close(fd)

    def _ready(self):
        if self.fd is None:
            return
        try:
            data = os.read(self.fd, 65536)
        except BlockingIOError:
            return
        except OSError:
            self.close()
            self.callback()
            return
        offset = 0
        wake = False
        invalid = not data
        while offset + _HEADER.size <= len(data):
            _, mask, _, length = _HEADER.unpack_from(data, offset)
            offset += _HEADER.size + length
            if mask & (_MOVE_SELF | _DELETE_SELF | _IGNORED):
                invalid = True
            if mask & _OVERFLOW or (mask & _ATTRIB and length == 0):
                wake = True
        if invalid:
            self.close()
        if wake or invalid:
            self.callback()

    def close(self):
        fd, self.fd = self.fd, None
        if fd is not None:
            try:
                self.loop.remove_reader(fd)
            finally:
                os.close(fd)
