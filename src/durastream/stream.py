import errno
import itertools
import os
import threading
import time
import traceback
import zlib
from collections.abc import Callable, Sequence
from typing import BinaryIO

from .codec import HEADER, HEADER_SIZE, iter_frames, pack_frame
from .errors import CorruptStream, StreamClosed, StreamLocked

try:
    import fcntl
except ImportError:  # Windows: no flock, one-writer-per-stream is unenforced
    fcntl = None

__all__ = ["DurableStream", "StreamClosed"]

# fdatasync skips the inode-metadata sync; safe for append and faster.
# Availability: Unix, not macOS, not iOS.
_fsync = getattr(os, "fdatasync", os.fsync)

# How often a read-only view checks the log for another process's appends.
POLL_INTERVAL = 0.05

# flock unavailable on this file system (e.g. some NFS setups)
_LOCK_UNSUPPORTED = {errno.ENOLCK, errno.EOPNOTSUPP, errno.ENOTSUP, errno.ENOSYS}


def _try_lock(f: BinaryIO) -> bool:
    """Take the log's exclusive flock. False: another handle owns it."""
    if fcntl is None:
        return True
    try:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    except OSError as e:
        # ponytail: no flock here, proceed as writer (unenforced, as on Windows)
        if e.errno in _LOCK_UNSUPPORTED:
            return True
        raise
    return True


def _scan(file: str | int, size: int, start: int = 0) -> list[int]:
    """Offsets of every intact frame from byte `start`, read sequentially (no mmap:
    a concurrent truncate by another process must not SIGBUS us). `file` is a
    path, or an fd of our own (still readable after another process unlinks it)."""
    index = [start]
    pos = start
    if isinstance(file, int):
        file = os.dup(file)  # its own handle: closing it leaves ours open
    with open(file, "rb", buffering=1 << 20) as r:
        r.seek(start)
        while pos + HEADER_SIZE <= size:
            header = r.read(HEADER_SIZE)
            if len(header) < HEADER_SIZE:
                break  # file shrank under us
            length, crc = HEADER.unpack(header)
            end = pos + HEADER_SIZE + length
            if end > size:
                break  # torn tail: header promises bytes we don't have
            payload = r.read(length)
            if len(payload) < length or zlib.crc32(payload) != crc:
                break  # file shrank under us, or corruption
            index.append(end)
            pos = end
    return index


def _write_all(f: BinaryIO, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[f.write(view) :]


class DurableStream:
    """Append-only log file for one stream.

    The first handle to open a log takes an exclusive flock on it and becomes the
    writer. Handles in other processes (or other Stores) get a read-only view.
    """

    def __init__(self, meta, name: str, path: str, content_type: str, closed: bool):
        self._meta = meta  # not the Store: see store._Meta
        self.name = name
        self._path = path
        self.content_type = content_type
        self._closed = closed
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._listeners: dict[int, Callable[[int, list[bytes]], object]] = {}
        self._listener_ids = itertools.count(1)
        self._listeners_lock = threading.Lock()
        # One unbuffered handle for everything: a failed write must not linger in
        # a buffer and be re-sent later. Closed by _close_fds() (or GC).
        self._file: BinaryIO | None
        try:
            self._file = open(path, "a+b", buffering=0)  # noqa: SIM115
            self._owner = _try_lock(self._file)
        except OSError as e:
            if e.errno not in (errno.EACCES, errno.EPERM, errno.EROFS):
                raise
            # no write access (permissions, read-only mount): a read-only view
            self._file = open(path, "rb", buffering=0)  # noqa: SIM115
            self._owner = False
        # A forked child shares the lock (flock belongs to the open file), so only
        # the process that took it may write.
        self._pid = os.getpid()
        self._index = self._recover()  # byte offset of each record; last = end of log

    def _recover(self) -> list[int]:
        """Scan + CRC-verify the log and build the index. The writer truncates a
        torn tail so appends stay contiguous; readers leave the file alone."""
        assert self._file is not None
        fd = self._file.fileno()
        size = os.fstat(fd).st_size
        index = _scan(self._path, size)
        if self._owner and index[-1] != size:
            # ponytail: torn/corrupt tail, drop it so appends stay contiguous.
            os.ftruncate(fd, index[-1])
            _fsync(fd)
        return index

    @property
    def next_offset(self) -> int:
        return len(self._index) - 1

    @property
    def closed(self) -> bool:
        """True once closed, deleted, or disabled after a failed write."""
        return self._closed

    @property
    def writable(self) -> bool:
        """True when this handle holds the log's lock in this process (can append)."""
        return self._owner and self._pid == os.getpid()

    def refresh(self) -> bool:
        """Read-only view: pick up the records and the close another process made
        since the last look. True if anything changed. A no-op on the writer.

        Only scans the bytes past the known end, and reads `closed` from the
        metadata (a missing row means deleted, so closed too).
        """
        if self.writable:
            return False
        start = self.next_offset
        with self._cond:
            if self._file is None:
                return False
            closed = self._closed
            if not closed:
                rows = self._meta.execute(
                    "SELECT closed FROM streams WHERE name=?", (self.name,)
                )
                closed = not rows or bool(rows[0][0])
            # Scan after reading `closed`: the writer persists it after its last
            # fsync, so a stream seen closed is complete once this scan is done.
            fd = self._file.fileno()
            end = self._index[-1]
            size = os.fstat(fd).st_size
            grown = _scan(fd, size, end)[1:] if size > end else []
            self._index.extend(grown)
            changed = bool(grown) or closed != self._closed
            self._closed = closed
            if changed:
                self._cond.notify_all()
        if changed:
            self._notify(start, [])  # wake async waiters; they read from disk
        return changed

    def add_listener(self, callback: Callable[[int, list[bytes]], object]) -> int:
        """Call `callback(start, records)` after every change.

        After an append: the records it just made durable and the offset of the
        first one. After a close or delete: `(next_offset, [])`. Runs in the thread
        that made the change, outside all locks; keep it quick. Exceptions are
        printed and ignored. Returns an id for remove_listener.

        A change already in flight in another thread may still call it once after
        remove_listener returns.
        """
        with self._listeners_lock:
            lid = next(self._listener_ids)
            self._listeners[lid] = callback
            return lid

    def remove_listener(self, lid: int) -> bool:
        """Stop calling a listener. False if `lid` wasn't registered."""
        with self._listeners_lock:
            return self._listeners.pop(lid, None) is not None

    def _notify(self, start: int, records: list[bytes]) -> None:
        with self._listeners_lock:  # snapshot: listeners may (un)register
            callbacks = list(self._listeners.values())
        for callback in callbacks:
            try:
                callback(start, records)
            except Exception:  # noqa: BLE001 - a listener must never fail a durable append
                traceback.print_exc()

    def _notify_closed(self) -> None:
        self._notify(self.next_offset, [])

    def append(self, payload: bytes | bytearray) -> int:
        """Frame + fsync one record. Returns the new next_offset."""
        return self.append_many([payload])

    def append_many(self, payloads: Sequence[bytes | bytearray]) -> int:
        """Frame + fsync a batch of records in one flush. Returns new next_offset."""
        records = [p if type(p) is bytes else bytes(p) for p in payloads]
        try:
            end = self._append_locked(records)
        except BaseException:
            self._notify(self.next_offset, [])  # e.g. disabled after a failed write
            raise
        if records:  # after the lock is released, with exactly the records now durable
            self._notify(end - len(records), records)
        return end

    def _append_locked(self, payloads: Sequence[bytes]) -> int:
        frames = [pack_frame(p) for p in payloads]  # outside the lock
        with self._cond:
            if self._closed:
                raise StreamClosed(self.name)
            if not self.writable:
                raise StreamLocked(self.name)
            if not frames:
                return self.next_offset
            if self._file is None:
                raise StreamClosed(self.name)
            fd = self._file.fileno()
            end = self._index[-1]
            try:
                _write_all(self._file, b"".join(frames))
                _fsync(fd)
            except OSError:
                # A partial frame would shift every later record, and after a
                # failed fsync the page cache is in an unknown state ("fsyncgate"):
                # cut back to the last durable end. If even that fails, refuse
                # further appends.
                try:
                    os.ftruncate(fd, end)
                    _fsync(fd)
                except OSError:
                    self._closed = True
                    self._cond.notify_all()
                raise
            for frame in frames:
                end += len(frame)
                self._index.append(end)
            self._cond.notify_all()
            return self.next_offset

    def read(self, offset: int = 0, end: int | None = None) -> list[bytes]:
        """Record payloads for [offset, end), checksum-verified."""
        with self._lock:
            last = self.next_offset
            end = last if end is None else min(end, last)
            offset = max(offset, 0)
            if offset >= end:
                return []
            if self._file is None:
                raise StreamClosed(self.name)
            start_byte = self._index[offset]
            want = self._index[end] - start_byte
            self._file.seek(start_byte)
            chunks, got = [], 0
            while got < want:
                chunk = self._file.read(want - got)
                if not chunk:
                    raise CorruptStream(f"{self.name}: log is shorter than its index")
                chunks.append(chunk)
                got += len(chunk)
        records = [payload for payload, _ in iter_frames(b"".join(chunks))]
        if len(records) != end - offset:
            raise CorruptStream(
                f"{self.name}: record {offset + len(records)} fails its checksum"
            )
        return records

    def subscribe(self, offset: int = 0):
        """Tail -f: yield records from `offset`, then block for new ones.

        Woken by appends in this process. A read-only view polls the log every
        POLL_INTERVAL seconds for the writer process's appends instead.
        Ends when the stream is closed (or deleted) and drained.
        """
        if not self.writable:
            yield from self._poll(offset)
            return
        while True:
            batch = self.read(offset)
            yield from batch
            offset += len(batch)
            with self._cond:
                while self.next_offset <= offset and not self._closed:
                    self._cond.wait()
                if self._closed and self.next_offset <= offset:
                    return

    def _poll(self, offset: int):
        while True:
            batch = self.read(offset)
            yield from batch
            offset += len(batch)
            if self._closed and self.next_offset <= offset:
                return
            if not batch and not self.refresh():
                time.sleep(POLL_INTERVAL)

    def close(self) -> None:
        """Mark the stream closed (persisted). Reads still work."""
        try:
            with self._cond:
                if not self.writable:
                    raise StreamLocked(self.name)
                # persist first, so memory never claims a state the disk doesn't have
                self._meta.execute(
                    "UPDATE streams SET closed=1 WHERE name=?", (self.name,)
                )
                self._closed = True
                self._cond.notify_all()
        finally:
            self._notify(self.next_offset, [])

    def _close_fds(self) -> None:
        """Release the file handle (and the lock) on delete / store close; wakes
        blocked subscribers. The store calls _notify_closed() once it has released its own
        lock, so listeners never run under it."""
        with self._cond:
            if self._file is not None:
                self._file.close()
                self._file = None
            self._owner = False
            self._closed = True
            self._cond.notify_all()
