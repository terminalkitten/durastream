"""One writer process, readers in another: a read-only view follows the live log."""

import asyncio
import multiprocessing
import tempfile
import time

import pytest

from durastream import AsyncStore, Store
from durastream.stream import fcntl

# Without flock (Windows) every handle is a writer, so nothing is read-only to follow.
pytestmark = pytest.mark.skipif(
    fcntl is None, reason="needs flock: one writer per stream"
)

SPAWN = multiprocessing.get_context("spawn")
COUNT = 200


def write(root: str, ready, go, end: str) -> None:
    """Writer process: create the stream, wait for the reader, append, then end it."""
    store = Store(root)
    s = store.create("t")
    s.append(b"r0")
    ready.set()
    go.wait(10)
    for i in range(1, COUNT):
        s.append(f"r{i}".encode())
        if i % 50 == 0:
            time.sleep(0.02)  # let the reader catch up and wait for more
    if end == "close":
        s.close()  # straight after the last append: the reader must still get it all
    else:
        store.delete("t")
    store.close()


def start_writer(root: str, end: str = "close"):
    ready, go = SPAWN.Event(), SPAWN.Event()
    proc = SPAWN.Process(target=write, args=(root, ready, go, end))
    proc.start()
    assert ready.wait(30)
    return proc, go


EXPECTED = [f"r{i}".encode() for i in range(COUNT)]


def test_sync_subscribe_follows_another_process():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
        proc, go = start_writer(root)
        s = Store(root).open("t")
        assert not s.writable
        go.set()
        assert list(s.subscribe(0)) == EXPECTED
        assert s.closed
        proc.join(10)


async def test_async_subscribe_follows_another_process():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
        proc, go = start_writer(root)
        s = await AsyncStore(root).open("t")
        assert not s.writable
        go.set()
        assert [r async for r in s.subscribe(0)] == EXPECTED
        assert await s.wait(COUNT) is False  # closed, nothing past the end
        proc.join(10)


async def test_async_subscribe_resumes_from_an_offset():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
        proc, go = start_writer(root)
        s = await AsyncStore(root).open("t")
        go.set()
        assert [r async for r in s.subscribe(150)] == EXPECTED[150:]
        proc.join(10)


@pytest.mark.parametrize("asynchronous", [False, True])
def test_a_delete_by_the_writer_ends_the_reader(asynchronous):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
        proc, go = start_writer(root, end="delete")
        if asynchronous:

            async def tail():
                s = await AsyncStore(root).open("t")
                go.set()
                return [r async for r in s.subscribe(0)]

            got = asyncio.run(asyncio.wait_for(tail(), 30))
        else:
            s = Store(root).open("t")
            go.set()
            got = list(s.subscribe(0))
        assert got == EXPECTED  # unlinked, but the open file still reads
        proc.join(10)


def test_refresh_is_a_no_op_on_the_writer():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
        s = Store(root).create("t")
        s.append(b"a")
        assert s.writable and s.refresh() is False


def test_a_second_store_in_this_process_sees_new_records_after_refresh():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
        writer = Store(root).create("t")
        writer.append(b"a")
        reader = Store(root).open("t")
        assert not reader.writable
        writer.append(b"b")
        assert reader.read(0) == [b"a"]  # a snapshot until refreshed
        assert reader.refresh() is True
        assert reader.read(0) == [b"a", b"b"]
        assert reader.refresh() is False  # nothing new
        writer.close()
        assert reader.refresh() is True and reader.closed
