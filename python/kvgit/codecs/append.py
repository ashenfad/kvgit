"""Chunk growing byte strings while sharing complete prefixes across commits."""

from typing import Any

from .base import ChunkReader, ChunkSink

_BLOCK = 256 * 1024
_MIN = 1024


class AppendBytesCodec:
    """Externalize plain bytes of at least 1 KiB, including nested values.

    Pass ``codec=compose(AppendBytesCodec())`` to a pickle-based repository.
    Writing and reading still process the full value. The savings come
    from retaining unchanged chunks once across successive appends.
    """

    name = "append-bytes-v1"

    def try_externalize(
        self, obj: Any, sink: ChunkSink
    ) -> tuple[int, list[str], bytes] | None:
        # A bytes subclass may have its own pickle state.
        if type(obj) is not bytes or len(obj) < _MIN:
            return None

        # The same bytes always split the same way, regardless of the append
        # history. After the full blocks, each smaller size occurs at most
        # once. A short append usually changes only the inline suffix.
        refs = []
        rest = memoryview(obj)
        size = _BLOCK
        while size >= _MIN:
            while len(rest) >= size:
                refs.append(sink.put(rest[:size]))
                rest = rest[size:]
            size //= 2
        return len(obj), refs, bytes(rest)

    def materialize(self, token: Any, reader: ChunkReader) -> bytes:
        length, refs, tail = token
        chunks = reader.get_many(refs)
        parts = [chunks[ref] for ref in refs]
        parts.append(tail)
        data = b"".join(parts)
        if len(data) != length:
            raise ValueError("wrong length for chunked bytes")
        return data
