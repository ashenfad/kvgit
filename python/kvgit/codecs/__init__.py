"""Chunked codecs for kvgit.

A chunked codec externalizes large sub-values (numpy buffers, Arrow
tables, ...) as content-addressed chunks stored in a separate
namespace, so equal data is stored once across keys, commits, and
branches.

Quick start::

    import kvgit
    from kvgit.codecs import compose
    from kvgit.codecs.numpy import NumpyCodec

    wt = kvgit.open(codec=compose(NumpyCodec()))   # or codec="scientific"

A composed pair is an ordinary ``(encoder, decoder)`` codec whose
functions take a ``ChunkSink`` / ``ChunkReader`` second argument; a
repository detects the extended arity automatically.
"""

from __future__ import annotations

from .append import _BLOCK, AppendBytesCodec
from .base import ChunkReader, ChunkSink, Codec
from .pickler import (
    ChunkingPickler,
    ChunkingUnpickler,
    decode as _decode,
    encode as _encode,
)


def compose(*codecs: Codec):
    """Build an ``(encoder, decoder)`` pair from a list of codecs.

    The codecs are tried in order during encoding; the first to
    return a non-None token from ``try_externalize`` wins. Plain
    pickling handles anything no codec claims — there is no need to
    register a "pickle codec" explicitly.

    Order matters when codecs claim overlapping types. Put the more
    specific codec first.
    """
    codec_list = list(codecs)

    def encoder(value, sink):
        return _encode(value, sink, codec_list)

    def decoder(blob, reader):
        return _decode(blob, reader, codec_list)

    # Only this composition guarantees a bound on every chunk. The
    # decoder also travels independently of the encoder during upgrades.
    if len(codecs) == 1 and type(codecs[0]) is AppendBytesCodec:
        decoder._max_chunk_bytes = _BLOCK

    return encoder, decoder


def scientific():
    """Return an ``(encoder, decoder)`` pair using scientific codecs.

    Currently composes the numpy codec, which transparently handles
    pandas ``DataFrame`` / ``Series`` block buffers via pandas' pickle
    path. Future scientific codecs (Arrow, etc.) will slot in here
    when both the codec and its dependency are available.

    Raises:
        ImportError: if numpy is not importable in this environment.
            Install with ``pip install kvgit[scientific]``.
    """
    try:
        from .numpy import NumpyCodec
    except ImportError as e:
        raise ImportError(
            "kvgit.codecs.scientific() requires numpy. "
            "Install with `pip install kvgit[scientific]`."
        ) from e
    return compose(NumpyCodec())


# Registry of named codec presets, selected by ``codec="<name>"``.
# Keep this sparse: each preset is a deliberate, well-documented bundle.
_NAMED_PRESETS = {
    "scientific": scientific,
}


def _resolve_named(name: str):
    """Resolve a named codec preset to an ``(encoder, decoder)`` pair.

    Internal helper behind ``codec="<name>"``. Raises
    ``ValueError`` for unknown names with a list of valid options.
    """
    factory = _NAMED_PRESETS.get(name)
    if factory is None:
        raise ValueError(
            f"unknown codec preset {name!r}. "
            f"Available presets: {sorted(_NAMED_PRESETS)}"
        )
    return factory()


__all__ = [
    "AppendBytesCodec",
    "ChunkReader",
    "ChunkSink",
    "ChunkingPickler",
    "ChunkingUnpickler",
    "Codec",
    "compose",
    "scientific",
]
