"""Canonical JSON for trusted local storage. Rebuild only declared record types."""

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import is_dataclass
from enum import StrEnum
from functools import cache
from types import MappingProxyType, UnionType
from typing import Any, TypeAliasType, cast, get_args, get_origin, get_type_hints


def _encode(value: object) -> object:
    if isinstance(value, MappingProxyType):
        return dict(cast(Mapping[str, object], value))
    if is_dataclass(value):
        return {k: getattr(value, k) for k in _shape(type(value))[2]}
    raise TypeError(type(value).__name__)


def dump(value: object) -> bytes:
    return json.dumps(
        value, default=_encode, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()


def digest(value: object) -> str:
    return hashlib.sha256(dump(value)).hexdigest()


@cache
def _shape(kind: Any) -> tuple[Any, tuple[Any, ...], dict[str, Any]]:
    return get_origin(kind), get_args(kind), get_type_hints(kind) if is_dataclass(kind) else {}


def _build(kind: Any, value: Any, decoding: bool) -> Any:
    # Validate even annotated objects: a third-party provider can ignore type hints.
    if isinstance(kind, TypeAliasType):
        return _build(kind.__value__, value, decoding)
    if kind is object:
        if issubclass(type(value), Mapping):
            kind = Mapping[str, object]
        elif type(value) in (tuple, list):
            kind = tuple[object, ...]
        elif type(value) in (str, int, float, bool, type(None)):
            kind = type(cast(object, value))
        else:
            raise ValueError("non JSON attribute")
    if kind in (str, int, bool, float, type(None)):
        if type(value) is kind and (kind is not float or math.isfinite(value)):
            return value
        raise ValueError(f"expected {kind}")
    origin, args, hints = _shape(kind)
    if origin is UnionType:
        for variant in args:
            try:
                return _build(variant, value, decoding)
            except ValueError:
                pass
        raise ValueError(f"expected {kind}")
    if origin is tuple and isinstance(value, (tuple, list)):
        return tuple(_build(args[0], item, decoding) for item in cast(tuple[object, ...], value))
    if origin is Mapping and isinstance(value, Mapping):
        items = cast(Mapping[object, object], value)
        if any(type(k) is not str for k in items):
            raise ValueError("non-string key")
        return MappingProxyType({k: _build(args[1], v, decoding) for k, v in items.items()})
    if hints:
        raw = cast(
            dict[str, Any],
            value
            if decoding
            else {k: getattr(value, k) for k in hints}
            if type(value) is kind
            else {},
        )
        if type(raw) is not dict or raw.keys() != hints.keys():
            raise ValueError(f"invalid {kind.__name__}")
        return kind(**{k: _build(t, raw[k], decoding) for k, t in hints.items()})
    if isinstance(kind, type) and issubclass(kind, StrEnum) and (decoding or type(value) is kind):
        return kind(value)
    raise ValueError(f"invalid {kind}")


def freeze[T](value: T) -> T:
    return _build(type(value), value, False)


def load[T](kind: type[T], data: bytes | str) -> T:
    return _build(kind, json.loads(data), True)
