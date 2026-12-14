#  Kurigram - Telegram MTProto API Client Library for Python
#
#  Copyright (C) 2017-present Dan <https://github.com/delivrance>
#  Copyright (C) 2024-present KurimuzonAkuma <https://github.com/KurimuzonAkuma>
#
#  This file is part of Kurigram.
#
#  Kurigram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Kurigram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Kurigram. If not, see <https://www.gnu.org/licenses/>.

from __future__ import annotations as _annotations

from importlib import import_module
from typing import Any


class LazyObjectsDict(dict[int, Any]):
    """Dictionary of TL constructor ID -> class loaded lazily on first lookup.

    Inherits directly from ``dict`` so CPython's C ``dict.__getitem__`` handles
    every cached hit with zero Python call overhead, invoking ``__missing__``
    only once per constructor ID.
    """

    __slots__ = ("_specs",)

    def __init__(self, specs: dict[int, tuple[str, str]]) -> None:
        super().__init__()
        self._specs = specs

    def __missing__(self, key: int) -> Any:
        spec = self._specs.get(key)
        if spec is None:
            raise KeyError(key)
        mod_path, attr_name = spec
        cls = getattr(import_module(mod_path), attr_name)
        dict.__setitem__(self, key, cls)
        return cls

    def __contains__(self, key: object) -> bool:
        return dict.__contains__(self, key) or key in self._specs

    def get(self, key: int, default: Any = None) -> Any:
        if dict.__contains__(self, key):
            return dict.__getitem__(self, key)
        if key in self._specs:
            return self[key]
        return default

    def _materialize_all(self) -> None:
        if len(self) < len(self._specs):
            for key in self._specs:
                if not dict.__contains__(self, key):
                    self[key]
        else:
            for key in self._specs:
                if not dict.__contains__(self, key):
                    self[key]

    def __len__(self) -> int:
        if not dict.__len__(self):
            return len(self._specs)
        extra = sum(1 for key in dict.keys(self) if key not in self._specs)
        return len(self._specs) + extra

    def __iter__(self):
        seen: set[int] = set()
        for key in self._specs:
            seen.add(key)
            yield key
        for key in dict.keys(self):
            if key not in seen:
                yield key

    def keys(self):
        self._materialize_all()
        return super().keys()

    def values(self):
        self._materialize_all()
        return super().values()

    def items(self):
        self._materialize_all()
        return super().items()

    def copy(self) -> dict[int, Any]:
        self._materialize_all()
        return dict(self)

    def setdefault(self, key: int, default: Any = None) -> Any:
        if key in self:
            return self[key]
        dict.__setitem__(self, key, default)
        return default

    def pop(self, key: int, *args: Any) -> Any:
        if len(args) > 1:
            raise TypeError(f"pop expected at most 2 arguments, got {1 + len(args)}")
        if dict.__contains__(self, key):
            self._specs.pop(key, None)
            return dict.pop(self, key)
        if key in self._specs:
            value = self[key]
            self._specs.pop(key, None)
            dict.pop(self, key, None)
            return value
        if args:
            return args[0]
        raise KeyError(key)

    def __delitem__(self, key: int) -> None:
        in_dict = dict.__contains__(self, key)
        in_specs = key in self._specs
        if not in_dict and not in_specs:
            raise KeyError(key)
        self._specs.pop(key, None)
        if in_dict:
            dict.__delitem__(self, key)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, dict):
            self._materialize_all()
            if isinstance(other, LazyObjectsDict):
                other._materialize_all()
            return dict.__eq__(self, other)
        return NotImplemented

    def __ne__(self, other: object) -> bool:
        eq = self.__eq__(other)
        return NotImplemented if eq is NotImplemented else not eq

    def __or__(self, other: Any) -> Any:
        if not isinstance(other, dict):
            return NotImplemented
        self._materialize_all()
        if isinstance(other, LazyObjectsDict):
            other._materialize_all()
        return dict.__or__(self, other)

    def __ror__(self, other: Any) -> Any:
        if not isinstance(other, dict):
            return NotImplemented
        self._materialize_all()
        if isinstance(other, LazyObjectsDict):
            other._materialize_all()
        return dict.__ror__(self, other)
