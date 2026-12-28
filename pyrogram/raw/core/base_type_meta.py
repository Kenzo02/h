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

from functools import reduce
from importlib import import_module
from operator import or_
from typing import Any, get_args

_TL_OBJECT: type | None = None


def _get_tl_object() -> type:
    global _TL_OBJECT
    if _TL_OBJECT is None:
        from .tl_object import TLObject

        _TL_OBJECT = TLObject
    return _TL_OBJECT


class BaseTypeMeta(type):
    def _resolve_union_types(cls) -> Any:
        cached = cls.__dict__.get("_cached_union_types")
        if cached is not None:
            return cached
        specs = getattr(cls, "_union_type_specs", None)
        if specs is not None:
            resolved = tuple(
                getattr(import_module(mod_path), attr_name)
                for mod_path, attr_name in specs
            )
            union = resolved[0] if len(resolved) == 1 else reduce(or_, resolved)
            cls._cached_union_types = union
            return union
        return cls.__dict__["__union_types__"]

    @property
    def __union_types__(cls) -> Any:
        return cls._resolve_union_types()

    def __instancecheck__(cls, instance: Any) -> bool:
        qualnames = getattr(cls, "_member_qualnames", None)
        if qualnames is not None:
            tl_object = _get_tl_object()
            if not isinstance(instance, tl_object):
                return False
            inst_type = type(instance)
            if getattr(inst_type, "QUALNAME", None) in qualnames:
                return True
            for base in inst_type.__mro__[1:]:
                if base is tl_object or base is object:
                    break
                if getattr(base, "QUALNAME", None) in qualnames:
                    return True
            return False
        union = cls.__union_types__
        args = get_args(union)
        return isinstance(instance, args or union)

    def __subclasscheck__(cls, subclass: Any) -> bool:
        if not isinstance(subclass, type):
            raise TypeError("issubclass() arg 1 must be a class")
        qualnames = getattr(cls, "_member_qualnames", None)
        if qualnames is not None:
            if subclass is cls:
                return True
            tl_object = _get_tl_object()
            if not issubclass(subclass, tl_object):
                return False
            for base in subclass.__mro__:
                if base is tl_object or base is object:
                    break
                if getattr(base, "QUALNAME", None) in qualnames:
                    return True
            return False
        union = cls.__union_types__
        args = get_args(union)
        return issubclass(subclass, args or union)
