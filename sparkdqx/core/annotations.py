"""
sparkdqx.core.annotations
~~~~~~~~~~~~~~~~~~~~~~~~~~
``@dq_pillar`` decorator that attaches DQ pillar metadata to check classes.

Publisher : ajslab
Author    : ajslab
Product   : ajslab-sparkdqx
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Type

if TYPE_CHECKING:
    from sparkdqx.core.constants import Pillar

_DQ_PILLARS_ATTR = "__dq_pillars__"


def dq_pillar(*pillars: "Pillar"):
    """Class decorator that annotates a check with one or more DQ pillars.

    Usage::

        @dq_pillar(Pillar.COMPLETENESS)
        class IsNotNullCheck(BaseCheck): ...

        @dq_pillar(Pillar.VALIDITY, Pillar.CONFORMITY)
        class RegexCheck(BaseCheck): ...

    The decorated class gains a ``__dq_pillars__`` class attribute containing
    the list of assigned pillars. The engine reads this attribute when building
    the ``ValidationSummary``.
    """
    if not pillars:
        raise ValueError("@dq_pillar requires at least one Pillar argument.")

    def decorator(cls: Type) -> Type:
        setattr(cls, _DQ_PILLARS_ATTR, list(pillars))
        return cls

    return decorator


def get_pillars(cls: Type) -> list:
    """Return the DQ pillars assigned to a check class (empty list if none)."""
    return getattr(cls, _DQ_PILLARS_ATTR, [])
