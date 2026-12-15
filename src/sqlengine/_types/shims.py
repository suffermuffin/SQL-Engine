"""
Typing features that are missing from stdlib of the minimal supported python version.

Type checkers bundle stubs for `typing_extensions`, so they resolve it even when it's
not installed. At runtime it's never imported, which keeps the package dependency free.
"""
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing_extensions import deprecated

else:
    def deprecated(message, /, *, category=DeprecationWarning, stacklevel=1):
        """ Does nothing at runtime, use only to mark `@overload` signatures """
        return lambda obj: obj


__all__ = ["deprecated"]
