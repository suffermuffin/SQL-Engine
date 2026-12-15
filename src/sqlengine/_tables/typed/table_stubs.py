from __future__ import annotations
from typing import Any, overload

from sqlengine._types import SqlValue
from sqlengine.exceptions import TableIndexError

from .statements.select import SelectTyped
from .column import _Column
from .clause import Clause, Plain


class GetItemBuilder[T : SqlValue, *Ts]:

    @property
    def select(self) -> SelectTyped: ...
    
    @overload
    def __getitem__(
        self, key : Clause[Plain]
    ) -> SelectTyped[T, *Ts]: ...
    @overload
    def __getitem__[CT : SqlValue](
        self, key : _Column[CT, Any]
    ) -> SelectTyped[CT]: ...
    @overload
    def __getitem__[CT : SqlValue](
        self, key : slice[_Column[CT, Any], Clause[Plain] | None, None]
    ) -> SelectTyped[CT]: ...
    @overload
    def __getitem__(
        self, key : slice[None, Clause[Plain] | None, None]
    ) -> SelectTyped[T, *Ts]: ...
    
    # Tuple overloads
    @overload
    def __getitem__[A : SqlValue](
        self, key : tuple[_Column[A, Any]]
    ) -> SelectTyped[A]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue](
        self, key : tuple[_Column[A, Any], _Column[B, Any]]
    ) -> SelectTyped[A, B]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue](
        self, key : tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any]]
    ) -> SelectTyped[A, B, C]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue](
        self, key : tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any]]
    ) -> SelectTyped[A, B, C, D]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue](
        self, key : tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any]]
    ) -> SelectTyped[A, B, C, D, E]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue](
        self, key : tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any], _Column[F, Any]]
    ) -> SelectTyped[A, B, C, D, E, F]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue](
        self, key : tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any], _Column[F, Any], _Column[G, Any]]
    ) -> SelectTyped[A, B, C, D, E, F, G]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue](
        self, key : tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any], _Column[F, Any], _Column[G, Any], _Column[H, Any]]
    ) -> SelectTyped[A, B, C, D, E, F, G, H]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue, I : SqlValue](
        self, key : tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any], _Column[F, Any], _Column[G, Any], _Column[H, Any], _Column[I, Any]]
    ) -> SelectTyped[A, B, C, D, E, F, G, H, I]: ...

    # slice overloads
    @overload
    def __getitem__[A : SqlValue](
        self, key : slice[tuple[_Column[A, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue](
        self, key : slice[tuple[_Column[A, Any], _Column[B, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A, B]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue](
        self, key : slice[tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A, B, C]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue](
        self, key : slice[tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A, B, C, D]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue](
        self, key : slice[tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A, B, C, D, E]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue](
        self, key : slice[tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any], _Column[F, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A, B, C, D, E, F]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue](
        self, key : slice[tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any], _Column[F, Any], _Column[G, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue](
        self, key : slice[tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any], _Column[F, Any], _Column[G, Any], _Column[H, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G, H]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue, I : SqlValue](
        self, key : slice[tuple[_Column[A, Any], _Column[B, Any], _Column[C, Any], _Column[D, Any], _Column[E, Any], _Column[F, Any], _Column[G, Any], _Column[H, Any], _Column[I, Any]], Clause[Plain] | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G, H, I]: ...

    def __getitem__(
            self, key : Clause[Plain] | _Column | tuple[_Column, ...] | slice[_Column[Any, Any] | tuple[_Column[Any, Any], ...] | None, Clause[Plain] | None, None]
        ) -> SelectTyped:

        if isinstance(key, Clause):
            return self.select.where(key)

        if isinstance(key, _Column):
            return self.select(key)

        if isinstance(key, tuple):
            if not all(isinstance(v, _Column) for v in key) or len(key) < 1:
                raise TableIndexError("Keys in tuple for __get_item__ must be `_BasicCol`")

            return self.select(*key)

        if not isinstance(key, slice):
            raise TableIndexError(f"Unexpected key type in __get_item__: {type(key)}")

        cols, clause, step = key.start, key.stop, key.step

        if step is not None:
            raise TableIndexError("`__getitem__` slice does not support step argument")
        
        rcols : tuple[_Column[Any, Any], ...]

        if cols is None:
            rcols = ()

        elif isinstance(cols, tuple):
            if not all(isinstance(v, _Column) for v in cols) or len(cols) < 1:
                raise TableIndexError("Keys in tuple for __get_item__ must be `_BasicCol`")
            rcols = cols

        else:
            rcols = (cols, )

        if clause is not None:
            return self.select(*rcols).where(clause)

        return self.select(*rcols)