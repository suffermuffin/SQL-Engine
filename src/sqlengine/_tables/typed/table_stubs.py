from __future__ import annotations
from typing import Any, overload

from sqlengine._types import SqlValue
from sqlengine.exceptions import TableIndexError

from .statements.select import SelectTyped
from .column import Column
from .clause import Clause


class GetItemBuilder[T : SqlValue, *Ts]:

    @property
    def select(self) -> SelectTyped: ...
    
    @overload
    def __getitem__(
        self, key : Clause
    ) -> SelectTyped[T, *Ts]: ...
    @overload
    def __getitem__[CT : SqlValue](
        self, key : Column[CT]
    ) -> SelectTyped[CT]: ...
    @overload
    def __getitem__[CT : SqlValue](
        self, key : slice[Column[CT], Clause | None, None]
    ) -> SelectTyped[CT]: ...
    @overload
    def __getitem__(
        self, key : slice[None, Clause | None, None]
    ) -> SelectTyped[T, *Ts]: ...
    
    # Tuple overloads
    @overload
    def __getitem__[A : SqlValue](
        self, key : tuple[Column[A]]
    ) -> SelectTyped[A]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue](
        self, key : tuple[Column[A], Column[B]]
    ) -> SelectTyped[A, B]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue](
        self, key : tuple[Column[A], Column[B], Column[C]]
    ) -> SelectTyped[A, B, C]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue](
        self, key : tuple[Column[A], Column[B], Column[C], Column[D]]
    ) -> SelectTyped[A, B, C, D]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue](
        self, key : tuple[Column[A], Column[B], Column[C], Column[D], Column[E]]
    ) -> SelectTyped[A, B, C, D, E]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue](
        self, key : tuple[Column[A], Column[B], Column[C], Column[D], Column[E], Column[F]]
    ) -> SelectTyped[A, B, C, D, E, F]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue](
        self, key : tuple[Column[A], Column[B], Column[C], Column[D], Column[E], Column[F], Column[G]]
    ) -> SelectTyped[A, B, C, D, E, F, G]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue](
        self, key : tuple[Column[A], Column[B], Column[C], Column[D], Column[E], Column[F], Column[G], Column[H]]
    ) -> SelectTyped[A, B, C, D, E, F, G, H]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue, I : SqlValue](
        self, key : tuple[Column[A], Column[B], Column[C], Column[D], Column[E], Column[F], Column[G], Column[H], Column[I]]
    ) -> SelectTyped[A, B, C, D, E, F, G, H, I]: ...

    # slice overloads
    @overload
    def __getitem__[A : SqlValue](
        self, key : slice[tuple[Column[A]], Clause | None, None]
    ) -> SelectTyped[A]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue](
        self, key : slice[tuple[Column[A], Column[B]], Clause | None, None]
    ) -> SelectTyped[A, B]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue](
        self, key : slice[tuple[Column[A], Column[B], Column[C]], Clause | None, None]
    ) -> SelectTyped[A, B, C]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue](
        self, key : slice[tuple[Column[A], Column[B], Column[C], Column[D]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue](
        self, key : slice[tuple[Column[A], Column[B], Column[C], Column[D], Column[E]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue](
        self, key : slice[tuple[Column[A], Column[B], Column[C], Column[D], Column[E], Column[F]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E, F]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue](
        self, key : slice[tuple[Column[A], Column[B], Column[C], Column[D], Column[E], Column[F], Column[G]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue](
        self, key : slice[tuple[Column[A], Column[B], Column[C], Column[D], Column[E], Column[F], Column[G], Column[H]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G, H]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue, I : SqlValue](
        self, key : slice[tuple[Column[A], Column[B], Column[C], Column[D], Column[E], Column[F], Column[G], Column[H], Column[I]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G, H, I]: ...

    def __getitem__(
            self, key : Clause | Column | tuple[Column, ...] | slice[Column[Any] | tuple[Column[Any], ...] | None, Clause | None, None]
        ) -> SelectTyped:

        if isinstance(key, Clause):
            return self.select.where(key)

        if isinstance(key, Column):
            return self.select(key)

        if isinstance(key, tuple):
            if not all(isinstance(v, Column) for v in key) or len(key) < 1:
                raise TableIndexError("Keys in tuple for __get_item__ must be `Column`")

            return self.select(*key)

        if not isinstance(key, slice):
            raise TableIndexError(f"Unexpected key type in __get_item__: {type(key)}")

        cols, clause, step = key.start, key.stop, key.step

        if step is not None:
            raise TableIndexError("`__getitem__` slice does not support step argument")
        
        rcols : tuple[Column[Any], ...]

        if cols is None:
            rcols = ()

        elif isinstance(cols, tuple):
            if not all(isinstance(v, Column) for v in cols) or len(cols) < 1:
                raise TableIndexError("Keys in tuple for __get_item__ must be `Column`")
            rcols = cols

        else:
            rcols = (cols, )

        if clause is not None:
            return self.select(*rcols).where(clause)

        return self.select(*rcols)