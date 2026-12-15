from __future__ import annotations
from typing import Any, overload

from sqlengine._types import SqlValue
from sqlengine.exceptions import TableIndexError

from .statements.select import SelectTyped
from .column import _BasicCol
from .clause import Clause, Plain, Aggregate


class GetItemBuilder[T : SqlValue, *Ts]:

    @property
    def select(self) -> SelectTyped: ...
    
    @overload
    def __getitem__(
        self, key : Clause
    ) -> SelectTyped[T, *Ts]: ...
    @overload
    def __getitem__[CT : SqlValue](
        self, key : _BasicCol[CT, Any]
    ) -> SelectTyped[CT]: ...
    @overload
    def __getitem__[CT : SqlValue](
        self, key : slice[_BasicCol[CT, Any], Clause | None, None]
    ) -> SelectTyped[CT]: ...
    @overload
    def __getitem__(
        self, key : slice[None, Clause | None, None]
    ) -> SelectTyped[T, *Ts]: ...
    
    # Tuple overloads
    @overload
    def __getitem__[A : SqlValue](
        self, key : tuple[_BasicCol[A, Any]]
    ) -> SelectTyped[A]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue](
        self, key : tuple[_BasicCol[A, Any], _BasicCol[B, Any]]
    ) -> SelectTyped[A, B]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue](
        self, key : tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any]]
    ) -> SelectTyped[A, B, C]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue](
        self, key : tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any]]
    ) -> SelectTyped[A, B, C, D]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue](
        self, key : tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any]]
    ) -> SelectTyped[A, B, C, D, E]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue](
        self, key : tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any], _BasicCol[F, Any]]
    ) -> SelectTyped[A, B, C, D, E, F]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue](
        self, key : tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any], _BasicCol[F, Any], _BasicCol[G, Any]]
    ) -> SelectTyped[A, B, C, D, E, F, G]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue](
        self, key : tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any], _BasicCol[F, Any], _BasicCol[G, Any], _BasicCol[H, Any]]
    ) -> SelectTyped[A, B, C, D, E, F, G, H]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue, I : SqlValue](
        self, key : tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any], _BasicCol[F, Any], _BasicCol[G, Any], _BasicCol[H, Any], _BasicCol[I, Any]]
    ) -> SelectTyped[A, B, C, D, E, F, G, H, I]: ...

    # slice overloads
    @overload
    def __getitem__[A : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any]], Clause | None, None]
    ) -> SelectTyped[A]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any], _BasicCol[B, Any]], Clause | None, None]
    ) -> SelectTyped[A, B]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any]], Clause | None, None]
    ) -> SelectTyped[A, B, C]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any], _BasicCol[F, Any]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E, F]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any], _BasicCol[F, Any], _BasicCol[G, Any]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any], _BasicCol[F, Any], _BasicCol[G, Any], _BasicCol[H, Any]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G, H]: ...

    @overload
    def __getitem__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue, I : SqlValue](
        self, key : slice[tuple[_BasicCol[A, Any], _BasicCol[B, Any], _BasicCol[C, Any], _BasicCol[D, Any], _BasicCol[E, Any], _BasicCol[F, Any], _BasicCol[G, Any], _BasicCol[H, Any], _BasicCol[I, Any]], Clause | None, None]
    ) -> SelectTyped[A, B, C, D, E, F, G, H, I]: ...

    def __getitem__(
            self, key : Clause | _BasicCol | tuple[_BasicCol, ...] | slice[_BasicCol[Any, Any] | tuple[_BasicCol[Any, Any], ...] | None, Clause | None, None]
        ) -> SelectTyped:

        if isinstance(key, Clause):
            return self.select.where(key)

        if isinstance(key, _BasicCol):
            return self.select(key)

        if isinstance(key, tuple):
            if not all(isinstance(v, _BasicCol) for v in key) or len(key) < 1:
                raise TableIndexError("Keys in tuple for __get_item__ must be `_BasicCol`")

            return self.select(*key)

        if not isinstance(key, slice):
            raise TableIndexError(f"Unexpected key type in __get_item__: {type(key)}")

        cols, clause, step = key.start, key.stop, key.step

        if step is not None:
            raise TableIndexError("`__getitem__` slice does not support step argument")
        
        rcols : tuple[_BasicCol[Any, Any], ...]

        if cols is None:
            rcols = ()

        elif isinstance(cols, tuple):
            if not all(isinstance(v, _BasicCol) for v in cols) or len(cols) < 1:
                raise TableIndexError("Keys in tuple for __get_item__ must be `_BasicCol`")
            rcols = cols

        else:
            rcols = (cols, )

        if clause is not None:
            return self.select(*rcols).where(clause)

        return self.select(*rcols)