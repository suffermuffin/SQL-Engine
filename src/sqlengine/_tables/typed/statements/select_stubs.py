from typing import Any, Self, overload

from sqlengine._core.types import SqlValue

from .select import SelectTyped
from ..column import Column
from ..clause import Clause
from sqlengine._tables.bare.statements import SelectBare


class SelectBuilder[T, *Ts](SelectTyped[T, *Ts]):


    @property
    def _typed_select(self) -> SelectTyped[T, *Ts]:
        return SelectTyped[T, *Ts](self._connection, self._tableschema)
    

    def where(self, clause: Clause) -> SelectTyped[T, *Ts]:
        return self._typed_select.where(clause)


    def order_by(self, column: Column, ascending: bool = True) -> SelectTyped[T, *Ts]:
        return self._typed_select.order_by(column, ascending)


    def limit(self, limit: int, offset: int | None = None) -> SelectTyped[T, *Ts]:
        return self._typed_select.limit(limit, offset)


    def group_by(self, *columns: Column) -> SelectTyped[T, *Ts]:
        return self._typed_select.group_by(*columns)
    
    
    # Let the overload hell unleash
    @overload 
    def __call__[A : SqlValue](
        self,
        c1: Column[A],
        /
    ) -> SelectTyped[A]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue](
        self,
        c1: Column[A], 
        c2: Column[B],
        /
    ) -> SelectTyped[A, B]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue](
        self,
        c1: Column[A], 
        c2: Column[B], 
        c3: Column[C],
        /
    ) -> SelectTyped[A, B, C]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue](
        self,
        c1: Column[A], 
        c2: Column[B], 
        c3: Column[C], 
        c4: Column[D],
        /
    ) -> SelectTyped[A, B, C, D]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue](
        self,
        c1: Column[A], 
        c2: Column[B], 
        c3: Column[C], 
        c4: Column[D], 
        c5: Column[E],
        /
    ) -> SelectTyped[A, B, C, D, E]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue](
        self,
        c1: Column[A], 
        c2: Column[B], 
        c3: Column[C], 
        c4: Column[D], 
        c5: Column[E], 
        c6: Column[F],
        /
    ) -> SelectTyped[A, B, C, D, E, F]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue](
        self,
        c1: Column[A], 
        c2: Column[B], 
        c3: Column[C], 
        c4: Column[D], 
        c5: Column[E], 
        c6: Column[F], 
        c7: Column[G],
        /
    ) -> SelectTyped[A, B, C, D, E, F, G]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue](
        self,
        c1: Column[A], 
        c2: Column[B], 
        c3: Column[C], 
        c4: Column[D], 
        c5: Column[E], 
        c6: Column[F], 
        c7: Column[G], 
        c8: Column[H],
        /
    ) -> SelectTyped[A, B, C, D, E, F, G, H]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue, I : SqlValue](
        self,
        c1: Column[A], 
        c2: Column[B], 
        c3: Column[C], 
        c4: Column[D], 
        c5: Column[E], 
        c6: Column[F], 
        c7: Column[G], 
        c8: Column[H], 
        c9: Column[I],
        /
    ) -> SelectTyped[A, B, C, D, E, F, G, H, I]: ...
    # Sprinkle holy water on it
    
    @overload
    def __call__(self, *cols: Column[Any]) -> SelectTyped[T, *Ts]: ...
    
    @overload
    def __call__(self, *cols: str) -> SelectBare[Any, tuple[Any, ...]]: ...

    def __call__(self, *cols):

        if len(cols) < 1:
            return SelectTyped[T, *Ts](self._connection, self._tableschema)
        
        if all(isinstance(c, Column) for c in cols):
            return SelectTyped(self._connection, self._tableschema)(*cols)
        
        if all(isinstance(c, str) for c in cols):
            return SelectBare(self._connection, self._tableschema)(*cols)
        
        raise TypeError(f"Unexpected column types sequence: {[type(c) for c in cols]}")