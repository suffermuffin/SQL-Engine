from typing import Any, overload, override

from sqlengine._tables.bare.statements import SelectBare
from sqlengine._types import SqlValue

from ..clause import Aggregate, Clause, Plain
from ..column import AgrColumn, Column, _Column
from .select import SelectTyped


class SelectBuilder[T, *Ts](SelectTyped[T, *Ts]):


    @property
    def _typed_select(self) -> SelectTyped[T, *Ts]:
        return SelectTyped[T, *Ts](self._connection, self._tableschema)
    
    @override
    def where(self, clause: Clause[Plain]) -> SelectTyped[T, *Ts]:
        return self._typed_select.where(clause)

    @override
    def order_by(self, column: Column | AgrColumn, ascending: bool = True) -> SelectTyped[T, *Ts]:
        return self._typed_select.order_by(column, ascending)

    @override
    def limit(self, limit: int, offset: int | None = None) -> SelectTyped[T, *Ts]:
        return self._typed_select.limit(limit, offset)

    @override
    def group_by(self, *columns: Column) -> SelectTyped[T, *Ts]:
        return self._typed_select.group_by(*columns)

    @override
    def having(self, clause: Clause[Plain | Aggregate]) -> SelectTyped[T, *Ts]:
        return self._typed_select.having(clause)
    
    
    # Let the overload hell unleash
    @overload 
    def __call__[A : SqlValue](
        self,
        c1: _Column[A, Any],
        /
    ) -> SelectTyped[A]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue](
        self,
        c1: _Column[A, Any], 
        c2: _Column[B, Any],
        /
    ) -> SelectTyped[A, B]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue](
        self,
        c1: _Column[A, Any], 
        c2: _Column[B, Any], 
        c3: _Column[C, Any],
        /
    ) -> SelectTyped[A, B, C]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue](
        self,
        c1: _Column[A, Any], 
        c2: _Column[B, Any], 
        c3: _Column[C, Any], 
        c4: _Column[D, Any],
        /
    ) -> SelectTyped[A, B, C, D]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue](
        self,
        c1: _Column[A, Any], 
        c2: _Column[B, Any], 
        c3: _Column[C, Any], 
        c4: _Column[D, Any], 
        c5: _Column[E, Any],
        /
    ) -> SelectTyped[A, B, C, D, E]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue](
        self,
        c1: _Column[A, Any], 
        c2: _Column[B, Any], 
        c3: _Column[C, Any], 
        c4: _Column[D, Any], 
        c5: _Column[E, Any], 
        c6: _Column[F, Any],
        /
    ) -> SelectTyped[A, B, C, D, E, F]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue](
        self,
        c1: _Column[A, Any], 
        c2: _Column[B, Any], 
        c3: _Column[C, Any], 
        c4: _Column[D, Any], 
        c5: _Column[E, Any], 
        c6: _Column[F, Any], 
        c7: _Column[G, Any],
        /
    ) -> SelectTyped[A, B, C, D, E, F, G]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue](
        self,
        c1: _Column[A, Any], 
        c2: _Column[B, Any], 
        c3: _Column[C, Any], 
        c4: _Column[D, Any], 
        c5: _Column[E, Any], 
        c6: _Column[F, Any], 
        c7: _Column[G, Any], 
        c8: _Column[H, Any],
        /
    ) -> SelectTyped[A, B, C, D, E, F, G, H]: ...

    @overload
    def __call__[A : SqlValue, B : SqlValue, C : SqlValue, D : SqlValue, E : SqlValue, F : SqlValue, G : SqlValue, H : SqlValue, I : SqlValue](
        self,
        c1: _Column[A, Any], 
        c2: _Column[B, Any], 
        c3: _Column[C, Any], 
        c4: _Column[D, Any], 
        c5: _Column[E, Any], 
        c6: _Column[F, Any], 
        c7: _Column[G, Any], 
        c8: _Column[H, Any], 
        c9: _Column[I, Any],
        /
    ) -> SelectTyped[A, B, C, D, E, F, G, H, I]: ...
    # Sprinkle holy water on it
    
    @overload
    def __call__(self, *cols: _Column[Any, Any]) -> SelectTyped[T, *Ts]: ...
    
    @overload
    def __call__(self, *cols: str) -> SelectBare[Any, *tuple[Any, ...]]: ...

    def __call__(self, *cols):

        if len(cols) < 1:
            return SelectTyped[T, *Ts](self._connection, self._tableschema)
        
        if all(isinstance(c, _Column) for c in cols):
            return SelectTyped(self._connection, self._tableschema)(*cols)
        
        if all(isinstance(c, str) for c in cols):
            return SelectBare(self._connection, self._tableschema)(*cols)
        
        raise TypeError(f"Unexpected column types sequence: {[type(c) for c in cols]}")
