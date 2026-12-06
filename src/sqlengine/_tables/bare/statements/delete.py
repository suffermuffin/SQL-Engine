from sqlengine._common.types import SqlValue
from sqlengine.exceptions import SqlEngineError
from sqlengine._common import sqlgen as sql

from .statement import MutationalStatementBare

class DeleteBare(MutationalStatementBare):

    def _build(self, where_clause : str, *args : SqlValue) -> tuple[str, tuple[SqlValue, ...]]:
        
        if not where_clause:
            raise SqlEngineError("Delete statement must have a where clause")
        
        query = sql.delete_rows(self._tableschema["tablename"], where_clause)
        return query, args
    
    
    def _reset(self) -> None:
        pass