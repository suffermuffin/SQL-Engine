from sqlengine._sql import gen as sql
from sqlengine.exceptions import SqlEngineError

from .statement import MutationalStatementTyped


class DeleteTyped(MutationalStatementTyped):

    def execute(self) -> None:

        clause, args = self._rwhere() or (None, ())
        
        if not clause:
            raise SqlEngineError("Delete statement must have a where clause")
        
        query = sql.delete_rows(self._tableschema["tablename"], clause)
        self._connection.execute(query, *args)


