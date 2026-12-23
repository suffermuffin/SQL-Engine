
class SqlEngineError(Exception):
    """ Errors linked to sqlengine module """

class TransactionError(SqlEngineError):
    """ Errors within transactions """

class OutsideTransactionError(TransactionError):
    """ Errors of prohibited outside tranasctions operations """

class NestedTransactionError(TransactionError):
    """ Errors of nested transaction operations """

class TableDeclarationError(SqlEngineError):
    """ Errors of table declaration """

class TableIndexError(SqlEngineError, KeyError):
    """ Errors of table index """

    def __str__(self) -> str:
        return str(self.args[0])

class SqlEngineWarning(UserWarning):
    """ Warnings linked to sqlengine module """

class GenericArgsWarning(SqlEngineWarning):
    """ Generic arguments of a table don't match its declared columns """
