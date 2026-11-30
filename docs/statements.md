# Statements

SqlEngine uses chained statements creation via object mutation. Unlike most other ORMs, SqlEngine abstracts connection creation for single operations and lets you use statements to execute queries on the spot. **statements** are table properties that build query statements. They can use table's connection to **fetch**, **delete** or **update** rows. They also have `where` property that is a clause builder. It can't execute queries, but it has a `then` linker, that returns the above statement. Syntactically they go like `statement.where.op(...).then.execute()`.

```py
table = schema.table_from_database("temp/data.db", "Employees")

table.delete.where.eq("ID", 0).eq("ID", 3).join("OR").then.execute()
```

You can preview your statements as SQL queries before execution:


```py
print(table.delete.where.eq("ID", 0).eq("ID", 3).join("OR"))
```

```sql
DELETE FROM Employees WHERE (ID = ? OR ID = ?);
```

Repr them to see passed arguments:

```py
repr(table.delete.where.eq("ID", 0).eq("ID", 3).join("OR"))
```

```sql
DELETE FROM Employees WHERE (ID = ? OR ID = ?); (0, 3)
```

Or you can just build the statement:

```py
query, args = table.delete.where.eq("ID", 0).eq("ID", 3).join("OR").then.build()
```

## Where

Statements have where clause builder. It's a separate object that you can access via `statement.where` property. It has basic methods like `eq()`, `gt()`, `lt()`, `neq()` and so on.

### `join(lop : str)` op

Where statements join clauses with `AND` logical operator by default, but it can be overwritten by `join()` method as shown in the example above. `join` combines all previous where clauses with provided logical operator and lets you continue the chain. This creates the ability to build complex where clauses.

```py
table = schema.table_from_database("temp/chinook.db", "Customer")

repr(
    table.select("CustomerId", "City", "State", "Country")\
        .where\
            .eq("Country", "Brazil")\
            .eq("Country", "USA")\
                .join("OR")\
            .neq("State", "SP")\
                .join("AND")\
            .eq("City", "Vienne")\
                .join("OR")
)
```

```sql
SELECT CustomerId, City, State, Country FROM Customer WHERE (((Country = ? OR Country = ?) AND State != ?) OR City = ?); ('Brazil', 'USA', 'SP', 'Vienne')
```

<table style="border-collapse: collapse; font-size: 14px;"><thead><tr><td style="border: 1px solid #555; text-align: center;">CustomerId</td><td style="border: 1px solid #555; text-align: center;">City</td><td style="border: 1px solid #555; text-align: center;">State</td><td style="border: 1px solid #555; text-align: center;">Country</td></tr></thead><tbody><tr><td style="border: 1px solid #000; text-align: center;">7</td><td style="border: 1px solid #000; text-align: center;">Vienne</td><td style="border: 1px solid #000; text-align: center;">None</td><td style="border: 1px solid #000; text-align: center;">Austria</td></tr><tr><td style="border: 1px solid #000; text-align: center;">12</td><td style="border: 1px solid #000; text-align: center;">Rio de Janeiro</td><td style="border: 1px solid #000; text-align: center;">RJ</td><td style="border: 1px solid #000; text-align: center;">Brazil</td></tr><tr><td style="border: 1px solid #000; text-align: center;">13</td><td style="border: 1px solid #000; text-align: center;">Brasília</td><td style="border: 1px solid #000; text-align: center;">DF</td><td style="border: 1px solid #000; text-align: center;">Brazil</td></tr><tr><td style="border: 1px solid #000; text-align: center;">16</td><td style="border: 1px solid #000; text-align: center;">Mountain View</td><td style="border: 1px solid #000; text-align: center;">CA</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">17</td><td style="border: 1px solid #000; text-align: center;">Redmond</td><td style="border: 1px solid #000; text-align: center;">WA</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">18</td><td style="border: 1px solid #000; text-align: center;">New York</td><td style="border: 1px solid #000; text-align: center;">NY</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">19</td><td style="border: 1px solid #000; text-align: center;">Cupertino</td><td style="border: 1px solid #000; text-align: center;">CA</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">20</td><td style="border: 1px solid #000; text-align: center;">Mountain View</td><td style="border: 1px solid #000; text-align: center;">CA</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">21</td><td style="border: 1px solid #000; text-align: center;">Reno</td><td style="border: 1px solid #000; text-align: center;">NV</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">22</td><td style="border: 1px solid #000; text-align: center;">Orlando</td><td style="border: 1px solid #000; text-align: center;">FL</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">23</td><td style="border: 1px solid #000; text-align: center;">Boston</td><td style="border: 1px solid #000; text-align: center;">MA</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">24</td><td style="border: 1px solid #000; text-align: center;">Chicago</td><td style="border: 1px solid #000; text-align: center;">IL</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">25</td><td style="border: 1px solid #000; text-align: center;">Madison</td><td style="border: 1px solid #000; text-align: center;">WI</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">26</td><td style="border: 1px solid #000; text-align: center;">Fort Worth</td><td style="border: 1px solid #000; text-align: center;">TX</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">27</td><td style="border: 1px solid #000; text-align: center;">Tucson</td><td style="border: 1px solid #000; text-align: center;">AZ</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr><tr><td style="border: 1px solid #000; text-align: center;">28</td><td style="border: 1px solid #000; text-align: center;">Salt Lake City</td><td style="border: 1px solid #000; text-align: center;">UT</td><td style="border: 1px solid #000; text-align: center;">USA</td></tr></tbody></table>


### `build()` method

As name suggests - `build` method builds query. In context of table API it is not used by the developer directly, but it is nice to have. It returns parametrized args in right order to pass to `sqlite3` execute or fetch methods. `build` output from above would look like this:

```py
...join("OR").build()

# ->
('(((Country = ? OR Country = ?) AND State != ?) OR City = ?)',
 ('Brazil', 'USA', 'SP', 'Vienne'))
```


### `then` property

`then` is a link to the above statement that can execute, aggregate, fetch, etc.

```py
table.select.where.eq("Country", "USA").then.fetch.one()
```

## Select

Select is non-mutational statement (i.e. it does not mutate table contents). Syntax is quite simple. In broad terms it can be described as: 

`select("Column1", "Column2", ...).order_by("Column").limit(n).fetch.all()`

It will return list of rows, and each row will be in order of provided columns.

### `limit(n : int)` op

`limit` *limits* number of returned rows to `n`

```py
table.select("SupportRepId","Email").limit(5)
```

<table style="border-collapse: collapse; font-size: 14px;"><thead><tr><td style="border: 1px solid #555; text-align: center;">SupportRepId</td><td style="border: 1px solid #555; text-align: center;">Email</td></tr></thead><tbody><tr><td style="border: 1px solid #000; text-align: center;">3</td><td style="border: 1px solid #000; text-align: center;">luisg@embraer.com.br</td></tr><tr><td style="border: 1px solid #000; text-align: center;">5</td><td style="border: 1px solid #000; text-align: center;">leonekohler@surfeu.de</td></tr><tr><td style="border: 1px solid #000; text-align: center;">3</td><td style="border: 1px solid #000; text-align: center;">ftremblay@gmail.com</td></tr><tr><td style="border: 1px solid #000; text-align: center;">4</td><td style="border: 1px solid #000; text-align: center;">bjorn.hansen@yahoo.no</td></tr><tr><td style="border: 1px solid #000; text-align: center;">4</td><td style="border: 1px solid #000; text-align: center;">frantisekw@jetbrains.com</td></tr></tbody></table>

### `order_by(column : str, ascending : bool = True)` op

`order_by` will return rows in `ascending` or `descending` order of provided column.

```py
table.select("SupportRepId","Email").order_by("SupportRepId").limit(5)
```

<table style="border-collapse: collapse; font-size: 14px;"><thead><tr><td style="border: 1px solid #555; text-align: center;">SupportRepId</td><td style="border: 1px solid #555; text-align: center;">Email</td></tr></thead><tbody><tr><td style="border: 1px solid #000; text-align: center;">3</td><td style="border: 1px solid #000; text-align: center;">luisg@embraer.com.br</td></tr><tr><td style="border: 1px solid #000; text-align: center;">3</td><td style="border: 1px solid #000; text-align: center;">ftremblay@gmail.com</td></tr><tr><td style="border: 1px solid #000; text-align: center;">3</td><td style="border: 1px solid #000; text-align: center;">roberto.almeida@riotur.gov.br</td></tr><tr><td style="border: 1px solid #000; text-align: center;">3</td><td style="border: 1px solid #000; text-align: center;">jenniferp@rogers.ca</td></tr><tr><td style="border: 1px solid #000; text-align: center;">3</td><td style="border: 1px solid #000; text-align: center;">michelleb@aol.com</td></tr></tbody></table>


### `aggregate(by : Literal['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'])` op

`aggregate` *aggregates* by provided method.

```py
table.select("Email").where.eq("SupportRepId", 3).then.aggregate("COUNT").fetch.scalar() # -> 21
```

### `fetch` property

`fetch` builds the statement and returns a `Fetch` object that executes it. It is used at the end of the statement to finally get the rows.

| Method | Returns | When there are no rows |
| --- | --- | --- |
| `first()` | first row | `None` |
| `one()` | first row | raises `TableIndexError` |
| `sole()` | the only row, raises `TableIndexError` if there are several | raises `TableIndexError` |
| `many(size : int = 1)` | list of first `size` rows | `[]` |
| `all()` | list of all rows | `[]` |
| `scalar(default = None)` | first value of the first row | `default` |

```py
len(table.select("SupportRepId","Email").fetch.one())     # -> 2 (len of values)
len(table.select("SupportRepId","Email").fetch.many(10))  # -> 10 (len of rows)
len(table.select("SupportRepId","Email").fetch.all())     # -> 59 (len of rows)

table.select("Email").where.eq("CustomerId", 1).then.fetch.sole() # -> ('luisg@embraer.com.br',)
table.select("Email").where.eq("SupportRepId", 3).then.fetch.sole() # raises, there are 21 such rows
```

`scalar` replaces `None` with `default` both when there are no rows and when the value itself is `NULL`. Other falsy values like `0` or `""` are returned as is.

```py
table.select("SupportRepId")\
    .where\
        .eq("Country", "Narnia")\
    .then\
        .aggregate("MAX")\
    .fetch\
        .scalar(default=0) # -> 0
```

The query is built at the moment `fetch` is accessed, so a `Fetch` object can be stored and reused. Later changes to the statement won't affect it.

```py
customers_from_usa = table.select.where.eq("Country", "USA").then.fetch

customers_from_usa.many(5)
customers_from_usa.all()
```

### Iteration

There are 2 ways to iterate: over rows with `for row in ...` (or `fetch.iter()`) and over batches of rows with `fetch.itermany(size : int)`. Both of them are available only if table is in [transaction](https://github.com/suffermuffin/SQL-Engine/blob/main/docs/transactions.md) mode. Otherwise `OutsideTransactionError` is raised right away.

```py
with table.transaction():
    for row in table.select.where.gt("Age", 30):
        process_row(row)
```

```py
with table.transaction():
    for batch in table.select.where.gt("Age", 30).then.fetch.itermany(1000):
        process_batch(batch)
```

## Update

Update is used to change values inside the table, therefore it is a mutational statement.

### `set(column : str, value : SqlValue)` op

Set's `column` to provided `value`. You can use `where` builder to specify criteria for which rows this value must be changed.

```py
# This will move all residents of Czech Republic to Karaganda
table.update.set("City", "Karaganda")\
    .where\
        .eq("Country", "Czech Republic")\
    .then\
        .execute()
```

### `execute()` method

This will build and execute the statement

## Delete

Delete statement deletes rows based on where clause. You must specify at least one `where` operation.

```py
table.delete.where.eq("ID", 0).then.execute()
```

### `execute()` method

This will (once again) build and execute the statement
