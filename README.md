# mongotomssql

A Python script that copies new and changed documents from a MongoDB collection into a SQL Server table.

`mongotoms.py` reads documents where a date field (by default `created_at`) is newer than the last loaded value, writes them into a stage table and runs `MERGE` into the target table by `_id`. Run it from Task Scheduler, cron or Airflow. A re-run does not create duplicates, a missed run is filled by the next one, and the target table keeps its column types, keys and indexes.

## How it works

1. Read the columns of the target table from `sys.columns`. Identity, computed, `rowversion` and columns with a `DEFAULT` are left to SQL Server.
2. `SELECT MAX(created_at)` from the target table. The script reads documents with `created_at >= MAX - MONGO_OVERLAP_MINUTES` (default 60). Empty table: all documents.
3. Drop and create the stage table with `SELECT TOP 0 ... INTO`, so it has the same column types as the target.
4. Read documents in batches (default 5000) and insert each batch into the stage table with `fast_executemany`.
5. `MERGE` the stage into the target by `_id`: new rows are inserted, changed rows are updated, rows that did not change are not touched.
6. Commit. Steps 3 to 5 are one transaction, so if anything fails, the target table stays as it was.

Example: the newest row in the table has `created_at` 09:58. The next run reads documents from 08:58 on. Documents that are already in the table and did not change are skipped by `MERGE`.

### Documents to rows

Fields are matched to columns by name, case does not matter. Fields without a column are not loaded, the script logs their names once per run. Columns without a field get `NULL`.

| MongoDB | SQL Server |
|---|---|
| `ObjectId` | string, e.g. `65f1a2b3c4d5e6f708192a3b` |
| Nested document `{"customer": {"name": "Anna"}}` | column `customer_name`. A column `customer` gets the whole document as JSON |
| Array | JSON string, e.g. `["a", "b"]` |
| `Decimal128`, `float` to `decimal` | `Decimal`, no float rounding |
| String or float to `int` | number. `"3"` works, `"abc"` or `2.5` stops the run with the `_id` of the document |
| Date | UTC `datetime`. MongoDB stores dates in UTC |
| `NaN`, `Infinity` | `NULL`, SQL Server has no such values |
| Any value to a string column | text, dates in ISO format |

## Setup

Python 3.8 or newer and the Microsoft ODBC driver for SQL Server (17 or 18). SQL Server 2016 or newer.

```bash
pip install -r requirements.txt
```

Create the target table yourself. The script does not create or change it. Example:

```sql
CREATE TABLE dbo.orders (
    _id           varchar(24)    NOT NULL PRIMARY KEY,  -- ObjectId as string
    created_at    datetime2(3)   NOT NULL,              -- UTC
    status        nvarchar(50)   NULL,
    amount        decimal(18, 2) NULL,
    qty           int            NULL,
    customer_name nvarchar(200)  NULL,                  -- from {"customer": {"name": ...}}
    tags          nvarchar(max)  NULL,                  -- array as JSON
    loaded_at     datetime2(0)   NOT NULL DEFAULT SYSUTCDATETIME()  -- filled by SQL Server
);
```

The key column needs a primary key or a unique index: `MERGE` looks up each row by it. The SQL user needs `SELECT`, `INSERT`, `UPDATE` on the target and the right to create and drop the stage table in its schema.

Copy `.env.example` to `.env` next to the script and fill it in, or set the same variables in the environment. `.env` is in `.gitignore`, do not commit it.

| Variable | Required | Description |
|---|---|---|
| `MONGO_URI` | yes | e.g. `mongodb://user:password@host:27017/?authSource=admin` |
| `MONGO_DB` | yes | Database name |
| `MONGO_COLLECTION` | yes | Collection name |
| `MSSQL_ODBC` | yes | ODBC connection string, e.g. `DRIVER={ODBC Driver 18 for SQL Server};SERVER=...;DATABASE=DWH;UID=...;PWD=...` or `Trusted_Connection=yes` instead of `UID`/`PWD` |
| `MSSQL_TABLE` | yes | Target table, `table` or `schema.table`. Must exist |
| `MSSQL_STAGE_TABLE` | no | Stage table, default the target name plus `_stage`, e.g. `dbo.orders_stage`. It is dropped and created on each run, do not point it to a table you need |
| `MSSQL_KEY` | no | Key column for `MERGE`, default `_id` |
| `MONGO_WATERMARK_FIELD` | no | Date field to load by, default `created_at`. Nested: `meta.updated_at`, the column is then `meta_updated_at`. The column must be `date`, `datetime`, `datetime2` or `smalldatetime` |
| `MONGO_OVERLAP_MINUTES` | no | Minutes before the last loaded value to read again, default `60` |
| `MONGO_BATCH_SIZE` | no | Documents per insert into the stage table, default `5000` |
| `LOG_LEVEL` | no | `DEBUG`, `INFO` or `WARNING`, default `INFO` |

Environment variables win over values in `.env`. `python-dotenv` is optional.

## Run

```bash
python mongotoms.py
```

Example output:

```
2026-12-01 10:05:01,120 INFO Last loaded created_at: 2026-12-01 08:58:12.311000
2026-12-01 10:05:01,121 INFO Reading shop.orders where created_at >= 2026-12-01 07:58:12.311000
2026-12-01 10:05:01,402 INFO 412 documents in dbo.orders_stage
2026-12-01 10:05:01,403 WARNING Fields with no column, not loaded: customer_phone, items
2026-12-01 10:05:01,530 INFO 412 documents read, 388 rows inserted, 9 updated in dbo.orders
```

To reload from a given time, for example after you added a column, pass a UTC date or time:

```bash
python mongotoms.py --since 2026-11-01
python mongotoms.py --since 2026-12-01T06:00
```

On Windows you can double-click the file. The window stays open until you press Enter. When the script runs without a console (Task Scheduler, cron, Airflow) it does not wait.

| Exit code | Meaning |
|---|---|
| 0 | Done, also when there were no new documents |
| 1 | MongoDB, SQL Server or conversion error. The target table was not changed |
| 2 | Config error, e.g. a missing variable, no such table or column |

## Gotchas

- **Choose the watermark field.** `created_at` finds new documents only. If documents change after insert and you need the changes, use a field the application updates on each change, e.g. `updated_at`. Documents without the field are loaded only on the first run, when the table is empty.
- **The field must be a date.** If it is stored as a string in MongoDB, `$gte` with a date finds nothing.
- **Index.** Create an index on the watermark field in MongoDB, otherwise each run scans the whole collection.
- **Overlap.** Documents can get a `created_at` a bit in the past, for example when the application writes with a delay. The overlap reads these minutes again. `MERGE` skips rows that did not change, so a larger overlap costs only read and insert time on the stage table.
- **Deletes** in MongoDB are not deleted in SQL Server.
- **Empty table means full load.** The first run reads the whole collection. Rows go to the stage table in batches, but `MERGE` runs once, in one transaction. On a very big collection, run the first load with `--since` in a few steps, oldest first.
- **Key must be unique.** `MERGE` fails if two documents have the same key. With the default `_id` this cannot happen.
- **`DEFAULT` columns** such as `loaded_at` are set by SQL Server on insert and not updated later. If a real field has a column with a `DEFAULT`, the script does not fill it. Drop the default constraint for that column.
- **Name clash.** `{"a_b": 1}` and `{"a": {"b": 2}}` both map to column `a_b`, the last one wins.
- **Times are UTC.** Convert them in your reports.
- **ODBC Driver 18** encrypts the connection by default. If the server has a self-signed certificate, add `TrustServerCertificate=yes` to the connection string, or better install a trusted certificate.

### Changes from the first version

The first version used `pandas.to_sql(if_exists='replace')`. It dropped the table on every run, so column types, keys and indexes were lost, and it always read a fixed 14 days. Now the table must exist and is never dropped. `pandas` and `SQLAlchemy` are not needed any more.

## Tests

Unit tests do not need MongoDB or SQL Server. The database connection and the collection are fakes.

```bash
pip install -r requirements-dev.txt
ruff check .
pytest
```

What is covered: config and table name check, flattening of nested documents, type conversion (`ObjectId`, `Decimal128`, JSON, time zones, `NaN`, numbers as strings), `MERGE` text, watermark and overlap, `--since`, batches, rollback on a bad document, exit codes.

Integration tests in `tests/test_integration.py` run the script against real servers: two runs give the same rows, changed documents are updated, a failed run leaves the table as it was. They create and drop their own test table and collection. To run them locally with Docker:

```bash
docker run -d -p 27017:27017 mongo:7
docker run -d -p 1433:1433 -e ACCEPT_EULA=Y -e 'MSSQL_SA_PASSWORD=Test_Passw0rd!' mcr.microsoft.com/mssql/server:2022-latest
export TEST_MONGO_URI=mongodb://localhost:27017
export TEST_MSSQL_ODBC='DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost;DATABASE=master;UID=sa;PWD=Test_Passw0rd!;TrustServerCertificate=yes'
pytest
```

GitHub Actions runs both on pushes to `main` and on pull requests, the integration tests with MongoDB and SQL Server service containers.

## Links

- [MERGE (Transact-SQL)](https://learn.microsoft.com/en-us/sql/t-sql/statements/merge-transact-sql), see "Concurrency considerations" for `HOLDLOCK`
- [pyodbc: fast_executemany support for various ODBC drivers](https://github.com/mkleehammer/pyodbc/wiki/fast_executemany-support-for-various-ODBC-drivers)
- [PyMongo: Dates and Times](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/data-formats/dates-and-times/)
