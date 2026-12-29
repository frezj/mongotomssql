import argparse
import json
import logging
import math
import os
import re
import sys
import traceback
from base64 import b64encode
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

from bson import Decimal128, ObjectId

log = logging.getLogger('mongotoms')

DEFAULT_KEY = '_id'
DEFAULT_WATERMARK = 'created_at'
DEFAULT_OVERLAP_MINUTES = 60
DEFAULT_BATCH_SIZE = 5000

# table or schema.table, no spaces or quotes. Database goes to the connection string.
TABLE_RE = re.compile(r'^(\[?\w+\]?\.)?\[?\w+\]?$')

STRING_TYPES = {'char', 'varchar', 'nchar', 'nvarchar', 'text', 'ntext'}
INT_TYPES = {'tinyint', 'smallint', 'int', 'bigint'}
DECIMAL_TYPES = {'decimal', 'numeric', 'money', 'smallmoney'}
WATERMARK_TYPES = {'date', 'datetime', 'datetime2', 'smalldatetime'}

# Columns the script fills. Identity, computed, rowversion and DEFAULT columns are left to SQL Server.
COLUMNS_SQL = """
SELECT c.name, TYPE_NAME(c.system_type_id)
FROM sys.columns c
WHERE c.object_id = OBJECT_ID(?)
  AND c.is_identity = 0 AND c.is_computed = 0 AND c.default_object_id = 0
  AND TYPE_NAME(c.system_type_id) <> 'timestamp'
ORDER BY c.column_id
"""


class ConfigError(Exception):
    pass


def load_dotenv_file(folder):
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv(os.path.join(folder, '.env'))


def _whole_number(env, name, default, minimum=0):
    value = env.get(name) or str(default)
    if not value.isdecimal() or int(value) < minimum:
        raise ConfigError(f'{name} must be a whole number >= {minimum}: {value!r}')
    return int(value)


# py.orders -> py.orders_stage, [py].[orders] -> [py].[orders_stage]
def stage_name(table):
    return table[:-1] + '_stage]' if table.endswith(']') else table + '_stage'


# Read settings from env
def load_config(env=None):
    env = os.environ if env is None else env
    required = ('MONGO_URI', 'MONGO_DB', 'MONGO_COLLECTION', 'MSSQL_ODBC', 'MSSQL_TABLE')
    missing = [name for name in required if not env.get(name)]
    if missing:
        raise ConfigError('Missing environment variables: ' + ', '.join(missing))
    table = env['MSSQL_TABLE']
    stage = env.get('MSSQL_STAGE_TABLE') or stage_name(table)
    for name, value in (('MSSQL_TABLE', table), ('MSSQL_STAGE_TABLE', stage)):
        if not TABLE_RE.match(value):
            raise ConfigError(f'{name} is not a valid table name: {value!r}')
    if stage.lower() == table.lower():
        raise ConfigError('MSSQL_STAGE_TABLE must not be the target table')
    watermark = env.get('MONGO_WATERMARK_FIELD') or DEFAULT_WATERMARK
    if watermark.startswith('$'):
        raise ConfigError(f'MONGO_WATERMARK_FIELD is not a field name: {watermark!r}')
    return {
        'mongo_uri': env['MONGO_URI'],
        'mongo_db': env['MONGO_DB'],
        'collection': env['MONGO_COLLECTION'],
        'conn_str': env['MSSQL_ODBC'],
        'table': table,
        'stage': stage,
        'key': env.get('MSSQL_KEY') or DEFAULT_KEY,
        'watermark': watermark,
        'overlap_minutes': _whole_number(env, 'MONGO_OVERLAP_MINUTES', DEFAULT_OVERLAP_MINUTES),
        'batch_size': _whole_number(env, 'MONGO_BATCH_SIZE', DEFAULT_BATCH_SIZE, minimum=1),
    }


# Column name for a field path: address.city -> address_city
def column_name(field):
    return field.replace('.', '_')


# Nested documents become parent_child keys. The parent stays too, as JSON for a column with its name.
def flatten(doc, prefix='', out=None):
    out = {} if out is None else out
    for key, value in doc.items():
        name = prefix + str(key)
        out[name] = value
        if isinstance(value, Mapping):
            flatten(value, name + '_', out)
    return out


def _json_default(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bytes):
        return b64encode(value).decode('ascii')
    return str(value)  # ObjectId, Decimal128, Decimal, UUID and other BSON types


def to_json(value):
    return json.dumps(value, default=_json_default, ensure_ascii=False)


def _decimal(value):
    try:
        return Decimal(str(value).strip())
    except ArithmeticError:
        raise ValueError(f'not a number: {value!r}') from None


# Python value for a column of this SQL type
def to_sql_value(value, sql_type):
    if value is None:
        return None
    if isinstance(value, Decimal128):
        value = value.to_decimal()
    # SQL Server has no NaN or infinity
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, Decimal) and not value.is_finite():
        return None
    if isinstance(value, datetime) and value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    if isinstance(value, (Mapping, list, tuple)):
        return to_json(value)
    if sql_type in STRING_TYPES:
        if isinstance(value, bytes):
            return value.hex()
        return value.isoformat() if isinstance(value, (datetime, date)) else str(value)
    if isinstance(value, (ObjectId, UUID)):
        return str(value)
    if sql_type in INT_TYPES and isinstance(value, (str, float, Decimal)):
        number = _decimal(value)
        if number != number.to_integral_value():
            raise ValueError(f'not a whole number: {value!r}')
        return int(number)
    if sql_type in DECIMAL_TYPES and isinstance(value, (float, str)):
        return _decimal(value)
    if sql_type == 'bit' and isinstance(value, int):
        return bool(value)
    if sql_type == 'date' and isinstance(value, datetime):
        return value.date()
    return value


# One row in column order. Fields are matched to columns by name, case-insensitive.
def to_row(doc, columns, unmatched=None):
    flat = flatten(doc)
    fields = {name.lower(): value for name, value in flat.items()}
    row = []
    for name, sql_type in columns:
        value = fields.get(name.lower())
        try:
            row.append(to_sql_value(value, sql_type))
        except ValueError:
            raise ValueError(f'_id {doc.get("_id")}: cannot convert {name} = {value!r} to {sql_type}') from None
    if unmatched is not None:
        known = {name.lower() for name, _ in columns}
        unmatched.update(name for name, value in flat.items()
                         if not isinstance(value, Mapping) and name.lower() not in known)
    return tuple(row)


def batches(items, size):
    batch = []
    for item in items:
        batch.append(item)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def quote(name):
    return '[' + name.replace(']', ']]') + ']'


def get_columns(cursor, table):
    cursor.execute(COLUMNS_SQL, table)
    columns = [(name, sql_type) for name, sql_type in cursor.fetchall()]
    if not columns:
        raise ConfigError(f'Table {table} not found or has no columns to load')
    return columns


# Actual column name and type for a configured name
def find_column(columns, name, setting):
    for column in columns:
        if column[0].lower() == name.lower():
            return column
    raise ConfigError(f'{setting}: no column {name!r} in the target table (DEFAULT and identity columns do not count)')


def get_watermark(cursor, table, column):
    cursor.execute(f'SELECT MAX({quote(column)}) FROM {table}')
    row = cursor.fetchone()
    value = row[0] if row else None
    if isinstance(value, date) and not isinstance(value, datetime):
        value = datetime.combine(value, datetime.min.time())
    return value


# Load from the newest loaded value minus the overlap. Empty table: everything.
def start_from(watermark, overlap_minutes):
    return None if watermark is None else watermark - timedelta(minutes=overlap_minutes)


def mongo_query(field, start):
    return {field: {'$gte': start}} if start is not None else {}


# Stage has the same column types as the target. Recreated each run, so it follows ALTER TABLE.
def create_stage(cursor, table, stage, columns):
    names = ', '.join(quote(name) for name, _ in columns)
    cursor.execute(f'DROP TABLE IF EXISTS {stage}')
    cursor.execute(f'SELECT TOP 0 {names} INTO {stage} FROM {table}')


def insert_stage(cursor, stage, columns, rows):
    names = ', '.join(quote(name) for name, _ in columns)
    marks = ', '.join('?' * len(columns))
    cursor.fast_executemany = True
    cursor.executemany(f'INSERT INTO {stage} ({names}) VALUES ({marks})', rows)


# Upsert by key. Rows that did not change are not updated.
def merge_sql(table, stage, columns, key):
    names = [quote(name) for name, _ in columns]
    others = [quote(name) for name, _ in columns if name != key]
    k = quote(key)
    lines = [
        'SET NOCOUNT ON;',
        'DECLARE @actions TABLE (action nvarchar(10));',
        f'MERGE {table} WITH (HOLDLOCK) AS t',
        f'USING {stage} AS s ON t.{k} = s.{k}',
    ]
    if others:
        lines.append(f"WHEN MATCHED AND EXISTS (SELECT {', '.join('s.' + n for n in others)} "
                     f"EXCEPT SELECT {', '.join('t.' + n for n in others)})")
        lines.append('    THEN UPDATE SET ' + ', '.join(f't.{n} = s.{n}' for n in others))
    lines.append(f"WHEN NOT MATCHED BY TARGET THEN INSERT ({', '.join(names)}) "
                 f"VALUES ({', '.join('s.' + n for n in names)})")
    lines.append('OUTPUT $action INTO @actions;')
    lines.append("SELECT COUNT(CASE WHEN action = 'INSERT' THEN 1 END), "
                 "COUNT(CASE WHEN action = 'UPDATE' THEN 1 END) FROM @actions;")
    return '\n'.join(lines)


def merge(cursor, table, stage, columns, key):
    cursor.execute(merge_sql(table, stage, columns, key))
    inserted, updated = cursor.fetchone()
    return inserted, updated


# Read new documents, load them to stage, MERGE into the target. All in one transaction.
def load(cfg, collection, conn, since=None):
    cursor = conn.cursor()
    try:
        columns = get_columns(cursor, cfg['table'])
        key = find_column(columns, column_name(cfg['key']), 'MSSQL_KEY')[0]
        watermark_column, watermark_type = find_column(columns, column_name(cfg['watermark']),
                                                       'MONGO_WATERMARK_FIELD')
        if watermark_type not in WATERMARK_TYPES:
            raise ConfigError(f'Column {watermark_column} is {watermark_type}, it must be a date or datetime')
        if since is None:
            last = get_watermark(cursor, cfg['table'], watermark_column)
            since = start_from(last, cfg['overlap_minutes'])
            log.info('Last loaded %s: %s', watermark_column, last)
        query = mongo_query(cfg['watermark'], since)
        log.info('Reading %s.%s where %s', cfg['mongo_db'], cfg['collection'],
                 f"{cfg['watermark']} >= {since}" if since else 'all documents (no watermark in the table yet)')

        create_stage(cursor, cfg['table'], cfg['stage'], columns)
        total, unmatched = 0, set()
        for batch in batches(collection.find(query, batch_size=cfg['batch_size']), cfg['batch_size']):
            insert_stage(cursor, cfg['stage'], columns, [to_row(doc, columns, unmatched) for doc in batch])
            total += len(batch)
            log.info('%d documents in %s', total, cfg['stage'])
        if unmatched:
            names = sorted(unmatched)
            log.warning('Fields with no column, not loaded: %s%s', ', '.join(names[:20]),
                        f' and {len(names) - 20} more' if len(names) > 20 else '')
        inserted, updated = merge(cursor, cfg['table'], cfg['stage'], columns, key) if total else (0, 0)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
    log.info('%d documents read, %d rows inserted, %d updated in %s', total, inserted, updated, cfg['table'])
    return total, inserted, updated


# --since: UTC date or date and time, e.g. 2026-12-01 or 2026-12-01T08:30
def parse_since(value):
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f'not a date: {value!r}, use 2026-12-01 or 2026-12-01T08:30') from None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description='Load new and changed MongoDB documents into a SQL Server table.')
    parser.add_argument('--since', type=parse_since, metavar='TIME',
                        help='load documents with the watermark field >= this UTC time, not from the table')
    return parser.parse_args(argv)


def connect_mongo(uri):
    from pymongo import MongoClient  # here, so tests do not need a server
    return MongoClient(uri)


def connect_db(conn_str):
    import pyodbc  # here, so tests do not need the ODBC driver
    return pyodbc.connect(conn_str)


def main(argv=None):
    args = parse_args(argv)
    cfg = load_config()
    client = connect_mongo(cfg['mongo_uri'])
    try:
        collection = client[cfg['mongo_db']][cfg['collection']]
        conn = connect_db(cfg['conn_str'])
        try:
            load(cfg, collection, conn, args.since)
        finally:
            conn.close()
    finally:
        client.close()
    return 0


def run(argv=None):
    logging.basicConfig(level=os.environ.get('LOG_LEVEL', 'INFO').upper(),
                        format='%(asctime)s %(levelname)s %(message)s')
    try:
        exit_code = main(argv)
    except ConfigError as e:
        log.error('Config error: %s', e)
        exit_code = 2
    except Exception:
        traceback.print_exc()
        exit_code = 1
    # Keep the console open on double-click, do not block cron/Airflow
    if sys.stdin is not None and sys.stdin.isatty():
        input('Press Enter to exit...')
    return exit_code


if __name__ == '__main__':
    load_dotenv_file(os.path.dirname(os.path.abspath(__file__)))
    sys.exit(run())
