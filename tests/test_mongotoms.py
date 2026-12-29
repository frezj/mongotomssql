import io
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest
from bson import Decimal128, ObjectId

import mongotoms
from mongotoms import COLUMNS_SQL, ConfigError

ENV = {
    'MONGO_URI': 'mongodb://user:pass@mongo-host/admin',
    'MONGO_DB': 'shop',
    'MONGO_COLLECTION': 'orders',
    'MSSQL_ODBC': 'DRIVER={ODBC Driver 18 for SQL Server};SERVER=sql-host;DATABASE=dwh',
    'MSSQL_TABLE': 'py.orders',
}

COLUMNS = [('_id', 'varchar'), ('created_at', 'datetime2'), ('status', 'nvarchar'), ('qty', 'int'),
           ('customer_name', 'nvarchar')]

OID = ObjectId('65f1a2b3c4d5e6f708192a3b')


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.fast_executemany = False
        self.last = None

    def execute(self, sql, *params):
        self.conn.executed.append((sql, params))
        self.last = sql

    def fetchall(self):
        assert self.last == COLUMNS_SQL
        return self.conn.columns

    def fetchone(self):
        if self.last.startswith('SELECT MAX('):
            return (self.conn.watermark,)
        assert 'MERGE' in self.last
        return self.conn.merge_result

    def executemany(self, sql, rows):
        self.conn.inserts.append((sql, list(rows), self.fast_executemany))

    def close(self):
        pass


class FakeConnection:
    def __init__(self, columns=COLUMNS, watermark=None, merge_result=(0, 0)):
        self.columns = columns
        self.watermark = watermark
        self.merge_result = merge_result
        self.executed = []
        self.inserts = []
        self.committed = self.rolled_back = False

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def sql(self):
        return [sql for sql, _ in self.executed]


class FakeCollection:
    def __init__(self, docs):
        self.docs = docs
        self.queries = []

    def find(self, query, batch_size=None):
        self.queries.append(query)
        return iter(self.docs)


def doc(n, **fields):
    d = {'_id': ObjectId(f'{n:024x}'), 'created_at': datetime(2026, 12, 1, 8, n), 'status': 'new', 'qty': n}
    d.update(fields)
    return d


def config(**overrides):
    return {**mongotoms.load_config(ENV), **overrides}


# Config

def test_config_defaults():
    cfg = mongotoms.load_config(ENV)
    assert cfg['stage'] == 'py.orders_stage'
    assert cfg['key'] == '_id'
    assert cfg['watermark'] == 'created_at'
    assert cfg['overlap_minutes'] == 60
    assert cfg['batch_size'] == 5000


def test_config_missing():
    with pytest.raises(ConfigError, match='MONGO_URI, MSSQL_TABLE'):
        mongotoms.load_config({k: v for k, v in ENV.items() if k not in ('MONGO_URI', 'MSSQL_TABLE')})


@pytest.mark.parametrize('table, stage', [
    ('orders', 'orders_stage'),
    ('py.orders', 'py.orders_stage'),
    ('[py].[orders]', '[py].[orders_stage]'),
])
def test_stage_name(table, stage):
    assert mongotoms.load_config({**ENV, 'MSSQL_TABLE': table})['stage'] == stage


@pytest.mark.parametrize('name, value', [
    ('MSSQL_TABLE', 'py.orders; DROP TABLE x'),
    ('MSSQL_TABLE', 'db.py.orders'),
    ('MSSQL_STAGE_TABLE', 'py orders'),
    ('MSSQL_STAGE_TABLE', 'PY.ORDERS'),
    ('MONGO_OVERLAP_MINUTES', '-5'),
    ('MONGO_BATCH_SIZE', '0'),
    ('MONGO_WATERMARK_FIELD', '$where'),
])
def test_config_invalid(name, value):
    with pytest.raises(ConfigError, match=name):
        mongotoms.load_config({**ENV, name: value})


# Documents to rows

def test_flatten_keeps_parent():
    flat = mongotoms.flatten({'a': 1, 'customer': {'name': 'Anna', 'address': {'city': 'X'}}})
    assert flat['a'] == 1
    assert flat['customer_name'] == 'Anna'
    assert flat['customer_address_city'] == 'X'
    assert flat['customer'] == {'name': 'Anna', 'address': {'city': 'X'}}


@pytest.mark.parametrize('value, sql_type, expected', [
    (OID, 'varchar', '65f1a2b3c4d5e6f708192a3b'),
    (OID, 'uniqueidentifier', '65f1a2b3c4d5e6f708192a3b'),
    (Decimal128('10.50'), 'decimal', Decimal('10.50')),
    (10.5, 'decimal', Decimal('10.5')),
    (float('nan'), 'float', None),
    (Decimal128('NaN'), 'decimal', None),
    ('42', 'int', 42),
    (3.0, 'bigint', 3),
    (True, 'int', True),
    (1, 'bit', True),
    (7, 'nvarchar', '7'),
    (b'\x01\xff', 'varchar', '01ff'),
    (datetime(2026, 12, 1, 9, 30), 'date', date(2026, 12, 1)),
    (datetime(2026, 12, 1, 9, 30), 'nvarchar', '2026-12-01T09:30:00'),
    (datetime(2026, 12, 1, 10, 30, tzinfo=timezone(timedelta(hours=1))), 'datetime2', datetime(2026, 12, 1, 9, 30)),
    (None, 'int', None),
])
def test_to_sql_value(value, sql_type, expected):
    assert mongotoms.to_sql_value(value, sql_type) == expected


def test_nested_values_to_json():
    value = {'id': OID, 'at': datetime(2026, 12, 1), 'sum': Decimal128('1.5'), 'tags': ['a', 'б']}
    assert mongotoms.to_sql_value(value, 'nvarchar') == (
        '{"id": "65f1a2b3c4d5e6f708192a3b", "at": "2026-12-01T00:00:00", "sum": "1.5", "tags": ["a", "б"]}')
    assert mongotoms.to_sql_value([1, 2], 'nvarchar') == '[1, 2]'


@pytest.mark.parametrize('value', ['abc', '2.5', 2.5])
def test_bad_int(value):
    with pytest.raises(ValueError):
        mongotoms.to_sql_value(value, 'int')


def test_to_row():
    unmatched = set()
    row = mongotoms.to_row({'_id': OID, 'Status': 'new', 'customer': {'name': 'Anna', 'phone': '1'}, 'x': 1},
                           COLUMNS, unmatched)
    assert row == ('65f1a2b3c4d5e6f708192a3b', None, 'new', None, 'Anna')
    assert unmatched == {'customer_phone', 'x'}


def test_to_row_error_names_document():
    with pytest.raises(ValueError, match=r"_id 65f1a2b3c4d5e6f708192a3b: cannot convert qty = 'many' to int"):
        mongotoms.to_row({'_id': OID, 'qty': 'many'}, COLUMNS)


def test_batches():
    assert list(mongotoms.batches(range(5), 2)) == [[0, 1], [2, 3], [4]]
    assert list(mongotoms.batches([], 2)) == []


# SQL

def test_merge_sql():
    sql = mongotoms.merge_sql('py.orders', 'py.orders_stage', COLUMNS[:3], '_id')
    assert 'MERGE py.orders WITH (HOLDLOCK) AS t\nUSING py.orders_stage AS s ON t.[_id] = s.[_id]' in sql
    assert ('WHEN MATCHED AND EXISTS (SELECT s.[created_at], s.[status] '
            'EXCEPT SELECT t.[created_at], t.[status])') in sql
    assert 'THEN UPDATE SET t.[created_at] = s.[created_at], t.[status] = s.[status]' in sql
    assert ('WHEN NOT MATCHED BY TARGET THEN INSERT ([_id], [created_at], [status]) '
            'VALUES (s.[_id], s.[created_at], s.[status])') in sql


def test_merge_sql_key_only():
    sql = mongotoms.merge_sql('py.ids', 'py.ids_stage', [('_id', 'varchar')], '_id')
    assert 'WHEN MATCHED' not in sql
    assert 'INSERT ([_id])' in sql


def test_quote():
    assert mongotoms.quote('a]b') == '[a]]b]'


def test_start_from():
    assert mongotoms.start_from(None, 60) is None
    assert mongotoms.start_from(datetime(2026, 12, 1, 9), 60) == datetime(2026, 12, 1, 8)
    assert mongotoms.mongo_query('created_at', None) == {}
    assert mongotoms.mongo_query('meta.updated_at', datetime(2026, 12, 1)) == {
        'meta.updated_at': {'$gte': datetime(2026, 12, 1)}}


# Load

def test_load_empty_table_reads_all():
    conn = FakeConnection(merge_result=(5, 0))
    collection = FakeCollection([doc(n) for n in range(5)])
    assert mongotoms.load(config(batch_size=2), collection, conn) == (5, 5, 0)
    assert collection.queries == [{}]
    sql = conn.sql()
    assert sql[:4] == [COLUMNS_SQL, 'SELECT MAX([created_at]) FROM py.orders', 'DROP TABLE IF EXISTS py.orders_stage',
                       'SELECT TOP 0 [_id], [created_at], [status], [qty], [customer_name] '
                       'INTO py.orders_stage FROM py.orders']
    assert 'MERGE py.orders' in sql[4]
    assert [len(rows) for _, rows, _ in conn.inserts] == [2, 2, 1]
    assert all(fast for _, _, fast in conn.inserts)
    assert conn.inserts[0][0] == ('INSERT INTO py.orders_stage ([_id], [created_at], [status], [qty], '
                                  '[customer_name]) VALUES (?, ?, ?, ?, ?)')
    assert conn.inserts[0][1][1] == ('000000000000000000000001', datetime(2026, 12, 1, 8, 1), 'new', 1, None)
    assert conn.committed and not conn.rolled_back


def test_load_from_watermark():
    conn = FakeConnection(watermark=datetime(2026, 12, 1, 9, 15))
    collection = FakeCollection([doc(1)])
    mongotoms.load(config(overlap_minutes=30), collection, conn)
    assert collection.queries == [{'created_at': {'$gte': datetime(2026, 12, 1, 8, 45)}}]


def test_load_date_watermark():
    columns = [('_id', 'varchar'), ('created_at', 'date')]
    conn = FakeConnection(columns=columns, watermark=date(2026, 12, 1))
    collection = FakeCollection([])
    mongotoms.load(config(overlap_minutes=0), collection, conn)
    assert collection.queries == [{'created_at': {'$gte': datetime(2026, 12, 1)}}]


def test_load_since_skips_watermark():
    conn = FakeConnection(watermark=datetime(2026, 12, 1))
    collection = FakeCollection([doc(1)])
    mongotoms.load(config(), collection, conn, since=datetime(2026, 11, 1))
    assert collection.queries == [{'created_at': {'$gte': datetime(2026, 11, 1)}}]
    assert not any(sql.startswith('SELECT MAX(') for sql in conn.sql())


def test_load_nested_watermark_field():
    columns = [('_id', 'varchar'), ('meta_updated_at', 'datetime2')]
    conn = FakeConnection(columns=columns, watermark=datetime(2026, 12, 1, 1))
    collection = FakeCollection([])
    mongotoms.load(config(watermark='meta.updated_at', overlap_minutes=60), collection, conn)
    assert 'SELECT MAX([meta_updated_at]) FROM py.orders' in conn.sql()
    assert collection.queries == [{'meta.updated_at': {'$gte': datetime(2026, 12, 1)}}]


def test_load_no_documents_no_merge():
    conn = FakeConnection(watermark=datetime(2026, 12, 1))
    assert mongotoms.load(config(), FakeCollection([]), conn) == (0, 0, 0)
    assert not any('MERGE' in sql for sql in conn.sql())
    assert conn.inserts == []
    assert conn.committed


def test_load_bad_document_rolls_back():
    conn = FakeConnection()
    with pytest.raises(ValueError, match='cannot convert qty'):
        mongotoms.load(config(batch_size=1), FakeCollection([doc(1), doc(2, qty='x')]), conn)
    assert conn.rolled_back and not conn.committed
    assert not any('MERGE' in sql for sql in conn.sql())


@pytest.mark.parametrize('columns, cfg, message', [
    ([], {}, 'not found'),
    ([('created_at', 'datetime2')], {}, 'MSSQL_KEY'),
    ([('_id', 'varchar')], {}, 'MONGO_WATERMARK_FIELD'),
    ([('_id', 'varchar'), ('created_at', 'nvarchar')], {}, 'must be a date'),
    ([('order_id', 'int'), ('created_at', 'datetime')], {'key': 'order_id'}, None),
])
def test_load_checks_columns(columns, cfg, message):
    conn = FakeConnection(columns=columns)
    if message is None:
        mongotoms.load(config(**cfg), FakeCollection([]), conn)
        assert conn.committed
    else:
        with pytest.raises(ConfigError, match=message):
            mongotoms.load(config(**cfg), FakeCollection([]), conn)
        assert conn.rolled_back


# Command line

def test_parse_since():
    assert mongotoms.parse_args(['--since', '2026-12-01']).since == datetime(2026, 12, 1)
    assert mongotoms.parse_args(['--since', '2026-12-01T10:30+01:00']).since == datetime(2026, 12, 1, 9, 30)
    assert mongotoms.parse_args([]).since is None
    with pytest.raises(SystemExit):
        mongotoms.parse_args(['--since', 'yesterday'])


@pytest.fixture
def no_tty(monkeypatch):
    monkeypatch.setattr(sys, 'stdin', io.StringIO())


def test_run_config_error(monkeypatch, no_tty):
    for name in ENV:
        monkeypatch.delenv(name, raising=False)
    assert mongotoms.run([]) == 2


def test_run_error_prints_traceback(monkeypatch, no_tty, capsys):
    for name, value in ENV.items():
        monkeypatch.setenv(name, value)

    def fail(uri):
        raise RuntimeError('mongo is down')

    monkeypatch.setattr(mongotoms, 'connect_mongo', fail)
    assert mongotoms.run([]) == 1
    assert 'Traceback' in capsys.readouterr().err


def test_run_ok(monkeypatch, no_tty):
    for name, value in ENV.items():
        monkeypatch.setenv(name, value)
    collection = FakeCollection([doc(1)])
    conn = FakeConnection(merge_result=(1, 0))

    class Client:
        closed = False

        def __getitem__(self, name):
            return {'orders': collection}

        def close(self):
            Client.closed = True

    monkeypatch.setattr(mongotoms, 'connect_mongo', lambda uri: Client())
    monkeypatch.setattr(mongotoms, 'connect_db', lambda conn_str: conn)
    conn.close = lambda: None
    assert mongotoms.run([]) == 0
    assert conn.committed and Client.closed
