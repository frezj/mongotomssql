# Runs against real servers, only when both variables are set. See README, Tests.
import os
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from bson import Decimal128

import mongotoms

MONGO_URI = os.environ.get('TEST_MONGO_URI')
MSSQL_ODBC = os.environ.get('TEST_MSSQL_ODBC')

pytestmark = pytest.mark.skipif(not (MONGO_URI and MSSQL_ODBC), reason='TEST_MONGO_URI and TEST_MSSQL_ODBC not set')


@pytest.fixture
def servers():
    name = 'test_' + uuid.uuid4().hex[:8]
    client = mongotoms.connect_mongo(MONGO_URI)
    collection = client['mongotoms_test'][name]
    conn = mongotoms.connect_db(MSSQL_ODBC)
    conn.execute(f"""CREATE TABLE dbo.{name} (
        _id varchar(24) NOT NULL PRIMARY KEY,
        created_at datetime2(3) NOT NULL,
        status nvarchar(50) NULL,
        amount decimal(18, 2) NULL,
        qty int NULL,
        customer_name nvarchar(100) NULL,
        tags nvarchar(max) NULL,
        loaded_at datetime2(0) NOT NULL DEFAULT SYSUTCDATETIME())""")
    conn.commit()
    env = {'MONGO_URI': MONGO_URI, 'MONGO_DB': 'mongotoms_test', 'MONGO_COLLECTION': name,
           'MSSQL_ODBC': MSSQL_ODBC, 'MSSQL_TABLE': f'dbo.{name}'}
    try:
        yield mongotoms.load_config(env), collection, conn
    finally:
        conn.rollback()
        conn.execute(f'DROP TABLE IF EXISTS dbo.{name}; DROP TABLE IF EXISTS dbo.{name}_stage')
        conn.commit()
        conn.close()
        collection.drop()
        client.close()


def rows(conn, cfg):
    return conn.execute(f'SELECT _id, status, amount, qty, customer_name, tags FROM {cfg["table"]} '
                        'ORDER BY created_at').fetchall()


def test_load_twice_then_update(servers):
    cfg, collection, conn = servers
    now = datetime.now(timezone.utc).replace(microsecond=0)
    collection.insert_many([
        {'created_at': now - timedelta(days=3), 'status': 'new', 'amount': Decimal128('10.50'), 'qty': 2,
         'customer': {'name': 'Anna'}, 'tags': ['a', 'b']},
        {'created_at': now - timedelta(minutes=5), 'status': 'new', 'qty': '3'},
    ])

    assert mongotoms.load(cfg, collection, conn) == (2, 2, 0)
    first = rows(conn, cfg)
    assert [tuple(r)[1:] for r in first] == [('new', Decimal('10.50'), 2, 'Anna', '["a", "b"]'),
                                              ('new', None, 3, None, None)]

    # Same data again: only the last hour is read, nothing changes
    assert mongotoms.load(cfg, collection, conn) == (1, 0, 0)
    assert rows(conn, cfg) == first

    collection.update_one({'status': 'new', 'qty': '3'}, {'$set': {'status': 'paid'}})
    collection.insert_one({'created_at': now, 'status': 'new'})
    assert mongotoms.load(cfg, collection, conn) == (2, 1, 1)
    assert [r.status for r in rows(conn, cfg)] == ['new', 'paid', 'new']


def test_failed_load_keeps_table(servers):
    cfg, collection, conn = servers
    collection.insert_one({'created_at': datetime.now(timezone.utc), 'status': 'new', 'qty': 1})
    mongotoms.load(cfg, collection, conn)
    before = rows(conn, cfg)

    collection.insert_one({'created_at': datetime.now(timezone.utc), 'status': 'x' * 51})
    with pytest.raises(Exception, match='truncat'):
        mongotoms.load(cfg, collection, conn)
    assert rows(conn, cfg) == before
