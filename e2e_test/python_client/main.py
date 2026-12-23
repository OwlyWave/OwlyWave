import psycopg
from decimal import Decimal
import math
import unittest
import datetime
import zoneinfo

PG_HOST = 'localhost'
PG_PORT = 4566
PG_DBNAME = 'dev'
PG_USER = 'root'

class TestPsycopgExtendedMode(unittest.TestCase):
    def test_psycopg_extended_mode(self):
        with psycopg.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DBNAME, user=PG_USER) as conn:
            with conn.cursor() as cur:
                # Boolean
                cur.execute("select true, false, null::boolean", binary=True)
                self.assertEqual(cur.fetchone(), (True, False, None))

                # Integer types
                cur.execute("select 1::smallint, 2::integer, 3::bigint", binary=True)
                self.assertEqual(cur.fetchone(), (1, 2, 3))

                # Decimal/Numeric types
                cur.execute("select 1.23::decimal, 2.5::real, 3.45::double precision", binary=True)
                self.assertEqual(cur.fetchone(), (Decimal('1.23'), 2.5, 3.45))

                # String
                cur.execute("select 'hello'::varchar, null::varchar", binary=True)
                self.assertEqual(cur.fetchone(), ('hello', None))

                # Date/Time types
                cur.execute("select '2023-01-01'::date, '12:34:56'::time, '2023-01-01 12:34:56'::timestamp, '2023-01-01 12:34:56+00'::timestamptz", binary=True)
                self.assertEqual(cur.fetchone(), (datetime.date(2023, 1, 1), datetime.time(12, 34, 56), datetime.datetime(2023, 1, 1, 12, 34, 56), datetime.datetime(2023, 1, 1, 20, 34, 56, tzinfo=zoneinfo.ZoneInfo(key='Asia/Shanghai'))))

                # Interval
                cur.execute("select '1 year 2 months 3 days 4 hours 5 minutes 6 seconds'::interval", binary=True)
                self.assertEqual(cur.fetchone(), (datetime.timedelta(days=428, seconds=14706),))

                # Byte array
                cur.execute("select '\\xDEADBEEF'::bytea", binary=True)
                self.assertEqual(cur.fetchone(), (b'\xDE\xAD\xBE\xEF',))

                cur.execute("select '\\x'::bytea", binary=True)
                self.assertEqual(cur.fetchone(), (b'',))

                # Array
                cur.execute("select ARRAY[true, false, null]::boolean[]", binary=True)
                self.assertEqual(cur.fetchone(), ([True, False, None],))

                cur.execute("select ARRAY[1, 2, 3]::smallint[]", binary=True)
                self.assertEqual(cur.fetchone(), ([1, 2, 3],))

                cur.execute("select ARRAY[1, 2, 3]::integer[]", binary=True)
                self.assertEqual(cur.fetchone(), ([1, 2, 3],))

                cur.execute("select ARRAY[1, 2, 3]::bigint[]", binary=True)
                self.assertEqual(cur.fetchone(), ([1, 2, 3],))

                cur.execute("select ARRAY[1.1, 2.2, 3.3]::decimal[]", binary=True)
                self.assertEqual(cur.fetchone(), ([Decimal('1.1'), Decimal('2.2'), Decimal('3.3')],))

                cur.execute("select ARRAY[1.1, 2.2, 3.3]::real[]", binary=True)
                result = cur.fetchone()[0]  # Fetch once and store the result
                self.assertAlmostEqual(result[0], 1.1, places=6)
                self.assertAlmostEqual(result[1], 2.2, places=6)
                self.assertAlmostEqual(result[2], 3.3, places=6)

                cur.execute("select ARRAY[1.1, 2.2, 3.3]::double precision[]", binary=True)
                result = cur.fetchone()[0]  # Fetch once and store the result
                self.assertAlmostEqual(result[0], 1.1, places=6)
                self.assertAlmostEqual(result[1], 2.2, places=6)
                self.assertAlmostEqual(result[2], 3.3, places=6)

                cur.execute("select ARRAY['foo', 'bar', null]::varchar[]", binary=True)
                self.assertEqual(cur.fetchone(), (['foo', 'bar', None],))

                cur.execute("select ARRAY['\\xDEADBEEF'::bytea, '\\x0102'::bytea]", binary=True)
                self.assertEqual(cur.fetchone(), ([b'\xDE\xAD\xBE\xEF', b'\x01\x02'],))

                cur.execute("select ARRAY['2023-01-01', '2023-01-02']::date[]", binary=True)
                self.assertEqual(cur.fetchone(), ([datetime.date(2023, 1, 1), datetime.date(2023, 1, 2)],))

                cur.execute("select ARRAY['12:34:56', '23:45:01']::time[]", binary=True)
                self.assertEqual(cur.fetchone()[0], [datetime.time(12, 34, 56), datetime.time(23, 45, 1)])

                cur.execute("select ARRAY['2023-01-01 12:34:56', '2023-01-02 23:45:01']::timestamp[]", binary=True)
                self.assertEqual(cur.fetchone()[0], [datetime.datetime(2023, 1, 1, 12, 34, 56), datetime.datetime(2023, 1, 2, 23, 45, 1)])

                cur.execute("select ARRAY['2023-01-01 12:34:56+00', '2023-01-02 23:45:01+00']::timestamptz[]", binary=True)
                self.assertEqual(cur.fetchone()[0], [datetime.datetime(2023, 1, 1, 12, 34, 56, tzinfo=datetime.timezone.utc), datetime.datetime(2023, 1, 2, 23, 45, 1, tzinfo=datetime.timezone.utc)])

                cur.execute("select ARRAY['{\"a\": 1}'::jsonb, '{\"b\": 2}'::jsonb]", binary=True)
                self.assertEqual(cur.fetchone(), ([{'a': 1}, {'b': 2}],))

                # Struct
                cur.execute("select ROW('123 Main St'::varchar, 'New York'::varchar, 10001)", binary=True)
                self.assertEqual(cur.fetchone(), (('123 Main St', 'New York', 10001),))

                cur.execute("select array[ROW('123 Main St'::varchar, 'New York'::varchar, 10001), ROW('234 Main St'::varchar, null, 10002)]", binary=True)
                self.assertEqual(cur.fetchone(), ([('123 Main St', 'New York', 10001), ('234 Main St', None, 10002)],))

                # Numeric
                cur.execute("select 'NaN'::numeric, 'NaN'::real, 'NaN'::double precision", binary=True)
                result = cur.fetchone()
                self.assertTrue(result[0].is_nan())
                self.assertTrue(math.isnan(result[1]))
                self.assertTrue(math.isnan(result[2]))

                cur.execute("select 'Infinity'::numeric, 'Infinity'::real, 'Infinity'::double precision", binary=True)
                self.assertEqual(cur.fetchone(), (float('inf'), float('inf'), float('inf')))

                cur.execute("select '-Infinity'::numeric, '-Infinity'::real, '-Infinity'::double precision", binary=True)
                self.assertEqual(cur.fetchone(), (float('-inf'), float('-inf'), float('-inf')))

                # JSONB
                cur.execute("select '{\"name\": \"John\", \"age\": 30, \"city\": null}'::jsonb", binary=True)
                self.assertEqual(cur.fetchone(), ({'name': 'John', 'age': 30, 'city': None},))

                cur.execute("select '{\"scores\": [85.5, 90, null], \"passed\": true}'::jsonb", binary=True)
                self.assertEqual(cur.fetchone(), ({'scores': [85.5, 90, None], 'passed': True},))

                cur.execute("select '[{\"id\": 1, \"value\": null}, {\"id\": 2, \"value\": \"test\"}]'::jsonb", binary=True)
                self.assertEqual(cur.fetchone(), ([{'id': 1, 'value': None}, {'id': 2, 'value': 'test'}],))

class TestDdlTransaction(unittest.TestCase):
    """DDL transactions through a driver: extended protocol, transaction status, SQLSTATE."""

    A = 'select k, count(*) as n from pt_t where k > {} group by k'

    def connect(self, setup=True):
        conn = psycopg.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DBNAME, user=PG_USER, autocommit=True)
        if setup:
            conn.execute('set alter_in_place = true')
            conn.execute('set ddl_transaction = on')
        self.addCleanup(conn.close)
        return conn

    def setUp(self):
        conn = self.connect(False)
        conn.execute('create table pt_t (k int)')
        conn.execute('insert into pt_t select x % 10 from generate_series(1, 100) t(x)')
        conn.execute('flush')
        conn.execute('create view pt_v as select k from pt_t where k > 1')
        conn.execute(f'create materialized view pt_a as {self.A.format(1)}')
        conn.execute('create materialized view pt_b as select count(*) as c from pt_a')

    def tearDown(self):
        conn = self.connect(False)
        for stmt in ('materialized view pt_b', 'materialized view pt_a', 'view pt_v', 'table pt_t'):
            conn.execute(f'drop {stmt}')

    def definitions(self):
        conn = self.connect(False)
        return (conn.execute('show create view pt_v').fetchone()[1].rsplit(' ', 1)[1],
                conn.execute('show create materialized view pt_a').fetchone()[1].split('k > ')[1][0])

    def alter(self, conn, bound):
        # A tuple of parameters, even empty, makes psycopg use the extended protocol.
        conn.execute(f'alter view pt_v as select k from pt_t where k > {bound}', ())
        conn.execute(f'alter materialized view pt_a as {self.A.format(bound)}', ())

    def test_commit_and_rollback(self):
        Status = psycopg.pq.TransactionStatus
        conn = self.connect()
        # Unprepared statements, then prepared ones: definitions before and after the commit.
        for prepare_threshold, before, after in ((None, 1, 3), (0, 3, 4)):
            conn.prepare_threshold = prepare_threshold
            with conn.transaction() as txn:
                self.alter(conn, 2)
                self.assertEqual(conn.info.transaction_status, Status.INTRANS)
                raise psycopg.Rollback(txn)
            self.assertEqual(conn.info.transaction_status, Status.IDLE)
            self.assertEqual(self.definitions(), (str(before), str(before)))
            with conn.transaction():
                self.alter(conn, after)
            self.assertEqual(self.definitions(), (str(after), str(after)))
        self.assertEqual(conn.execute('select c from pt_b').fetchone(), (5,))

    def test_failed_transaction(self):
        conn = self.connect()
        conn.execute('begin')
        self.alter(conn, 2)
        for query in ('select 1', 'select 1', 'syntax error'):
            with self.assertRaises(psycopg.Error):
                conn.execute(query, ())
            self.assertEqual(conn.info.transaction_status, psycopg.pq.TransactionStatus.INERROR)
        cur = conn.execute('commit')
        self.assertEqual(cur.statusmessage, 'ROLLBACK')
        self.assertEqual(conn.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)
        self.assertEqual(self.definitions(), ('1', '1'))

        conn.execute('begin')
        with self.assertRaises(psycopg.errors.ActiveSqlTransaction):
            conn.execute('select 1', ())
        with self.assertRaises(psycopg.errors.InFailedSqlTransaction):
            conn.execute('select 1', ())
        conn.execute('rollback')
        self.assertEqual(conn.execute('select 1').fetchone(), (1,))

    def test_concurrent_change(self):
        one, two = self.connect(), self.connect()
        one.execute('begin')
        self.alter(one, 2)
        two.execute('alter view pt_v as select k from pt_t where k > 5')
        with self.assertRaises(psycopg.errors.SerializationFailure):
            one.execute('commit')
        self.assertEqual(one.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)
        self.assertEqual(self.definitions(), ('5', '1'))

    def test_dropped_connection(self):
        conn = self.connect()
        conn.execute('begin')
        self.alter(conn, 2)
        conn.close()
        self.assertEqual(self.definitions(), ('1', '1'))

    def test_implicit_transaction(self):
        conn = self.connect()
        # Without parameters: one simple query with several statements.
        with self.assertRaises(psycopg.Error):
            conn.execute('alter view pt_v as select k from pt_t where k > 2; '
                         'alter materialized view pt_a as select nothing from pt_t')
        self.assertEqual(self.definitions(), ('1', '1'))
        conn.execute('alter view pt_v as select k from pt_t where k > 2; '
                     f'alter materialized view pt_a as {self.A.format(2)}')
        self.assertEqual(self.definitions(), ('2', '2'))
        self.assertEqual(conn.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)

    def test_variable_off(self):
        conn = self.connect(False)
        conn.execute('begin')
        self.assertEqual(conn.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)
        self.assertEqual(conn.execute('select 1').fetchone(), (1,))
        conn.execute('commit')

if __name__ == '__main__':
    unittest.main()
