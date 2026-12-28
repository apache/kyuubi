"""Hive integration tests.

These rely on having a Hive+Hadoop cluster set up with HiveServer2 running.
They also require a tables created by make_test_tables.sh.
"""

from __future__ import absolute_import
from __future__ import unicode_literals

import contextlib
import datetime
import os
import socket
import subprocess
import time
import unittest
from decimal import Decimal
import ssl

import mock
import pytest
import thrift.transport.TSocket
import thrift.transport.TTransport
import thrift_sasl
from thrift.transport.TTransport import TTransportException

from TCLIService import ttypes
from pyhive import hive
from pyhive.tests.dbapi_test_case import DBAPITestCase
from pyhive.tests.dbapi_test_case import with_cursor

_HOST = 'localhost'
_CONNECT_ATTEMPTS = 5
_CONNECT_RETRY_DELAY_SECONDS = 2


def _is_retryable_transport_exception(error):
    return error.type in (
        TTransportException.END_OF_FILE,
        TTransportException.TIMED_OUT,
        TTransportException.NOT_OPEN,
    ) or 'TSocket read 0 bytes' in str(error)


class TestHive(unittest.TestCase, DBAPITestCase):
    __test__ = True

    def connect(self):
        for attempt in range(_CONNECT_ATTEMPTS):
            try:
                return hive.connect(
                    host=_HOST, port=10000, configuration={'mapred.job.tracker': 'local'})
            except TTransportException as e:
                if not _is_retryable_transport_exception(e) or attempt == _CONNECT_ATTEMPTS - 1:
                    raise
                time.sleep(_CONNECT_RETRY_DELAY_SECONDS)

    @mock.patch('pyhive.tests.test_hive.time.sleep')
    @mock.patch('pyhive.tests.test_hive.hive.connect')
    def test_connect_retries_transient_transport_failure(self, connect, sleep):
        connection = mock.sentinel.connection
        connect.side_effect = [
            TTransportException(
                type=TTransportException.END_OF_FILE, message='TSocket read 0 bytes'),
            connection,
        ]

        self.assertIs(self.connect(), connection)

        self.assertEqual(connect.call_count, 2)
        sleep.assert_called_once_with(_CONNECT_RETRY_DELAY_SECONDS)

    @mock.patch('pyhive.tests.test_hive.time.sleep')
    @mock.patch('pyhive.tests.test_hive.hive.connect')
    def test_connect_retries_connection_refused(self, connect, sleep):
        connection = mock.sentinel.connection
        connect.side_effect = [
            TTransportException(
                type=TTransportException.NOT_OPEN, message='Could not connect'),
            connection,
        ]

        self.assertIs(self.connect(), connection)

        self.assertEqual(connect.call_count, 2)
        sleep.assert_called_once_with(_CONNECT_RETRY_DELAY_SECONDS)

    @mock.patch('pyhive.tests.test_hive.time.sleep')
    @mock.patch('pyhive.tests.test_hive.hive.connect')
    def test_connect_does_not_retry_non_transient_transport_failure(self, connect, sleep):
        connect.side_effect = TTransportException(
            type=TTransportException.UNKNOWN, message='Error validating the login')

        self.assertRaises(TTransportException, self.connect)

        connect.assert_called_once()
        sleep.assert_not_called()

    @with_cursor
    def test_description(self, cursor):
        cursor.execute('SELECT * FROM one_row')

        desc = [('one_row.number_of_rows', 'INT_TYPE', None, None, None, None, True)]
        self.assertEqual(cursor.description, desc)

    @with_cursor
    def test_complex(self, cursor):
        cursor.execute('SELECT * FROM one_row_complex')
        self.assertEqual(cursor.description, [
            ('one_row_complex.boolean', 'BOOLEAN_TYPE', None, None, None, None, True),
            ('one_row_complex.tinyint', 'TINYINT_TYPE', None, None, None, None, True),
            ('one_row_complex.smallint', 'SMALLINT_TYPE', None, None, None, None, True),
            ('one_row_complex.int', 'INT_TYPE', None, None, None, None, True),
            ('one_row_complex.bigint', 'BIGINT_TYPE', None, None, None, None, True),
            ('one_row_complex.float', 'FLOAT_TYPE', None, None, None, None, True),
            ('one_row_complex.double', 'DOUBLE_TYPE', None, None, None, None, True),
            ('one_row_complex.string', 'STRING_TYPE', None, None, None, None, True),
            ('one_row_complex.timestamp', 'TIMESTAMP_TYPE', None, None, None, None, True),
            ('one_row_complex.binary', 'BINARY_TYPE', None, None, None, None, True),
            ('one_row_complex.array', 'ARRAY_TYPE', None, None, None, None, True),
            ('one_row_complex.map', 'MAP_TYPE', None, None, None, None, True),
            ('one_row_complex.struct', 'STRUCT_TYPE', None, None, None, None, True),
            ('one_row_complex.union', 'UNION_TYPE', None, None, None, None, True),
            ('one_row_complex.decimal', 'DECIMAL_TYPE', None, None, None, None, True),
        ])
        rows = cursor.fetchall()
        expected = [(
            True,
            127,
            32767,
            2147483647,
            9223372036854775807,
            0.5,
            0.25,
            'a string',
            datetime.datetime(1970, 1, 1, 0, 0),
            b'123',
            '[1,2]',
            '{1:2,3:4}',
            '{"a":1,"b":2}',
            '{0:1}',
            Decimal('0.1'),
        )]
        self.assertEqual(rows, expected)
        # catch unicode/str
        self.assertEqual(list(map(type, rows[0])), list(map(type, expected[0])))

    @with_cursor
    def test_async(self, cursor):
        cursor.execute('SELECT * FROM one_row', async_=True)
        unfinished_states = (
            ttypes.TOperationState.INITIALIZED_STATE,
            ttypes.TOperationState.RUNNING_STATE,
        )
        while cursor.poll().operationState in unfinished_states:
            cursor.fetch_logs()
        assert cursor.poll().operationState == ttypes.TOperationState.FINISHED_STATE

        self.assertEqual(len(cursor.fetchall()), 1)

    @with_cursor
    def test_cancel(self, cursor):
        # Need to do a JOIN to force a MR job. Without it, Hive optimizes the query to a fetch
        # operator and prematurely declares the query done.
        cursor.execute(
            "SELECT reflect('java.lang.Thread', 'sleep', 1000L * 1000L * 1000L) "
            "FROM one_row a JOIN one_row b",
            async_=True
        )
        self.assertEqual(cursor.poll().operationState, ttypes.TOperationState.RUNNING_STATE)
        cursor.cancel()
        self.assertEqual(cursor.poll().operationState, ttypes.TOperationState.CANCELED_STATE)

    def test_noops(self):
        """The DB-API specification requires that certain actions exist, even though they might not
        be applicable."""
        # Wohoo inflating coverage stats!
        with contextlib.closing(self.connect()) as connection:
            with contextlib.closing(connection.cursor()) as cursor:
                self.assertEqual(cursor.rowcount, -1)
                cursor.setinputsizes([])
                cursor.setoutputsize(1, 'blah')
                connection.commit()

    @mock.patch('TCLIService.TCLIService.Client.OpenSession')
    def test_open_failed(self, open_session):
        open_session.return_value.serverProtocolVersion = \
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V1
        self.assertRaises(hive.OperationalError, self.connect)

    def test_escape(self):
        # Hive thrift translates newlines into multiple rows. WTF.
        bad_str = '''`~!@#$%^&*()_+-={}[]|\\;:'",./<>?\t '''
        self.run_escape_case(bad_str)

    @pytest.mark.skip(reason="Currently failing")
    def test_newlines(self):
        """Verify that newlines are passed through correctly"""
        cursor = self.connect().cursor()
        orig = ' \r\n \r \n '
        cursor.execute(
            'SELECT %s FROM one_row',
            (orig,)
        )
        result = cursor.fetchall()
        self.assertEqual(result, [(orig,)])

    @with_cursor
    def test_no_result_set(self, cursor):
        cursor.execute('USE default')
        self.assertIsNone(cursor.description)
        self.assertRaises(hive.ProgrammingError, cursor.fetchone)

    @pytest.mark.skip(reason="Need a proper setup for ldap")
    def test_ldap_connection(self):
        rootdir = os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
        orig_ldap = os.path.join(rootdir, 'scripts', 'conf', 'hive', 'hive-site-ldap.xml')
        orig_none = os.path.join(rootdir, 'scripts', 'conf', 'hive', 'hive-site.xml')
        des = os.path.join('/', 'etc', 'hive', 'conf', 'hive-site.xml')
        try:
            subprocess.check_call(['sudo', 'cp', orig_ldap, des])
            _restart_hs2()
            with contextlib.closing(hive.connect(
                    host=_HOST, username='existing', auth='LDAP', password='testpw')
            ) as connection:
                with contextlib.closing(connection.cursor()) as cursor:
                    cursor.execute('SELECT * FROM one_row')
                    self.assertEqual(cursor.fetchall(), [(1,)])

            self.assertRaisesRegexp(
                TTransportException, 'Error validating the login',
                lambda: hive.connect(
                    host=_HOST, username='existing', auth='LDAP', password='wrong')
            )

        finally:
            subprocess.check_call(['sudo', 'cp', orig_none, des])
            _restart_hs2()

    def test_invalid_ldap_config(self):
        """password should be set if and only if using LDAP"""
        self.assertRaisesRegexp(ValueError, 'Password.*LDAP',
                                lambda: hive.connect(_HOST, password=''))
        self.assertRaisesRegexp(ValueError, 'Password.*LDAP',
                                lambda: hive.connect(_HOST, auth='LDAP'))

    def test_invalid_kerberos_config(self):
        """kerberos_service_name should be set if and only if using KERBEROS"""
        self.assertRaisesRegexp(ValueError, 'kerberos_service_name.*KERBEROS',
                                lambda: hive.connect(_HOST, kerberos_service_name=''))
        self.assertRaisesRegexp(ValueError, 'kerberos_service_name.*KERBEROS',
                                lambda: hive.connect(_HOST, auth='KERBEROS'))

    def test_invalid_transport(self):
        """transport and auth are incompatible"""
        socket = thrift.transport.TSocket.TSocket('localhost', 10000)
        transport = thrift.transport.TTransport.TBufferedTransport(socket)
        self.assertRaisesRegexp(
            ValueError, 'thrift_transport cannot be used with',
            lambda: hive.connect(_HOST, thrift_transport=transport)
        )

    def test_custom_transport(self):
        socket = thrift.transport.TSocket.TSocket('localhost', 10000)
        sasl_auth = 'PLAIN'

        transport = thrift_sasl.TSaslClientTransport(lambda: hive.get_installed_sasl(host='localhost', sasl_auth=sasl_auth, username='test_username', password='x'), sasl_auth, socket)
        conn = hive.connect(thrift_transport=transport)
        with contextlib.closing(conn):
            with contextlib.closing(conn.cursor()) as cursor:
                cursor.execute('SELECT * FROM one_row')
                self.assertEqual(cursor.fetchall(), [(1,)])
    
    @pytest.mark.skip(reason="Need a proper setup for custom auth")
    def test_custom_connection(self):
        rootdir = os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
        orig_ldap = os.path.join(rootdir, 'scripts', 'conf', 'hive', 'hive-site-custom.xml')
        orig_none = os.path.join(rootdir, 'scripts', 'conf', 'hive', 'hive-site.xml')
        des = os.path.join('/', 'etc', 'hive', 'conf', 'hive-site.xml')
        try:
            subprocess.check_call(['sudo', 'cp', orig_ldap, des])
            _restart_hs2()
            with contextlib.closing(hive.connect(
                    host=_HOST, username='the-user', auth='CUSTOM', password='p4ssw0rd')
            ) as connection:
                with contextlib.closing(connection.cursor()) as cursor:
                    cursor.execute('SELECT * FROM one_row')
                    self.assertEqual(cursor.fetchall(), [(1,)])

            self.assertRaisesRegexp(
                TTransportException, 'Error validating the login',
                lambda: hive.connect(
                    host=_HOST, username='the-user', auth='CUSTOM', password='wrong')
            )

        finally:
            subprocess.check_call(['sudo', 'cp', orig_none, des])
            _restart_hs2()

    @pytest.mark.skip(reason="Need a proper setup for SSL context testing")
    def test_basic_ssl_context(self):
        """Test that connection works with a custom SSL context that mimics the default behavior."""
        # Create an SSL context similar to what Connection creates by default
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        
        # Connect using the same parameters as self.connect() but with our custom context
        with contextlib.closing(hive.connect(
            host=_HOST,
            port=10000,
            configuration={'mapred.job.tracker': 'local'},
            ssl_context=ssl_context
        )) as connection:
            with contextlib.closing(connection.cursor()) as cursor:
                # Use the same query pattern as other tests
                cursor.execute('SELECT 1 FROM one_row')
                self.assertEqual(cursor.fetchall(), [(1,)])


def _restart_hs2():
    subprocess.check_call(['sudo', 'service', 'hive-server2', 'restart'])
    with contextlib.closing(socket.socket()) as s:
        while s.connect_ex(('localhost', 10000)) != 0:
            time.sleep(1)


class TestConnectionClose(unittest.TestCase):
    """Unit tests for Connection.close() transport cleanup (KYUUBI #7967)."""

    def _make_connection(self, close_session_error=None):
        client_socket, peer_socket = socket.socketpair()
        self.addCleanup(peer_socket.close)
        self.addCleanup(client_socket.close)
        transport = thrift.transport.TSocket.TSocket()
        transport.setHandle(client_socket)
        connection = hive.Connection.__new__(hive.Connection)
        connection._client = mock.Mock()
        if close_session_error is not None:
            connection._client.CloseSession.side_effect = close_session_error
        else:
            response = mock.Mock()
            response.status.statusCode = ttypes.TStatusCode.SUCCESS_STATUS
            connection._client.CloseSession.return_value = response
        connection._transport = transport
        connection._sessionHandle = mock.Mock()
        return connection, client_socket

    @staticmethod
    def _rpc_errors():
        return [
            ttypes.TApplicationException(message="CloseSession failed"),
            TTransportException(
                type=TTransportException.TIMED_OUT, message="timed out"
            ),
        ]

    def test_close_success_closes_transport(self):
        connection, client_socket = self._make_connection()
        connection.close()
        connection._client.CloseSession.assert_called_once()
        self.assertEqual(client_socket.fileno(), -1)

    def test_close_rpc_failure_still_closes_transport(self):
        for error in self._rpc_errors():
            with self.subTest(error=type(error).__name__):
                connection, client_socket = self._make_connection(error)
                with self.assertRaises(type(error)) as raised:
                    connection.close()
                self.assertIs(raised.exception, error)
                self.assertEqual(client_socket.fileno(), -1)

    def test_context_manager_closes_transport_when_rpc_fails(self):
        for error in self._rpc_errors():
            with self.subTest(error=type(error).__name__):
                connection, client_socket = self._make_connection(error)
                with self.assertRaises(type(error)) as raised:
                    with connection:
                        pass
                self.assertIs(raised.exception, error)
                self.assertEqual(client_socket.fileno(), -1)

    def test_cleanup_failure_does_not_hide_rpc_failure(self):
        rpc_error = ttypes.TApplicationException(message="CloseSession failed")
        connection, _ = self._make_connection(rpc_error)
        cleanup_error = OSError("transport close failed")
        connection._transport = mock.Mock()
        connection._transport.close.side_effect = cleanup_error
        with self.assertRaises(OSError) as raised:
            connection.close()
        self.assertIs(raised.exception, cleanup_error)
        self.assertIs(raised.exception.__context__, rpc_error)
        connection._transport.close.assert_called_once_with()
