# encoding: utf-8
from __future__ import absolute_import
from __future__ import unicode_literals
from pyhive import common
import datetime
import pickle
import unittest


class TestCommon(unittest.TestCase):
    def test_type_object_with_single_code(self):
        codes = ['date']
        date = common.DBAPITypeObject(codes)
        codes.append('timestamp')
        self.assertEqual(date, common.DBAPITypeObject('date'))
        self.assertFalse(date != 'date')
        for other in ('timestamp', ['date'], int, None):
            self.assertNotEqual(date, other)
            self.assertNotEqual(other, date)
        self.assertEqual(hash(date), hash('date'))
        self.assertRaises(AttributeError, setattr, date, 'values', ('time',))

    def test_type_object_with_multiple_codes(self):
        dates = common.DBAPITypeObject('date', 'timestamp')
        self.assertEqual(dates, 'date')
        self.assertEqual('timestamp', dates)
        self.assertNotEqual(dates, 'time')
        self.assertEqual(dates, common.DBAPITypeObject(['date', 'timestamp']))
        self.assertNotEqual(dates, common.DBAPITypeObject('date'))
        self.assertRaises(TypeError, hash, dates)

    def test_type_object_with_empty_or_repeated_codes(self):
        empty = common.DBAPITypeObject()
        self.assertNotEqual(empty, None)
        self.assertIn(common.DBAPITypeObject([]), {empty})
        self.assertIn(common.DBAPITypeObject('date', 'date'), {'date'})

    def test_type_object_from_legacy_pickle(self):
        legacy = common.DBAPITypeObject.__new__(common.DBAPITypeObject)
        legacy.__dict__['values'] = (['date'],)
        self.assertEqual(pickle.loads(pickle.dumps(legacy)), 'date')

    def test_escape_args(self):
        escaper = common.ParamEscaper()
        self.assertEqual(escaper.escape_args({'foo': 'bar'}),
                         {'foo': "'bar'"})
        self.assertEqual(escaper.escape_args({'foo': 123}),
                         {'foo': 123})
        self.assertEqual(escaper.escape_args({'foo': 123.456}),
                         {'foo': 123.456})
        self.assertEqual(escaper.escape_args({'foo': ['a', 'b', 'c']}),
                         {'foo': "('a','b','c')"})
        self.assertEqual(escaper.escape_args({'foo': ('a', 'b', 'c')}),
                         {'foo': "('a','b','c')"})
        self.assertIn(escaper.escape_args({'foo': {'a', 'b'}}),
                      ({'foo': "('a','b')"}, {'foo': "('b','a')"}))
        self.assertIn(escaper.escape_args({'foo': frozenset(['a', 'b'])}),
                      ({'foo': "('a','b')"}, {'foo': "('b','a')"}))

        self.assertEqual(escaper.escape_args(('bar',)),
                         ("'bar'",))
        self.assertEqual(escaper.escape_args([123]),
                         (123,))
        self.assertEqual(escaper.escape_args((123.456,)),
                         (123.456,))
        self.assertEqual(escaper.escape_args((['a', 'b', 'c'],)),
                         ("('a','b','c')",))
        self.assertEqual(escaper.escape_args((['你好', 'b', 'c'],)),
                         ("('你好','b','c')",))
        self.assertEqual(escaper.escape_args((datetime.date(2020, 4, 17),)),
                         ("'2020-04-17'",))
        self.assertEqual(escaper.escape_args((datetime.datetime(2020, 4, 17, 12, 0, 0, 123456),)),
                         ("'2020-04-17 12:00:00.123456'",))
