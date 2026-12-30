#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 IoTDB ecosystem contributors

"""Tests for the Apache IoTDB relay."""

import importlib.util
import logging
import os
import re
import sys
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
EXAMPLE = os.path.join(HERE, "..", "rtl_433_iotdb_relay.py")
sys.dont_write_bytecode = True
SPEC = importlib.util.spec_from_file_location("rtl_433_iotdb_relay", EXAMPLE)
relay = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(relay)


class FakeTSDataType:
    BOOLEAN = "BOOLEAN"
    INT32 = "INT32"
    INT64 = "INT64"
    FLOAT = "FLOAT"
    DOUBLE = "DOUBLE"
    TEXT = "TEXT"
    TIMESTAMP = "TIMESTAMP"
    DATE = "DATE"
    BLOB = "BLOB"
    STRING = "STRING"


class FakeColumnType:
    TAG = "TAG"
    FIELD = "FIELD"
    ATTRIBUTE = "ATTRIBUTE"


class FakeTablet:
    def __init__(
        self,
        table,
        column_names,
        data_types,
        values,
        timestamps,
        column_types,
    ):
        self.table = table
        self.names = list(column_names)
        self.types = list(data_types)
        self.values = values
        self.timestamps = timestamps
        self.categories = list(column_types)


class FakeStatementExecutionException(Exception):
    pass


class FakeConnectionException(Exception):
    pass


FAKE_CLIENT = SimpleNamespace(
    TSDataType=FakeTSDataType,
    ColumnType=FakeColumnType,
    Tablet=FakeTablet,
    StatementExecutionException=FakeStatementExecutionException,
)

COLUMN_DEFINITION = re.compile(
    r'"((?:[^"]|"")*)"\s+(\w+)\s+(TAG|FIELD|ATTRIBUTE|TIME)'
)


def _unquote(text):
    return text[1:-1].replace('""', '"')


def _parse_columns(text):
    return [
        (match.group(1).replace('""', '"'), match.group(2), match.group(3))
        for match in COLUMN_DEFINITION.finditer(text)
    ]


class FakeSession:
    def __init__(self):
        self.tables = {}
        self.ddl = []
        self.inserted = []

    def query_rows(self, sql):
        if sql == "SHOW VARIABLES":
            return ["Variable", "Value"], [["TimestampPrecision", "ms"]]
        if sql == "SHOW CURRENT_TIMESTAMP":
            return (
                ["CurrentTimestamp"],
                [["2026-01-01T00:00:00.000+00:00"]],
            )
        match = re.match(r'^DESC ("(?:[^"]|"")*")$', sql)
        if match is None:
            raise AssertionError("Unexpected query: %s" % sql)
        table = _unquote(match.group(1))
        if table not in self.tables:
            raise FakeStatementExecutionException(
                "550: Table 'rtl433.%s' does not exist." % table
            )
        return (
            ["ColumnName", "DataType", "Category"],
            [list(column) for column in self.tables[table]],
        )

    def non_query(self, sql):
        self.ddl.append(sql)
        match = re.match(
            r'^CREATE TABLE IF NOT EXISTS ("(?:[^"]|"")*") \((.*)\)$',
            sql,
            re.S,
        )
        if match is not None:
            table = _unquote(match.group(1))
            if table not in self.tables:
                self.tables[table] = [
                    ("time", "TIMESTAMP", "TIME")
                ] + _parse_columns(match.group(2))
            return
        match = re.match(
            r'^ALTER TABLE ("(?:[^"]|"")*") ADD COLUMN IF NOT EXISTS '
            r'("(?:[^"]|"")*") (\w+) (FIELD|TAG|ATTRIBUTE)$',
            sql,
        )
        if match is not None:
            table = _unquote(match.group(1))
            if table not in self.tables:
                raise FakeStatementExecutionException(
                    "550: Table 'rtl433.%s' does not exist." % table
                )
            self.tables[table].append(
                (
                    _unquote(match.group(2)),
                    match.group(3),
                    match.group(4),
                )
            )
            return
        raise AssertionError("Unexpected non-query: %s" % sql)

    def insert(self, tablet):
        if tablet.table not in self.tables:
            raise FakeStatementExecutionException(
                "550: Table 'rtl433.%s' does not exist." % tablet.table
            )
        schema = {
            name.lower(): (data_type, category)
            for name, data_type, category in self.tables[tablet.table]
        }
        for name, data_type, category in zip(
            tablet.names, tablet.types, tablet.categories
        ):
            expected = schema.get(name.lower())
            if expected is None:
                raise FakeStatementExecutionException(
                    "616: Column %s does not exist" % name
                )
            if expected[0] != data_type:
                raise FakeStatementExecutionException(
                    "614: Data type mismatch for %s" % name
                )
            if expected[1] != category:
                raise FakeStatementExecutionException(
                    "614: Column category mismatch for %s" % name
                )
        field_indexes = [
            index
            for index, name in enumerate(tablet.names)
            if schema[name.lower()][1] == "FIELD"
        ]
        if not field_indexes:
            raise FakeStatementExecutionException(
                "701: No Field column present"
            )
        if len(tablet.timestamps) != len(tablet.values):
            raise AssertionError("timestamp and value count differ")
        for row in tablet.values:
            if len(row) != len(tablet.names):
                raise AssertionError("row and column count differ")
            if not any(row[index] is not None for index in field_indexes):
                raise FakeStatementExecutionException(
                    "701: No Field column present"
                )
            for index, value in enumerate(row):
                if value is None:
                    continue
                data_type = schema[tablet.names[index].lower()][0]
                if data_type in ("STRING", "TEXT"):
                    valid = isinstance(value, str)
                elif data_type == "BOOLEAN":
                    valid = isinstance(value, bool)
                elif data_type in ("INT32", "INT64"):
                    valid = isinstance(value, int) and not isinstance(
                        value, bool
                    )
                elif data_type in ("FLOAT", "DOUBLE"):
                    valid = isinstance(value, (int, float)) and not isinstance(
                        value, bool
                    )
                else:
                    valid = True
                if not valid:
                    raise FakeStatementExecutionException(
                        "614: Data type mismatch for %s" % tablet.names[index]
                    )
        self.inserted.append(tablet)


def make_reading(
    model="Prologue-TH",
    fields=None,
    timestamp=1000,
    tags=None,
    table=None,
):
    if fields is None:
        fields = {"temperature_c": 21.5}
    if tags is None:
        tags = {"id": "42", "channel": "1", "subtype": "5"}
    if table is None:
        table = relay.table_name_for(model)
    return relay.Reading(table, model, tags, fields, timestamp, None)


def utc_ns(year, month, day, hour, minute, second, microsecond=0):
    parsed = datetime(
        year,
        month,
        day,
        hour,
        minute,
        second,
        microsecond,
        tzinfo=timezone.utc,
    )
    delta = parsed - relay.EPOCH
    return (
        (delta.days * 86400 + delta.seconds) * relay.NS_PER_SECOND
        + delta.microseconds * 1000
    )


def quiet_logger(name):
    logger = logging.getLogger(name)
    logger.addHandler(logging.NullHandler())
    logger.propagate = False
    return logger


class HelperTests(unittest.TestCase):
    def test_extract_payload(self):
        payload = '{"model":"Prologue-TH"}'
        self.assertEqual(relay.extract_payload(payload), payload)
        syslog = "<14>1 2026-01-01T00:00:00Z host rtl_433 - - - " + payload
        self.assertEqual(relay.extract_payload(syslog.encode()), payload)

    def test_table_name_for(self):
        self.assertEqual(
            relay.table_name_for("Prologue-TH"), "rtl433_prologue_th"
        )
        self.assertEqual(relay.table_name_for("A/B C"), "rtl433_a_b_c")
        self.assertEqual(relay.table_name_for("---"), "rtl433_unknown")

    def test_parse_unix_time(self):
        timestamp_ns, issue = relay.parse_rtl_time("1767000000.123456")
        self.assertEqual(timestamp_ns, 1767000000123456000)
        self.assertIsNone(issue)

    def test_parse_iso_time(self):
        timestamp_ns, issue = relay.parse_rtl_time(
            "2026-12-29T11:52:33.123456+08:00"
        )
        self.assertEqual(
            timestamp_ns, utc_ns(2026, 12, 29, 3, 52, 33, 123456)
        )
        self.assertIsNone(issue)
        timestamp_ns, issue = relay.parse_rtl_time(
            "2026-12-29T03:52:33.123456Z"
        )
        self.assertEqual(
            timestamp_ns, utc_ns(2026, 12, 29, 3, 52, 33, 123456)
        )
        self.assertIsNone(issue)

    def test_parse_invalid_time(self):
        with self.assertRaises(ValueError):
            relay.parse_rtl_time("not a time")
        with self.assertRaises(ValueError):
            relay.parse_rtl_time(float("nan"))

    def test_timestamp_precision(self):
        timestamp_ns = 1767000000123456789
        self.assertEqual(
            relay.to_server_timestamp(timestamp_ns, "ms"), 1767000000123
        )
        self.assertEqual(
            relay.to_server_timestamp(timestamp_ns, "us"), 1767000000123456
        )
        self.assertEqual(
            relay.to_server_timestamp(timestamp_ns, "ns"), timestamp_ns
        )

    def test_precision_from_timestamp_string(self):
        self.assertEqual(
            relay.precision_from_timestamp_string(
                "2026-01-01T00:00:00.000+00:00"
            ),
            "ms",
        )
        self.assertEqual(
            relay.precision_from_timestamp_string(
                "2026-01-01T00:00:00.000000+00:00"
            ),
            "us",
        )
        self.assertEqual(
            relay.precision_from_timestamp_string(
                "2026-01-01T00:00:00.000000000+00:00"
            ),
            "ns",
        )
        with self.assertRaises(ValueError):
            relay.precision_from_timestamp_string("2026-01-01T00:00:00")

    def test_value_types(self):
        self.assertEqual(relay.value_type_name(True), "BOOLEAN")
        self.assertEqual(relay.value_type_name(7), "DOUBLE")
        self.assertEqual(relay.value_type_name(7.5), "DOUBLE")
        self.assertEqual(relay.value_type_name("x"), "STRING")
        self.assertIsNone(relay.value_type_name([1]))
        self.assertIsNone(relay.value_type_name(float("inf")))
        self.assertEqual(relay.merge_types("INT64", "DOUBLE"), "DOUBLE")
        self.assertEqual(relay.merge_types("INT64", "INT64"), "INT64")
        self.assertEqual(relay.merge_types("STRING", "INT64"), "STRING")
        self.assertEqual(relay.merge_types("BOOLEAN", "DOUBLE"), "STRING")
        self.assertEqual(relay.merge_types(None, "DOUBLE"), "DOUBLE")

    def test_database_error_mentions_table_dialect(self):
        message = relay.describe_iotdb_error(
            RuntimeError("500: Unknown database rtl433"),
            SimpleNamespace(database="rtl433"),
        )
        self.assertIn("-sql_dialect table", message)
        self.assertIn("CREATE DATABASE IF NOT EXISTS rtl433", message)

    def test_make_reading(self):
        message = {
            "time": "1767000000.123456",
            "model": "Prologue-TH",
            "id": 42,
            "channel": 1,
            "subtype": 5,
            "temperature_C": 21.5,
            "battery_ok": 1,
            "codes": ["aa"],
            "nested": {"x": 1},
            "empty": None,
        }
        reading = relay.make_reading(message, 999, "ms")
        self.assertEqual(reading.table, "rtl433_prologue_th")
        self.assertEqual(
            reading.tags, {"id": "42", "channel": "1", "subtype": "5"}
        )
        self.assertEqual(
            reading.fields, {"temperature_c": 21.5, "battery_ok": 1}
        )
        self.assertEqual(reading.timestamp, 1767000000123)
        self.assertIsNone(reading.time_issue)

    def test_make_reading_missing_time(self):
        received_ns = 1700000000000000000
        reading = relay.make_reading(
            {"model": "Test-Model", "id": 7}, received_ns, "ms"
        )
        self.assertEqual(reading.tags["id"], "7")
        self.assertEqual(reading.tags["channel"], "")
        self.assertEqual(reading.tags["subtype"], "")
        self.assertEqual(reading.timestamp, 1700000000000)
        self.assertEqual(reading.time_issue, "missing")

    def test_make_reading_invalid_time(self):
        received_ns = 1700000000000000000
        reading = relay.make_reading(
            {"time": "bad", "model": "Test-Model"},
            received_ns,
            "ms",
        )
        self.assertEqual(reading.timestamp, 1700000000000)
        self.assertEqual(reading.time_issue, "invalid")

    def test_make_reading_naive_time(self):
        parsed = datetime(2026, 12, 29, 11, 52, 33).astimezone()
        delta = parsed - relay.EPOCH
        expected_ns = (
            (delta.days * 86400 + delta.seconds) * relay.NS_PER_SECOND
            + delta.microseconds * 1000
        )
        reading = relay.make_reading(
            {"time": "2026-12-29 11:52:33", "model": "Test-Model"},
            999,
            "ms",
        )
        self.assertEqual(
            reading.timestamp, relay.to_server_timestamp(expected_ns, "ms")
        )
        self.assertEqual(reading.time_issue, "naive")

    def test_make_reading_without_model(self):
        self.assertIsNone(
            relay.make_reading({"time": "1767000000"}, 999, "ms")
        )
        self.assertIsNone(
            relay.make_reading({"model": 42, "time": "1767000000"}, 999, "ms")
        )

    def test_node_url(self):
        self.assertEqual(relay._node_url("localhost", 6667), "localhost:6667")
        self.assertEqual(relay._node_url("::1", 6667), "[::1]:6667")
        self.assertEqual(relay._node_url("[::1]", 6667), "[::1]:6667")

class FakeField:
    def __init__(self, value):
        self.value = value
        self.null = value is None

    def is_null(self):
        return self.null

    def get_string_value(self):
        return self.value


class FakeRecord:
    def __init__(self, timestamp, values):
        self.timestamp = timestamp
        self.fields = [FakeField(value) for value in values]

    def get_timestamp(self):
        return self.timestamp

    def get_fields(self):
        return self.fields


class FakeDataSet:
    def __init__(self, names, records):
        self.names = names
        self.records = records
        self.index = 0
        self.closed = False

    def get_column_names(self):
        return self.names

    def has_next(self):
        return self.index < len(self.records)

    def next(self):
        record = self.records[self.index]
        self.index += 1
        return record

    def close_operation_handle(self):
        self.closed = True


class FakeRawSession:
    def __init__(self, dataset):
        self.dataset = dataset

    def execute_query_statement(self, sql):
        return self.dataset


class QueryRowsTests(unittest.TestCase):
    def test_describe_layout(self):
        dataset = FakeDataSet(
            ["ColumnName", "DataType", "Category"],
            [FakeRecord(0, ["id", "STRING", "TAG"])],
        )
        names, rows = relay.query_rows(FakeRawSession(dataset), "DESC")
        self.assertEqual(names, ["ColumnName", "DataType", "Category"])
        self.assertEqual(rows, [["id", "STRING", "TAG"]])
        self.assertTrue(dataset.closed)

    def test_query_adds_timestamp_when_needed(self):
        dataset = FakeDataSet(["time", "s1"], [FakeRecord(5, ["1"])])
        _, rows = relay.query_rows(FakeRawSession(dataset), "SELECT")
        self.assertEqual(rows, [[5, "1"]])

    def test_query_keeps_time_column(self):
        dataset = FakeDataSet(
            ["time", "s1"], [FakeRecord(5, ["2026-01-01", "1"])]
        )
        _, rows = relay.query_rows(FakeRawSession(dataset), "SELECT")
        self.assertEqual(rows, [["2026-01-01", "1"]])


class SessionManagerTests(unittest.TestCase):
    def test_reconnects_after_connection_loss(self):
        class FlakySession:
            def __init__(self, fail):
                self.fail = fail
                self.closed = False
                self.sql = None

            def execute_non_query_statement(self, sql):
                if self.fail:
                    raise FakeConnectionException("connection lost")
                self.sql = sql

            def close(self):
                self.closed = True

        sessions = []

        def open_session():
            session = FlakySession(fail=not sessions)
            sessions.append(session)
            return session

        with mock.patch.object(relay.time, "sleep", return_value=None):
            manager = relay.SessionManager(
                open_session,
                FakeConnectionException,
                quiet_logger("test_session"),
            )
            manager.non_query("CREATE TABLE t")
        self.assertEqual(len(sessions), 2)
        self.assertTrue(sessions[0].closed)
        self.assertEqual(sessions[1].sql, "CREATE TABLE t")
        manager.close()
        self.assertTrue(sessions[1].closed)


class WriterTests(unittest.TestCase):
    def setUp(self):
        self.session = FakeSession()
        self.logger = quiet_logger("test_iotdb_writer")
        self.writer = relay.IoTDBWriter(
            self.session,
            FAKE_CLIENT,
            auto_schema=True,
            logger=self.logger,
        )

    def test_auto_create_table_and_insert(self):
        self.writer.write([make_reading()])
        self.assertEqual(
            self.session.ddl[0],
            'CREATE TABLE IF NOT EXISTS "rtl433_prologue_th" '
            '("id" STRING TAG, "channel" STRING TAG, "subtype" STRING TAG, '
            '"temperature_c" DOUBLE FIELD)',
        )
        self.assertEqual(len(self.session.inserted), 1)
        tablet = self.session.inserted[0]
        self.assertEqual(tablet.table, "rtl433_prologue_th")
        self.assertEqual(
            tablet.names, ["id", "channel", "subtype", "temperature_c"]
        )
        self.assertEqual(
            tablet.types, ["STRING", "STRING", "STRING", "DOUBLE"]
        )
        self.assertEqual(
            tablet.categories, ["TAG", "TAG", "TAG", "FIELD"]
        )
        self.assertEqual(tablet.values, [["42", "1", "5", 21.5]])
        self.assertEqual(tablet.timestamps, [1000])

    def test_field_drift_adds_column(self):
        self.writer.write([make_reading()])
        self.writer.write(
            [make_reading(fields={"temperature_c": 22.0, "humidity": 50})]
        )
        self.assertTrue(any("ALTER TABLE" in sql for sql in self.session.ddl))
        tablet = self.session.inserted[-1]
        self.assertIn("humidity", tablet.names)
        self.assertEqual(
            tablet.types[tablet.names.index("humidity")], "DOUBLE"
        )
        self.assertEqual(
            tablet.values[0][tablet.names.index("humidity")], 50.0
        )

    def test_new_integer_field_uses_double_and_accepts_double(self):
        self.writer.write([make_reading(fields={"battery_ok": 0})])
        self.assertIn(
            '"battery_ok" DOUBLE FIELD', self.session.ddl[0]
        )
        tablet = self.session.inserted[-1]
        self.assertEqual(
            tablet.values[0][tablet.names.index("battery_ok")], 0.0
        )
        self.writer.write(
            [
                make_reading(
                    fields={"battery_ok": 0.85},
                    timestamp=1001,
                )
            ]
        )
        tablet = self.session.inserted[-1]
        self.assertEqual(
            tablet.values[0][tablet.names.index("battery_ok")], 0.85
        )

    def test_field_drift_converts_integer_to_double(self):
        self.writer.write([make_reading(fields={"temperature_c": 21.5})])
        self.writer.write(
            [make_reading(fields={"temperature_c": 22})]
        )
        self.assertEqual(self.session.inserted[-1].values, [["42", "1", "5", 22.0]])

    def test_missing_tags_become_empty_strings(self):
        self.writer.write(
            [make_reading(tags={"id": "", "channel": "", "subtype": ""})]
        )
        self.assertEqual(
            self.session.inserted[0].values, [["", "", "", 21.5]]
        )

    def test_tags_are_not_synthesized_from_fields(self):
        self.writer.write(
            [
                make_reading(
                    tags={"id": "", "channel": "", "subtype": ""},
                    fields={
                        "housecode": 4660,
                        "address": 1,
                        "command": "on",
                    },
                    timestamp=1000,
                )
            ]
        )
        tablet = self.session.inserted[0]
        id_index = tablet.names.index("id")
        channel_index = tablet.names.index("channel")
        self.assertEqual(tablet.values[0][id_index], "")
        self.assertEqual(tablet.values[0][channel_index], "")

    def test_tag_columns_are_filled_from_fields(self):
        self.session.tables["rtl433_test_model"] = [
            ("time", "TIMESTAMP", "TIME"),
            ("id", "STRING", "TAG"),
            ("channel", "STRING", "TAG"),
            ("subtype", "STRING", "TAG"),
            ("site", "STRING", "TAG"),
            ("temperature_c", "DOUBLE", "FIELD"),
        ]
        writer = relay.IoTDBWriter(
            self.session,
            FAKE_CLIENT,
            auto_schema=False,
            logger=self.logger,
        )
        writer.write(
            [
                make_reading(
                    model="Test-Model",
                    tags={"id": "1", "channel": "", "subtype": ""},
                    fields={"site": "garden", "temperature_c": 20.0},
                )
            ]
        )
        tablet = self.session.inserted[0]
        values = dict(zip(tablet.names, tablet.values[0]))
        self.assertEqual(values["site"], "garden")

    def test_mixed_field_types_are_stored_as_string(self):
        readings = [
            make_reading(fields={"x": 1, "y": 1}),
            make_reading(
                fields={"x": 2.5, "y": "text"},
                timestamp=1001,
            ),
        ]
        self.writer.write(readings)
        create = self.session.ddl[0]
        self.assertIn('"x" DOUBLE FIELD', create)
        self.assertIn('"y" STRING FIELD', create)
        tablet = self.session.inserted[0]
        self.assertIn("x", tablet.names)
        self.assertIn("y", tablet.names)
        self.assertEqual(
            [row[tablet.names.index("x")] for row in tablet.values],
            [1.0, 2.5],
        )
        self.assertEqual(
            [row[tablet.names.index("y")] for row in tablet.values],
            ["1", "text"],
        )

    def test_incompatible_value_is_rejected(self):
        self.session.tables["rtl433_prologue_th"] = [
            ("time", "TIMESTAMP", "TIME"),
            ("id", "STRING", "TAG"),
            ("channel", "STRING", "TAG"),
            ("subtype", "STRING", "TAG"),
            ("temperature_c", "INT64", "FIELD"),
            ("battery_ok", "INT64", "FIELD"),
        ]
        writer = relay.IoTDBWriter(
            self.session,
            FAKE_CLIENT,
            auto_schema=False,
            logger=self.logger,
        )
        with self.assertRaises(relay.RelayError) as context:
            writer.write(
                [
                    make_reading(
                        fields={"temperature_c": 21.5, "battery_ok": 1}
                    )
                ]
            )
        self.assertIn("temperature_c", str(context.exception))
        self.assertEqual(self.session.inserted, [])

    def test_string_column_accepts_scalar_values(self):
        self.session.tables["rtl433_prologue_th"] = [
            ("time", "TIMESTAMP", "TIME"),
            ("id", "STRING", "TAG"),
            ("channel", "STRING", "TAG"),
            ("subtype", "STRING", "TAG"),
            ("data", "STRING", "FIELD"),
        ]
        writer = relay.IoTDBWriter(
            self.session,
            FAKE_CLIENT,
            auto_schema=False,
            logger=self.logger,
        )
        writer.write([make_reading(fields={"data": 5})])
        tablet = self.session.inserted[0]
        self.assertEqual(
            tablet.values[0][tablet.names.index("data")], "5"
        )

    def test_strict_mode_requires_existing_table(self):
        writer = relay.IoTDBWriter(
            self.session,
            FAKE_CLIENT,
            auto_schema=False,
            logger=self.logger,
        )
        with self.assertRaises(relay.RelayError):
            writer.write([make_reading()])

    def test_strict_mode_ignores_unknown_fields(self):
        self.session.tables["rtl433_prologue_th"] = [
            ("time", "TIMESTAMP", "TIME"),
            ("id", "STRING", "TAG"),
            ("channel", "STRING", "TAG"),
            ("subtype", "STRING", "TAG"),
            ("temperature_c", "DOUBLE", "FIELD"),
        ]
        writer = relay.IoTDBWriter(
            self.session,
            FAKE_CLIENT,
            auto_schema=False,
            logger=self.logger,
        )
        with self.assertLogs(self.logger, level="WARNING"):
            writer.write(
                [
                    make_reading(
                        fields={"temperature_c": 20.0, "humidity": 50}
                    )
                ]
            )
        self.assertFalse(any("ALTER TABLE" in sql for sql in self.session.ddl))
        self.assertEqual(
            self.session.inserted[0].names,
            ["id", "channel", "subtype", "temperature_c"],
        )

    def test_reading_without_fields_is_skipped(self):
        self.writer.write([make_reading(fields={})])
        self.assertEqual(self.session.ddl, [])
        self.assertEqual(self.session.inserted, [])

    def test_model_table_collision_is_rejected(self):
        with self.assertRaises(relay.RelayError):
            self.writer.write(
                [make_reading(model="A-B"), make_reading(model="A_B")]
            )

    def test_multiple_models_use_separate_tables(self):
        self.writer.write(
            [
                make_reading(model="A"),
                make_reading(model="B", fields={"humidity": 50}),
            ]
        )
        self.assertEqual(
            sorted(self.session.tables),
            ["rtl433_a", "rtl433_b"],
        )
        self.assertEqual(len(self.session.inserted), 2)

    def test_rows_are_sorted_by_timestamp(self):
        self.writer.write(
            [
                make_reading(timestamp=2000),
                make_reading(timestamp=1000),
            ]
        )
        self.assertEqual(self.session.inserted[0].timestamps, [1000, 2000])

    def test_auto_create_mixed_field_types_uses_string(self):
        readings = [
            make_reading(fields={"x": "text"}),
            make_reading(fields={"x": 1.5}, timestamp=1001),
        ]
        self.writer.write(readings)
        self.assertIn('"x" STRING FIELD', self.session.ddl[0])
        tablet = self.session.inserted[0]
        self.assertEqual(
            [row[tablet.names.index("x")] for row in tablet.values],
            ["text", "1.5"],
        )

    def test_detect_timestamp_precision(self):
        self.assertEqual(
            relay.detect_timestamp_precision(self.session, self.logger), "ms"
        )

    def test_detect_timestamp_precision_fallback(self):
        class NoVariablesSession(FakeSession):
            def query_rows(self, sql):
                if sql == "SHOW VARIABLES":
                    raise FakeStatementExecutionException("no permission")
                return super().query_rows(sql)

        self.assertEqual(
            relay.detect_timestamp_precision(
                NoVariablesSession(), self.logger
            ),
            "ms",
        )


if __name__ == "__main__":
    unittest.main()
