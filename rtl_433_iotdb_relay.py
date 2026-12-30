#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 IoTDB ecosystem contributors

"""Apache IoTDB relay for rtl_433."""

# With `-F syslog`, rtl_433 sends each decoded reading as JSON in a UDP datagram.
# This relay stores the readings in Apache IoTDB (2.x) using the Apache IoTDB
# Python native client.
#
# Each rtl_433 device model gets its own table named "rtl433_<model>". The table
# has TAG columns id, channel and subtype, and one FIELD column for each scalar
# reading. New numeric fields are created as DOUBLE; a field with mixed scalar
# types in one batch is created as STRING. The relay uses the id, channel and
# subtype fields emitted by rtl_433. Tables and columns are created on first
# use. Use --no-auto-schema to write to existing tables and columns only.
#
# Usage: start this script, then rtl_433 with syslog output, e.g.
#   python3 rtl_433_iotdb_relay.py &
#   rtl_433 -M time:unix:usec:utc -F syslog:127.0.0.1:1433
#
# Or read the JSON output from stdin:
#   rtl_433 -M time:unix:usec:utc -F json | python3 rtl_433_iotdb_relay.py --stdin
#
# Dependencies:
#   apache-iotdb>=2.0; see https://pypi.org/project/apache-iotdb/
#   (pip install "apache-iotdb>=2.0")
#
# Create the database first in the table model, e.g. with the IoTDB CLI:
#   sbin/start-cli.sh -sql_dialect table -e "CREATE DATABASE IF NOT EXISTS rtl433"
#
# The relay uses the "time" field of the rtl_433 JSON as timestamp. For
# unambiguous timestamps run rtl_433 with -M time:unix:usec:utc.

import argparse
import json
import logging
import math
import os
import queue
import re
import socket
import struct
import sys
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from types import SimpleNamespace

UDP_IP = "127.0.0.1"
UDP_PORT = 1433
DEFAULT_DATABASE = "rtl433"
TABLE_PREFIX = "rtl433_"
TAG_KEYS = ("id", "channel", "subtype")
RESERVED_KEYS = ("model", "time", "id", "channel", "subtype")
NS_PER_SECOND = 1000000000
INT32_MIN = -(2**31)
INT32_MAX = 2**31 - 1
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
MAX_EXACT_DOUBLE_INT = 2**53
PRECISION_FACTORS = {"ms": 1000000, "us": 1000, "ns": 1}
TIMESTAMP_PRECISION_NAMES = ("ms", "us", "ns")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class RelayError(Exception):
    """An error the relay can not recover from."""


def now_ns():
    """Return the current time in nanoseconds since the Unix epoch."""
    time_ns = getattr(time, "time_ns", None)
    if time_ns is not None:
        return time_ns()
    return int(time.time() * NS_PER_SECOND)


def extract_payload(datagram):
    """Return the JSON payload of a syslog datagram from rtl_433."""
    if isinstance(datagram, (bytes, bytearray)):
        line = datagram.decode("utf-8")
    else:
        line = datagram
    if line.startswith("<"):
        # Syslog fields are "<PRI>VER", timestamp, hostname, app, pid, msgid,
        # structured data, then the payload, which may itself contain spaces.
        line = line.split(None, 7)[-1]
    return line


def parse_json(text):
    """Return the decoded JSON object, or None if it is not a JSON object."""
    try:
        message = json.loads(text)
    except ValueError:
        return None
    if isinstance(message, dict):
        return message
    return None


def sanitize_model(model):
    """Return the sanitized model part of a table name."""
    name = re.sub(r"[^a-z0-9]+", "_", model.lower()).strip("_")
    return name or "unknown"


def table_name_for(model):
    return TABLE_PREFIX + sanitize_model(model)


def quote_identifier(name):
    return '"' + name.replace('"', '""') + '"'


def value_type_name(value):
    """Return the IoTDB type for a JSON scalar, or None if it is not usable."""
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "DOUBLE"
    if isinstance(value, float):
        if math.isfinite(value):
            return "DOUBLE"
        return None
    if isinstance(value, str):
        return "STRING"
    return None


def merge_types(current, new):
    """Merge two JSON scalar types; other mixed types are stored as STRING."""
    if current is None:
        return new
    if current == new:
        return current
    if (current == "INT64" and new == "DOUBLE") or (
        current == "DOUBLE" and new == "INT64"
    ):
        return "DOUBLE"
    return "STRING"


def _parse_datetime_time(text):
    normalized = text
    if normalized.endswith(("Z", "z")):
        normalized = normalized[:-1] + "+00:00"
    normalized = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", normalized)
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        raise ValueError("invalid time value")
    issue = None
    if parsed.tzinfo is None:
        issue = "naive"
        parsed = parsed.astimezone()
    else:
        parsed = parsed.astimezone(timezone.utc)
    delta = parsed - EPOCH
    timestamp_ns = (
        (delta.days * 86400 + delta.seconds) * NS_PER_SECOND
        + delta.microseconds * 1000
    )
    return timestamp_ns, issue


def parse_rtl_time(value):
    """Return (nanoseconds since the Unix epoch, issue) for an rtl_433 time."""
    if isinstance(value, bool):
        raise ValueError("invalid time value")
    if isinstance(value, (int, float)):
        seconds = Decimal(str(value))
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("invalid time value")
        try:
            seconds = Decimal(text)
        except InvalidOperation:
            return _parse_datetime_time(text)
    else:
        raise ValueError("invalid time value")
    if not seconds.is_finite():
        raise ValueError("invalid time value")
    return int(seconds * NS_PER_SECOND), None


def to_server_timestamp(timestamp_ns, precision):
    factor = PRECISION_FACTORS[precision]
    timestamp = timestamp_ns // factor
    if timestamp < INT64_MIN or timestamp > INT64_MAX:
        raise ValueError("timestamp out of range")
    return timestamp


def precision_from_timestamp_string(value):
    match = re.search(r"\.(\d+)", str(value))
    if match is None:
        raise ValueError("no fractional seconds in timestamp")
    precision = {3: "ms", 6: "us", 9: "ns"}.get(len(match.group(1)))
    if precision is None:
        raise ValueError("unknown fractional seconds in timestamp")
    return precision


def _find_column(column_names, wanted):
    for index, name in enumerate(column_names):
        if str(name).lower() == wanted.lower():
            return index
    return None


def error_code(exc):
    match = re.match(r"^\s*(\d+)\s*:", str(exc))
    if match is None:
        return None
    try:
        return int(match.group(1))
    except ValueError:
        return None


class Reading:
    """A decoded rtl_433 reading ready to be written to IoTDB."""

    __slots__ = ("table", "model", "tags", "fields", "timestamp", "time_issue")

    def __init__(self, table, model, tags, fields, timestamp, time_issue):
        self.table = table
        self.model = model
        self.tags = tags
        self.fields = fields
        self.timestamp = timestamp
        self.time_issue = time_issue


def make_reading(message, received_ns, precision):
    """Convert an rtl_433 JSON message into a Reading, or None if not a device."""
    if not isinstance(message, dict):
        return None
    reserved = {}
    fields = {}
    for key, value in message.items():
        key_lower = str(key).lower()
        if key_lower in RESERVED_KEYS:
            reserved[key_lower] = value
            continue
        if value is None or value_type_name(value) is None:
            continue
        if key_lower in fields:
            continue
        fields[key_lower] = value
    model = reserved.get("model")
    if not isinstance(model, str) or not model:
        return None
    tags = {}
    for key in TAG_KEYS:
        value = reserved.get(key)
        if isinstance(value, (str, int, float, bool)):
            tags[key] = str(value)
        else:
            tags[key] = ""
    issue = None
    timestamp_ns = None
    if "time" not in reserved:
        issue = "missing"
    else:
        try:
            timestamp_ns, issue = parse_rtl_time(reserved["time"])
        except ValueError:
            issue = "invalid"
    if timestamp_ns is None:
        timestamp_ns = received_ns
    try:
        timestamp = to_server_timestamp(timestamp_ns, precision)
    except ValueError:
        timestamp = to_server_timestamp(received_ns, precision)
        issue = "invalid"
    return Reading(
        table_name_for(model), model, tags, fields, timestamp, issue
    )


def query_rows(raw_session, sql):
    """Execute a query and return its column names and rows as strings."""
    dataset = raw_session.execute_query_statement(sql)
    try:
        names = [str(name) for name in dataset.get_column_names()]
        rows = []
        while dataset.has_next():
            record = dataset.next()
            if record is None:
                break
            values = []
            for field in record.get_fields() or ():
                if field is None or field.is_null():
                    values.append(None)
                else:
                    values.append(field.get_string_value())
            if len(values) + 1 == len(names):
                values.insert(0, record.get_timestamp())
            if len(values) != len(names):
                raise RelayError("Unexpected result layout for query: %s" % sql)
            rows.append(values)
        return names, rows
    finally:
        close = getattr(dataset, "close_operation_handle", None)
        if close is not None:
            try:
                close()
            except Exception:
                pass


class SessionManager:
    """Keep a TableSession open and reconnect after connection errors."""

    def __init__(self, open_session, connection_error, logger=None):
        self._open_session = open_session
        self._connection_error = connection_error
        self.logger = logger or logging.getLogger(__name__)
        self.session = None
        self._connect()

    def _connect(self):
        delay = 1.0
        while True:
            try:
                self.session = self._open_session()
                if delay > 1.0:
                    self.logger.info("Connected to Apache IoTDB")
                return
            except self._connection_error as exc:
                self.logger.warning(
                    "IoTDB connection failed (%s); retrying in %.0f s", exc, delay
                )
                time.sleep(delay)
                delay = min(delay * 2.0, 60.0)

    def _close_current(self):
        session = self.session
        self.session = None
        if session is not None:
            try:
                session.close()
            except Exception:
                pass

    def _run(self, function):
        while True:
            try:
                return function(self.session)
            except self._connection_error as exc:
                self.logger.warning("IoTDB connection lost (%s); reconnecting", exc)
                self._close_current()
                self._connect()

    def query_rows(self, sql):
        return self._run(lambda session: query_rows(session, sql))

    def non_query(self, sql):
        return self._run(lambda session: session.execute_non_query_statement(sql))

    def insert(self, tablet):
        self._run(lambda session: session.insert(tablet))

    def close(self):
        self._close_current()


def detect_timestamp_precision(session, logger):
    last_error = None
    try:
        names, rows = session.query_rows("SHOW VARIABLES")
        variable_index = _find_column(names, "Variable")
        value_index = _find_column(names, "Value")
        if variable_index is not None and value_index is not None:
            for row in rows:
                if str(row[variable_index]).lower() == "timestampprecision":
                    precision = str(row[value_index]).lower()
                    if precision in TIMESTAMP_PRECISION_NAMES:
                        return precision
    except Exception as exc:
        last_error = exc
        logger.debug(
            "Could not read timestamp precision from SHOW VARIABLES: %s", exc
        )
    try:
        names, rows = session.query_rows("SHOW CURRENT_TIMESTAMP")
        index = _find_column(names, "CurrentTimestamp")
        if index is not None:
            for row in rows:
                if row[index] is not None:
                    return precision_from_timestamp_string(str(row[index]))
    except Exception as exc:
        last_error = exc
        logger.debug(
            "Could not read timestamp precision from SHOW CURRENT_TIMESTAMP: %s",
            exc,
        )
    if last_error is not None:
        raise RelayError(
            "Unable to determine the IoTDB timestamp precision; "
            "pass --timestamp-precision ms, us, or ns"
        ) from last_error
    raise RelayError(
        "Unable to determine the IoTDB timestamp precision; "
        "pass --timestamp-precision ms, us, or ns"
    )


def describe_iotdb_error(exc, args):
    code = error_code(exc)
    message = str(exc)
    if code in (800, 801):
        return (
            "IoTDB authentication failed; check --user and --password "
            "(or IOTDB_USERNAME and IOTDB_PASSWORD)."
        )
    if code == 500 and "database" in message.lower():
        return (
            "IoTDB database %r does not exist. Create it first in the table "
            "model, e.g. with the IoTDB CLI option -sql_dialect table: "
            '"CREATE DATABASE IF NOT EXISTS %s".' % (args.database, args.database)
        )
    if code == 550:
        return (
            "IoTDB table not found (%s). Create the table first or omit "
            "--no-auto-schema so the relay creates it." % message
        )
    return "IoTDB error: %s" % message


class Column:
    __slots__ = ("name", "data_type", "category")

    def __init__(self, name, data_type, category):
        self.name = name
        self.data_type = data_type
        self.category = category


class TableSchema:
    __slots__ = ("columns", "by_name", "tag_columns", "field_columns")

    def __init__(self, columns, client):
        self.columns = columns
        self.by_name = {column.name.lower(): column for column in columns}
        self.tag_columns = [
            column
            for column in columns
            if column.category == client.ColumnType.TAG
        ]
        self.field_columns = [
            column
            for column in columns
            if column.category == client.ColumnType.FIELD
        ]


class IoTDBWriter:
    """Write rtl_433 readings to IoTDB tables, one table per device model."""

    def __init__(self, session, client, auto_schema=True, logger=None):
        self.session = session
        self.client = client
        self.auto_schema = auto_schema
        self.logger = logger or logging.getLogger(__name__)
        self.schemas = {}
        self.table_models = {}
        self.warned = set()

    def write(self, readings):
        groups = {}
        for reading in readings:
            model = self.table_models.setdefault(reading.table, reading.model)
            if model != reading.model:
                raise RelayError(
                    "Device models %r and %r would both use table %r"
                    % (model, reading.model, reading.table)
                )
            groups.setdefault(reading.table, []).append(reading)
        for table, table_readings in groups.items():
            self._write_table(table, table_readings)

    def _warn_once(self, key, message, *args):
        if key not in self.warned:
            self.warned.add(key)
            self.logger.warning(message, *args)

    def _write_table(self, table, readings):
        if not any(reading.fields for reading in readings):
            return
        schema = self.schemas.get(table)
        if schema is None:
            schema = self._load_or_create_schema(table, readings)
            if schema is None:
                return
            self.schemas[table] = schema
        if self.auto_schema:
            new_types = self._merged_field_types(readings, schema.by_name)
            if new_types:
                for name in sorted(new_types):
                    self._alter_column(table, name, new_types[name])
                schema = self._load_schema(table)
                self.schemas[table] = schema
        else:
            for reading in readings:
                for name in reading.fields:
                    if name not in schema.by_name:
                        self._warn_once(
                            ("unknown", table, name),
                            "Ignoring field %s: table %s has no such column",
                            name,
                            table,
                        )
        self._insert_batch(table, schema, readings)

    def _merged_field_types(self, readings, exclude):
        types = {}
        for reading in readings:
            for name, value in reading.fields.items():
                if name in exclude:
                    continue
                type_name = value_type_name(value)
                if type_name is None:
                    continue
                current = types.get(name)
                if current is None:
                    types[name] = type_name
                else:
                    types[name] = merge_types(current, type_name)
        return types

    def _load_or_create_schema(self, table, readings):
        try:
            return self._load_schema(table)
        except self.client.StatementExecutionException as exc:
            if error_code(exc) != 550:
                raise
            if not self.auto_schema:
                raise RelayError(
                    "IoTDB table %r does not exist; create it first or omit "
                    "--no-auto-schema." % table
                ) from exc
            new_types = self._merged_field_types(readings, {})
            if not new_types:
                self._warn_once(
                    ("no-create", table),
                    "Not creating table %s: no fields with consistent types",
                    table,
                )
                return None
            self._create_table(table, new_types)
            self.logger.info("Created IoTDB table %s", table)
            return self._load_schema(table)

    def _load_schema(self, table):
        names, rows = self.session.query_rows(
            "DESC " + quote_identifier(table)
        )
        name_index = _find_column(names, "ColumnName")
        type_index = _find_column(names, "DataType")
        category_index = _find_column(names, "Category")
        if name_index is None or type_index is None or category_index is None:
            raise RelayError("Unexpected result of DESCRIBE %s" % table)
        columns = []
        for row in rows:
            category_name = str(row[category_index]).upper()
            if category_name == "TIME":
                continue
            type_name = str(row[type_index]).upper()
            category = getattr(self.client.ColumnType, category_name, None)
            data_type = getattr(self.client.TSDataType, type_name, None)
            if category is None or data_type is None:
                self._warn_once(
                    ("type", table, row[name_index]),
                    "Ignoring column %s.%s with unsupported definition %s %s",
                    table,
                    row[name_index],
                    type_name,
                    category_name,
                )
                continue
            columns.append(
                Column(str(row[name_index]), data_type, category)
            )
        if not columns:
            raise RelayError("IoTDB table %r has no usable columns" % table)
        return TableSchema(columns, self.client)

    def _create_table(self, table, field_types):
        definitions = [
            "%s STRING TAG" % quote_identifier("id"),
            "%s STRING TAG" % quote_identifier("channel"),
            "%s STRING TAG" % quote_identifier("subtype"),
        ]
        for name in sorted(field_types):
            definitions.append(
                "%s %s FIELD"
                % (quote_identifier(name), field_types[name])
            )
        self.session.non_query(
            "CREATE TABLE IF NOT EXISTS %s (%s)"
            % (quote_identifier(table), ", ".join(definitions))
        )

    def _alter_column(self, table, name, type_name):
        self.session.non_query(
            "ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s FIELD"
            % (quote_identifier(table), quote_identifier(name), type_name)
        )
        self.logger.info("Added column %s to IoTDB table %s", name, table)

    def _insert_batch(self, table, schema, readings):
        rows = []
        timestamps = []
        for reading in readings:
            identity = {
                "id": reading.tags["id"],
                "channel": reading.tags["channel"],
                "subtype": reading.tags["subtype"],
                "model": reading.model,
            }
            row = {}
            for column in schema.tag_columns:
                key = column.name.lower()
                if key in identity:
                    row[column.name] = str(identity[key])
                elif key in reading.fields:
                    row[column.name] = str(reading.fields[key])
                else:
                    row[column.name] = ""
            has_field = False
            for column in schema.field_columns:
                key = column.name.lower()
                if key not in reading.fields:
                    continue
                value = reading.fields[key]
                try:
                    converted = self._convert_value(value, column.data_type)
                except ValueError as exc:
                    raise RelayError(
                        "Cannot write %s.%s: %s"
                        % (table, column.name, exc)
                    ) from exc
                row[column.name] = converted
                has_field = True
            if not has_field:
                self._warn_once(
                    ("no-fields", table, reading.model),
                    "Ignoring reading from model %s: no matching fields",
                    reading.model,
                )
                continue
            rows.append(row)
            timestamps.append(reading.timestamp)
        if not rows:
            return
        order = sorted(range(len(rows)), key=lambda index: timestamps[index])
        rows = [rows[index] for index in order]
        timestamps = [timestamps[index] for index in order]
        field_names = [
            column.name
            for column in schema.field_columns
            if any(column.name in row for row in rows)
        ]
        tag_names = [column.name for column in schema.tag_columns]
        columns = [
            schema.by_name[name.lower()] for name in tag_names + field_names
        ]
        if not any(
            column.category == self.client.ColumnType.FIELD
            for column in columns
        ):
            return
        values = [
            [row.get(column.name) for column in columns] for row in rows
        ]
        tablet = self.client.Tablet(
            table,
            [column.name for column in columns],
            [column.data_type for column in columns],
            values,
            timestamps,
            [column.category for column in columns],
        )
        self.session.insert(tablet)

    def _convert_value(self, value, data_type):
        types = self.client.TSDataType
        if data_type == types.STRING or data_type == types.TEXT:
            if isinstance(value, str):
                return value
            if isinstance(value, (bool, int, float)):
                return str(value)
            raise ValueError("value is not a scalar")
        if data_type == types.BOOLEAN:
            if isinstance(value, bool):
                return value
            raise ValueError("expected a boolean")
        if data_type in (types.INT64, types.INT32):
            if data_type == types.INT64:
                low, high = INT64_MIN, INT64_MAX
            else:
                low, high = INT32_MIN, INT32_MAX
            if (
                isinstance(value, int)
                and not isinstance(value, bool)
                and low <= value <= high
            ):
                return value
            if isinstance(value, float) and value.is_integer():
                converted = int(value)
                if low <= converted <= high:
                    return converted
            raise ValueError("expected an integer in range")
        if data_type == types.DOUBLE:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError("expected a number")
            if isinstance(value, int) and abs(value) > MAX_EXACT_DOUBLE_INT:
                raise ValueError("integer can not be represented exactly as DOUBLE")
            converted = float(value)
            if not math.isfinite(converted):
                raise ValueError("number is not finite")
            return converted
        if data_type == types.FLOAT:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError("expected a number")
            if isinstance(value, int) and abs(value) > MAX_EXACT_DOUBLE_INT:
                raise ValueError("integer can not be represented exactly as FLOAT")
            converted = float(value)
            if not math.isfinite(converted):
                raise ValueError("number is not finite")
            try:
                struct.pack("<f", converted)
            except (OverflowError, struct.error) as exc:
                raise ValueError("number is out of range for FLOAT") from exc
            return converted
        type_name = getattr(data_type, "name", str(data_type))
        raise ValueError("unsupported column type %s" % type_name)


def _node_url(host, port):
    if host.startswith("[") and host.endswith("]"):
        return "%s:%d" % (host, port)
    if ":" in host:
        return "[%s]:%d" % (host, port)
    return "%s:%d" % (host, port)


class Receiver(threading.Thread):
    """Receive rtl_433 JSON messages and queue them for the writer."""

    def __init__(self, readings, precision, logger):
        super().__init__(daemon=True)
        self.readings = readings
        self.precision = precision
        self.logger = logger
        self.stop_event = threading.Event()
        self.done_event = threading.Event()
        self.error = False
        self.dropped = 0
        self._warned = set()

    def stop(self):
        self.stop_event.set()
        self.close()
        self.join(timeout=1.0)
        if self.dropped > 1:
            self.logger.warning(
                "Dropped %d readings because the input queue was full",
                self.dropped,
            )

    def close(self):
        pass

    def _warn_time(self, reading):
        issue = reading.time_issue
        if not issue or issue in self._warned:
            return
        self._warned.add(issue)
        if issue == "naive":
            self.logger.warning(
                "RTL time has no timezone; interpreting it as local time. "
                "Run rtl_433 with -M time:unix:usec:utc for unambiguous "
                "timestamps."
            )
        else:
            self.logger.warning(
                "RTL time is %s; using the reception time instead. "
                "Run rtl_433 with -M time:unix:usec:utc for correct "
                "timestamps.",
                issue,
            )

    def handle_text(self, text, received_ns):
        message = parse_json(text)
        if message is None:
            self.logger.debug("Ignoring invalid JSON input")
            return
        reading = make_reading(message, received_ns, self.precision)
        if reading is None:
            self.logger.debug("Ignoring message without model")
            return
        self._warn_time(reading)
        try:
            self.readings.put_nowait(reading)
        except queue.Full:
            self.dropped += 1
            if self.dropped == 1:
                self.logger.warning(
                    "Input queue is full; dropping readings"
                )


class UdpReceiver(Receiver):
    def __init__(self, readings, precision, ip, port, logger):
        super().__init__(readings, precision, logger)
        self.sock = socket.socket(
            socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP
        )
        try:
            self.sock.bind((ip, port))
        except Exception:
            self.sock.close()
            raise
        self.sock.settimeout(0.5)

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def run(self):
        try:
            while not self.stop_event.is_set():
                try:
                    datagram, _addr = self.sock.recvfrom(65535)
                except socket.timeout:
                    continue
                except OSError:
                    if self.stop_event.is_set():
                        break
                    raise
                received_ns = now_ns()
                try:
                    text = extract_payload(datagram)
                except UnicodeDecodeError:
                    self.logger.debug("Ignoring non-UTF-8 datagram")
                    continue
                self.handle_text(text, received_ns)
        except Exception:
            self.logger.exception("UDP receive failed")
            self.error = True
        finally:
            self.done_event.set()


class StdinReceiver(Receiver):
    def run(self):
        try:
            for line in sys.stdin:
                if self.stop_event.is_set():
                    break
                self.handle_text(line, now_ns())
        except Exception:
            self.logger.exception("Reading stdin failed")
            self.error = True
        finally:
            self.done_event.set()


def make_receiver(args, readings, precision, logger):
    if args.stdin:
        return StdinReceiver(readings, precision, logger)
    return UdpReceiver(
        readings, precision, args.udp_ip, args.udp_port, logger
    )


def relay_loop(receiver, readings, writer, args, logger):
    pending = []
    last_flush = time.monotonic()
    try:
        while True:
            if receiver.done_event.is_set() and readings.empty():
                if pending:
                    batch = pending
                    pending = []
                    writer.write(batch)
                break
            current = time.monotonic()
            if pending:
                timeout = max(
                    0.0, args.flush_interval - (current - last_flush)
                )
            else:
                timeout = 1.0
            try:
                reading = readings.get(timeout=timeout)
            except queue.Empty:
                if (
                    pending
                    and time.monotonic() - last_flush >= args.flush_interval
                ):
                    batch = pending
                    pending = []
                    writer.write(batch)
                    last_flush = time.monotonic()
                continue
            pending.append(reading)
            if len(pending) >= args.batch_size:
                batch = pending
                pending = []
                writer.write(batch)
                last_flush = time.monotonic()
    except KeyboardInterrupt:
        logger.info("Stopping")
    if pending:
        batch = pending
        pending = []
        writer.write(batch)


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "-H",
        "--udp-ip",
        default=UDP_IP,
        help="address to listen on for syslog (default: %(default)s)",
    )
    parser.add_argument(
        "-P",
        "--udp-port",
        type=int,
        default=UDP_PORT,
        help="port to listen on for syslog (default: %(default)s)",
    )
    parser.add_argument(
        "--stdin",
        action="store_true",
        help="read rtl_433 JSON lines from stdin instead of UDP",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="IoTDB host (default: %(default)s)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=6667,
        help="IoTDB RPC port (default: %(default)s)",
    )
    parser.add_argument(
        "--user",
        default=os.environ.get("IOTDB_USERNAME", "root"),
        help="IoTDB user name (default: $IOTDB_USERNAME or %(default)s)",
    )
    parser.add_argument(
        "--password",
        default=os.environ.get("IOTDB_PASSWORD", "root"),
        help="IoTDB password (default: $IOTDB_PASSWORD or %(default)s)",
    )
    parser.add_argument(
        "--database",
        default=DEFAULT_DATABASE,
        help="IoTDB database (default: %(default)s)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="maximum readings per write (default: %(default)s)",
    )
    parser.add_argument(
        "--flush-interval",
        type=float,
        default=1.0,
        help="seconds between writes (default: %(default)s)",
    )
    parser.add_argument(
        "--queue-size",
        type=int,
        default=10000,
        help="maximum queued readings (default: %(default)s)",
    )
    parser.add_argument(
        "--timestamp-precision",
        choices=("auto", "ms", "us", "ns"),
        default="auto",
        help="IoTDB server timestamp precision (default: %(default)s)",
    )
    parser.add_argument(
        "--no-auto-schema",
        dest="auto_schema",
        action="store_false",
        help="only write to existing tables and columns",
    )
    parser.add_argument(
        "-d", "--debug", action="store_true", help="enable debug logging"
    )
    args = parser.parse_args()
    if not args.host:
        parser.error("--host must not be empty")
    if not args.stdin and not 1 <= args.udp_port <= 65535:
        parser.error("--udp-port must be between 1 and 65535")
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    if not args.database:
        parser.error("--database must not be empty")
    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    if args.flush_interval <= 0:
        parser.error("--flush-interval must be greater than 0")
    if args.queue_size < 1:
        parser.error("--queue-size must be at least 1")
    return args


def run(args):
    try:
        from iotdb.table_session import TableSession, TableSessionConfig
        from iotdb.utils.IoTDBConstants import TSDataType
        from iotdb.utils.Tablet import Tablet, ColumnType
        from iotdb.utils.exception import (
            IoTDBConnectionException,
            StatementExecutionException,
        )
    except ImportError as exc:
        raise RelayError(
            "The Apache IoTDB Python client is required: "
            'pip install "apache-iotdb>=2.0"'
        ) from exc

    logger = logging.getLogger("rtl_433_iotdb")
    client = SimpleNamespace(
        TSDataType=TSDataType,
        ColumnType=ColumnType,
        Tablet=Tablet,
        StatementExecutionException=StatementExecutionException,
    )

    def open_session():
        config = TableSessionConfig(
            node_urls=[_node_url(args.host, args.port)],
            username=args.user,
            password=args.password,
            database=args.database,
        )
        return TableSession(config)

    manager = None
    try:
        manager = SessionManager(
            open_session, IoTDBConnectionException, logger
        )
        if args.timestamp_precision == "auto":
            precision = detect_timestamp_precision(manager, logger)
        else:
            precision = args.timestamp_precision
        writer = IoTDBWriter(
            manager, client, auto_schema=args.auto_schema, logger=logger
        )
        readings = queue.Queue(maxsize=args.queue_size)
        try:
            receiver = make_receiver(args, readings, precision, logger)
        except OSError as exc:
            raise RelayError(
                "Unable to listen on %s:%d: %s"
                % (args.udp_ip, args.udp_port, exc)
            ) from exc
        logger.info(
            "Writing to Apache IoTDB at %s:%d, database %s, timestamp "
            "precision %s",
            args.host,
            args.port,
            args.database,
            precision,
        )
        try:
            receiver.start()
            relay_loop(receiver, readings, writer, args, logger)
        finally:
            receiver.stop()
        if receiver.error:
            raise RelayError("Input receiver failed")
    except StatementExecutionException as exc:
        raise RelayError(describe_iotdb_error(exc, args)) from exc
    finally:
        if manager is not None:
            manager.close()


def main():
    args = parse_args()
    logging.basicConfig(
        format="[%(asctime)s] %(levelname)s:%(name)s:%(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
        level=logging.DEBUG if args.debug else logging.INFO,
    )
    try:
        run(args)
    except RelayError as exc:
        logging.error("%s", exc)
        sys.exit(1)
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        if args.debug:
            logging.exception("Unexpected error")
        else:
            logging.error("Unexpected error: %s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
