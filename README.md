# rtl_433 to Apache IoTDB Relay

English | [中文](README_ZH.md)

Receives decoded rtl_433 JSON readings over UDP syslog or stdin and writes them
into Apache IoTDB 2.x with the Apache IoTDB Python native client and the Table
model.

[![CI](https://github.com/iotdb-ecosystem/rtl-433-iotdb-connector/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/rtl-433-iotdb-connector/actions/workflows/ci.yml)

This is an independent community integration. It is not an official Apache
IoTDB, Apache Software Foundation, Timecho, or rtl_433 project, and it is not
affiliated with or endorsed by them.

## Compatibility

| Component | Supported |
| --- | --- |
| Apache IoTDB server | 2.0.10 and 2.0.12; Table model; ms, us and ns timestamp precision |
| Data model | Table; one table per rtl_433 device model |
| Protocol | IoTDB native Thrift RPC, default port 6667, through the `apache-iotdb` Python client |
| Python | 3.9+; CI runs 3.9 and 3.12 |
| Python client | `apache-iotdb>=2.0,<3` |
| rtl_433 | A recent build with `id` output; `channel` and `subtype` are used when present |

The relay uses the `id`, `channel` and `subtype` fields emitted by rtl_433 as
IoTDB TAGs. It writes to an existing Table-model database; create the database
first.

## What it does

- Listens for rtl_433 JSON on UDP syslog (default `127.0.0.1:1433`) or reads
  JSON lines from stdin.
- Writes each device model to its own table `rtl433_<model>`.
- Creates tables and columns on first use; `--no-auto-schema` writes only to
  existing tables and columns.
- Batches readings (default 100) and flushes every second by default, with a
  bounded queue and reconnect handling.
- Uses the rtl_433 `time` field as the IoTDB timestamp and detects the server
  timestamp precision (`ms`, `us` or `ns`).
- Creates new numeric fields as `DOUBLE`; a field with mixed scalar values in
  one batch is created as `STRING`. A value that cannot be converted to an
  existing column type stops the relay with an error instead of being silently
  dropped.

## Data model

For a reading with `model` = `Acurite-Tower`, the table is
`rtl433_acurite_tower`.

| rtl_433 JSON | IoTDB |
| --- | --- |
| `model` | table name `rtl433_<sanitized model>` |
| `id`, `channel`, `subtype` | `STRING TAG` |
| `time` | timestamp |
| other scalar fields | `FIELD`; numeric to `DOUBLE`, string to `STRING`, boolean to `BOOLEAN` |

Model names are lower-cased and non-alphanumeric characters become `_`.

## Install

```sh
python3 -m pip install -r requirements.txt
```

Create a Table-model database first, for example with the IoTDB CLI:

```sh
sbin/start-cli.sh -sql_dialect table -e "CREATE DATABASE IF NOT EXISTS rtl433"
```

On Windows, use `sbin\start-cli.bat` with the same arguments.

## Run

Start the relay, then run rtl_433 with JSON over syslog:

```sh
python3 rtl_433_iotdb_relay.py
rtl_433 -M time:unix:usec:utc -F syslog:127.0.0.1:1433
```

Or pipe the JSON lines from `rtl_433 -F json`:

```sh
rtl_433 -M time:unix:usec:utc -F json | python3 rtl_433_iotdb_relay.py --stdin
```

Use `--host`, `--port`, `--user`, `--password` and `--database` to select the
IoTDB instance. `--udp-ip` and `--udp-port` select the syslog listen address.
`--batch-size`, `--flush-interval`, `--queue-size` and
`--timestamp-precision` control batching and timestamp handling. `--debug`
enables debug logging.

## Docker

```sh
docker build -t rtl-433-iotdb-connector .
docker run --rm -p 1433:1433/udp rtl-433-iotdb-connector \
  --udp-ip 0.0.0.0 --host host.docker.internal
```

Set `--host` to an address the container can reach; `host.docker.internal`
works on Docker Desktop. Use `--udp-ip 0.0.0.0` to receive syslog datagrams
through the published UDP port.

## Tests

```sh
python3 tests/iotdb-relay-test.py
```

The 38 unit tests use only the Python standard library and do not need an
IoTDB server. CI runs them on Python 3.9 and 3.12 and builds the Docker image.

A live check also needs an IoTDB server and the database created above:

```sh
echo '{"model":"Test","id":7,"channel":1,"time":"2026-01-01T00:00:00Z","temperature_C":21.5}' | python3 rtl_433_iotdb_relay.py --stdin
```

## Maintenance

The relay is maintained in the
[iotdb-ecosystem](https://github.com/iotdb-ecosystem) organization. CI runs the
unit tests and builds the Docker image for every push and pull request. Issues
and pull requests are welcome.

## License

Apache License, Version 2.0. See [LICENSE](LICENSE).
