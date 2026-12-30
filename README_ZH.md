# rtl_433 到 Apache IoTDB 的中继

[English](README.md) | 中文

接收 rtl_433 通过 UDP syslog 或 stdin 输出的 JSON 解码结果，使用 Apache IoTDB
Python 原生客户端和 Table 模型写入 Apache IoTDB 2.x。

[![CI](https://github.com/iotdb-ecosystem/rtl-433-iotdb-connector/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iotdb-ecosystem/rtl-433-iotdb-connector/actions/workflows/ci.yml)

这是独立的社区集成，不是 Apache IoTDB、Apache 软件基金会、Timecho 或 rtl_433
的官方项目，也不受它们附属或背书。

## 兼容性

| 组件 | 支持范围 |
| --- | --- |
| Apache IoTDB 服务端 | 2.0.10 和 2.0.12；Table 模型；支持 ms、us、ns 时间精度 |
| 数据模型 | Table；每个 rtl_433 设备型号一张表 |
| 协议 | IoTDB 原生 Thrift RPC，默认端口 6667，通过 `apache-iotdb` Python 客户端 |
| Python | 3.9+；CI 运行 3.9 和 3.12 |
| Python 客户端 | `apache-iotdb>=2.0,<3` |
| rtl_433 | 输出 `id` 的较新版本；`channel` 和 `subtype` 存在时使用 |

中继把 rtl_433 输出的 `id`、`channel`、`subtype` 字段用作 IoTDB TAG，并写入
已存在的 Table 模型数据库；需要先创建数据库。

## 功能

- 监听 UDP syslog（默认 `127.0.0.1:1433`）接收 rtl_433 JSON，或从 stdin 读取
  JSON 行。
- 每个设备型号写入独立表 `rtl433_<model>`。
- 首次写入时自动建表和加列；`--no-auto-schema` 只写入已有表和列。
- 默认每批 100 条、每秒刷写一次，带有限队列和重连处理。
- 使用 rtl_433 的 `time` 字段作为 IoTDB 时间戳，并检测服务端时间精度
  （`ms`、`us` 或 `ns`）。
- 新建数值字段用 `DOUBLE`；同一批中混合标量类型的字段用 `STRING`。无法转换
  为已有列类型的值会让中继报错停止，而不是静默丢弃。

## 数据模型

例如 `model` 为 `Acurite-Tower` 的记录会写入表 `rtl433_acurite_tower`。

| rtl_433 JSON | IoTDB |
| --- | --- |
| `model` | 表名 `rtl433_<sanitized model>` |
| `id`、`channel`、`subtype` | `STRING TAG` |
| `time` | 时间戳 |
| 其他标量字段 | `FIELD`；数值转 `DOUBLE`，字符串转 `STRING`，布尔转 `BOOLEAN` |

型号名称会转成小写，非字母数字字符变成 `_`。

## 安装

```sh
python3 -m pip install -r requirements.txt
```

先创建一个 Table 模型数据库，例如使用 IoTDB CLI：

```sh
sbin/start-cli.sh -sql_dialect table -e "CREATE DATABASE IF NOT EXISTS rtl433"
```

Windows 上使用 `sbin\start-cli.bat` 并传入相同参数。

## 运行

启动中继，然后用 syslog 输出运行 rtl_433：

```sh
python3 rtl_433_iotdb_relay.py
rtl_433 -M time:unix:usec:utc -F syslog:127.0.0.1:1433
```

也可以把 `rtl_433 -F json` 的输出通过管道交给中继：

```sh
rtl_433 -M time:unix:usec:utc -F json | python3 rtl_433_iotdb_relay.py --stdin
```

使用 `--host`、`--port`、`--user`、`--password` 和 `--database` 选择 IoTDB
实例；`--udp-ip` 和 `--udp-port` 选择 syslog 监听地址；`--batch-size`、
`--flush-interval`、`--queue-size` 和 `--timestamp-precision` 控制批处理与
时间戳处理；`--debug` 开启调试日志。

## Docker

```sh
docker build -t rtl-433-iotdb-connector .
docker run --rm -p 1433:1433/udp rtl-433-iotdb-connector \
  --udp-ip 0.0.0.0 --host host.docker.internal
```

`--host` 应填容器可以访问的 IoTDB 地址，Docker Desktop 上可用
`host.docker.internal`。要让发布的 UDP 端口接收 rtl_433 syslog 数据报，需要
使用 `--udp-ip 0.0.0.0`。

## 测试

```sh
python3 tests/iotdb-relay-test.py
```

38 项单元测试只使用 Python 标准库，不需要 IoTDB 服务端。CI 会在 Python 3.9
和 3.12 上运行这些测试，并构建 Docker 镜像。

真实写入还需要 IoTDB 服务端，并先创建上面的数据库：

```sh
echo '{"model":"Test","id":7,"channel":1,"time":"2026-01-01T00:00:00Z","temperature_C":21.5}' | python3 rtl_433_iotdb_relay.py --stdin
```

## 维护

中继由 [iotdb-ecosystem](https://github.com/iotdb-ecosystem) 组织维护。每次
push 和 pull request 都会运行单元测试并构建 Docker 镜像。欢迎提交 issue 和
pull request。

## 许可证

Apache License, Version 2.0。见 [LICENSE](LICENSE)。
