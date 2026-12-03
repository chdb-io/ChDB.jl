# ChDB.jl

Julia bindings for [chDB](https://github.com/chdb-io/chdb), an in-process SQL OLAP engine powered by ClickHouse.
ClickHouse SQL runs inside the Julia process, so there is no server to start. Queries can read files,
object storage and other databases in place.

## Install

```julia
using Pkg
Pkg.add(url = "https://github.com/chdb-io/ChDB.jl")
```

ChDB.jl works on Linux (x86_64, aarch64) and macOS (x86_64, arm64), with Julia 1.10 or later.

The chDB engine is the `libchdb` artifact, a library of about 560 MB (a 185 MB download). It is
downloaded the first time a query runs. To use an engine you built yourself, set `CHDB_LIB_PATH`
to `libchdb.so`, or to the directory that contains it, before the first query. Alternatively,
override the artifact in `~/.julia/artifacts/Overrides.toml`.

## Use

```julia
using ChDB

query("SELECT version()"; format = "TSV")
# "26.11.1.1\n"

print(query("SELECT number, number * 2 AS doubled FROM numbers(3)"; format = "PrettyCompact"))

# Query files in place.
query("SELECT count() FROM file('data.parquet')")
```

`query` returns the result as a `String` in any ClickHouse
[output format](https://clickhouse.com/docs/interfaces/formats). A binary format's bytes are
in the string too, so `codeunits(query(sql; format = "Parquet"))` gives them as a vector.
A failed query throws a `ChDBError`.

`query(sql)` without a session uses a default in-memory database. A `Session` keeps its tables
between queries. With a path, they are stored there and are there again the next time a session
opens the same path:

```julia
session = Session("my_db")
query(session, "CREATE TABLE IF NOT EXISTS t (id UInt32, name String) ENGINE = MergeTree ORDER BY id")
query(session, "INSERT INTO t VALUES (1, 'a'), (2, 'b')")
query(session, "SELECT * FROM t"; format = "CSVWithNames")
close(session)
```

`Session()` without a path uses a temporary directory that `close` deletes.

chDB keeps one data path per process. Several sessions may share it, but a session on another
path opens only after every session on the current one is closed, including the default session
(`ChDB.close_default_session()` closes it). Closing the last session stops the engine. It starts
again with the next session, but opening and closing sessions repeatedly is slow, and on macOS it
can crash the process, so keep one open while you work.

## Tables and data frames

`DBInterface.execute(session, sql)` returns the result as a [Tables.jl](https://github.com/JuliaData/Tables.jl)
table, so any Tables.jl sink takes it:

```julia
using ChDB, DBInterface, DataFrames

session = ChDB.default_session()
df = DataFrame(DBInterface.execute(session, "SELECT number, toString(number) AS s, now() AS t FROM numbers(3)"))
```

The engine writes the result as Arrow data, which Arrow.jl reads. Each column gets a Julia type:

- Integers keep their type; Int256 and UInt256 become `BigInt`.
- Floats keep their type, and decimals become `Float64`.
- String, FixedString and Enum values become `String`; an Enum value becomes its label.
- Date becomes `Date`. DateTime and DateTime64 become `DateTime` in UTC, to the millisecond.
- UUID becomes `UUID`, and IPv4 and IPv6 become `Sockets.IPv4` and `Sockets.IPv6`.
- Arrays, tuples and maps become vectors, named tuples and `Dict`s.
- `Nullable` columns allow `missing`.

Sessions turn off ClickHouse's Arrow output compression (`output_format_arrow_compression_method`), since
compressing data that stays in the process only costs time and memory. `query(sql; format = "ArrowStream")`
therefore returns uncompressed Arrow too; `SET` the setting on a session to change it.

## Development

```sh
julia --project -e 'using Pkg; Pkg.test()'
```

`scripts/update_artifacts.jl <version>` regenerates `Artifacts.toml` for a chdb-core release.

## License

Apache License 2.0
