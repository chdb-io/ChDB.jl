"""
    ChDB

Runs ClickHouse SQL inside the Julia process through
[chDB](https://github.com/chdb-io/chdb). Start with [`query`](@ref); use a
[`Session`](@ref) for tables that persist between queries, and
`DBInterface.execute(session, sql)` for results as Tables.jl tables (for
example `DataFrame(DBInterface.execute(session, sql))`). [`ChDB.register`](@ref)
makes a table, such as a `DataFrame`, a table of the session that SQL reads by name.

The engine library is the `libchdb` artifact, downloaded the first time a query
runs; set `CHDB_LIB_PATH` to use another build.
"""
module ChDB

using DataAPI
using DBInterface
using Dates
using LazyArtifacts
using Libdl
using Sockets
using Tables
using UUIDs

export ChDBError, Session, query

include("engine.jl")
include("session.jl")
include("table.jl")
include("register.jl")

end
