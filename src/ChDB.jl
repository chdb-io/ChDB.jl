"""
    ChDB

Runs ClickHouse SQL inside the Julia process through
[chDB](https://github.com/chdb-io/chdb). Start with [`query`](@ref); use a
[`Session`](@ref) for tables that persist between queries.

The engine library is the `libchdb` artifact, downloaded the first time a query
runs; set `CHDB_LIB_PATH` to use another build.
"""
module ChDB

using LazyArtifacts
using Libdl

export ChDBError, Session, query

include("engine.jl")
include("session.jl")

end
