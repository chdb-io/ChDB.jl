"""
    ChDBError(msg)

A query failed; `msg` is the engine's message.
"""
struct ChDBError <: Exception
    msg::String
end

Base.showerror(io::IO, e::ChDBError) = print(io, "ChDBError: ", e.msg)

"""
    Session(path = nothing)

A connection to the chDB engine with its own databases, tables and settings.
Tables created in a session on `path` are stored there, and are there again the
next time a session opens the same path. `Session()` uses a new temporary
directory, which `close` deletes.

chDB keeps one data path per process. Several sessions may share it, but a
session on another path can only open once every session on the current one,
including the default session `query(sql)` uses, is closed. Closing the last
session stops the engine; it starts again with the next session, but keep one
open while you work rather than opening and closing them repeatedly.

Close a session with `close(session)`, or let it be garbage collected.
"""
mutable struct Session
    conn::Ptr{Cvoid}  # chdb_connection *, C_NULL once closed
    path::Union{String, Nothing}  # nothing: in memory
    temporary::Bool
    lock::ReentrantLock
    # Tables registered with ChDB.register: the memory chDB reads, kept until they are dropped.
    tables::Dict{String, Any}

    function Session(conn::Ptr{Cvoid}, path::Union{String, Nothing}, temporary::Bool)
        return finalizer(finalize_session, new(conn, path, temporary, ReentrantLock(), Dict{String, Any}()))
    end
end

function Session(path::Union{AbstractString, Nothing} = nothing)
    remove_orphaned_directories()
    temporary = path === nothing
    dir = temporary ? mktempdir(; prefix = "chdb-jl-", cleanup = false) : abspath(mkpath(path))
    try
        return connect(dir, temporary)
    catch
        temporary && rm(dir; recursive = true, force = true)
        rethrow()
    end
end

function connect(dir::Union{String, Nothing}, temporary::Bool)
    e = engine()
    STOPPED[] && throw(ChDBError("the chDB engine has been shut down"))
    # Results stay in the process, so Arrow output (query(sql; format = "ArrowStream"))
    # is not compressed: lz4 only costs time and memory here.
    argv = ["clickhouse", "--output_format_arrow_compression_method=none"]
    dir === nothing || push!(argv, "--path=$dir")
    conn = ccall(e.connect, Ptr{Cvoid}, (Cint, Ptr{Cstring}), length(argv), argv)
    if conn == C_NULL || unsafe_load(Ptr{Ptr{Cvoid}}(conn)) == C_NULL
        throw(ChDBError("cannot open a chDB connection. chDB uses one data path per process: close every session on another path, including the default one, first"))
    end
    lock(() -> OPEN_CONNECTIONS[conn] = temporary ? dir : nothing, OPEN_LOCK)
    return Session(conn, dir, temporary)
end

function Base.show(io::IO, s::Session)
    where = s.path === nothing ? "in memory" : s.path
    print(io, "ChDB.Session(", where, s.temporary ? ", temporary" : "", isopen(s) ? "" : ", closed", ")")
end

Base.isopen(s::Session) = is_open_connection(s.conn)

"""
    close(session::Session)

Closes the session's connection and, for a session on a temporary directory,
deletes the directory. Closing a closed session does nothing.
"""
function Base.close(s::Session)
    lock(s.lock) do
        s.conn == C_NULL && return
        conn = s.conn
        s.conn = C_NULL
        # Closing the connection drops the tables registered on it.
        close_connection(conn)
        empty!(s.tables)
        s.temporary && rm(s.path; recursive = true, force = true)
    end
    remove_orphaned_directories()
    return
end

# A finalizer must not block or switch tasks: it only closes the connection, and
# queues a temporary directory for removal.
function finalize_session(s::Session)
    if s.conn != C_NULL
        conn = s.conn
        s.conn = C_NULL
        if close_connection(conn) && s.temporary
            lock(() -> push!(ORPHANED_DIRECTORIES, s.path), OPEN_LOCK)
        end
    end
    return
end

const DEFAULT_SESSION = Ref{Union{Session, Nothing}}(nothing)

"""
    ChDB.default_session()

The in-memory session `query(sql)` uses when it is given none. It stays open
until `ChDB.close_default_session()`.
"""
function default_session()
    lock(ENGINE_LOCK) do
        s = DEFAULT_SESSION[]
        if s === nothing || !isopen(s)
            s = connect(nothing, false)
            DEFAULT_SESSION[] = s
        end
        return s
    end
end

"""
    ChDB.close_default_session()

Closes the default in-memory session, for example to open a session on a data
path.
"""
function close_default_session()
    s = lock(() -> DEFAULT_SESSION[], ENGINE_LOCK)
    s === nothing || close(s)
    DEFAULT_SESSION[] = nothing
    return
end

"""
    query(session::Session, sql; format = "CSV") -> String
    query(sql; format = "CSV") -> String

Runs a ClickHouse SQL query and returns its result in an output format
ClickHouse supports, such as `"CSV"`, `"TabSeparated"`, `"JSONEachRow"`,
`"Pretty"` or `"Parquet"` (see <https://clickhouse.com/docs/interfaces/formats>).
A binary format's bytes are in the string too; `codeunits` gives them as a
vector. `sql` may hold several statements separated by semicolons; the result
holds the output of each in turn.

Without a session, the query runs in the default in-memory session. A failed
query throws a [`ChDBError`](@ref).
"""
function query(s::Session, sql::AbstractString; format::AbstractString = "CSV")
    return run_query(s, sql, format) do e, result
        buffer = ccall(e.result_buffer, Ptr{UInt8}, (Ptr{Cvoid},), result)
        length = ccall(e.result_length, Csize_t, (Ptr{Cvoid},), result)
        buffer == C_NULL ? "" : unsafe_string(buffer, length)
    end
end

# Runs sql and hands the successful chDB result to f(engine, result), which must
# copy what it needs: the result is destroyed when f returns.
function run_query(f, s::Session, sql::AbstractString, format::AbstractString)
    sql = String(sql)
    format = String(format)
    return with_result(f, s) do e, conn
        ccall(e.query_n, Ptr{Cvoid}, (Ptr{Cvoid}, Ptr{UInt8}, Csize_t, Ptr{UInt8}, Csize_t),
            conn, sql, sizeof(sql), format, sizeof(format))
    end
end

# run_query for a result kept as columns (chdb_query_columns_n).
function run_columns_query(f, s::Session, sql::AbstractString)
    require_host_columns(engine())
    sql = String(sql)
    return with_result(f, s) do e, conn
        ccall(e.query_columns_n, Ptr{Cvoid}, (Ptr{Cvoid}, Ptr{UInt8}, Csize_t), conn, sql, sizeof(sql))
    end
end

# Holding the session's lock, gets a result from call(engine, chdb_connection) and hands
# it to f unless it carries an error, which is thrown. The result is destroyed when f returns.
# call comes first, for do-block syntax.
function with_result(call, f, s::Session)
    e = engine()
    return lock(s.lock) do
        is_open_connection(s.conn) || throw(ChDBError("the session is closed"))
        result = call(e, unsafe_load(Ptr{Ptr{Cvoid}}(s.conn)))
        result == C_NULL && throw(ChDBError("chDB returned no result"))
        try
            error = ccall(e.result_error, Cstring, (Ptr{Cvoid},), result)
            error == C_NULL || throw(ChDBError(unsafe_string(error)))
            f(e, result)
        finally
            ccall(e.destroy_query_result, Cvoid, (Ptr{Cvoid},), result)
        end
    end
end

query(sql::AbstractString; format::AbstractString = "CSV") = query(default_session(), sql; format)
