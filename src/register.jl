# Registering Tables.jl tables as tables of a session, read by name in SQL. Each column
# is described to chDB as plain memory (chdb_column_source in chdb.h), and chDB reads
# it straight into ClickHouse columns when a query scans the table.

# chdb_column_source, as chdb.h lays it out.
struct ColumnSource
    struct_size::Csize_t
    name::Ptr{UInt8}
    type::Ptr{UInt8}
    values::Ptr{Cvoid}
    offsets::Ptr{Int64}
    lengths::Ptr{Int64}
    nulls::Ptr{UInt8}
    dictionary::Ptr{ColumnSource}
    null_bit_offset::Int64
    null_sentinel::Int64
    epoch_offset::Int64
    code_base::Int64
    dictionary_size::UInt64
    layout::UInt32
    value_width::UInt32
    null_encoding::UInt32
    time_unit::UInt32
    code_layout::UInt32
    reserved::UInt32
end

@assert sizeof(ColumnSource) == 128

const NULLS_NONE = UInt32(0)
const NULLS_NULL_BYTES = UInt32(1)
const NULLS_SENTINEL = UInt32(3)
const TIME_DAYS = UInt32(1)
const TIME_MILLISECONDS = UInt32(3)

const NUMBER_LAYOUTS = Dict{Type, UInt32}(
    Int8 => LAYOUT_INT8, Int16 => LAYOUT_INT16, Int32 => LAYOUT_INT32, Int64 => LAYOUT_INT64,
    UInt8 => LAYOUT_UINT8, UInt16 => LAYOUT_UINT16, UInt32 => LAYOUT_UINT32, UInt64 => LAYOUT_UINT64,
    Float32 => LAYOUT_FLOAT32, Float64 => LAYOUT_FLOAT64,
)

"""
    ChDB.register(session::Session, name, table; overwrite = false)
    ChDB.register(name, table; overwrite = false)

Makes a Tables.jl table, such as a `DataFrame`, a table of the session, which SQL
reads by name: `SELECT ... FROM name`. The columns are copied once, here, into memory
chDB reads in place, so later changes to the table are not seen; queries read the copy
as often as needed, also twice in one query as in a self-join. `overwrite = true`
replaces a table registered under `name`. Other sessions do not see the table, and
closing the session drops it.

Columns get ClickHouse types:

| Julia | ClickHouse |
|:--|:--|
| Int8 … Int64, UInt8 … UInt64, Float32, Float64, Bool | the same type |
| `AbstractString` | String |
| Pooled or categorical strings (PooledArrays, CategoricalArrays) | LowCardinality(String) |
| `Date` | Date32 |
| `DateTime` | DateTime64(3, 'UTC') |
| `Missing` only | Nullable(Nothing) |

A column that allows `missing` becomes `Nullable`. This needs chDB 26.11.2-rc.5 or later.

```julia
ChDB.register("cars", DataFrame(cyl = [4, 6, 4], mpg = [30.0, 20.0, 28.0]))
DataFrame(DBInterface.execute(ChDB.default_session(), "SELECT cyl, avg(mpg) FROM cars GROUP BY cyl"))
ChDB.unregister("cars")
```
"""
function register(s::Session, name::AbstractString, table; overwrite::Bool = false)
    e = engine()
    require_host_columns(e)
    name = String(name)
    exported = export_table(table)
    lock(s.lock) do
        is_open_connection(s.conn) || throw(ChDBError("the session is closed"))
        overwrite && unregister_locked(e, s, name)
        conn = unsafe_load(Ptr{Ptr{Cvoid}}(s.conn))
        result = GC.@preserve exported ccall(e.register_table, Ptr{Cvoid},
            (Ptr{Cvoid}, Cstring, Ptr{Ptr{ColumnSource}}, Csize_t, UInt64, Ptr{Cvoid}, Ptr{Cvoid}),
            conn, name, exported.pointers, length(exported.pointers), exported.rows, C_NULL, C_NULL)
        result == C_NULL && throw(ChDBError("chDB returned no result"))
        error = ccall(e.result_error, Cstring, (Ptr{Cvoid},), result)
        message = error == C_NULL ? nothing : unsafe_string(error)
        ccall(e.destroy_query_result, Cvoid, (Ptr{Cvoid},), result)
        message === nothing || throw(ChDBError(message))
        # chDB reads the memory until the table is dropped. Queries on a session run one
        # at a time, so once it is unregistered nothing reads it: no destroy callback.
        s.tables[name] = exported
    end
    return
end

register(name::AbstractString, table; overwrite::Bool = false) = register(default_session(), name, table; overwrite)

"""
    ChDB.unregister(session::Session, name)
    ChDB.unregister(name)

Drops a table registered with [`ChDB.register`](@ref). Unregistering a name that is
not registered does nothing.
"""
function unregister(s::Session, name::AbstractString)
    e = engine()
    lock(s.lock) do
        is_open_connection(s.conn) || throw(ChDBError("the session is closed"))
        unregister_locked(e, s, String(name))
    end
    return
end

unregister(name::AbstractString) = unregister(default_session(), name)

# Holding the session's lock.
function unregister_locked(e::Engine, s::Session, name::String)
    haskey(s.tables, name) || return
    conn = unsafe_load(Ptr{Ptr{Cvoid}}(s.conn))
    # An error means the table is gone already, e.g. dropped in SQL.
    result = ccall(e.unregister_table, Ptr{Cvoid}, (Ptr{Cvoid}, Cstring), conn, name)
    result == C_NULL || ccall(e.destroy_query_result, Cvoid, (Ptr{Cvoid},), result)
    delete!(s.tables, name)
    return
end

# The descriptors of a table, and the Julia objects their pointers point into.
struct ExportedTable
    sources::Vector{ColumnSource}
    pointers::Vector{Ptr{ColumnSource}}
    rows::UInt64
    keep::Vector{Any}
end

function export_table(table)
    Tables.istable(table) || throw(ArgumentError("`table` must be a Tables.jl table, such as a DataFrame"))
    columns = Tables.columns(table)
    names = collect(Tables.columnnames(columns))
    isempty(names) && throw(ArgumentError("`table` has no columns"))
    vectors = AbstractVector[Tables.getcolumn(columns, name) for name in names]
    rows = length(first(vectors))
    keep = Any[]
    # Dictionaries first: the column descriptors point at them.
    dictionaries = ColumnSource[]
    described = [describe_column(keep, dictionaries, string(name), column) for (name, column) in zip(names, vectors)]
    push!(keep, dictionaries)
    sources = ColumnSource[]
    for (source, dictionary) in described
        if dictionary !== nothing
            source = setfield(source, :dictionary, pointer(dictionaries, dictionary))
        end
        push!(sources, source)
    end
    pointers = [pointer(sources, i) for i in eachindex(sources)]
    return ExportedTable(sources, pointers, UInt64(rows), keep)
end

# A copy of an immutable struct with one field changed.
function setfield(x::T, field::Symbol, value) where {T}
    return T((f == field ? value : getfield(x, f) for f in fieldnames(T))...)
end

# Keeps x alive with the export and returns a pointer to its data.
retain!(keep, x::Union{Vector, String}) = (push!(keep, x); Ptr{Cvoid}(pointer(x)))
retain!(keep, ::Nothing) = C_NULL

function source(keep; name::String, layout::UInt32, values = nothing, type = nothing, offsets = nothing,
        nulls = nothing, time_unit = UInt32(0), epoch_offset = 0, code_layout = UInt32(0), code_base = 0,
        dictionary_size = 0, null_encoding = nulls === nothing ? NULLS_NONE : NULLS_NULL_BYTES, null_sentinel = 0)
    return ColumnSource(sizeof(ColumnSource), retain!(keep, name), type === nothing ? C_NULL : retain!(keep, type),
        retain!(keep, values), retain!(keep, offsets), C_NULL, retain!(keep, nulls), C_NULL, 0, null_sentinel,
        epoch_offset, code_base, dictionary_size, layout, 0, null_encoding, time_unit, code_layout, 0)
end

# The descriptor of a column, and the index of its dictionary in `dictionaries`, if any.
function describe_column(keep, dictionaries, name::String, column::AbstractVector)
    nullable = Missing <: eltype(column)
    T = nonmissingtype(eltype(column))
    n = length(column)
    nulls = nullable ? UInt8[ismissing(x) for x in column] : nothing

    if eltype(column) === Missing
        return source(keep; name, layout = LAYOUT_UINT8, values = zeros(UInt8, n), nulls = ones(UInt8, n),
            type = "Nullable(Nothing)"), nothing
    end

    dictionary = describe_dictionary(keep, dictionaries, name, column, nullable)
    dictionary === nothing || return dictionary

    nullable_type(t) = nullable ? "Nullable($t)" : t
    if haskey(NUMBER_LAYOUTS, T)
        values = Vector{T}(undef, n)
        for (i, x) in enumerate(column)
            values[i] = x === missing ? zero(T) : x
        end
        return source(keep; name, layout = NUMBER_LAYOUTS[T], values, nulls, type = nullable_type(string(T))), nothing
    elseif T === Bool
        values = UInt8[x === true for x in column]
        return source(keep; name, layout = LAYOUT_BOOL8, values, nulls, type = nullable_type("Bool")), nothing
    elseif T <: AbstractString
        offsets, data = string_bytes(column)
        return source(keep; name, layout = LAYOUT_STRING_OFFSETS, values = data, offsets, nulls,
            type = nullable_type("String")), nothing
    elseif T === Date
        values = Int64[x === missing ? 0 : Dates.value(x) for x in column]
        return source(keep; name, layout = LAYOUT_INT64, values, nulls, type = nullable_type("Date32"),
            time_unit = TIME_DAYS, epoch_offset = UNIX_EPOCH_DAYS), nothing
    elseif T === DateTime
        values = Int64[x === missing ? 0 : Dates.value(x) for x in column]
        return source(keep; name, layout = LAYOUT_INT64, values, nulls, type = nullable_type("DateTime64(3, 'UTC')"),
            time_unit = TIME_MILLISECONDS, epoch_offset = UNIX_EPOCH_MILLISECONDS), nothing
    end
    throw(ArgumentError("column `$name` holds $(eltype(column)), which ChDB.register does not support"))
end

# The bytes of every string back to back, with n + 1 offsets; missing is empty.
function string_bytes(column::AbstractVector)
    offsets = Vector{Int64}(undef, length(column) + 1)
    offsets[1] = 0
    for (i, x) in enumerate(column)
        offsets[i + 1] = offsets[i] + (x === missing ? 0 : ncodeunits(x))
    end
    data = Vector{UInt8}(undef, offsets[end])
    for (i, x) in enumerate(column)
        x === missing && continue
        copy_codeunits!(data, offsets[i], x)
    end
    return offsets, data
end

copy_codeunits!(data, offset, x::String) = GC.@preserve data x unsafe_copyto!(pointer(data, offset + 1), pointer(x), ncodeunits(x))

function copy_codeunits!(data, offset, x::AbstractString)
    for k in 1:ncodeunits(x)
        data[offset + k] = codeunit(x, k)
    end
end

# Pooled or categorical strings: their codes into the pool, which becomes the dictionary.
function describe_dictionary(keep, dictionaries, name::String, column::AbstractVector, nullable::Bool)
    pool = DataAPI.refpool(column)
    pool === nothing && return nothing
    keys = eachindex(pool)
    labels = Union{Missing, String}[]
    missing_key = nothing
    for key in keys
        label = DataAPI.unwrap(pool[key])
        if label === missing
            missing_key = key
            push!(labels, missing)
        elseif label isa AbstractString
            push!(labels, String(label))
        else
            return nothing
        end
    end
    codes = collect(DataAPI.refarray(column))
    code_type = eltype(codes)
    haskey(NUMBER_LAYOUTS, code_type) && code_type <: Integer || return nothing
    offsets, data = string_bytes(labels)
    push!(dictionaries, source(keep; name = "", layout = LAYOUT_STRING_OFFSETS, values = data, offsets))
    # CategoricalArrays codes missing as 0, outside the pool's keys.
    if missing_key === nothing && nullable && any(c -> !(c in keys), codes)
        missing_key = 0
    end
    column_source = source(keep; name, layout = LAYOUT_DICTIONARY, values = codes, code_layout = NUMBER_LAYOUTS[code_type],
        code_base = first(keys), dictionary_size = length(labels),
        null_encoding = missing_key === nothing ? NULLS_NONE : NULLS_SENTINEL, null_sentinel = something(missing_key, 0),
        type = nullable ? "LowCardinality(Nullable(String))" : "LowCardinality(String)")
    return column_source, length(dictionaries)
end
