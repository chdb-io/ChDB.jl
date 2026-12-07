# Registering Tables.jl tables, so that SQL queries them as arrowstream('name').
# The table is copied into Arrow C data
# (https://arrow.apache.org/docs/format/CDataInterface.html) that Julia owns, and
# chDB reads it in place until it reports, through a destroy callback, that
# nothing reads it any more.

# Arrow's C structs.
struct CArrowSchema
    format::Ptr{UInt8}
    name::Ptr{UInt8}
    metadata::Ptr{UInt8}
    flags::Int64
    n_children::Int64
    children::Ptr{Ptr{CArrowSchema}}
    dictionary::Ptr{CArrowSchema}
    release::Ptr{Cvoid}
    private_data::Ptr{Cvoid}
end

struct CArrowArray
    length::Int64
    null_count::Int64
    offset::Int64
    n_buffers::Int64
    n_children::Int64
    buffers::Ptr{Ptr{Cvoid}}
    children::Ptr{Ptr{CArrowArray}}
    dictionary::Ptr{CArrowArray}
    release::Ptr{Cvoid}
    private_data::Ptr{Cvoid}
end

const ARROW_FLAG_NULLABLE = 2
# Rows per record batch: a scan reads the batches in parallel.
const BATCH_ROWS = 1_000_000
const UNIX_EPOCH_DAYS = Dates.value(Date(1970))
const UNIX_EPOCH_MILLISECONDS = Dates.value(DateTime(1970))

# Names registered through a session, with the connection that registered them,
# so that closing the connection unregisters them. Guarded by OPEN_LOCK.
const REGISTERED = Dict{String, Ptr{Cvoid}}()

"""
    ChDB.register(session::Session, name, table; overwrite = false)
    ChDB.register(name, table; overwrite = false)

Makes a Tables.jl table, such as a `DataFrame`, queryable as
`arrowstream('name')`. The table is copied to Arrow once, here, so later changes
to it are not seen; queries read the copy any number of times, and a query may
name it more than once, as in a self-join. `overwrite = true` replaces a table
registered under `name`.

Columns get ClickHouse types:

| Julia | ClickHouse |
|:--|:--|
| Int8 … Int64, UInt8 … UInt64, Float32, Float64, Bool | the same type |
| `AbstractString` | String |
| Pooled or categorical strings (PooledArrays, CategoricalArrays) | LowCardinality(String) |
| `Date` | Date32 |
| `DateTime` | DateTime64(3, 'UTC') |
| `Missing` only | Nullable(Nothing) |

A column that allows `missing` becomes `Nullable`. Registered names are shared
by every session in the process; closing the session a name was registered
through unregisters it. This needs chDB 26.11.2-rc.4 or later.

```julia
ChDB.register("cars", DataFrame(cyl = [4, 6, 4], mpg = [30.0, 20.0, 28.0]))
DataFrame(DBInterface.execute(ChDB.default_session(), "SELECT cyl, avg(mpg) FROM arrowstream('cars') GROUP BY cyl"))
ChDB.unregister("cars")
```
"""
function register(s::Session, name::AbstractString, table; overwrite::Bool = false)
    e = engine()
    e.arrow_register_table == C_NULL && throw(ChDBError("this chDB engine cannot register tables; it is older than 26.11.2-rc.4"))
    name = String(name)
    exported = export_table(table)
    lock(s.lock) do
        is_open_connection(s.conn) || throw(ChDBError("the session is closed"))
        conn = unsafe_load(Ptr{Ptr{Cvoid}}(s.conn))
        # chDB calls destroy(user_data) once nothing reads the table, possibly on
        # one of its threads, where Julia code cannot run: uv_async_send wakes a
        # task here instead.
        done = Base.AsyncCondition()
        registered = lock(OPEN_LOCK) do
            overwrite && unregister_table(e, s.conn, name)
            state = ccall(e.arrow_register_table, Cint,
                (Ptr{Cvoid}, Cstring, Ptr{CArrowSchema}, Ptr{Ptr{CArrowArray}}, Csize_t, Ptr{Cvoid}, Ptr{Cvoid}),
                conn, name, exported.schema, exported.batches, length(exported.batches), done.handle,
                cglobal(:uv_async_send))
            state == 0 && (REGISTERED[name] = s.conn)
            return state == 0
        end
        if !registered
            close(done)
            throw(ChDBError("cannot register `$name`: the name is already registered; pass overwrite = true to replace it"))
        end
        # chDB borrows the Arrow data: keep it alive until destroy.
        errormonitor(@async begin
            GC.@preserve exported wait(done)
            close(done)
        end)
    end
    return
end

register(name::AbstractString, table; overwrite::Bool = false) = register(default_session(), name, table; overwrite)

"""
    ChDB.unregister(session::Session, name)
    ChDB.unregister(name)

Drops a table registered with [`ChDB.register`](@ref). Unregistering a name
that is not registered does nothing.
"""
function unregister(s::Session, name::AbstractString)
    e = engine()
    name = String(name)
    lock(s.lock) do
        is_open_connection(s.conn) || throw(ChDBError("the session is closed"))
        lock(() -> unregister_table(e, s.conn, name), OPEN_LOCK)
    end
    return
end

unregister(name::AbstractString) = unregister(default_session(), name)

# Holding OPEN_LOCK, with conn open.
function unregister_table(e::Engine, conn::Ptr{Cvoid}, name::String)
    e.arrow_unregister_table == C_NULL && return
    ccall(e.arrow_unregister_table, Cint, (Ptr{Cvoid}, Cstring), unsafe_load(Ptr{Ptr{Cvoid}}(conn)), name)
    delete!(REGISTERED, name)
    return
end

# Holding OPEN_LOCK, before conn closes.
function unregister_owned(e::Engine, conn::Ptr{Cvoid})
    for (name, owner) in collect(REGISTERED)
        owner == conn && unregister_table(e, conn, name)
    end
    return
end

# The Arrow C structs of a table, and the Julia objects their pointers point into.
struct ExportedTable
    schema::Ptr{CArrowSchema}
    batches::Vector{Ptr{CArrowArray}}
    keep::Vector{Any}
end

# How a column is written to Arrow.
abstract type ColumnKind end
# Fixed-width values of type S, made by f from the column's elements.
struct FixedWidth{S, F} <: ColumnKind
    format::String
    f::F
end
FixedWidth{S}(format, f::F) where {S, F} = FixedWidth{S, F}(format, f)
struct Bits <: ColumnKind end
struct Text <: ColumnKind end
# Dictionary-encoded strings: the dictionary, the index of each ref value in it
# (-1 for missing), and the ref values' smallest key.
struct Dictionary <: ColumnKind
    dictionary::Ptr{CArrowArray}
    index::Vector{Int32}
    first_key::Int
end
struct Null <: ColumnKind end

const FIXED_WIDTH_FORMATS = Dict{Type, String}(
    Int8 => "c", Int16 => "s", Int32 => "i", Int64 => "l",
    UInt8 => "C", UInt16 => "S", UInt32 => "I", UInt64 => "L",
    Float32 => "f", Float64 => "g",
)

function export_table(table)
    Tables.istable(table) || throw(ArgumentError("`table` must be a Tables.jl table, such as a DataFrame"))
    columns = Tables.columns(table)
    names = collect(Tables.columnnames(columns))
    isempty(names) && throw(ArgumentError("`table` has no columns"))
    vectors = AbstractVector[Tables.getcolumn(columns, name) for name in names]
    rows = length(first(vectors))
    keep = Any[]
    kinds = ColumnKind[]
    fields = Ptr{CArrowSchema}[]
    for (name, column) in zip(names, vectors)
        kind, field = column_kind(keep, string(name), column)
        push!(kinds, kind)
        push!(fields, field)
    end
    schema = struct_schema(keep, fields)
    batches = Ptr{CArrowArray}[]
    for start in 1:BATCH_ROWS:rows
        range = start:min(start + BATCH_ROWS - 1, rows)
        children = Ptr{CArrowArray}[column_array(keep, kind, column, range) for (kind, column) in zip(kinds, vectors)]
        push!(batches, arrow_array(keep, length(range), 0, [C_NULL], children))
    end
    return ExportedTable(schema, batches, keep)
end

function column_kind(keep, name::String, column::AbstractVector)
    nullable = Missing <: eltype(column)
    T = nonmissingtype(eltype(column))
    eltype(column) === Missing && return Null(), field_schema(keep, "n", name, true)
    dictionary = dictionary_kind(keep, column)
    if dictionary !== nothing
        return dictionary, field_schema(keep, "i", name, nullable; dictionary = field_schema(keep, "U", "", false))
    end
    kind = if haskey(FIXED_WIDTH_FORMATS, T)
        FixedWidth{T}(FIXED_WIDTH_FORMATS[T], identity)
    elseif T === Bool
        Bits()
    elseif T <: AbstractString
        Text()
    elseif T === Date
        FixedWidth{Int32}("tdD", d -> Int32(Dates.value(d) - UNIX_EPOCH_DAYS))
    elseif T === DateTime
        FixedWidth{Int64}("tsm:UTC", t -> Dates.value(t) - UNIX_EPOCH_MILLISECONDS)
    else
        throw(ArgumentError("column `$name` holds $(eltype(column)), which ChDB.register does not support"))
    end
    return kind, field_schema(keep, kind_format(kind), name, nullable)
end

kind_format(kind::FixedWidth) = kind.format
kind_format(::Bits) = "b"
kind_format(::Text) = "U"

# Pooled or categorical strings, encoded with their pool as the dictionary.
function dictionary_kind(keep, column::AbstractVector)
    pool = DataAPI.refpool(column)
    pool === nothing && return nothing
    keys = eachindex(pool)
    index = Vector{Int32}(undef, length(keys))
    strings = String[]
    for (i, key) in enumerate(keys)
        label = DataAPI.unwrap(pool[key])
        if label === missing
            index[i] = -1
        elseif label isa AbstractString
            push!(strings, String(label))
            index[i] = length(strings) - 1
        else
            return nothing
        end
    end
    dictionary = column_array(keep, Text(), strings, eachindex(strings))
    return Dictionary(dictionary, index, first(keys))
end

function column_array(keep, kind::FixedWidth{S}, column, range) where {S}
    n = length(range)
    values = Vector{S}(undef, n)
    validity, nulls = nothing, 0
    if Missing <: eltype(column)
        validity = zeros(UInt8, cld(n, 8))
        for (j, i) in enumerate(range)
            x = column[i]
            if x === missing
                # Zero rather than garbage: ClickHouse range-checks every
                # date32 value, null slots included.
                values[j] = zero(S)
                nulls += 1
            else
                values[j] = kind.f(x)
                set_bit!(validity, j)
            end
        end
    else
        for (j, i) in enumerate(range)
            values[j] = kind.f(column[i])
        end
    end
    return arrow_array(keep, n, nulls, [buffer(keep, validity, nulls), retain!(keep, values)])
end

function column_array(keep, ::Bits, column, range)
    n = length(range)
    values = zeros(UInt8, cld(n, 8))
    validity = Missing <: eltype(column) ? zeros(UInt8, cld(n, 8)) : nothing
    nulls = 0
    for (j, i) in enumerate(range)
        x = column[i]
        if x === missing
            nulls += 1
            continue
        end
        validity === nothing || set_bit!(validity, j)
        x && set_bit!(values, j)
    end
    return arrow_array(keep, n, nulls, [buffer(keep, validity, nulls), retain!(keep, values)])
end

function column_array(keep, ::Text, column, range)
    n = length(range)
    offsets = Vector{Int64}(undef, n + 1)
    offsets[1] = 0
    validity = Missing <: eltype(column) ? zeros(UInt8, cld(n, 8)) : nothing
    nulls = 0
    for (j, i) in enumerate(range)
        x = column[i]
        if x === missing
            nulls += 1
            offsets[j + 1] = offsets[j]
        else
            validity === nothing || set_bit!(validity, j)
            offsets[j + 1] = offsets[j] + ncodeunits(x)
        end
    end
    data = Vector{UInt8}(undef, offsets[end])
    for (j, i) in enumerate(range)
        x = column[i]
        x === missing || copy_codeunits!(data, offsets[j], x)
    end
    return arrow_array(keep, n, nulls, [buffer(keep, validity, nulls), retain!(keep, offsets), retain!(keep, data)])
end

function column_array(keep, kind::Dictionary, column, range)
    refs = DataAPI.refarray(column)
    n = length(range)
    values = Vector{Int32}(undef, n)
    validity = Missing <: eltype(column) ? zeros(UInt8, cld(n, 8)) : nothing
    nulls = 0
    for (j, i) in enumerate(range)
        index = kind.index[Int(refs[i]) - kind.first_key + 1]
        if index < 0
            values[j] = 0
            nulls += 1
        else
            values[j] = index
            validity === nothing || set_bit!(validity, j)
        end
    end
    buffers = [buffer(keep, validity, nulls), retain!(keep, values)]
    return arrow_array(keep, n, nulls, buffers; dictionary = kind.dictionary)
end

function column_array(keep, ::Null, column, range)
    return arrow_array(keep, length(range), length(range), Ptr{Cvoid}[])
end

set_bit!(bits::Vector{UInt8}, j::Int) = (bits[((j - 1) >> 3) + 1] |= 0x01 << ((j - 1) & 7); nothing)

# A validity buffer may be absent when there are no nulls.
buffer(keep, validity, nulls) = validity === nothing || nulls == 0 ? C_NULL : retain!(keep, validity)

copy_codeunits!(data, offset, x::String) = GC.@preserve data x unsafe_copyto!(pointer(data, offset + 1), pointer(x), ncodeunits(x))

function copy_codeunits!(data, offset, x::AbstractString)
    for k in 1:ncodeunits(x)
        data[offset + k] = codeunit(x, k)
    end
end

# Keeps x alive with the export and returns a pointer to its data.
function retain!(keep, x::Union{Vector, String})
    push!(keep, x)
    return Ptr{Cvoid}(pointer(x))
end

function field_schema(keep, format::String, name::String, nullable::Bool; dictionary = Ptr{CArrowSchema}(C_NULL))
    schema = CArrowSchema(retain!(keep, format), retain!(keep, name), C_NULL, nullable ? ARROW_FLAG_NULLABLE : 0,
        0, C_NULL, dictionary, release_callback(CArrowSchema), C_NULL)
    return Ptr{CArrowSchema}(retain!(keep, [schema]))
end

function struct_schema(keep, fields::Vector{Ptr{CArrowSchema}})
    schema = CArrowSchema(retain!(keep, "+s"), retain!(keep, ""), C_NULL, 0, length(fields),
        retain!(keep, fields), C_NULL, release_callback(CArrowSchema), C_NULL)
    return Ptr{CArrowSchema}(retain!(keep, [schema]))
end

function arrow_array(keep, length, nulls, buffers::Vector{Ptr{Cvoid}}, children = Ptr{CArrowArray}[];
        dictionary = Ptr{CArrowArray}(C_NULL))
    array = CArrowArray(length, nulls, 0, Base.length(buffers), Base.length(children), retain!(keep, buffers),
        retain!(keep, children), dictionary, release_callback(CArrowArray), C_NULL)
    return Ptr{CArrowArray}(retain!(keep, [array]))
end

# chDB never releases what it borrows, but the Arrow C interface requires a
# release callback; this one only marks the struct released, as Arrow requires.
function release_struct(p::Ptr{T}) where {T}
    unsafe_store!(Ptr{Ptr{Cvoid}}(p + fieldoffset(T, Base.fieldindex(T, :release))), C_NULL)
    return
end
release_callback(::Type{CArrowSchema}) = @cfunction(release_struct, Cvoid, (Ptr{CArrowSchema},))
release_callback(::Type{CArrowArray}) = @cfunction(release_struct, Cvoid, (Ptr{CArrowArray},))
