# Query results as Tables.jl tables. chDB keeps the result as ClickHouse columns
# (chdb_query_columns_n), and each column view is copied into a Julia vector of
# the column's type.

"""
    ChDB.Result

The result of `DBInterface.execute(session, sql)`: a Tables.jl table with one
column per result column, so `DataFrame(result)` makes a data frame.
"""
struct Result
    names::Vector{Symbol}
    columns::Vector{AbstractVector}
    types::Vector{String}  # the ClickHouse types
    lookup::Dict{Symbol, Int}
end

Result(names, columns, types) = Result(names, columns, types, Dict(n => i for (i, n) in enumerate(names)))

Tables.istable(::Type{Result}) = true
Tables.columnaccess(::Type{Result}) = true
Tables.columns(r::Result) = r
Tables.columnnames(r::Result) = r.names
Tables.getcolumn(r::Result, i::Int) = r.columns[i]
Tables.getcolumn(r::Result, name::Symbol) = r.columns[r.lookup[name]]
Tables.schema(r::Result) = Tables.Schema(r.names, map(eltype, r.columns))

function Base.show(io::IO, r::Result)
    rows = isempty(r.columns) ? 0 : length(first(r.columns))
    print(io, "ChDB.Result: $rows rows × $(length(r.names)) columns")
    for (name, type) in zip(r.names, r.types)
        print(io, "\n  ", name, " :: ", type)
    end
end

DBInterface.connect(::Type{Session}, args...) = Session(args...)
DBInterface.close!(s::Session) = close(s)

"""
    DBInterface.execute(session::Session, sql) -> ChDB.Result

Runs one ClickHouse SQL statement and returns its result as a Tables.jl table,
for example for `DataFrame(DBInterface.execute(session, sql))`. Columns get Julia
types:

| ClickHouse | Julia |
|:--|:--|
| Int8 … Int64, UInt8 … UInt64, Int128, UInt128 | the same integer type |
| Int256, UInt256 | `BigInt` |
| Float32, Float64, BFloat16 | `Float32`, `Float64` |
| Decimal | `Float64` |
| Bool | `Bool` |
| String, FixedString, LowCardinality(String) | `String` |
| Enum8, Enum16 | `String`, the value's label |
| Date, Date32 | `Date` |
| DateTime, DateTime64 | `DateTime` in UTC, to the millisecond |
| UUID | `UUID` |
| IPv4, IPv6 | `Sockets.IPv4`, `Sockets.IPv6` |
| Array, Tuple, Map | vectors, named tuples or tuples, `Dict`s |
| JSON, Dynamic, Variant and others | `String`, the value's text |

`Nullable` columns allow `missing`. A failed query throws a `ChDBError`.
"""
function DBInterface.execute(s::Session, sql::AbstractString, params = ())
    isempty(params) || throw(ArgumentError("ChDB does not support query parameters yet"))
    names, columns, types = run_columns_query(s, sql) do e, result
        count = ccall(e.result_column_count, Cint, (Ptr{Cvoid},), result)
        chunks = ccall(e.result_chunk_count, UInt64, (Ptr{Cvoid},), result)
        names = Symbol[]
        columns = AbstractVector[]
        types = String[]
        for c in 0:(count - 1)
            push!(names, Symbol(unsafe_string(ccall(e.result_column_name, Cstring, (Ptr{Cvoid}, Cint), result, c))))
            type = unsafe_string(ccall(e.result_column_type, Cstring, (Ptr{Cvoid}, Cint), result, c))
            push!(types, type)
            segments = Segment[]
            for k in 0:(Int(chunks) - 1)
                view = ccall(e.result_column, Ptr{Cvoid}, (Ptr{Cvoid}, UInt64, Cint), result, k, c)
                push!(segments, Segment(view, 0, row_count(e, view)))
            end
            push!(columns, convert_segments(e, segments, type))
        end
        names, columns, types
    end
    return Result(names, columns, types)
end

# Rows [first, stop) of a column view, counted from 0.
struct Segment
    view::Ptr{Cvoid}
    first::UInt64
    stop::UInt64
end

const LAYOUT_INT8 = UInt32(1)
const LAYOUT_INT16 = UInt32(2)
const LAYOUT_INT32 = UInt32(3)
const LAYOUT_INT64 = UInt32(4)
const LAYOUT_UINT8 = UInt32(5)
const LAYOUT_UINT16 = UInt32(6)
const LAYOUT_UINT32 = UInt32(7)
const LAYOUT_UINT64 = UInt32(8)
const LAYOUT_FLOAT32 = UInt32(9)
const LAYOUT_FLOAT64 = UInt32(10)
const LAYOUT_BOOL8 = UInt32(11)
const LAYOUT_BITS = UInt32(12)
const LAYOUT_FIXED_BYTES = UInt32(13)
const LAYOUT_STRING_OFFSETS = UInt32(14)
const LAYOUT_STRING_VIEWS = UInt32(15)
const LAYOUT_DICTIONARY = UInt32(16)
const LAYOUT_LIST = UInt32(17)
const LAYOUT_STRUCT = UInt32(18)

const LAYOUT_TYPES = Dict{UInt32, DataType}(
    LAYOUT_INT8 => Int8, LAYOUT_INT16 => Int16, LAYOUT_INT32 => Int32, LAYOUT_INT64 => Int64,
    LAYOUT_UINT8 => UInt8, LAYOUT_UINT16 => UInt16, LAYOUT_UINT32 => UInt32, LAYOUT_UINT64 => UInt64,
    LAYOUT_FLOAT32 => Float32, LAYOUT_FLOAT64 => Float64, LAYOUT_BOOL8 => UInt8,
)

layout(e, v) = ccall(e.column_layout, UInt32, (Ptr{Cvoid},), v)
row_count(e, v) = ccall(e.column_row_count, UInt64, (Ptr{Cvoid},), v)
value_width(e, v) = Int(ccall(e.column_value_width, UInt32, (Ptr{Cvoid},), v))
values_of(e, v) = ccall(e.column_values, Ptr{UInt8}, (Ptr{Cvoid},), v)
offsets_of(e, v) = ccall(e.column_offsets, Ptr{UInt64}, (Ptr{Cvoid},), v)
null_map_of(e, v) = ccall(e.column_null_map, Ptr{UInt8}, (Ptr{Cvoid},), v)
child_of(e, v, i) = ccall(e.column_child, Ptr{Cvoid}, (Ptr{Cvoid}, Csize_t), v, i)
child_count(e, v) = Int(ccall(e.column_child_count, Csize_t, (Ptr{Cvoid},), v))
view_type(e, v) = unsafe_string(ccall(e.column_type, Cstring, (Ptr{Cvoid},), v))

function child_name(e, v, i)
    name = ccall(e.column_child_name, Cstring, (Ptr{Cvoid}, Csize_t), v, i)
    return name == C_NULL ? nothing : unsafe_string(name)
end

# The type without the Nullable() and LowCardinality() around it.
function base_type(type::AbstractString)
    while (m = match(r"^(?:Nullable|LowCardinality)\((.*)\)$"s, type)) !== nothing
        type = m.captures[1]
    end
    return String(type)
end

is_nullable(type::AbstractString) = startswith(type, "Nullable(") || startswith(type, "LowCardinality(Nullable(")

# How one value at a row of a view becomes a Julia value, and of which type.
struct Reader{T, F}
    read::F
end
Reader{T}(read::F) where {T, F} = Reader{T, F}(read)

function convert_segments(e::Engine, segments::Vector{Segment}, type::String)
    base = base_type(type)
    if isempty(segments)
        return Vector{empty_eltype(base, is_nullable(type))}()
    end
    # Each chunk's view has buffers of its own, and so a reader of its own.
    readers = [make_reader(e, segment.view, base) for segment in segments]
    T = reader_type(readers[1])
    rows = sum(Int(s.stop - s.first) for s in segments)
    out = is_nullable(type) ? Vector{Union{Missing, T}}(undef, rows) : Vector{T}(undef, rows)
    at = 1
    for (segment, reader) in zip(segments, readers)
        at = fill_segment!(out, at, reader, segment, null_map_of(e, segment.view))
    end
    return out
end

reader_type(::Reader{T}) where {T} = T

# A function barrier: the loop is compiled for the reader's type.
function fill_segment!(out::AbstractVector, at::Int, reader::Reader, segment::Segment, nulls::Ptr{UInt8})
    for row in Int(segment.first):(Int(segment.stop) - 1)
        out[at] = nulls != C_NULL && unsafe_load(nulls, row + 1) != 0 ? missing : reader.read(segment.view, row)
        at += 1
    end
    return at
end

const UNIX_EPOCH_DAYS = Dates.value(Date(1970))
const UNIX_EPOCH_MILLISECONDS = Dates.value(DateTime(1970))

function make_reader(e::Engine, view::Ptr{Cvoid}, base::String)
    l = layout(e, view)
    values = values_of(e, view)
    if l == LAYOUT_LIST
        child = child_of(e, view, 0)
        offsets = offsets_of(e, view)
        element_type = view_type(e, child)
        if startswith(base, "Map(")
            return map_reader(e, child, offsets)
        end
        return Reader{Vector}((v, i) -> convert_segments(e,
            [Segment(child, unsafe_load(offsets, i + 1), unsafe_load(offsets, i + 2))], element_type))
    elseif l == LAYOUT_STRUCT
        return struct_reader(e, view)
    elseif l == LAYOUT_STRING_OFFSETS
        offsets = offsets_of(e, view)
        return Reader{String}((v, i) -> begin
            start = unsafe_load(offsets, i + 1)
            unsafe_string(values + start, unsafe_load(offsets, i + 2) - start)
        end)
    elseif l == LAYOUT_FIXED_BYTES
        width = value_width(e, view)
        if base == "UUID"
            return Reader{UUID}((v, i) -> UUID(big_endian(values + i * 16)))
        elseif base == "IPv6"
            return Reader{Sockets.IPv6}((v, i) -> Sockets.IPv6(big_endian(values + i * 16)))
        elseif base == "Int128"
            return Reader{Int128}((v, i) -> unsafe_load(Ptr{Int128}(values + i * 16)))
        elseif base == "UInt128"
            return Reader{UInt128}((v, i) -> unsafe_load(Ptr{UInt128}(values + i * 16)))
        elseif base in ("Int256", "UInt256")
            signed = base == "Int256"
            return Reader{BigInt}((v, i) -> little_endian_big(values + i * 32, signed))
        elseif startswith(base, "Decimal(")
            scale = exp10(-decimal_scale(base))
            return Reader{Float64}((v, i) -> Float64(little_endian_big(values + i * width, true, width)) * scale)
        end
        # FixedString pads with NULs.
        return Reader{String}((v, i) -> begin
            used = width
            while used > 0 && unsafe_load(values, i * width + used) == 0x00
                used -= 1
            end
            unsafe_string(values + i * width, used)
        end)
    end

    T = get(LAYOUT_TYPES, l, Nothing)
    T === Nothing && return Reader{Missing}((v, i) -> missing)  # Nullable(Nothing)
    raw(i) = unsafe_load(Ptr{T}(values), i + 1)
    if base == "Bool"
        return Reader{Bool}((v, i) -> raw(i) != 0)
    elseif base in ("Date", "Date32")
        return Reader{Date}((v, i) -> Date(Dates.UTD(UNIX_EPOCH_DAYS + Int64(raw(i)))))
    elseif base == "DateTime" || startswith(base, "DateTime(")
        return Reader{DateTime}((v, i) -> DateTime(Dates.UTM(UNIX_EPOCH_MILLISECONDS + 1000 * Int64(raw(i)))))
    elseif startswith(base, "DateTime64(")
        precision = type_argument(base, 1)
        return Reader{DateTime}((v, i) -> DateTime(Dates.UTM(UNIX_EPOCH_MILLISECONDS + milliseconds(Int64(raw(i)), precision))))
    elseif startswith(base, "Decimal(")
        scale = exp10(-decimal_scale(base))
        return Reader{Float64}((v, i) -> Float64(raw(i)) * scale)
    elseif startswith(base, "Enum8(") || startswith(base, "Enum16(")
        labels = enum_labels(base)
        return Reader{String}((v, i) -> labels[Int(raw(i))])
    elseif base == "IPv4"
        return Reader{Sockets.IPv4}((v, i) -> Sockets.IPv4(UInt32(raw(i))))
    end
    return Reader{T}((v, i) -> raw(i))
end

# Map: a LIST whose child is a STRUCT of keys and values.
function map_reader(e::Engine, entries::Ptr{Cvoid}, offsets::Ptr{UInt64})
    keys_view = child_of(e, entries, 0)
    values_view = child_of(e, entries, 1)
    key_type = view_type(e, keys_view)
    value_type = view_type(e, values_view)
    return Reader{Dict}((v, i) -> begin
        first, stop = unsafe_load(offsets, i + 1), unsafe_load(offsets, i + 2)
        ks = convert_segments(e, [Segment(keys_view, first, stop)], key_type)
        vs = convert_segments(e, [Segment(values_view, first, stop)], value_type)
        Dict(zip(ks, vs))
    end)
end

# Tuple: a named tuple if its elements have names, else a tuple.
function struct_reader(e::Engine, view::Ptr{Cvoid})
    n = child_count(e, view)
    children = [child_of(e, view, k) for k in 0:(n - 1)]
    names = [child_name(e, view, k) for k in 0:(n - 1)]
    types = [view_type(e, c) for c in children]
    element(c, t, i) = only(convert_segments(e, [Segment(c, i, i + 1)], t))
    if all(!isnothing, names)
        keys = Tuple(Symbol.(names))
        return Reader{NamedTuple}((v, i) -> NamedTuple{keys}(Tuple(element(children[k], types[k], i) for k in 1:n)))
    end
    return Reader{Tuple}((v, i) -> Tuple(element(children[k], types[k], i) for k in 1:n))
end

# A Julia element type for a column without rows, from its ClickHouse type.
function empty_eltype(base::String, nullable::Bool)
    T = if base in ("Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64", "Float32", "Float64")
        getfield(Base, Symbol(base))
    elseif base == "Bool"
        Bool
    elseif base in ("String", "UUID") || startswith(base, "FixedString(") || startswith(base, "Enum")
        base == "UUID" ? UUID : String
    elseif base in ("Date", "Date32")
        Date
    elseif base == "DateTime" || startswith(base, "DateTime")
        DateTime
    elseif startswith(base, "Decimal(")
        Float64
    else
        Any
    end
    return nullable && T !== Any ? Union{Missing, T} : T
end

# The n-th integer argument of a type, from 1: the precision of DateTime64(3, 'UTC').
function type_argument(type::String, n::Int)
    m = match(r"\((.*)\)$"s, type)
    m === nothing && return 0
    parts = split(m.captures[1], ',')
    return n <= length(parts) ? something(tryparse(Int, strip(parts[n])), 0) : 0
end

decimal_scale(type::String) = type_argument(type, 2)

# Units of 10^-precision seconds as milliseconds, rounding down.
function milliseconds(ticks::Int64, precision::Int)
    precision <= 3 && return ticks * 10^(3 - precision)
    return fld(ticks, 10^(precision - 3))
end

# Enum8('a' = 1, 'b' = 2): each value's label.
function enum_labels(type::AbstractString)
    labels = Dict{Int, String}()
    for m in eachmatch(r"'((?:[^'\\]|\\.)*)' = (-?\d+)", type)
        labels[parse(Int, m.captures[2])] = replace(m.captures[1], r"\\(.)" => s"\1")
    end
    return labels
end

big_endian(p::Ptr{UInt8}) = foldl((acc, k) -> (acc << 8) | unsafe_load(p, k), 1:16; init = UInt128(0))

# A little-endian two's complement integer of 16 or 32 bytes.
function little_endian_big(p::Ptr{UInt8}, signed::Bool, width::Int = 32)
    value = foldr((k, acc) -> (acc << 8) | unsafe_load(p, k), 1:width; init = BigInt(0))
    return signed && unsafe_load(p, width) >= 0x80 ? value - (BigInt(1) << (8 * width)) : value
end
