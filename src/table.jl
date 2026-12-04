# Query results as Tables.jl tables. chDB writes the result as an Arrow IPC stream,
# Arrow.jl reads it, and the ClickHouse column types the engine reports correct
# what the Arrow types cannot express (DateTime and Enum, among others).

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
| Float32, Float64 | the same float type |
| Decimal | `Float64` |
| Bool | `Bool` |
| String, FixedString, LowCardinality(String) | `String` |
| Enum8, Enum16 | `String`, the value's label |
| Date, Date32 | `Date` |
| DateTime, DateTime64 | `DateTime` in UTC, to the millisecond |
| UUID | `UUID` |
| IPv4, IPv6 | `Sockets.IPv4`, `Sockets.IPv6` |
| Array, Tuple, Map | vectors, named tuples, `Dict`s |

`Nullable` columns allow `missing`. A failed query throws a `ChDBError`.
"""
function DBInterface.execute(s::Session, sql::AbstractString, params = ())
    isempty(params) || throw(ArgumentError("ChDB does not support query parameters yet"))
    bytes, types = run_query(s, sql, "ArrowStream") do e, result
        buffer = ccall(e.result_buffer, Ptr{UInt8}, (Ptr{Cvoid},), result)
        length = ccall(e.result_length, Csize_t, (Ptr{Cvoid},), result)
        bytes = buffer == C_NULL ? UInt8[] : copy(unsafe_wrap(Array, buffer, length))
        bytes, result_types(e, result)
    end
    isempty(bytes) && return Result(Symbol[], AbstractVector[], String[])

    raw = Arrow.Table(bytes; convert = false)
    converted = Arrow.Table(bytes)
    names = Tables.columnnames(converted)
    length(types) == length(names) || (types = fill("", length(names)))
    columns = AbstractVector[
        convert_column(Tables.getcolumn(raw, i), Tables.getcolumn(converted, i), base_type(types[i]))
        for i in eachindex(names)
    ]
    return Result(collect(Symbol, names), columns, types)
end

function result_types(e::Engine, result::Ptr{Cvoid})
    (e.result_column_count == C_NULL || e.result_column_type == C_NULL) && return String[]
    n = ccall(e.result_column_count, Cint, (Ptr{Cvoid},), result)
    return [unsafe_string(ccall(e.result_column_type, Cstring, (Ptr{Cvoid}, Cint), result, i)) for i in 0:(n - 1)]
end

# The type without the Nullable() and LowCardinality() that wrap it.
function base_type(type::AbstractString)
    while (m = match(r"^(?:Nullable|LowCardinality)\((.*)\)$", type)) !== nothing
        type = m.captures[1]
    end
    return String(type)
end

function convert_column(raw::AbstractVector, converted::AbstractVector, type::String)
    T = nonmissingtype(eltype(raw))
    if T <: Arrow.Timestamp
        # Arrow.jl would make ZonedDateTimes, which reject time zones such as
        # Etc/UTC; ClickHouse's are instants, so these are UTC DateTimes.
        return convert_values(utc_datetime, DateTime, raw)
    elseif T == UInt32 && occursin(r"^DateTime(\(|$)", type)
        return convert_values(x -> Dates.unix2datetime(x), DateTime, raw)
    elseif occursin(r"^Enum(8|16)\(", type)
        labels = enum_labels(type)
        return convert_values(x -> labels[Int(x)], String, raw)
    elseif type == "UUID" && T <: NTuple{16, UInt8}
        return convert_values(x -> UUID(big_endian(x)), UUID, raw)
    elseif startswith(type, "FixedString") && T <: NTuple
        return convert_values(fixed_string, String, raw)
    elseif type == "IPv4" && T == UInt32
        return convert_values(Sockets.IPv4, Sockets.IPv4, raw)
    elseif type == "IPv6" && T <: NTuple{16, UInt8}
        return convert_values(x -> Sockets.IPv6(big_endian(x)), Sockets.IPv6, raw)
    elseif type in ("Int128", "UInt128") && T <: NTuple{16, UInt8}
        I = type == "Int128" ? Int128 : UInt128
        return convert_values(x -> little_endian(I, x), I, raw)
    elseif type in ("Int256", "UInt256") && T <: NTuple{32, UInt8}
        signed = type == "Int256"
        return convert_values(x -> big_int(x, signed), BigInt, raw)
    elseif T <: Arrow.Decimal
        return convert_values(decimal_float, Float64, raw)
    end
    return converted
end

# Maps f over the non-missing values; the column allows missing if the Arrow one does.
function convert_values(f, ::Type{T}, column::AbstractVector) where {T}
    if Missing <: eltype(column)
        out = Vector{Union{Missing, T}}(undef, length(column))
        for (i, x) in enumerate(column)
            out[i] = x === missing ? missing : f(x)
        end
        return out
    end
    out = Vector{T}(undef, length(column))
    for (i, x) in enumerate(column)
        out[i] = f(x)
    end
    return out
end

function utc_datetime(x::Arrow.Timestamp{U}) where {U}
    millis = if U == Arrow.Flatbuf.TimeUnit.SECOND
        x.x * 1000
    elseif U == Arrow.Flatbuf.TimeUnit.MILLISECOND
        x.x
    elseif U == Arrow.Flatbuf.TimeUnit.MICROSECOND
        fld(x.x, 1000)
    else
        fld(x.x, 1_000_000)
    end
    return Dates.DateTime(1970) + Dates.Millisecond(millis)
end

# Enum8('a' = 1, 'b' = 2): each value's label.
function enum_labels(type::AbstractString)
    labels = Dict{Int, String}()
    for m in eachmatch(r"'((?:[^'\\]|\\.)*)' = (-?\d+)", type)
        labels[parse(Int, m.captures[2])] = replace(m.captures[1], r"\\(.)" => s"\1")
    end
    return labels
end

big_endian(bytes::NTuple{16, UInt8}) = foldl((acc, b) -> (acc << 8) | b, bytes; init = UInt128(0))

function little_endian(::Type{I}, bytes::NTuple{16, UInt8}) where {I}
    return reinterpret(I, foldr((b, acc) -> (acc << 8) | b, bytes; init = UInt128(0)))
end

function big_int(bytes::NTuple{32, UInt8}, signed::Bool)
    value = foldr((b, acc) -> (acc << 8) | b, bytes; init = BigInt(0))
    return signed && bytes[end] >= 0x80 ? value - (BigInt(1) << 256) : value
end

# FixedString pads with NULs.
function fixed_string(bytes::NTuple)
    last = findlast(!=(0x00), bytes)
    return last === nothing ? "" : String(UInt8[bytes[1:last]...])
end

decimal_float(x::Arrow.Decimal{P, S}) where {P, S} = Float64(x.value) / exp10(S)
