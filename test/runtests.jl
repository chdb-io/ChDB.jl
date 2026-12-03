using ChDB
using DataFrames
using Dates
using DBInterface
using Sockets
using Tables
using Test
using UUIDs

@testset "ChDB" begin
    @testset "engine" begin
        @test ChDB.version() isa String
        @test occursin(r"^\d+\.\d+", ChDB.version())
        if !haskey(ENV, "CHDB_LIB_PATH")
            # The engine comes from the libchdb artifact.
            @test occursin("artifacts", ChDB.libchdb_path())
        end
        withenv("CHDB_LIB_PATH" => tempname()) do
            @test_throws ArgumentError ChDB.libchdb_path()
        end
    end

    @testset "query" begin
        @test query("SELECT 1") == "1\n"
        @test query("SELECT 1 AS x"; format = "CSVWithNames") == "\"x\"\n1\n"
        @test query("SELECT 'a' AS s, 2 AS n"; format = "JSONEachRow") == "{\"s\":\"a\",\"n\":2}\n"
        @test query("SELECT number FROM numbers(3)"; format = "TSV") == "0\n1\n2\n"
        @test query("SELECT 1 WHERE 0") == ""
        @test query("SELECT 'café 中文'"; format = "TSV") == "café 中文\n"
        @test query("SELECT 1; SELECT 2") == "1\n2\n"
        # A binary format's bytes, NULs included.
        parquet = query("SELECT number FROM numbers(10)"; format = "Parquet")
        @test codeunits(parquet)[1:4] == codeunits("PAR1")
        @test query("SELECT 'a\\0b'"; format = "TSVRaw") == "a\0b\n"
    end

    @testset "errors" begin
        e = try
            query("SELEC 1")
        catch e
            e
        end
        @test e isa ChDBError
        @test occursin("Syntax error", e.msg)
        @test occursin("ChDBError", sprint(showerror, e))
        @test_throws ChDBError query("SELECT * FROM no_such_table_chdb_jl")
        @test_throws ChDBError query("SELECT 1"; format = "NoSuchFormat")
        # The session keeps working after an error.
        @test query("SELECT 2") == "2\n"
    end

    @testset "tables" begin
        session = ChDB.default_session()
        r = DBInterface.execute(session, """
            SELECT toInt32(-3) AS i, toInt64(-5) AS i64, toUInt64(18446744073709551615) AS u64, 2.5 AS f, true AS b,
                   'café' AS s, toLowCardinality('lc') AS lc, toDecimal64(12.345, 3) AS dec, CAST(NULL AS Nullable(Int32)) AS n,
                   toDate('2024-03-01') AS d, toDate32('1900-01-01') AS d32""")
        @test Tables.istable(r)
        @test occursin("1 rows × 11 columns", sprint(show, r))
        df = DataFrame(r)
        @test names(df) == ["i", "i64", "u64", "f", "b", "s", "lc", "dec", "n", "d", "d32"]
        @test df.i == Int32[-3]
        @test df.i64 == [-5]
        @test df.u64 == [typemax(UInt64)]
        @test df.f == [2.5]
        @test df.b == [true]
        @test df.s == ["café"]
        @test df.lc == ["lc"]
        @test df.dec ≈ [12.345]
        @test isequal(df.n, [missing])
        @test eltype(df.n) == Union{Missing, Int32}
        @test df.d == [Date(2024, 3, 1)]
        @test df.d32 == [Date(1900, 1, 1)]

        # Types the Arrow data alone cannot tell, decided by the ClickHouse types.
        df = DataFrame(DBInterface.execute(session, """
            SELECT toDateTime('2024-01-02 03:04:05', 'Asia/Shanghai') AS dt,
                   toDateTime64('2024-01-02 03:04:05.123', 3, 'UTC') AS dt64,
                   toDateTime64('2024-01-02 03:04:05.123456789', 9) AS dt64ns,
                   CAST(NULL AS Nullable(DateTime('UTC'))) AS ndt,
                   CAST('b' AS Enum8('a' = 1, 'b' = -2, 'it''s' = 5)) AS e,
                   'xy'::FixedString(3) AS fs, toUUID('6d38d288-5b13-4714-b6e4-faa59ffd49d8') AS u,
                   toIPv4('1.2.3.4') AS ip4, toIPv6('2001:db8::1') AS ip6,
                   toInt128(-5) AS i128, toUInt128(5) AS u128, toInt256(-7) AS i256""" ))
        @test df.dt == [DateTime(2024, 1, 1, 19, 4, 5)]  # UTC
        @test df.dt64 == [DateTime(2024, 1, 2, 3, 4, 5, 123)]
        @test df.dt64ns == [DateTime(2024, 1, 2, 3, 4, 5, 123)]
        @test isequal(df.ndt, [missing]) && eltype(df.ndt) == Union{Missing, DateTime}
        @test df.e == ["b"]
        @test df.fs == ["xy"]
        @test df.u == [UUID("6d38d288-5b13-4714-b6e4-faa59ffd49d8")]
        @test df.ip4 == [ip"1.2.3.4"]
        @test df.ip6 == [ip"2001:db8::1"]
        @test df.i128 == Int128[-5] && df.u128 == UInt128[5] && df.i256 == [BigInt(-7)]

        df = DataFrame(DBInterface.execute(session, "SELECT [1, 2, 3] AS a, tuple(1, 'x') AS t, map('k', 7) AS m, [toDate('2024-01-01')] AS dates"))
        @test collect(df.a[1]) == [1, 2, 3]
        @test df.t[1][2] == "x"
        @test df.m[1] == Dict("k" => 7)
        @test collect(df.dates[1]) == [Date(2024, 1, 1)]

        # Many Arrow batches, and an empty result that keeps its columns.
        df = DataFrame(DBInterface.execute(session, "SELECT number, toString(number) AS s FROM numbers(25000) SETTINGS max_block_size = 1000"))
        @test nrow(df) == 25000 && df.s[end] == "24999" && df.number == 0:24999
        df = DataFrame(DBInterface.execute(session, "SELECT number, toString(number) AS s FROM numbers(3) WHERE 0"))
        @test nrow(df) == 0 && names(df) == ["number", "s"]

        # Arrow output is not compressed within the process.
        @test query(session, "SELECT getSetting('output_format_arrow_compression_method')"; format = "TSV") == "none\n"

        @test_throws ChDBError DBInterface.execute(session, "SELEC 1")
        @test_throws ArgumentError DBInterface.execute(session, "SELECT 1", [1])

        # DBInterface.connect opens a Session on another path, so free this one first.
        ChDB.close_default_session()
        s = DBInterface.connect(Session)
        @test isopen(s) && s.temporary
        DBInterface.close!(s)
        @test !isopen(s)
    end

    @testset "sessions" begin
        # chDB serves one data path per process: free the default in-memory one.
        ChDB.close_default_session()

        s = Session()
        @test isopen(s)
        @test s.temporary && isdir(s.path)
        @test occursin("temporary", sprint(show, s))
        query(s, "CREATE TABLE t (id UInt32, s String) ENGINE = MergeTree ORDER BY id")
        query(s, "INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        @test query(s, "SELECT count(), max(s) FROM t") == "2,\"b\"\n"
        query(s, "SET max_threads = 3")
        @test query(s, "SELECT getSetting('max_threads')") == "3\n"
        # A second path cannot open while this one is in use.
        @test_throws ChDBError Session()
        close(s)
        @test !isopen(s)
        @test !isdir(s.path)
        @test occursin("closed", sprint(show, s))
        close(s)  # closing twice is fine
        @test_throws ChDBError query(s, "SELECT 1")

        # Tables on a session path persist after it closes.
        dir = mktempdir()
        s = Session(dir)
        query(s, "CREATE TABLE kept (x UInt64) ENGINE = MergeTree ORDER BY x")
        query(s, "INSERT INTO kept SELECT number FROM numbers(100)")
        close(s)
        @test isdir(dir)
        s = Session(dir)
        @test query(s, "SELECT sum(x) FROM kept") == "4950\n"
        # Two sessions on one path share its tables.
        other = Session(dir)
        query(s, "CREATE TABLE shared (x UInt8) ENGINE = Memory")
        query(s, "INSERT INTO shared VALUES (7)")
        @test query(other, "SELECT x FROM shared") == "7\n"
        close(other)
        close(s)

        # A garbage-collected temporary session's directory goes with the next session.
        s = Session()
        dir = s.path
        finalize(s)  # what the garbage collector does
        @test !isopen(s)
        @test isdir(dir)
        s = Session()
        @test !isdir(dir)
        close(s)

        # The default session is in memory, and is a new one after closing.
        query("CREATE TABLE IF NOT EXISTS default_t (x UInt8) ENGINE = Memory")
        query("INSERT INTO default_t VALUES (1)")
        @test query("SELECT count() FROM default_t") == "1\n"
        ChDB.close_default_session()
        @test_throws ChDBError query("SELECT count() FROM default_t")
    end

    @testset "exit" begin
        # Julia runs atexit hooks last in, first out, so a hook registered before
        # the engine loaded runs after ChDB's, which has closed every connection.
        # Its query must get an error, not a freed connection.
        code = """
            using ChDB
            const S = Ref{Any}(nothing)
            atexit() do
                try
                    query(S[], "SELECT 1")
                    println("no error")
                catch e
                    println(e isa ChDBError ? e.msg : "unexpected: " * sprint(showerror, e))
                end
            end
            S[] = ChDB.default_session()
            query(S[], "SELECT 1")
            """
        out = read(`$(Base.julia_cmd()) --startup-file=no --project=$(Base.active_project()) -e $code`, String)
        @test occursin("the session is closed", out)
    end
end
