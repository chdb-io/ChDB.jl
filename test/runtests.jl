using ChDB
using Test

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
