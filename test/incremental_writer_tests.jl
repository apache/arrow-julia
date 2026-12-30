# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The incremental writer (Arrow.Writer) and stream append (Arrow.append):
# byte parity with the eager writer, fixed-schema conformance, dictionary
# rules per format, close semantics, and appends to 2.x-written streams.

module IncrementalWriterTests

using Test
using Dates
using Tables
using Arrow
using PooledArrays
import ArrowTypes
import CategoricalArrays
import DataAPI

const AC = Arrow.ArrowCore

# A labelled value stored as Union{Nothing,String}: its Null child holds `nothing`.
struct MaybeLabel
    value::Union{Nothing,String}
end
const MAYBE_LABEL = Symbol("JuliaLang.ArrowTests.WriterMaybe")
ArrowTypes.ArrowType(::Type{MaybeLabel}) = Union{Nothing,String}
ArrowTypes.toarrow(x::MaybeLabel) = x.value
ArrowTypes.arrowname(::Type{MaybeLabel}) = MAYBE_LABEL
ArrowTypes.JuliaType(::Val{MAYBE_LABEL}, S, metadata) = MaybeLabel
ArrowTypes.fromarrow(::Type{MaybeLabel}, ::Nothing) = MaybeLabel(nothing)
ArrowTypes.fromarrow(::Type{MaybeLabel}, x::AbstractString) = MaybeLabel(String(x))

# A labelled value stored as Union{Int64,String}.
struct EitherLabel
    value::Union{Int64,String}
end
const EITHER_LABEL = Symbol("JuliaLang.ArrowTests.WriterEither")
ArrowTypes.ArrowType(::Type{EitherLabel}) = Union{Int64,String}
ArrowTypes.toarrow(x::EitherLabel) = x.value
ArrowTypes.arrowname(::Type{EitherLabel}) = EITHER_LABEL
ArrowTypes.JuliaType(::Val{EITHER_LABEL}, S, metadata) = EitherLabel
ArrowTypes.fromarrow(::Type{EitherLabel}, x::Int64) = EitherLabel(x)
ArrowTypes.fromarrow(::Type{EitherLabel}, x::AbstractString) = EitherLabel(String(x))

# A labelled value stored as Nothing: a Null field labelled for it holds it.
struct UnitLabel end
const UNIT_LABEL = Symbol("JuliaLang.ArrowTests.WriterUnit")
ArrowTypes.ArrowType(::Type{UnitLabel}) = Nothing
ArrowTypes.toarrow(::UnitLabel) = nothing
ArrowTypes.arrowname(::Type{UnitLabel}) = UNIT_LABEL
ArrowTypes.JuliaType(::Val{UNIT_LABEL}, S, metadata) = UnitLabel
ArrowTypes.fromarrow(::Type{UnitLabel}, ::Union{Nothing,Missing}) = UnitLabel()

# The output of `tables` written through one Arrow.Writer, and each table's
# error (or nothing).
function writetables(tables; kwargs...)
    io = IOBuffer()
    errs = Any[]
    Arrow.Writer(io; kwargs...) do w
        for t in tables
            push!(errs, try
                Arrow.write(w, t)
                nothing
            catch err
                err
            end)
        end
    end
    return take!(io), errs
end
refused(err, name) = err isa ArgumentError && occursin("column $name", err.msg)
# Field `a` of each row of a struct column (a NamedTuple or an ordered Pair vector).
fielda(r) = r === missing ? missing : r isa NamedTuple ? r.a : last(only(r))

# A producer may refill its buffers once the consumer asks for another partition.
struct ReusedPartitions{Known,F}
    values::Vector{Int}
    count::Int
    before_next::F
end
Tables.partitions(p::ReusedPartitions) = p
Base.IteratorSize(::Type{<:ReusedPartitions{true}}) = Base.HasLength()
Base.IteratorSize(::Type{<:ReusedPartitions{false}}) = Base.SizeUnknown()
Base.length(p::ReusedPartitions) = p.count
function Base.iterate(p::ReusedPartitions, i=1)
    p.before_next(i)
    i > p.count && return nothing
    fill!(p.values, i)
    return (; a=p.values), i + 1
end

# The IPC messages of a stream, or of a file's message section.
function framedmessages(bytes)
    if bytes[1:6] == b"ARROW1"
        footerlen = only(reinterpret(Int32, bytes[(end - 9):(end - 6)]))
        bytes = bytes[9:(end - 10 - footerlen)]
    end
    return Arrow.framemessages(AC.heapregion(bytes))
end

# (id, isDelta, length) of each dictionary batch, in order.
dictbatches(bytes) = [
    (m.msg.header.id, m.msg.header.isDelta, m.msg.header.data.length) for
    m in framedmessages(bytes) if m.msg.header isa Arrow.Meta.DictionaryBatch
]

# `k` Writer tables of 20 rows, each adding 20 string categories as a delta.
function growdictionary(k)
    io = IOBuffer()
    Arrow.Writer(io; file=false, dictdeltas=true, dictencode=true) do w
        for t = 1:k
            Arrow.write(w, (s=["c$(t)_$i" for i = 1:20],))
        end
    end
    return take!(io)
end
growthallocations(k) = @allocated growdictionary(k)
appendallocations(path, table) = @allocated Arrow.append(path, table)
# On one task, so buffer reuse does not depend on how threads are scheduled.
function batchedallocations(t, n)
    io = IOBuffer(; sizehint=4_000_000)
    return @allocated Arrow.write(io, t; batchsize=n, ntasks=1)
end

# A two-row stream of dense union `u` (children Int64 `i` and String `s`,
# nullable as `nullable` says), or of a nullable struct `t` around it.
function unionstream(path, nullable; nested=false)
    (i, id), (s, sd) = AC.fromjulia("i", Int64[1]), AC.fromjulia("s", ["a"])
    t = AC.UnionType(AC.DenseMode, Int8[0, 1])
    children = [
        AC.Field("i", i.type; nullable=nullable[1]),
        AC.Field("s", s.type; nullable=nullable[2]),
    ]
    f = AC.Field("u", t; nullable=true, children)
    buffers = [AC._databuffer(Int8[0, 1]), AC._databuffer(Int32[0, 0])]
    d = AC.ArrayData(t, 2, buffers; children=[id, sd], nullcount=0)
    if nested
        f = AC.Field("t", AC.StructType(); nullable=true, children=[f])
        d = AC.ArrayData(AC.StructType(), 2, [AC.BufferSlice()]; children=[d], nullcount=0)
    end
    sch = AC.Schema([f])
    write(path, Arrow.writestream(sch, [AC.RecordBatch(sch, [d], 2)]))
    return path
end

# :dictionary or :record for each batch message, in order.
batchkinds(bytes) = [
    m.msg.header isa Arrow.Meta.DictionaryBatch ? :dictionary : :record for
    m in framedmessages(bytes) if !(m.msg.header isa Arrow.Meta.Schema)
]

@testset "incremental writer and append" begin
    t1 = (; a=Int64[1, 2], b=["x", "y"])
    t2 = (; a=Int64[3, 4], b=["z", "w"])

    @testset "partitions publish before their buffers are reused" begin
        for known in (false, true),
            file in (false, true),
            compress in (nothing, :lz4, :zstd)

            io = IOBuffer()
            part = ReusedPartitions{known,typeof(identity)}(zeros(Int, 32_768), 3, identity)
            Arrow.write(io, part; file, compress, ntasks=4)
            @test collect(Arrow.Table(take!(io)).a) == repeat(1:3; inner=32_768)
        end

        # The producer can depend on the previous batch already being available.
        io = IOBuffer()
        before_next = function (i)
            i == 1 && return
            pos = position(io)
            seekstart(io)
            bytes = read(io)
            seek(io, pos)
            @test collect(Arrow.Table(bytes).a) == repeat(1:(i - 1); inner=2)
        end
        part = ReusedPartitions{false,typeof(before_next)}([0, 0], 3, before_next)
        Arrow.write(io, part)
        @test collect(Arrow.Table(take!(io)).a) == [1, 1, 2, 2, 3, 3]

        # Unknown-length inputs declare nullable fields without reading ahead,
        # even when this particular iteration happens to yield just one table.
        for known in (false, true)
            part = ReusedPartitions{known,typeof(identity)}([0, 0], 1, identity)
            table = Arrow.Table(take!(Arrow.tobuffer(part)))
            @test eltype(table.a) === (known ? Int : Union{Missing,Int})
        end

        for compress in (nothing, :lz4, :zstd)
            io = Arrow.tobuffer((; a=[0, 0]); compress)
            part = ReusedPartitions{false,typeof(identity)}([0, 0], 3, identity)
            Arrow.append(io, part; compress)
            @test collect(Arrow.Table(take!(io)).a) == [0, 0, 1, 1, 2, 2, 3, 3]
        end
    end

    @testset "multi-write output is byte-identical to the eager writer" begin
        for file in (true, false), compress in (nothing, :zstd)
            io = IOBuffer()
            w = Arrow.Writer(io; file=file, compress=compress)
            Arrow.write(w, t1)
            Arrow.write(w, t2)
            close(w)
            incremental = take!(io)
            eager = Arrow._writebytes(
                Tables.partitioner([t1, t2]);
                file=file,
                compress=compress,
            )
            @test incremental == eager
            t = Arrow.Table(incremental)
            @test t.a == [1, 2, 3, 4]
            @test t.b == ["x", "y", "z", "w"]
        end
    end

    @testset "path sink, function form, and open" begin
        path = joinpath(mktempdir(), "w.arrow")
        Arrow.Writer(path; compress=:lz4) do w
            Arrow.write(w, t1)
            Arrow.write(w, t2)
        end
        @test Arrow.Table(path).a == [1, 2, 3, 4]
        w = open(Arrow.Writer, joinpath(mktempdir(), "w2.arrow"); file=false)
        @test w isa Arrow.Writer
        Arrow.write(w, t1)
        close(w)
        @test isopen(w) == false
    end

    @testset "Stream sees one partition per write" begin
        io = IOBuffer()
        w = Arrow.Writer(io; file=false)
        Arrow.write(w, t1)
        Arrow.write(w, t2)
        close(w)
        parts = collect(Arrow.Stream(take!(io)))
        @test length(parts) == 2
        @test parts[2].a == [3, 4]
    end

    @testset "a zero-batch Stream keeps its schema when rewritten" begin
        io = IOBuffer()
        Arrow.Writer(io; file=false) do w
            Arrow.write(w, (; a=Int64[], b=Union{Missing,String}[]))
        end
        bytes = take!(io)
        # Drop the one empty record batch: schema message, then end-of-stream.
        msgs = Arrow.framemessages(Arrow.ArrowCore.heapregion(bytes))
        schemaend = msgs[1].body.offset + msgs[1].body.len
        nobatches = vcat(bytes[1:schemaend], bytes[(end - 7):end])
        @test isempty(collect(Arrow.Stream(nobatches)))

        for file in (true, false)
            out = IOBuffer()
            Arrow.write(
                out,
                Arrow.Stream(nobatches);
                file=file,
                colmetadata=Dict(:a => ["k" => "v"]),
            )
            t = Arrow.Table(take!(out))
            @test Tables.columnnames(t) == [:a, :b]
            @test eltype(t.b) == Union{Missing,Arrow.DataStrings.DataString}
            @test DataAPI.colmetadata(t, :a, "k") == "v"
        end

        out = IOBuffer()
        Arrow.Writer(out; file=false) do w
            Arrow.write(w, Arrow.Stream(nobatches))
            Arrow.write(w, t1)
            Arrow.write(w, Arrow.Stream(nobatches))
        end
        @test Arrow.Table(take!(out)).a == [1, 2]

        path = joinpath(mktempdir(), "s.arrow")
        Arrow.write(path, t1; file=false)
        Arrow.append(path, Arrow.Stream(nobatches))
        @test Arrow.Table(path).a == [1, 2]

        @test_throws ArgumentError Arrow.write(IOBuffer(), Tables.partitioner(NamedTuple[]))

        # The Writer interns the schema's names under the facade's bounds.
        longsch = Arrow.ArrowCore.Schema([
            Arrow.ArrowCore.Field("x"^5000, Arrow.ArrowCore.IntType(64, true)),
        ])
        longbytes = Arrow.writestream(longsch, Arrow.ArrowCore.RecordBatch[])
        @test_throws Arrow.ValidationError Arrow.Writer(IOBuffer(); file=false) do w
            Arrow.write(w, Arrow.Stream(longbytes))
        end
    end

    @testset "writer metadata and colmetadata" begin
        io = IOBuffer()
        w = Arrow.Writer(io; metadata=("k" => "v",), colmetadata=Dict(:a => ("c" => "d",)))
        Arrow.write(w, t1)
        close(w)
        t = Arrow.Table(take!(io))
        @test Arrow.getmetadata(t) == Dict("k" => "v")
        @test collect(Arrow.DataAPI.colmetadatakeys(t, :a)) == ["c"]
    end

    @testset "the first write fixes the schema" begin
        io = IOBuffer()
        w = Arrow.Writer(io)
        Arrow.write(w, t1)
        err = @test_throws ArgumentError Arrow.write(w, (; a=[1], c=["q"]))
        @test occursin("do not match", err.value.msg)
        # Lossy type drift is refused, naming the column and both types.
        err = @test_throws ArgumentError Arrow.write(w, (; a=[1.5], b=["q"]))
        @test occursin("column a", err.value.msg)
        @test occursin("double", err.value.msg) && occursin("int64", err.value.msg)
        # Every field is nullable, so later missing values conform; the
        # writer stays usable after a refused write.
        Arrow.write(w, (; a=[missing, 1], b=["q", missing]))
        Arrow.write(w, t2)
        close(w)
        t = Arrow.Table(take!(io))
        @test isequal(t.a, [1, 2, missing, 1, 3, 4])
        @test isequal(t.b, ["x", "y", "q", missing, "z", "w"])
        # nullable=false declares the first table's nullability instead.
        w = Arrow.Writer(IOBuffer(); nullable=false)
        Arrow.write(w, t1)
        err = @test_throws ArgumentError Arrow.write(w, (; a=[missing, 1], b=["q", "r"]))
        @test occursin("not nullable", err.value.msg)
        close(w)
    end

    @testset "later tables widen losslessly" begin
        for file in (true, false)
            io = IOBuffer()
            Arrow.Writer(io; file) do w
                Arrow.write(w, (; i=Int64[1], f=[1.5], g=[0.5], s=["a"], u=[true]))
                Arrow.write(
                    w,
                    (; i=Int32[2], f=Float32[2.5], g=Int16[3], s=[missing], u=[false]),
                )
                Arrow.write(
                    w,
                    (; i=[missing], f=[missing], g=[missing], s=[missing], u=[missing]),
                )
            end
            t = Arrow.Table(take!(io))
            @test isequal(collect(t.i), [1, 2, missing])
            @test isequal(collect(t.f), [1.5, 2.5, missing])
            @test isequal(collect(t.g), [0.5, 3.0, missing])
            @test isequal(collect(t.s), ["a", missing, missing])
            @test isequal(collect(t.u), [true, false, missing])
            @test eltype(t.i) == Union{Missing,Int64}
        end
        # Narrowing (Int64 into Int32) is refused.
        w = Arrow.Writer(IOBuffer())
        Arrow.write(w, (; i=Int32[1]))
        err = @test_throws ArgumentError Arrow.write(w, (; i=Int64[2]))
        @test occursin("column i", err.value.msg)
        close(w)
    end

    @testset "a zero-row typed first write pins the schema" begin
        io = IOBuffer()
        w = Arrow.Writer(io; file=false)
        Arrow.write(w, (; a=Union{Missing,Int64}[], b=String[]))
        Arrow.write(w, (; a=[missing, 2], b=["x", "y"]))
        close(w)
        t = Arrow.Table(take!(io))
        @test eltype(t.a) == Union{Missing,Int64}
        @test isequal(t.a, [missing, 2])
    end

    @testset "later tables take the first table's Julia value types" begin
        # Later tables are built like later partitions of one eager write, so
        # writer values the retained public domain does not use still conform.
        cols = (;
            dt=[DateTime(2026), DateTime(2027)],
            s=[SubString("ab", 1, 1), SubString("ab", 2, 2)],
            nt=[(a=1, b="x"), (a=2, b="y")],
            tup=[(1, 2), (3, 4)],
            d=[Dict("k" => 1), Dict("k" => 2)],
        )
        for file in (true, false)
            io = IOBuffer()
            Arrow.Writer(io; file=file) do w
                Arrow.write(w, cols)
                return Arrow.write(w, cols)
            end
            @test take!(io) ==
                  Arrow._writebytes(Tables.partitioner([cols, cols]); file=file)
        end
        path = joinpath(mktempdir(), "values.arrow")
        Arrow.write(path, cols; file=false)
        Arrow.append(path, cols)
        t = Arrow.Table(path)
        @test t.dt == repeat(cols.dt, 2)
        @test t.s == ["a", "b", "a", "b"]
        # A non-conforming later table names the difference.
        io = IOBuffer()
        w = Arrow.Writer(io)
        Arrow.write(w, (; nt=[(a=1, b="x")]))
        err = @test_throws ArgumentError Arrow.write(w, (; nt=[(b="x", a=1)]))
        @test occursin("does not conform", err.value.msg)
        close(w)
    end

    @testset "append DateTime values to an Arrow 2.x labelled timestamp" begin
        # Arrow 2.x labelled every DateTime column JuliaLang.DateTime; fresh
        # DateTime values lower exactly into the retained descriptor.
        ms = AC.TimestampType(AC.MILLISECOND, nothing)
        meta = [
            "ARROW:extension:name" => "JuliaLang.DateTime",
            "ARROW:extension:metadata" => "",
        ]
        f = AC.Field("dt", ms; nullable=true, metadata=meta)
        d = AC.ArrayData(ms, 1, [AC.BufferSlice(), AC._databuffer(Int64[0])]; nullcount=0)
        sch = AC.Schema([f])
        path = joinpath(mktempdir(), "dt.arrow")
        write(path, Arrow.writestream(sch, [AC.RecordBatch(sch, [d])]))
        Arrow.append(path, (; dt=[DateTime(2026, 1, 2, 3)]))
        @test Arrow.Table(path).dt == [DateTime(1970), DateTime(2026, 1, 2, 3)]
    end

    @testset "empty partitions keep dictionary levels and order" begin
        levels = ["c", "b", "unused"]
        ordered(values, pool=levels) =
            CategoricalArrays.categorical(values; levels=pool, ordered=true)
        for file in (true, false)
            src = (id=[1, 2], c=ordered(["b", missing]))
            data = Arrow._writebytes(src; file)
            filtered = Arrow.Table(data; select=:c, filter=Arrow.col(:id) > 2)
            for empty in ((c=ordered(String[]),), filtered)
                bytes = Arrow._writebytes(empty; file)
                @test Tables.rowcount(only(Arrow.Stream(bytes))) == 0
                back = Arrow.Table(bytes)
                @test isempty(back.c)
                @test DataAPI.levels(back.c) == levels
                @test CategoricalArrays.isordered(back.c)
            end
            # Without categories there is only a schema.
            plain = Arrow._writebytes((c=Arrow.DictEncode(String[]),); file)
            @test isempty(collect(Arrow.Stream(plain)))
            # New levels can arrive before or after the last row. Repeating
            # an existing pool does not add another empty batch.
            initial = (c=ordered(String[], ["c", "b"]),)
            extra = (c=ordered(String[]),)
            parts = (initial, (c=ordered(["b"], ["c", "b"]),), extra, extra)
            bytes, errors = writetables(parts; file)
            @test all(isnothing, errors)
            @test [Tables.rowcount(b) for b in Arrow.Stream(bytes)] == [0, 1, 0]
            @test Arrow.Table(bytes).c == ["b"]
            @test DataAPI.levels(Arrow.Table(bytes).c) == levels
        end

        # An empty batch with a replacement pool must not relabel earlier rows.
        parts = ((c=ordered(["x"], ["x"]),), (c=ordered(String[]),))
        bytes, errors = writetables(parts; file=false, dictreplacement=true)
        @test all(isnothing, errors)
        @test Arrow.Table(bytes).c == ["x"]
        @test DataAPI.levels(last(collect(Arrow.Stream(bytes))).c) == levels
    end

    @testset "dictionaries grow across tables in both formats" begin
        for file in (true, false),
            dictdeltas in (false, true),
            mk in (Arrow.DictEncode, PooledArray)

            io = IOBuffer()
            Arrow.Writer(io; file, dictdeltas) do w
                Arrow.write(w, (; d=mk(["a", "b", "a"])))
                Arrow.write(w, (; d=mk(["c", "c", "b"])))   # adds "c"
                Arrow.write(w, (; d=mk(["b", "a"])))        # nothing new
            end
            bytes = take!(io)
            @test Arrow.Table(bytes).d == ["a", "b", "a", "c", "c", "b", "b", "a"]
            batches = [(isdelta, n) for (_, isdelta, n) in dictbatches(bytes)]
            if dictdeltas || !file
                # A base dictionary, then a delta holding only the new category.
                @test batches == [(false, 2), (true, 1)]
            else
                # One complete dictionary, after the record batches using it.
                @test batches == [(false, 3)]
                @test batchkinds(bytes) == [:record, :record, :record, :dictionary]
            end
            # A growing pool is indexed with Int32, as pyarrow writes.
            f = only(
                Arrow.readfile(
                    take!(Arrow.write(IOBuffer(), Arrow.Table(bytes); file=true)),
                ).schema.fields,
            )
            @test (f.type::AC.DictionaryType).indextype == AC.IntType(32, true)
        end
        # dictreplacement=true replaces each table's pool instead (stream only).
        io = IOBuffer()
        w = Arrow.Writer(io; file=false, dictreplacement=true)
        Arrow.write(w, (; d=Arrow.DictEncode(["a", "b", "a"])))
        Arrow.write(w, (; d=Arrow.DictEncode(["c", "c", "b"])))
        close(w)
        bytes = take!(io)
        @test Arrow.Table(bytes).d == ["a", "b", "a", "c", "c", "b"]
        @test [(isdelta, n) for (_, isdelta, n) in dictbatches(bytes)] == [(false, 2), (false, 2)]
        # The file format has no replacement to declare.
        @test_throws ArgumentError Arrow.Writer(IOBuffer(); file=true, dictreplacement=true)
    end

    @testset "dictionaries with large offsets or views grow" begin
        # The later table lists its new category first, so its own pool is
        # not the written one extended.
        for values in (["c0", "c1"], Vector{UInt8}.(["c0", "c1"])), file in (false, true)
            for dictdeltas in (false, true)
                tables = [
                    (d=Arrow.DictEncode(values[1:1]),),
                    (d=Arrow.DictEncode(values[[2, 1]]),),
                ]
                bytes, errs = writetables(tables; largelists=true, file, dictdeltas)
                @test all(isnothing, errs)
                @test Arrow.Table(bytes).d == values[[1, 2, 1]]
            end
        end
        # An append grows a stream another writer's options laid out.
        for kwargs in ((largelists=true,), (stringview=true,))
            path = joinpath(mktempdir(), "d.arrow")
            Arrow.Writer(
                w -> Arrow.write(w, (d=Arrow.DictEncode(["a"]),)),
                path;
                file=false,
                kwargs...,
            )
            Arrow.append(path, (d=Arrow.DictEncode(["b", "a"]),))
            @test Arrow.Table(path).d == ["a", "b", "a"]
        end
    end

    @testset "a growing dictionary costs each table its new categories" begin
        # Work per table is proportional to the categories it adds, not to the
        # pool written so far: 2,000 tables cost twice what 1,000 do.
        growdictionary(10)
        @test growthallocations(2_000) < 2.5 * growthallocations(1_000)
        @test length(dictbatches(growdictionary(2_000))) == 2_000
        t = Arrow.Table(growdictionary(100))
        @test t.s == ["c$(t)_$i" for t = 1:100 for i = 1:20]
    end

    @testset "a dictionary column's later batches map their codes without per-row allocation" begin
        t = (; d=Arrow.DictEncode([string("c", i % 32) for i = 1:1_000_000]))
        batchedallocations(t, 500_000)
        batchedallocations(t, 1_000_000)
        # The second batch's 500,000 codes map into the first batch's pool. The
        # least of three: allocations on other threads only add to a reading.
        extra = minimum(
            batchedallocations(t, 500_000) - batchedallocations(t, 1_000_000) for _ = 1:3
        )
        @test extra < 8 * 500_000
        @test Arrow.Table(take!(Arrow.write(IOBuffer(), t; batchsize=500_000))).d ==
              t.d.data
    end

    @testset "one-shot dictionaries use the narrowest index type" begin
        indextype(t) = (
            only(
                Arrow.readfile(take!(Arrow.write(IOBuffer(), t; file=true))).schema.fields,
            ).type::AC.DictionaryType
        ).indextype
        @test indextype((; d=Arrow.DictEncode(["a", "b"]))) == AC.IntType(8, true)
        @test indextype((; d=PooledArray(string.(1:200)))) == AC.IntType(16, true)
        @test indextype((; d=PooledArray(string.(1:40_000)))) == AC.IntType(32, true)
        # An ordered CategoricalArray writes an ordered dictionary.
        for ordered in (true, false)
            c = CategoricalArrays.categorical(
                ["lo", "hi", "lo"];
                ordered,
                levels=["lo", "hi"],
            )
            bytes = take!(Arrow.write(IOBuffer(), (; c=c); file=true))
            t = only(Arrow.readfile(bytes).schema.fields).type::AC.DictionaryType
            @test t.ordered == ordered
            @test Arrow.Table(bytes).c == ["lo", "hi", "lo"]
        end
    end

    @testset "a function-form writer whose function throws keeps the path" begin
        dir = mktempdir()
        path = joinpath(dir, "keep.arrow")
        Arrow.write(path, t1)
        before = read(path)
        # The first table is refused (columns of different lengths).
        @test_throws ArgumentError Arrow.Writer(
            w -> Arrow.write(w, (a=[1], b=[1, 2])),
            path,
        )
        @test read(path) == before
        @test_throws ErrorException open(w -> error("no table"), Arrow.Writer, path)
        @test read(path) == before
        # After a table too: a later partition is refused, or the function fails.
        refusedpart(w) = Arrow.write(w, Tables.partitioner([(a=[10],), (a=["x"],)]))
        @test_throws ArgumentError Arrow.Writer(refusedpart, path)
        @test read(path) == before
        failslater(w) = (Arrow.write(w, t1); error("after a table"))
        @test_throws ErrorException open(failslater, Arrow.Writer, path)
        @test read(path) == before
        @test_throws ErrorException Arrow.Writer(failslater, joinpath(dir, "new.arrow"))
        @test readdir(dir) == ["keep.arrow"]
        # An IO gets nothing before a table, and its tables ended after one.
        io = IOBuffer()
        @test_throws ErrorException Arrow.Writer(w -> error("no table"), io)
        @test isempty(take!(io))
        @test_throws ErrorException Arrow.Writer(failslater, io; file=false)
        @test Arrow.Table(take!(io)).b == t1.b
        # A writer closed without a table writes an output with no columns.
        close(Arrow.Writer(path))
        @test isempty(Tables.columnnames(Arrow.Table(read(path))))
    end

    @testset "close is idempotent; a closed writer refuses writes" begin
        io = IOBuffer()
        w = Arrow.Writer(io)
        Arrow.write(w, t1)
        close(w)
        close(w)
        err = @test_throws ArgumentError Arrow.write(w, t2)
        @test occursin("closed", err.value.msg)
        # Closing a writer that never wrote does not throw (finally-friendly)
        # and writes a valid output with no columns.
        io2 = IOBuffer()
        close(Arrow.Writer(io2))
        none = Arrow.Table(take!(io2))
        @test isempty(Tables.columnnames(none)) && Tables.rowcount(none) == 0
    end

    @testset "close finalizes what was published" begin
        # A refused write publishes nothing; close still emits a valid
        # file containing every accepted batch.
        io = IOBuffer()
        w = Arrow.Writer(io; file=true)
        Arrow.write(w, t1)
        @test_throws Exception Arrow.write(w, (; a=[1.5], b=["q"]))
        close(w)
        t = Arrow.Table(take!(io))
        @test t.a == [1, 2]
    end

    @testset "compressed batches on several tasks publish before each write returns" begin
        big = (; a=collect(1:50_000), b=[string(k) for k = 1:50_000])
        # The second partition is refused; the first's batch still publishes.
        bad = Tables.partitioner([(; a=[1, 2], b=["p", "q"]), (; a=[1.5], b=["x"])])
        for compress in (:lz4, :zstd), file in (true, false)
            sizes = map((1, 4)) do ntasks
                io = IOBuffer()
                w = Arrow.Writer(io; file, compress, ntasks, batchsize=7000)
                Arrow.write(w, big)
                afterbig = io.size
                @test_throws ArgumentError Arrow.write(w, bad)
                afterbad = io.size
                close(w)
                bytes = take!(io)
                t = Arrow.Table(bytes)
                @test t.a == [big.a; 1; 2] && t.b == [big.b; "p"; "q"]
                (afterbig, afterbad, bytes)
            end
            @test sizes[1] == sizes[2]
        end
    end

    @testset "append to a stream path and io" begin
        path = joinpath(mktempdir(), "s.arrow")
        Arrow.write(path, t1; file=false)
        @test Arrow.append(path, t2) == path
        t = Arrow.Table(path)
        @test t.a == [1, 2, 3, 4]
        @test t.b == ["x", "y", "z", "w"]
        Arrow.append(path, (; a=Int64[5], b=["v"]))
        @test Arrow.Table(path).a == [1, 2, 3, 4, 5]
        # The one-table write fixed `a` non-nullable; the refusal says so.
        err = @test_throws ArgumentError Arrow.append(path, (; a=[missing], b=["v"]))
        @test occursin("not nullable", err.value.msg)
        @test occursin("Arrow.Writer", err.value.msg)

        io = IOBuffer()
        Arrow.write(io, t1; file=false)
        Arrow.append(io, t2)
        @test Arrow.Table(take!(io)).a == [1, 2, 3, 4]

        # Appending to nothing starts a stream; the one-argument form curries.
        fresh = joinpath(mktempdir(), "new.arrows")
        @test (t1 |> Arrow.append(fresh)) == fresh
        @test Arrow.append(fresh, t2) == fresh
        @test Arrow.Table(fresh).a == [1, 2, 3, 4]
        @test read(fresh, 6) != b"ARROW1"
        io = IOBuffer()
        Arrow.append(io, t1)
        Arrow.append(io, t2)
        @test Arrow.Table(take!(io)).b == ["x", "y", "z", "w"]
    end

    @testset "append unmaps the file before it returns" begin
        path = joinpath(mktempdir(), "s.arrow")
        Arrow.write(path, t1; file=false)
        # Windows refuses to delete or replace a mapped file, so a mapping left
        # for the GC to release would fail these until a collection ran.
        enabled = GC.enable(false)
        try
            Arrow.append(path, t2)
            Sys.islinux() && @test !any(contains(path), eachline("/proc/self/maps"))
            Arrow.write(path, t1; file=false)
            Arrow.append(path, t2)
            rm(path)
        finally
            GC.enable(enabled)
        end
        @test !isfile(path)
    end

    @testset "append reads the stream's metadata and dictionaries, not its batches" begin
        path = tempname()
        parts = Tables.partitioner([
            (x=fill(Float64(p), 500_000), d=Arrow.DictEncode(fill("a", 500_000))) for
            p = 1:4
        ])
        Arrow.write(path, parts; file=false)
        Arrow.append(path, (x=[5.0], d=["b"]))
        @test appendallocations(path, (x=[6.0], d=["a"])) < filesize(path) ÷ 16
        t = Arrow.Table(path)
        @test t.x[(end - 1):end] == [5.0, 6.0]
        @test t.d[(end - 2):end] == ["a", "b", "a"]
        rm(path)
    end

    @testset "append to a stream without an end-of-stream marker" begin
        # The reader accepts a stream that ends right after its last message;
        # appending must keep that message intact.
        io = IOBuffer()
        Arrow.write(io, t1; file=false)
        noeos = take!(io)[1:(end - 8)]
        @test Arrow.Table(noeos).a == [1, 2]
        path = joinpath(mktempdir(), "noeos.arrow")
        write(path, noeos)
        Arrow.append(path, t2)
        @test Arrow.Table(path).a == [1, 2, 3, 4]
        Arrow.append(path, t2)
        @test Arrow.Table(path).b == ["x", "y", "z", "w", "z", "w"]

        io = IOBuffer()
        write(io, noeos)
        Arrow.append(io, t2)
        @test Arrow.Table(take!(io)).b == ["x", "y", "z", "w"]
    end

    @testset "append with dictionary columns" begin
        # New categories extend the stream's dictionary, written again whole
        # as a delta batch; existing ones reuse it.
        for dictdeltas in (false, true)
            path = joinpath(mktempdir(), "d.arrow")
            Arrow.write(path, (; d=Arrow.DictEncode(["a", "b", "a"])); file=false)
            Arrow.append(path, (; d=Arrow.DictEncode(["a", "b", "b"])); dictdeltas)
            @test Arrow.Table(path).d == ["a", "b", "a", "a", "b", "b"]
            Arrow.append(path, (; d=Arrow.DictEncode(["z", "z", "q"])); dictdeltas)
            @test Arrow.Table(path).d == ["a", "b", "a", "a", "b", "b", "z", "z", "q"]
            @test [(isdelta, n) for (_, isdelta, n) in dictbatches(read(path))] == [(false, 2), (true, 2)]
        end

        # A Writer stream that opted into replacement replaces on append.
        rpath = joinpath(mktempdir(), "r.arrow")
        Arrow.Writer(rpath; file=false, dictreplacement=true) do w
            Arrow.write(w, (; d=Arrow.DictEncode(["a", "b", "a"])))
        end
        Arrow.append(rpath, (; d=Arrow.DictEncode(["b", "a"])))
        Arrow.append(rpath, (; d=Arrow.DictEncode(["z", "z", "q"])))
        @test Arrow.Table(rpath).d == ["a", "b", "a", "b", "a", "z", "z", "q"]
    end

    @testset "append refusals" begin
        path = joinpath(mktempdir(), "f.arrow")
        Arrow.write(path, t1; file=true)
        err = @test_throws ArgumentError Arrow.append(path, t2)
        @test occursin("file format", err.value.msg)

        spath = joinpath(mktempdir(), "s.arrow")
        Arrow.write(spath, t1; file=false)
        err = @test_throws ArgumentError Arrow.append(spath, (; wrong=[1]))
        @test occursin("do not match", err.value.msg)
        # A corrupt schema message refuses instead of gaining valid-looking bytes.
        bytes = read(spath)
        bytes[9] ⊻= 0x40
        write(spath, bytes)
        @test_throws Exception Arrow.append(spath, t2)
    end

    @testset "missing values go where a union keeps its nulls" begin
        dir = mktempdir()
        # No child keeps a null, so missing values are refused, not written as values.
        path = unionstream(joinpath(dir, "u.arrow"), (false, false))
        err = @test_throws ArgumentError Arrow.append(path, (u=[missing, missing],))
        @test occursin("no child of the schema's union holds a null", err.value.msg)
        @test isequal(collect(Arrow.Table(path).u), [1, "a"])
        # Only the second child keeps nulls, under a struct with a null row.
        path = unionstream(joinpath(dir, "t.arrow"), (false, true); nested=true)
        T = NamedTuple{(:u,),Tuple{Union{Missing,Int64}}}
        Arrow.append(path, (t=Union{Missing,T}[(u=missing,), missing, (u=5,)],))
        rows = Arrow.Table(path).t
        @test isequal(
            [ismissing(r) ? missing : r.u for r in rows],
            [1, "a", missing, missing, 5],
        )
    end

    @testset "a labelled Null child holds a value, not a missing value" begin
        # An unlabelled union keeps later missing values in a nullable child;
        # its `JuliaLang.Nothing` child holds `nothing`.
        U = Union{Missing,Nothing,Int,String}
        tables =
            [(x=Union{Nothing,Int,String}[nothing, 1],), (x=U[missing, 2],), (x=[missing],)]
        bytes, errs = writetables(tables)
        @test all(isnothing, errs)
        @test isequal(collect(Arrow.Table(bytes).x), U[nothing, 1, missing, 2, missing])
        # Without a nullable child, they are refused.
        bytes, errs = writetables(tables; nullable=false)
        @test errs[1] === nothing && all(e -> refused(e, :x), errs[2:3])
        @test isequal(collect(Arrow.Table(bytes).x), [nothing, 1])
        path = joinpath(mktempdir(), "u.arrows")
        Arrow.write(path, tables[1]; file=false)
        @test refused((@test_throws ArgumentError Arrow.append(path, tables[2])).value, :x)
        @test isequal(collect(Arrow.Table(path).x), [nothing, 1])
        # A `Union{Nothing,Int}` column's nulls are its `nothing`s, so it takes no
        # missing values, unless its first table declares them.
        tables[1] = (x=Union{Nothing,Int}[nothing, 1],)
        tables[2] = (x=Union{Missing,Nothing,Int}[missing, 2],)
        bytes, errs = writetables(tables)
        @test errs[1] === nothing && all(e -> refused(e, :x), errs[2:3])
        @test isequal(collect(Arrow.Table(bytes).x), [nothing, 1])
        tables[1] = (x=Union{Missing,Nothing,Int}[nothing, 1],)
        bytes, errs = writetables(tables)
        @test all(isnothing, errs)
        @test isequal(collect(Arrow.Table(bytes).x), [nothing, 1, missing, 2, missing])
        # Every child of a labelled union holds a value: a later missing value
        # needs the Null child a first table with missing values declares.
        for values in
            ([MaybeLabel(nothing), MaybeLabel("a")], [EitherLabel(1), EitherLabel("a")])
            T = Union{Missing,eltype(values)}
            bytes, errs = writetables([(x=values,), (x=T[values[2], missing],)])
            @test refused(errs[2], :x)
            @test isequal(collect(Arrow.Table(bytes).x), values)
            bytes, errs = writetables([(x=T[values...],), (x=T[values[2], missing],)])
            @test isequal(collect(Arrow.Table(bytes).x), T[values; values[2]; missing])
        end
        # A column of `nothing` writes Null labelled `JuliaLang.Nothing`.
        bytes, errs = writetables([(x=[nothing, nothing],), (x=[missing],)])
        @test refused(errs[2], :x)
        # A labelled union under a null struct row holds a stand-in there.
        S = Union{Missing,NamedTuple{(:a,),Tuple{EitherLabel}}}
        bytes, errs = writetables([
            (x=S[(a=EitherLabel(1),)],),
            (x=S[missing, (a=EitherLabel("x"),)],),
        ])
        @test all(isnothing, errs)
        @test isequal(
            fielda.(Arrow.Table(bytes).x),
            [EitherLabel(1), missing, EitherLabel("x")],
        )
    end

    @testset "`nothing` is written as a value, never as a missing value" begin
        # A union's `JuliaLang.Nothing` child keeps a later table's `nothing`s,
        # also in a table of nothing else.
        U = Union{Missing,Nothing,Int}
        for (tables, values) in (
            (
                [(x=Union{Nothing,Int}[nothing, 1],), (x=[nothing, nothing],)],
                U[nothing, 1, nothing, nothing],
            ),
            (
                [(x=U[missing, nothing, 1],), (x=[nothing],)],
                U[missing, nothing, 1, nothing],
            ),
            (
                [(x=[Union{Nothing,Int}[nothing, 1]],), (x=[[nothing]],)],
                [U[nothing, 1], U[nothing]],
            ),
        )
            bytes, errs = writetables(tables)
            @test all(isnothing, errs)
            @test isequal(collect(Arrow.Table(bytes).x), values)
        end
        # A field without such a child has no place for `nothing`.
        for (t1, t2) in (
            ((x=[1],), (x=Union{Nothing,Int}[nothing, 2],)),
            ((x=[1],), (x=[nothing],)),
            ((x=[missing],), (x=[nothing],)),
            ((x=[missing],), (x=[UnitLabel()],)),
            ((x=[missing],), (x=Any[nothing, UnitLabel()],)),
            ((x=["a"],), (x=Union{Nothing,Symbol}[nothing, :b],)),
            ((x=[(u=1,)],), (x=[(u=nothing,), (u=2,)],)),
            ((x=[[1]],), (x=[Union{Nothing,Int}[nothing, 2]],)),
        )
            bytes, errs = writetables([t1, t2])
            @test errs[1] === nothing && refused(errs[2], :x)
            @test isequal(collect(Arrow.Table(bytes).x), t1.x)
        end
        # Under its own label, a value stored as Nothing reads back.
        @test collect(Arrow.Table(Arrow.tobuffer((x=[UnitLabel()],))).x) == [UnitLabel()]
        path = joinpath(mktempdir(), "x.arrows")
        Arrow.write(path, (x=Union{Missing,Int}[1, missing],); file=false)
        err =
            @test_throws ArgumentError Arrow.append(path, (x=Union{Nothing,Int}[nothing],))
        @test refused(err.value, :x)
        Arrow.Writer(
            w -> Arrow.write(w, (x=Union{Nothing,Int}[nothing, 1],)),
            path;
            file=false,
        )
        Arrow.append(path, (x=[nothing],))
        @test isequal(collect(Arrow.Table(path).x), [nothing, 1, nothing])
    end

    @testset "a union child with only missing values in a table holds nulls" begin
        U = Union{Missing,Int,String}
        tables = [(u=Union{Int,String}[1, "a"],), (u=U["b", missing],), (u=U[missing],)]
        bytes, errs = writetables(tables)
        @test all(isnothing, errs)
        @test isequal(collect(Arrow.Table(bytes).u), U[1, "a", "b", missing, missing])
        path = joinpath(mktempdir(), "u.arrows")
        Arrow.Writer(w -> Arrow.write(w, tables[1]), path; file=false)
        Arrow.append(path, tables[2])
        @test isequal(collect(Arrow.Table(path).u), U[1, "a", "b", missing])
        # A struct with a union field, then a table with a null row.
        S = Union{Missing,NamedTuple{(:a,),Tuple{Union{Int,String}}}}
        bytes, errs = writetables([(s=S[(a=1,)],), (s=S[missing, (a="x",)],)])
        @test all(isnothing, errs)
        @test isequal(fielda.(Arrow.Table(bytes).s), [1, missing, "x"])
    end

    @testset "refusals name the column's type and advise only what would help" begin
        # A Writer's columns are already nullable: no advice to start one.
        _, errs = writetables([(t=[Date(2020, 1, 1)],), (t=[DateTime(2020)],)])
        msg = errs[2].msg
        @test occursin("DateTime values", msg)
        @test occursin("date32 (reads as", msg)
        @test !occursin("Arrow.Writer(path", msg)
        _, errs = writetables([(a=[1],), (a=[missing],)]; nullable=false)
        @test occursin("created with nullable=false", errs[2].msg)
        @test !occursin("one-table", errs[2].msg)
        # A column of `nothing` is not missing values, and declaring the field
        # nullable would not help it.
        for nullable in (true, false)
            _, errs = writetables([(a=[1],), (a=[nothing],)]; nullable)
            @test occursin("null labelled JuliaLang.Nothing", errs[2].msg)
            @test !occursin("created with nullable=false", errs[2].msg)
        end
        # An append to a one-table stream: a nullable Writer would have taken
        # the missing values, but not another type or a labelled union's.
        path = joinpath(mktempdir(), "s.arrow")
        Arrow.write(path, (a=[1], u=[MaybeLabel("x")]); file=false)
        hint = "start the stream with Arrow.Writer(path; file=false)"
        err = @test_throws ArgumentError Arrow.append(
            path,
            (a=[missing], u=[MaybeLabel("y")]),
        )
        @test occursin(hint, err.value.msg)
        err = @test_throws ArgumentError Arrow.append(path, (a=["x"], u=[MaybeLabel("y")]))
        @test !occursin(hint, err.value.msg)
        U = Union{Missing,MaybeLabel}
        err = @test_throws ArgumentError Arrow.append(path, (a=[2], u=U[missing]))
        @test occursin("no child of the schema's union holds a null", err.value.msg)
        @test !occursin(hint, err.value.msg)
    end

    @testset "append to an Arrow 2.x stream" begin
        fixture = read(joinpath(@__DIR__, "fixtures2x", "mixed-two-partitions.arrowbytes"))
        path = joinpath(mktempdir(), "mixed.arrow")
        write(path, fixture)
        before = Arrow.Table(read(path))
        tail = (;
            ints=Int64[6, 7],
            floats=[6.5, missing],
            bools=[false, true],
            strs=["tail", missing],
            lists=[[7, 8], missing],
            structs=[
                Pair{String,Any}["a" => 6, "b" => "u"],
                Pair{String,Any}["a" => 7, "b" => "t"],
            ],
            dict=Arrow.DictEncode(["lo", "mid"]),
        )
        # The 2.x pool carries a null slot (2.x encoded missing as a pool
        # entry); the new category extends it with a delta dictionary batch.
        Arrow.append(path, tail)
        t = Arrow.Table(path)
        # The 2.x fixture holds the five-row table twice (two partitions).
        @test t.ints == [1, 2, 3, 4, 5, 1, 2, 3, 4, 5, 6, 7]
        @test t.strs[11] == "tail"
        @test isequal(t.dict, [before.dict..., "lo", "mid"])
        @test t.structs[end] == (a=7, b="t")
    end
end

end # module IncrementalWriterTests
