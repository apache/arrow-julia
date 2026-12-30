# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# `Union{Nothing,T}` columns: nullable `T` columns labelled so that their nulls
# read as `nothing`.

using Test, Arrow, DataAPI, Dates, Tables, UUIDs, PooledArrays, Base64, ArrowTypes
import CategoricalArrays

struct NothingRow
    a::Int
    b::Union{Nothing,String}
end
# Stored as Null, and as a union with `nothing` for a member.
struct NothingMark end
ArrowTypes.ArrowType(::Type{NothingMark}) = Nothing
ArrowTypes.toarrow(::NothingMark) = nothing
ArrowTypes.arrowname(::Type{NothingMark}) = Symbol("ArrowTests.NothingMark")
ArrowTypes.JuliaType(::Val{Symbol("ArrowTests.NothingMark")}) = NothingMark
ArrowTypes.fromarrow(::Type{NothingMark}, ::Any) = NothingMark()
struct NothingBox
    x::Union{Nothing,Int}
end
ArrowTypes.ArrowType(::Type{NothingBox}) = @NamedTuple{x::Union{Nothing,Int}}
ArrowTypes.toarrow(b::NothingBox) = (; x=b.x)
ArrowTypes.arrowname(::Type{NothingBox}) = Symbol("ArrowTests.NothingBox")
ArrowTypes.JuliaType(::Val{Symbol("ArrowTests.NothingBox")}) = NothingBox
ArrowTypes.fromarrow(::Type{NothingBox}, nt::NamedTuple) = NothingBox(nt.x)
ArrowTypes.fromarrow(::Type{NothingBox}, x) = NothingBox(x)

# Counts its conversions.
struct NothingCounted end
const NOTHINGCONVERSIONS = Ref(0)
ArrowTypes.ArrowType(::Type{NothingCounted}) = Int
ArrowTypes.toarrow(::NothingCounted) = (NOTHINGCONVERSIONS[] += 1)
# Its storage type comes from its values.
struct NothingFlex
    v::Vector{Int16}
end
ArrowTypes.ArrowType(::Type{NothingFlex}) = Tuple
ArrowTypes.toarrow(x::NothingFlex) = Tuple(x.v)
ArrowTypes.arrowname(::Type{NothingFlex}) = Symbol("ArrowTests.NothingFlex")
ArrowTypes.JuliaType(::Val{Symbol("ArrowTests.NothingFlex")}, S) = NothingFlex
ArrowTypes.fromarrow(::Type{NothingFlex}, x::Tuple) = NothingFlex(collect(x))

const NAC = Arrow.AC

nothingbytes(x; kw...) = (io=IOBuffer(); Arrow.write(io, x; kw...); take!(io))
nothingtable(x; kw...) = Arrow.Table(nothingbytes(x; kw...))
# Two tables, written one after the other to a stream.
function nothingtwo(a, b)
    io = IOBuffer()
    Arrow.Writer(io) do w
        Arrow.write(w, (; x=a))
        Arrow.write(w, (; x=b))
    end
    return Arrow.Table(take!(io)).x
end
nothingfield(t, i=1) = getfield(t, :schema).fields[i]
islabelled(f) =
    f.nullable && f.metadata !== nothing && ("JULIA:null" => "nothing") in f.metadata
# A row as plain vectors, to compare what a read gives with what was written.
plainrow(x) = x
plainrow(x::Union{AbstractVector,Tuple}) = Any[plainrow(y) for y in x]
plainrow(x::AbstractVector{<:Pair}) =
    sort!(Any[plainrow(k) => plainrow(v) for (k, v) in x]; by=repr)
plainrow(x::Union{AbstractDict,Arrow.MapValue}) =
    sort!(Any[plainrow(k) => plainrow(v) for (k, v) in x]; by=repr)
plainrow(x::NamedTuple) = Any[plainrow(y) for y in values(x)]
plainrow(x::NothingRow) = Any[x.a, x.b]
samerows(a, b) = isequal(map(plainrow, collect(a)), map(plainrow, collect(b)))

@testset "a nullable column with a label" begin
    id = uuid4()
    cases = (
        int=Union{Nothing,Int}[1, nothing, 3] => NAC.IntType,
        float=Union{Nothing,Float32}[1, nothing, NaN] => NAC.FloatType,
        bool=Union{Nothing,Bool}[true, nothing, false] => NAC.BoolType,
        string=Union{Nothing,String}["a", nothing, "longer than twelve bytes"] =>
            NAC.Utf8Type,
        binary=Union{Nothing,Vector{UInt8}}[[0x01], nothing, UInt8[]] => NAC.BinaryType,
        date=Union{Nothing,Date}[Date(2020), nothing, Date(2021)] => NAC.DateType,
        datetime=Union{Nothing,DateTime}[DateTime(2020), nothing, DateTime(2021)] =>
            NAC.TimestampType,
        time=Union{Nothing,Time}[Time(1), nothing, Time(2)] => NAC.TimeType,
        symbol=Union{Nothing,Symbol}[:a, nothing, :b] => NAC.Utf8Type,
        uuid=Union{Nothing,UUID}[id, nothing, id] => NAC.FixedSizeBinaryType,
        list=Union{Nothing,Vector{Int}}[[1], nothing, Int[]] => NAC.ListType,
        tuple=Union{Nothing,NTuple{2,Int}}[(1, 2), nothing, (3, 4)] =>
            NAC.FixedSizeListType,
        map=Union{Nothing,Dict{String,Int}}[Dict("a" => 1), nothing, Dict()] =>
            NAC.MapType,
        struct_=Union{Nothing,NothingRow}[
            NothingRow(1, nothing),
            nothing,
            NothingRow(2, "x"),
        ] => NAC.StructType,
        abstract=Union{Nothing,Integer}[1, nothing, 3] => NAC.IntType,
        any=Any[1, nothing, 3] => NAC.IntType,
        allnothing=Union{Nothing,Int}[nothing, nothing, nothing] => NAC.IntType,
    )
    x = map(first, cases)
    bytes = nothingbytes(x)
    t = Arrow.Table(bytes)
    again = nothingtable(t)
    # Every batch size, a rewrite, copied values, and dictionaries.
    tables = [
        t,
        again,
        first(Arrow.Stream(bytes)),
        nothingtable(x; batchsize=1),
        nothingtable(map(copy, Tables.columntable(t))),
        nothingtable(x; dictencode=[:int, :string, :symbol, :uuid, :list]),
        Arrow.Table(bytes; scan=Tables.Scan(offset=0, limit=3)),
    ]
    for (i, name) in enumerate(keys(cases))
        f = nothingfield(t, i)
        @test f.type isa last(cases[name])
        @test islabelled(f)
        @test Arrow._conformancemismatch(f, nothingfield(again, i); exact=true) === nothing
        for table in tables
            col = Tables.getcolumn(table, name)
            @test samerows(col, x[name])
            @test Nothing <: eltype(col) && !(Missing <: eltype(col))
        end
    end
    # The inner type keeps its own label beside this one.
    @test ("ARROW:extension:name" => "arrow.uuid") in nothingfield(t, 10).metadata
    # Without `nothing` in the element type there is no label.
    @test nothingfield(nothingtable((; x=[1, missing]))).metadata === nothing
    empty = nothingtable((; x=Union{Nothing,Int}[]))
    @test islabelled(nothingfield(empty)) && eltype(empty.x) === Union{Nothing,Int}
end

@testset "abstract types are inferred across batches" begin
    for encode in (identity, Arrow.DictEncode)
        for x in (Union{Nothing,Integer}[nothing, 1, 2], Union{Nothing,Integer}[1, nothing])
            t = nothingtable((; x=encode(x)); batchsize=1)
            @test islabelled(nothingfield(t))
            @test eltype(t.x) === Union{Nothing,Int} && isequal(t.x, x)
        end
        x = Union{Nothing,Real}[1, 2.5, nothing]
        t = nothingtable((; x=encode(x)); batchsize=1)
        @test !islabelled(nothingfield(t))
        @test isequal(t.x, x) && t.x[1] isa Int && t.x[2] isa Float64
    end
end

@testset "columns that keep `nothing` as a value" begin
    both = Union{Nothing,Missing,Int}[1, nothing, missing]
    @testset "$(eltype(x)) $kw" for x in Any[
            both,
            Union{Nothing,Int,String}[1, nothing, "a"],
            Union{Nothing,NothingMark}[NothingMark(), nothing],
            [nothing, nothing],
            [Dict{Union{Nothing,Int},Int}(nothing => 1, 2 => 1)],
            [Dict{Union{Nothing,Int},Int}(2 => 1)],
        ],
        kw in [(;), (; batchsize=1)]

        t = nothingtable((; x); kw...)
        @test samerows(t.x, x)
        @test !islabelled(nothingfield(t))
        @test samerows(nothingtable(t).x, x)
        @test samerows(nothingtable((; x=copy(t.x))).x, x)
    end
    t = nothingtable((; x=Arrow.DictEncode(both)))
    @test isequal(t.x, both)
    @test nothingfield(t).type isa NAC.DictionaryType
    @test nothingfield(t).type.valuetype isa NAC.UnionType
    @test isequal(nothingtable(t).x, both)
    @test isequal(
        nothingtwo(Arrow.DictEncode(both), [nothing, 3]),
        [1, nothing, missing, nothing, 3],
    )
end

@testset "nested values" begin
    S = @NamedTuple{a::Int, b::Union{Nothing,String}}
    L = Vector{Union{Nothing,Int}}
    B = Union{Nothing,NothingBox}
    @testset "$(eltype(x))" for (x, path) in Any[
        L[[1, nothing], [], [nothing]] => [1],
        Union{Missing,L}[[1, nothing], missing, [nothing]] => [1],
        Union{Nothing,Vector{Union{Nothing,Symbol}}}[[:a, nothing], nothing] => [1],
        NTuple{2,Union{Nothing,Int}}[(1, nothing), (1, 2)] => [1],
        Union{Missing,NTuple{2,Union{Nothing,Int}}}[(1, nothing), missing] => [1],
        S[(a=1, b=nothing), (a=2, b="x")] => [2],
        # A field of a null struct is no `nothing` of its own.
        Union{Missing,S}[(a=1, b=nothing), missing, (a=2, b="x")] => [2],
        Union{Nothing,S}[(a=1, b=nothing), nothing] => [2],
        Dict{String,Union{Nothing,Int}}[Dict("a" => nothing), Dict("b" => 1)] => [1, 2],
        [NothingRow(1, nothing), NothingRow(2, "x")] => [2],
        [L[[1, nothing]], L[], L[[], [nothing]]] => [1, 1],
        # Restored by an ArrowTypes.jl mapping.
        [NothingBox(1), NothingBox(nothing)] => [1],
        Union{Missing,NothingBox}[NothingBox(1), missing, NothingBox(nothing)] => [1],
        B[NothingBox(1), nothing, NothingBox(nothing)] => [1],
        [B[NothingBox(1), nothing], B[]] => [1],
    ]
        t = nothingtable((; x))
        @test samerows(t.x, x)
        f = nothingfield(t)
        for k in path
            f = f.children[k]
        end
        @test islabelled(f)
        @test samerows(nothingtable(t).x, x)
        @test samerows(nothingtable((; x); batchsize=1).x, x)
        @test samerows(nothingtable((; x=copy(t.x))).x, x)
    end
end

# The fields a column materializes under (no view): a list view, nested or not.
@testset "materialized columns" begin
    child = Arrow._withnothingnulls(NAC.Field("item", NAC.IntType(64, true); nullable=true))
    f = NAC.Field(
        "x",
        NAC.ListViewType(false);
        nullable=true,
        metadata=["JULIA:null" => "nothing"],
        children=[child],
    )
    rows = Union{Nothing,Vector{Union{Nothing,Int}}}[[1, nothing], nothing, []]
    f, d = Arrow._constructpart(f, rows)
    @test NAC.nullcount(d) == 1 && NAC.nullcount(only(d.children)) == 1
    col = Arrow._facadesinglecolumn(f, d, Arrow._ArrowTypesContext())
    @test isequal(col, rows)
    @test Nothing <: eltype(col) && !(Missing <: eltype(col))
    empty = Arrow._facadecolumn(f, Any[])
    @test isempty(empty) && Nothing <: eltype(empty)
    # Run-end encoded values, viewed or materialized (as Symbols are).
    for (T, values) in ((Int, [1, nothing, 3]), (Symbol, [:a, nothing, :b])),
        nullable in (true, false)

        runs = Union{Nothing,T}[values[1], values[2], values[2], values[3]]
        ends = NAC.Field("run_ends", NAC.IntType(32, true); nullable=false)
        child, _ = Arrow._constructpart("values", runs)
        f = NAC.Field("x", NAC.RunEndEncodedType(); nullable, children=[ends, child])
        @test Arrow._nullsarenothing(f)
        f, d = Arrow._constructpart(f, runs)
        @test f.nullable == nullable && f.children[2].nullable
        @test Arrow._nullsarenothing(f) && d.children[2].len == 3
        col =
            Arrow._viewable(f) ? Arrow._viewcolumn(f, [d], Arrow._ViewContext()) :
            Arrow._facadesinglecolumn(f, d, Arrow._ArrowTypesContext())
        @test isequal(col, runs) && eltype(col) === Union{Nothing,T}
    end
    # Rows nested deeper than typed rows go.
    deep(n) = n == 0 ? Union{Nothing,Int}[1, nothing] : [deep(n - 1)]
    x = [deep(9)]
    t = nothingtable((; x))
    @test isequal(t.x, x)
    @test isequal(nothingtable(t).x, x)
end

@testset "copies own their values" begin
    long = "a string longer than twelve bytes"
    for x in ([long, nothing], [collect(codeunits(long)), nothing])
        t = nothingtable((; x))
        pending = only(getfield(t, :columns))
        @test pending isa Arrow._PendingStrings && pending.column === nothing
        @test only(Tables.schema(t).types) === eltype(t.x)
        @test isequal(t.x, x) && t.x === t.x
    end
    for x in (Union{Nothing,String}[long, nothing], PooledArray([long, nothing]))
        bytes = nothingbytes((; x))
        t = Arrow.Table(bytes)
        keep = Tables.colcmp(==, Tables.col(:x), long)
        copies = (
            copy(t.x),
            copy(t).x,
            Arrow.read(bytes, Tables.columntable).x,
            # Filtering a dictionary column keeps its pool, which views the input.
            (x isa PooledArray ? () : (Arrow.Table(bytes; filter=keep).x,))...,
        )
        # Overwrite the input's string bytes.
        for at in findall(codeunits(long), bytes)
            bytes[at] .= UInt8('Z')
        end
        @test all(c -> c[1] == long, copies)
        @test isequal(copies[1], [long, nothing])
    end
    @test copy(nothingtable((; x=PooledArray([long, nothing]))).x) isa PooledArray
    c = copy(nothingtable((; x=Union{Nothing,Int}[1, nothing])).x)
    c[1] = 5
    @test isequal(c, [5, nothing])
end

@testset "rows of mapped types" begin
    # Restoring a Tuple row restores its nullable maps and structs.
    for x in Any[
        Tuple{Int,Union{Nothing,Dict{String,Int}}}[(1, Dict("a" => 1)), (2, nothing)],
        Tuple{Int,Union{Nothing,@NamedTuple{a::Int}}}[(1, (a=1,)), (2, nothing)],
    ]
        @test nothingtable((; x)).x == x
    end
    # The field is nullable and labelled also where the values hold no `nothing`.
    x = Union{Nothing,NothingFlex}[NothingFlex([1, 2])]
    t = nothingtable((; x))
    @test islabelled(nothingfield(t))
    @test eltype(t.x) === Union{Nothing,NothingFlex}
    @test nothingtwo(x, [nothing])[2] === nothing
    # A value converts once, at any depth.
    for depth = 1:3
        x = Union{Nothing,String,NothingCounted}[NothingCounted()]
        for _ = 2:depth
            x = Union{Nothing,String,typeof(x)}[x]
        end
        NOTHINGCONVERSIONS[] = 0
        nothingbytes((; x))
        @test NOTHINGCONVERSIONS[] == 1
    end
    # A dictionary with `nothing` as a category can route the other type
    # without first converting a sample value.
    NOTHINGCONVERSIONS[] = 0
    a = Union{Missing,Nothing,NothingCounted}[NothingCounted(), missing, nothing]
    b = Union{Nothing,NothingCounted}[nothing, NothingCounted()]
    @test isequal(nothingtwo(Arrow.DictEncode(a), b), [1, missing, nothing, nothing, 2])
    @test NOTHINGCONVERSIONS[] == 2
end

@testset "dictionaries" begin
    values = Union{Nothing,String}["b", nothing, "a", "b"]
    @testset "$name" for (name, x) in [
        "DictEncode" => Arrow.DictEncode(values),
        "PooledArray" => PooledArray(values),
        "PooledArray view" => view(PooledArray(values), 1:4),
    ]
        t = nothingtable((; x))
        f = nothingfield(t)
        @test f.type isa NAC.DictionaryType && f.type.valuetype isa NAC.Utf8Type
        @test islabelled(f)
        @test isequal(t.x, values)
        # `nothing` is a null index, not a category.
        @test isequal(collect(getfield(t, :retainedpools)[1]), ["b", "a"])
        @test isequal(nothingtable(t).x, values)
        @test isequal(nothingtable((; x); batchsize=1).x, values)
        # The column exposes its encoding, and written alone it keeps it.
        refs, pool = DataAPI.refarray(t.x), DataAPI.refpool(t.x)
        @test isequal([pool[r] for r in refs], values)
        @test DataAPI.levels(t.x) == ["b", "a"]
        for column in (t.x, copy(t.x))
            u = nothingtable((; x=column))
            @test nothingfield(u).type isa NAC.DictionaryType
            @test isequal(u.x, values)
        end
        plain = nothingtable(t; dictencode=false)
        @test nothingfield(plain).type isa NAC.Utf8Type
        @test isequal(plain.x, values)
    end
    x = Union{Nothing,UUID}[uuid4(), nothing]
    @test nothingfield(nothingtable((; x=PooledArray(x)))).type isa NAC.FixedSizeBinaryType
    # Pools without a value.
    for x in (Union{Nothing,UUID}[nothing], Union{Nothing,UUID}[])
        @test isequal(nothingtable((; x=PooledArray(x))).x, x)
        @test isequal(nothingtable((; x); dictencode=true).x, x)
    end
    for x in (Union{Nothing,Int}[nothing], Union{Nothing,Int}[])
        for y in (Arrow.DictEncode(x), PooledArray(x))
            t = nothingtable((; x=y))
            @test isequal(t.x, x)
            @test eltype(t.x) === Union{Nothing,Int}
        end
    end
    for y in (Arrow.DictEncode, PooledArray)
        x = Union{Nothing,Int,String}[nothing]
        @test isequal(nothingtable((; x=y(x))).x, x)
    end
    # Unused categories and dictionary order survive copies and row selection.
    x = view(PooledArray(["unused", "a", nothing, "b"]), 4:-1:2)
    for batchsize in (1, 3)
        bytes = nothingbytes((; x); batchsize)
        col = Arrow.Table(bytes).x
        @test !CategoricalArrays.isordered(col)
        for c in (copy(col), col[[1, 2]], col[[true, true, false]])
            @test c isa PooledArray
            @test isequal(c, x[1:length(c)])
            @test DataAPI.refpool(c) == ["unused", "a", "b", nothing]
        end
        kept = Arrow.Table(bytes; limit=2).x
        @test isequal(kept, ["b", nothing])
        @test DataAPI.levels(kept) == ["unused", "a", "b"]
        @test DataAPI.refpool(kept)[0] === nothing
        empty = Arrow.Table(bytes; limit=0).x
        @test isempty(empty) && eltype(empty) === eltype(col)
        @test DataAPI.levels(empty) == DataAPI.levels(col)
        @test DataAPI.refpool(empty)[0] === nothing
    end
end

@testset "later tables" begin
    io = IOBuffer()
    w = Arrow.Writer(io; file=false)
    Arrow.write(w, (; x=Union{Nothing,Int}[1, nothing]))
    Arrow.write(w, (; x=Union{Nothing,Int32}[nothing, 2]))
    Arrow.write(w, (; x=[3]))
    Arrow.write(w, (; x=[nothing]))
    @test_throws "the schema" Arrow.write(w, (; x=["a"]))
    @test_throws "nulls are `nothing`" Arrow.write(w, (; x=[4, missing]))
    close(w)
    @test isequal(Arrow.Table(take!(io)).x, [1, nothing, nothing, 2, 3, nothing])

    # A column of missing values does not take `nothing`, nested or not.
    for (a, b) in [
        [1, missing] => [1, nothing],
        [[1, missing]] => [[1, nothing]],
        [[1, nothing]] => [[1, missing]],
    ]
        w = Arrow.Writer(IOBuffer())
        Arrow.write(w, (; x=a))
        @test_throws ArgumentError Arrow.write(w, (; x=b))
    end
    # Nor does a dictionary of one take the other.
    @test_throws "nulls of the schema field are missing" nothingtwo(
        Arrow.DictEncode([1, missing]),
        [2, nothing],
    )
    @test_throws "nulls are `nothing`" nothingtwo(
        Arrow.DictEncode([1, nothing]),
        [2, missing],
    )
    @test isequal(
        nothingtwo(Arrow.DictEncode([1, missing]), Union{Nothing,Int}[2]),
        [1, missing, 2],
    )
    # A later pooled column keeps the categories it does not use.
    pooled = view(PooledArray(Union{Nothing,String}["unused", "b", nothing]), 2:3)
    x = nothingtwo(PooledArray(Union{Nothing,String}["a", nothing]), pooled)
    @test isequal(x, ["a", nothing, "b", nothing])
    @test "unused" in last(x.data.arrays).pool
    io = IOBuffer()
    w = Arrow.Writer(io)
    Arrow.write(w, (; x=[[1, nothing]]))
    Arrow.write(w, (; x=[[2]]))
    close(w)
    @test isequal(Arrow.Table(take!(io)).x, [[1, nothing], [2]])

    io = IOBuffer()
    w = Arrow.Writer(io; file=false)
    Arrow.write(w, (; x=PooledArray(Union{Nothing,String}["a", nothing])))
    Arrow.write(w, (; x=PooledArray(Union{Nothing,String}[nothing, "b", "a"])))
    Arrow.write(w, (; x=Union{Nothing,String}["c", nothing]))
    close(w)
    t = Arrow.Table(take!(io))
    @test isequal(t.x, ["a", nothing, nothing, "b", "a", "c", nothing])
    @test nothingfield(t).type isa NAC.DictionaryType
end

@testset "scans" begin
    x = Union{Nothing,Int}[1, nothing, 3, 4]
    s = Union{Nothing,String}["a", nothing, "a longer string value", "b"]
    at = Union{Nothing,Time}[Time(1), nothing, Time(3), Time(4)]
    sym = Union{Nothing,Symbol}[:a, nothing, :c, :d]
    bytes = nothingbytes((; x, s, at, sym))
    keep = Tables.Scan(filter=Tables.colcmp(==, Tables.col(:s), "b"))
    @test Arrow.Table(bytes; scan=keep).x == [4]
    @test isequal(Arrow.Table(bytes; scan=Tables.Scan(limit=3)).s, s[1:3])
    t = Arrow.Table(bytes; scan=Tables.Scan(select=(:at => Hour, :sym => String)))
    @test isequal(t.at, [Hour(1), nothing, Hour(3), Hour(4)])
    @test isequal(t.sym, ["a", nothing, "c", "d"])
    # The kept columns keep their fields.
    t = Arrow.Table(bytes; scan=Tables.Scan(select=(:s,), limit=2))
    @test islabelled(nothingfield(t))
    @test isequal(nothingtable(t).s, s[1:2])
end

@testset "metadata" begin
    x = Union{Nothing,Int}[1, nothing]
    t = nothingtable((; x); colmetadata=Dict(:x => ["unit" => "m"]))
    @test ("unit" => "m") in nothingfield(t).metadata
    @test isequal(t.x, x)
    f = nothingfield(t)
    @test nothingfield(nothingtable(t)).metadata == f.metadata
    reordered = NAC.Field("x", f.type; nullable=true, metadata=reverse(f.metadata))
    @test !Arrow._fieldcontractequal(f, reordered)
    # What a column's nulls are comes from its values, not from metadata it took
    # along from another column.
    label = Dict(:y => ["JULIA:null" => "nothing"])
    t = nothingtable((; y=[1, missing]); colmetadata=label)
    @test isequal(t.y, [1, missing])
    @test nothingfield(t).metadata === nothing
end

@testset "a field's own nulls" begin
    # A label on a layout without validity, or a value this version does not
    # know, is left alone.
    int = NAC.IntType(64, true)
    label(value) = ["JULIA:null" => value]
    @test Arrow._nullsarenothing(
        NAC.Field("x", int; nullable=true, metadata=label("nothing")),
    )
    @test !Arrow._nullsarenothing(
        NAC.Field("x", int; nullable=false, metadata=label("nothing")),
    )
    @test !Arrow._nullsarenothing(
        NAC.Field("x", int; nullable=true, metadata=label("other")),
    )
    @test !Arrow._nullsarenothing(
        NAC.Field("x", NAC.NullType(); nullable=true, metadata=label("nothing")),
    )
    f = NAC.Field("x", int; nullable=true, metadata=label("nothing"))
    @test_throws "nulls are `nothing`" Arrow._constructpart(f, [1, missing])
end

# `(a=Union{Nothing,Int32}[1, nothing, 3],)` as Arrow.jl 3.0.0 wrote it: a dense
# union with a labelled Null child.
@testset "files of earlier versions" begin
    old = (
        "/////4gBAAAQAAAAAAAKAAwACgAIAAQACgAAABAAAAABAAQACAAIAAAABAAIAAAABAAAAAEA" *
        "AAAEAAAAuP///zgAAAAUAAAAAAAOACQAAAAIAAwACgAEAAgAAAAIAAAAAAABAAIAAAAAAAAA" *
        "AQAAAAEAAABhAAAAAgAAAGAAAAAUAAAAEAAUABAAAAAOAAgAAAAEABAAAAAsAAAAFAAAAAAA" *
        "AgAYAAAACAAMAAgABwAIAAAAAAAAASAAAAABAAAAMQAAAAAAAAAAABIAGAAUAAAAEgAMAAAA" *
        "CAAEABIAAAAkAAAAqAAAABAAAAAAAAEADAAAAAQABAAEAAAAAQAAADAAAAACAAAARAAAAAQA" *
        "AADM////CAAAAAwAAAAAAAAAAAAAABgAAABBUlJPVzpleHRlbnNpb246bWV0YWRhdGEAAAAA" *
        "CAAMAAgABAAIAAAACAAAABwAAAARAAAASnVsaWFMYW5nLk5vdGhpbmcAAAAUAAAAQVJST1c6" *
        "ZXh0ZW5zaW9uOm5hbWUAAAAAAAAAAP/////IAAAAFAAAAAAAAAAMABYAFAASAAwABAAMAAAA" *
        "IAAAAAAAAAAUAAAAAAADAAQACgAYAAwACAAEAAoAAAAUAAAAWAAAAAMAAAAAAAAAAAAAAAQA" *
        "AAAAAAAAAAAAAAMAAAAAAAAACAAAAAAAAAAMAAAAAAAAABgAAAAAAAAAAAAAAAAAAAAYAAAA" *
        "AAAAAAgAAAAAAAAAAAAAAAMAAAADAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAABAAAAAAAAAAIA" *
        "AAAAAAAAAAAAAAAAAAABAAEAAAAAAAAAAAAAAAAAAQAAAAAAAAABAAAAAwAAAP////8AAAAA"
    )
    t = Arrow.Table(base64decode(old))
    @test nothingfield(t).type isa NAC.UnionType
    @test isequal(t.a, [1, nothing, 3])
    @test eltype(t.a) === Union{Nothing,Int32}
    # A rewrite keeps the file's type, and copied values take the new one.
    @test nothingfield(nothingtable(t)).type isa NAC.UnionType
    @test isequal(nothingtable(t).a, [1, nothing, 3])
    @test islabelled(nothingfield(nothingtable((; a=copy(t.a)))))
    # So does a stream that gains a table.
    path = tempname()
    write(path, base64decode(old))
    Arrow.append(path, (; a=Union{Nothing,Int32}[nothing, 5]))
    @test isequal(collect(Arrow.Table(read(path)).a), [1, nothing, 3, nothing, 5])
    rm(path)
    # Such unions inside other columns: `l=[Union{Nothing,Int32}[1, nothing], [3]]`
    # and `s`, NamedTuples of a `Union{Nothing,Int32}`.
    old = (
        "//////gCAAAQAAAAAAAKAAwACgAIAAQACgAAABAAAAABAAQACAAIAAAABAAIAAAABAAAAAIAAABE" *
        "AQAABAAAAFD+//8cAAAADAAAAAAADQAIAAAA9P3//wEAAABzAAAAAQAAAAQAAAB4/v//MAAAAAwA" *
        "AAAAAA4AHAAAAMT+//8IAAAAAAABAAIAAAAAAAAAAQAAAAEAAABhAAAAAgAAADQAAAAEAAAAuP7/" *
        "/yQAAAAMAAAAAAACABAAAACo/v//AAAAASAAAAABAAAAMQAAAAAAAACe/v//IAAAAJwAAAAMAAAA" *
        "AAABAAgAAACM/v//AQAAADAAAAACAAAAPAAAAAQAAABU/v//CAAAAAwAAAAAAAAAAAAAABgAAABB" *
        "UlJPVzpleHRlbnNpb246bWV0YWRhdGEAAAAAiP7//wgAAAAcAAAAEQAAAEp1bGlhTGFuZy5Ob3Ro" *
        "aW5nAAAAFAAAAEFSUk9XOmV4dGVuc2lvbjpuYW1lAAAAAAAAAACM////HAAAAAwAAAAAAAwACAAA" *
        "ADD///8BAAAAbAAAAAEAAAAEAAAAtP///zwAAAAUAAAAAAAOACQAAAAIAAwACgAEAAgAAAAIAAAA" *
        "AAABAAIAAAAAAAAAAQAAAAQAAABpdGVtAAAAAAIAAABgAAAAFAAAABAAFAAQAAAADgAIAAAABAAQ" *
        "AAAALAAAABQAAAAAAAIAGAAAAAgADAAIAAcACAAAAAAAAAEgAAAAAQAAADEAAAAAAAAAAAASABgA" *
        "FAAAABIADAAAAAgABAASAAAAJAAAAKgAAAAQAAAAAAABAAwAAAAEAAQABAAAAAEAAAAwAAAAAgAA" *
        "AEQAAAAEAAAAzP///wgAAAAMAAAAAAAAAAAAAAAYAAAAQVJST1c6ZXh0ZW5zaW9uOm1ldGFkYXRh" *
        "AAAAAAgADAAIAAQACAAAAAgAAAAcAAAAEQAAAEp1bGlhTGFuZy5Ob3RoaW5nAAAAFAAAAEFSUk9X" *
        "OmV4dGVuc2lvbjpuYW1lAAAAAAAAAAAAAAAA/////4gBAAAUAAAAAAAAAAwAFgAUABIADAAEAAwA" *
        "AABIAAAAAAAAABQAAAAAAAMABAAKABgADAAIAAQACgAAABQAAADIAAAAAgAAAAAAAAAAAAAACwAA" *
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAwAAAAAAAAAEAAAAAAAAAADAAAAAAAAABgAAAAAAAAA" *
        "DAAAAAAAAAAoAAAAAAAAAAAAAAAAAAAAKAAAAAAAAAAIAAAAAAAAADAAAAAAAAAAAAAAAAAAAAAw" *
        "AAAAAAAAAAIAAAAAAAAAOAAAAAAAAAAIAAAAAAAAAEAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAQA" *
        "AAAAAAAAAAAAAAgAAAACAAAAAAAAAAAAAAAAAAAAAwAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAQAA" *
        "AAAAAAACAAAAAAAAAAAAAAAAAAAAAgAAAAAAAAAAAAAAAAAAAAIAAAAAAAAAAAAAAAAAAAABAAAA" *
        "AAAAAAEAAAAAAAAAAQAAAAAAAAAAAAAAAAAAAAAAAAACAAAAAwAAAAAAAAABAAEAAAAAAAAAAAAA" *
        "AAAAAQAAAAAAAAABAAAAAwAAAAABAAAAAAAAAAAAAAAAAAACAAAAAAAAAP////8AAAAA"
    )
    t = Arrow.Table(base64decode(old))
    # Structs with a union inside read as name => value rows.
    l, s = [[1, nothing], [3]], [["a" => nothing], ["a" => 2]]
    @test only(nothingfield(t).children).type isa NAC.UnionType
    for u in (t, nothingtable(t))
        @test only(nothingfield(u).children).type isa NAC.UnionType
        @test only(nothingfield(u, 2).children).type isa NAC.UnionType
        @test samerows(u.l, l) && samerows(u.s, s)
    end
    write(path, base64decode(old))
    more = (
        l=[Union{Nothing,Int32}[nothing, 5]],
        s=NamedTuple{(:a,),Tuple{Union{Nothing,Int32}}}[(a=nothing,)],
    )
    Arrow.append(path, more)
    u = Arrow.Table(read(path))
    @test samerows(u.l, [l; more.l]) && samerows(u.s, [s; [["a" => nothing]]])
    rm(path)
end
