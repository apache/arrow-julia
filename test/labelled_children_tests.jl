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

# Values whose type an ArrowTypes.jl label names (`Symbol`, `UUID`, a package's
# structs) inside lists, structs, maps, and unions: typed rows around them, no
# hook call on slots that no row holds, and large columns within the default
# read limits.

module LabelledChildrenTests

using Test
using Arrow
using Dates
using PooledArrays
using Tables
using UUIDs
import ArrowTypes, DataAPI

const AC = Arrow.AC
const Row = @NamedTuple{key::Symbol, id::Int64}

# A label with metadata, and no `JuliaType` to read it.
struct Money{Currency}
    amount::Int
end
ArrowTypes.arrowname(::Type{<:Money}) = :MoneyLabelledChildren
ArrowTypes.arrowmetadata(::Type{Money{C}}) where {C} = String(C)

# The same, stored as another struct.
struct Amount
    amount::Int
end
struct StoredMoney{Currency}
    amount::Int
end
ArrowTypes.arrowname(::Type{<:StoredMoney}) = :StoredMoneyLabelledChildren
ArrowTypes.arrowmetadata(::Type{StoredMoney{C}}) where {C} = String(C)
ArrowTypes.ArrowType(::Type{<:StoredMoney}) = Amount
ArrowTypes.toarrow(m::StoredMoney) = Amount(m.amount)

# Stored as a type with a storage type of its own.
struct Cents
    amount::Int
end
ArrowTypes.ArrowType(::Type{Cents}) = Amount
ArrowTypes.toarrow(x::Cents) = Amount(100 * x.amount)
struct Price
    amount::Int
end
ArrowTypes.arrowname(::Type{Price}) = :PriceLabelledChildren
ArrowTypes.JuliaType(::Val{:PriceLabelledChildren}) = Price
ArrowTypes.ArrowType(::Type{Price}) = Cents
ArrowTypes.toarrow(x::Price) = Cents(x.amount)

# `fromarrow` refuses the zeros that fill slots under null rows.
struct Positive
    x::Int64
    Positive(x) = x > 0 ? new(x) : throw(DomainError(x))
end
ArrowTypes.ArrowType(::Type{Positive}) = Int64
ArrowTypes.toarrow(p::Positive) = p.x
ArrowTypes.arrowname(::Type{Positive}) =
    Symbol("JuliaLang.ArrowTests.LabelledChildren.Positive")
ArrowTypes.JuliaType(::Val{Symbol("JuliaLang.ArrowTests.LabelledChildren.Positive")}) =
    Positive
ArrowTypes.fromarrow(::Type{Positive}, x::Int64) = Positive(x)

struct Point
    x::Int64
    y::Float64
end
ArrowTypes.arrowname(::Type{Point}) = Symbol("JuliaLang.ArrowTests.LabelledChildren.Point")
ArrowTypes.JuliaType(::Val{Symbol("JuliaLang.ArrowTests.LabelledChildren.Point")}) = Point

struct Event
    point::Point
    at::DateTime
    kind::Symbol
    note::Union{Missing,String}
    id::UUID
    size::Positive
    age::Month
end
ArrowTypes.arrowname(::Type{Event}) = Symbol("JuliaLang.ArrowTests.LabelledChildren.Event")
ArrowTypes.JuliaType(::Val{Symbol("JuliaLang.ArrowTests.LabelledChildren.Event")}) = Event
Base.isequal(a::Event, b::Event) =
    all(f -> isequal(getfield(a, f), getfield(b, f)), fieldnames(Event))

mutable struct Counter
    n::Int64
end
ArrowTypes.arrowname(::Type{Counter}) =
    Symbol("JuliaLang.ArrowTests.LabelledChildren.Counter")
ArrowTypes.JuliaType(::Val{Symbol("JuliaLang.ArrowTests.LabelledChildren.Counter")}) =
    Counter
Base.:(==)(a::Counter, b::Counter) = a.n == b.n

# A constructor without a method for the stored field, and with swapped fields.
struct Swapped
    b::Int64
    a::String
end
ArrowTypes.arrowname(::Type{Swapped}) =
    Symbol("JuliaLang.ArrowTests.LabelledChildren.Swapped")
ArrowTypes.JuliaType(::Val{Symbol("JuliaLang.ArrowTests.LabelledChildren.Swapped")}) =
    Swapped
ArrowTypes.fromarrowstruct(::Type{Swapped}, ::Val{names}, x...) where {names} =
    (nt=NamedTuple{names}(x); Swapped(nt.b, nt.a))

event(i) = Event(
    Point(i, i / 2),
    DateTime(2025) + Second(i),
    isodd(i) ? :odd : :even,
    i % 3 == 0 ? missing : "note $i",
    UUID(i),
    Positive(i),
    Month(i),
)

roundtrip(x; kw...) = Arrow.Table(Arrow.tobuffer((; x); kw...)).x

@testset "labelled values keep the types of the rows around them" begin
    # Use one row for the different storage types. Each distinct row
    # shape otherwise compiles its own reader and writer.
    row = (
        id=UUID(7),
        char=('c'),
        big=Int128(5),
        day=Day(2),
        month=Month(3),
        version=v"1.2.3",
        empty=nothing,
        p=Positive(1),
    )
    S = @NamedTuple{k::Symbol}
    Nested = @NamedTuple{k::Union{Missing,Symbol}, l::Vector{Symbol}}
    cases = (
        ([[:a, :b], Symbol[], [:a]], Arrow.ListValue{Symbol}),
        ([(id=1, k=:a), (id=2, k=:b)], @NamedTuple{id::Int64, k::Symbol}),
        ([(:a, :b)], Tuple{Symbol,Symbol}),
        ([Dict(1 => :a), Dict{Int,Symbol}()], Arrow.MapValue{Int64,Symbol}),
        ([missing, row], Union{Missing,typeof(row)}),
        (
            Nested[(k=:a, l=[:b]), (k=missing, l=[:a])],
            @NamedTuple{k::Union{Missing,Symbol}, l::Arrow.ListValue{Symbol}}
        ),
        (Union{Missing,S}[missing, missing], Union{Missing,S}),
        (
            Union{Missing,Vector{Symbol}}[missing, Symbol[]],
            Union{Missing,Arrow.ListValue{Symbol}},
        ),
        (S[], S),
        (Arrow.DictEncode([(k=:a,), (k=:a,)]), S),
    )
    for (x, E) in cases
        back = roundtrip(x)
        @test isequal(back, x)
        @test eltype(back) === E
        @test isequal(roundtrip(back), x)
        @test isequal(copy(back), x)
    end
    @test roundtrip([Dict(:a => 1, :b => 2)])[1][:b] == 2
    @test eltype(roundtrip([[Point(1, 2)]])) === Arrow.ListValue{Point}
    x = [(point=Point(1, 2), counter=Counter(4), swapped=Swapped(1, "a"))]
    back = roundtrip(x)
    @test back == x && eltype(back) === eltype(x)
    x = Union{Symbol,Int64,Vector{UUID}}[:a, 1, [UUID(1)], :b]
    @test isequal(roundtrip(x), x)
end

@testset "partitions, streams, batches, and selections" begin
    x = Union{Missing,Row}[i % 4 == 0 ? missing : (key=Symbol(:k, i), id=i) for i = 1:40]
    y = event.(1:40)
    for file in (false, true)
        parts = [(; x=x[r], y=y[r]) for r in (1:13, 14:14, 15:40)]
        bytes = take!(Arrow.write(IOBuffer(), Tables.partitioner(parts); file))
        for ntasks in (1, 4)
            t = Arrow.Table(bytes; ntasks)
            @test isequal(t.x, x)
            @test isequal(t.y, y)
        end
        @test isequal(reduce(vcat, [copy(b.x) for b in Arrow.Stream(bytes)]), x)
        @test isequal(Arrow.Table(bytes; limit=17).x, x[1:17])
        t = Arrow.Table(bytes; filter=Arrow.colcmp(==, Arrow.col(:x), x[14]))
        @test isequal(t.y, y[14:14])
        @test isequal(Arrow.Table(bytes; select=:x).x, x)
    end
end

@testset "hooks see only values that rows hold" begin
    P = Positive
    for x in (
        [missing, (p=P(1),), missing, (p=P(3),)],
        Union{P,String}[P(1), "a", P(2)],
        Union{Missing,NTuple{2,P}}[missing, (P(1), P(2))],
        Union{Missing,NTuple{2,P}}[missing],
        [missing, (p=P(1), q=[(r=P(2),)])],
    )
        back = roundtrip(x)
        @test isequal(back, x)
        @test isequal(roundtrip(back), x)
    end
end

# A child field labelled as `T`, over raw storage.
function labelled(name, T, field, data)
    f = AC.Field(
        name,
        field.type;
        nullable=field.nullable,
        metadata=[
            "ARROW:extension:name" => String(ArrowTypes.arrowname(T)),
            "ARROW:extension:metadata" => "",
        ],
        children=field.children,
    )
    return f, data
end
function readcolumn(f, d)
    schema = AC.Schema([f])
    return Arrow.Table(Arrow.writestream(schema, [AC.RecordBatch(schema, [d], d.len)])).x
end

function viewed(f, ds...)
    budget = Arrow.AllocationBudget(1 << 30)
    ctx = Arrow._ScanContext(
        Arrow._ViewContext(String, budget),
        Arrow._ArrowTypesContext(; budget),
    )
    new = Set{String}()
    for d in ds
        Arrow._planlabels!(ctx.views, f, d, nothing, new)
    end
    Arrow._convertlabels!(ctx.views)
    x = Arrow._viewcolumn(f, collect(ds), ctx.views)
    return x, (1 << 30) - Arrow._remaining(budget)
end

@testset "sliced and run-end encoded storage" begin
    # A struct column that starts two rows into its children, where the
    # skipped rows hold zeros (as a scan's slices and the C data interface do).
    cf, cd = labelled("p", Positive, AC.fromjulia("p", Int64[0, 0, 3, 0, 5])...)
    sf = AC.Field("x", AC.StructType(); nullable=true, children=[cf])
    present = AC._bitmapbuffer(Bool[true, true, true, false, true])
    sd = AC.ArrayData(sf.type, 3, [present]; offset=2, children=[cd], nullcount=1)
    want = [(p=Positive(3),), missing, (p=Positive(5),)]
    x = first(viewed(sf, sd))
    @test isequal(x, want)

    rf, rd = AC.fromjulia("run_ends", Int32[2, 3])
    for (T, values) in ((Positive, Positive.([4, 5])), (Symbol, [:a, :b]))
        raw = T === Symbol ? ["a", "b"] : [4, 5]
        vf, vd = labelled("values", T, AC.fromjulia("values", raw)...)
        f = AC.Field("x", AC.RunEndEncodedType(); nullable=false, children=[rf, vf])
        d = AC.ArrayData(f.type, 3, AC.BufferSlice[]; children=[rd, vd], nullcount=0)
        x = readcolumn(f, d)
        @test eltype(x) === T
        @test x == values[[1, 1, 2]]
        @test roundtrip(x) == x
    end
end

# An integer stored for a named tuple.
const Coord = @NamedTuple{coord622::Int}
ArrowTypes.arrowname(::Type{Coord}) = :CoordLabelledChildren
ArrowTypes.JuliaType(::Val{:CoordLabelledChildren}) = Coord
ArrowTypes.ArrowType(::Type{Coord}) = Int
ArrowTypes.toarrow(x::Coord) = x.coord622
ArrowTypes.fromarrow(::Type{Coord}, x::Int) = (coord622=x,)

@testset "list views of values that read as named tuples" begin
    t = AC.ListViewType(false)
    cf, cd = labelled("item", Coord, AC.fromjulia("item", [123, 456])...)
    f = AC.Field("x", t; nullable=false, children=[cf])
    spans = [AC._databuffer(Int32[0, 1]), AC._databuffer(Int32[2, 1])]
    d = AC.ArrayData(t, 2, [AC.BufferSlice(); spans]; children=[cd], nullcount=0)
    x = readcolumn(f, d)
    @test x == [[(coord622=123,), (coord622=456,)], [(coord622=456,)]]
    @test roundtrip(x) == x
end

@testset "slots that no row holds need no valid value" begin
    none, valid = AC.BufferSlice(), AC._bitmapbuffer([true, false])
    clock = AC.TimeType(AC.SECOND, 32)
    data(t, values, n=2) = AC.ArrayData(t, n, [none, AC._databuffer(values)]; nullcount=0)
    # Row 2 is missing. Its slots hold a null in a field without nulls, a time
    # before the start of the day, a string that is not UTF-8, or a list with
    # such a null.
    n = AC.IntType(64, true)
    ints = AC.ArrayData(n, 2, [valid, AC._databuffer([1, 0])]; nullcount=1)
    spans(t) = AC.ArrayData(
        t,
        2,
        [valid, AC._databuffer(Int32[0, 1, 2])];
        children=[ints],
        nullcount=1,
    )
    utf8 = AC.Utf8Type(false)
    bytes = [none, AC._databuffer(Int32[0, 1, 2]), AC._databuffer([0x61, 0xff])]
    list, item = AC.ListType(false), AC.Field("item", n; nullable=false)
    cases = (
        (AC.Field("c", n; nullable=false), ints, 1),
        (AC.Field("c", clock; nullable=false), data(clock, Int32[1, -1]), Time(0, 0, 1)),
        (
            AC.Field("c", utf8; nullable=false),
            AC.ArrayData(utf8, 2, bytes; nullcount=0),
            "a",
        ),
        (AC.Field("c", list; nullable=true, children=[item]), spans(list), [1]),
    )
    kf, kd = labelled("k", Symbol, AC.fromjulia("k", ["a", "b"])...)
    pairlabel =
        ["ARROW:extension:name" => "JuliaLang.Tuple", "ARROW:extension:metadata" => ""]
    for (cf, cd, want) in cases, metadata in (nothing, pairlabel)
        t = AC.StructType()
        f = AC.Field("x", t; nullable=true, children=[kf, cf], metadata)
        x = readcolumn(f, AC.ArrayData(t, 2, [valid]; children=[kd, cd], nullcount=1))
        @test isequal(values(x[1]), (:a, want)) && x[2] === missing
        metadata === nothing || continue
        @test isequal(roundtrip(x), x)
        # Table and batch rewrites keep the source's schema.
        schema = AC.Schema([f])
        rows = AC.ArrayData(t, 2, [valid]; children=[kd, cd], nullcount=1)
        bytes = Arrow.writestream(schema, [AC.RecordBatch(schema, [rows], 2)])
        table = Arrow.Table(bytes)
        @test isequal(Arrow.Table(Arrow.tobuffer(table)).x, x)
        @test isequal(Arrow.Table(Arrow.tobuffer(first(Arrow.Stream(bytes)))).x, x)
        io = IOBuffer()
        write(io, bytes)
        Arrow.append(io, table)
        @test isequal(Arrow.Table(take!(io)).x, [x; x])
    end
    # A stream's batches share a dictionary of times, whose levels differ in use.
    t = AC.DictionaryType(AC.IntType(8, true), clock, false)
    f = AC.Field("x", AC.StructType(); nullable=true, children=[kf, AC.Field("c", t)])
    pool = data(clock, Int32[1, 2])
    schema = AC.Schema([f])
    batches = map((0, 1)) do code
        codes = [none, AC._databuffer(Int8[code, code])]
        cd = AC.ArrayData(t, 2, codes; dictionary=pool, nullcount=0)
        d = AC.ArrayData(f.type, 2, [valid]; children=[kd, cd], nullcount=1)
        return AC.RecordBatch(schema, [d], 2)
    end
    bytes = Arrow.writestream(schema, collect(batches))
    want = [[(k=:a, c=Time(0, 0, i)), missing] for i = 1:2]
    @test isequal([copy(b.x) for b in Arrow.Stream(bytes)], want)
end

@testset "maps with repeated keys compare all their entries" begin
    maps = [[:a => 1, :a => 2], [:a => 2, :a => 2], [:a => 1, :b => 2], [:b => 2, :a => 1]]
    for x in (maps, Arrow.DictEncode(maps))
        rows = Arrow.Table(Arrow.tobuffer((; x))).x
        @test [rows[i] == rows[j] for i = 1:4, j = 1:4] == Bool[1 0 0 0; 0 1 0 0; 0 0 1 1; 0 0 1 1]
        @test isequal(rows[1], rows[1]) && !isequal(rows[2], rows[1])
        kept = Arrow.Table(
            Arrow.tobuffer((; x, i=1:4));
            filter=Arrow.colcmp(==, Arrow.col(:x), rows[1]),
        )
        @test kept.i == [1]
    end
end

@testset "a label on a map's entries is ignored" begin
    kf, kd = labelled("key", Symbol, AC.fromjulia("key", ["a", "b"])...)
    vf, vd = AC.fromjulia("value", [1, 2])
    entries = AC.Field("entries", AC.StructType(); nullable=false, children=[kf, vf])
    ed = AC.ArrayData(entries.type, 2, [AC.BufferSlice()]; children=[kd, vd], nullcount=0)
    ef, _ = labelled("entries", Point, entries, ed)
    t = AC.MapType(false)
    f = AC.Field("x", t; nullable=false, children=[ef])
    offsets = [AC.BufferSlice(), AC._databuffer(Int32[0, 2])]
    x = readcolumn(f, AC.ArrayData(t, 1, offsets; children=[ed], nullcount=0))
    @test x == [Dict(:a => 1, :b => 2)] && eltype(x) === Arrow.MapValue{Symbol,Int64}
    @test roundtrip(x) == x
end

# One conversion per reachable physical slot, even for overlapping spans.
struct Counted
    x::Int64
end
const seen = Int64[]
ArrowTypes.arrowname(::Type{Counted}) = :ArrowTestCounted622
ArrowTypes.JuliaType(::Val{:ArrowTestCounted622}) = Counted
ArrowTypes.fromarrow(::Type{Counted}, x::Int64) = (push!(seen, x); Counted(x))

@testset "slices, overlapping views and unused runs" begin
    cf, cd = labelled("item", Counted, AC.fromjulia("item", Int64[0, 0, 3, 4, 0])...)
    empty!(seen)
    list = AC.Field("x", AC.FixedSizeListType(2); nullable=false, children=[cf])
    d = AC.ArrayData(list.type, 1, [AC.BufferSlice()]; offset=1, children=[cd], nullcount=0)
    @test first(viewed(list, d)) == [(Counted(3), Counted(4))]
    @test seen == [3, 4]

    for O in (Int32, Int64)
        empty!(seen)
        view = AC.Field("x", AC.ListViewType(O === Int64); nullable=true, children=[cf])
        buffers = [
            AC._bitmapbuffer([true, true, false, true]),
            AC._databuffer(O[0, 3, 0, 2]),
            AC._databuffer(O[1, 1, 2, 2]),
        ]
        data = AC.ArrayData(view.type, 3, buffers; offset=1, children=[cd], nullcount=1)
        @test isequal(
            first(viewed(view, data)),
            [[Counted(4)], missing, [Counted(3), Counted(4)]],
        )
        @test seen == [3, 4]
    end

    empty!(seen)
    rf, rd = AC.fromjulia("run_ends", Int32[1, 2, 5, 6, 9])
    ree = AC.Field("x", AC.RunEndEncodedType(); nullable=false, children=[rf, cf])
    data = AC.ArrayData(
        ree.type,
        3,
        AC.BufferSlice[];
        offset=3,
        children=[rd, cd],
        nullcount=0,
    )
    @test first(viewed(ree, data)) == Counted.([3, 3, 4])
    @test seen == [3, 4]

    # The index and the gathered values both scale with the sum of the
    # spans, even when all rows refer to the same five slots.
    n = 50_000
    view = AC.Field("x", AC.ListViewType(false); nullable=false, children=[cf])
    data = AC.ArrayData(
        view.type,
        n,
        [
            AC.BufferSlice(),
            AC._databuffer(zeros(Int32, n)),
            AC._databuffer(fill(Int32(5), n)),
        ];
        children=[cd],
        nullcount=0,
    )
    _, charged=viewed(view, data)
    @test charged >= n*5*(sizeof(Int)+sizeof(Counted))
    @static if VERSION >= v"1.12"
        @test (@allocated viewed(view, data)) <= charged + 200_000
    end
end

@testset "a union branch held only under a null row" begin
    sym, sd = labelled("s", Symbol, AC.fromjulia("s", ["unused", "unused", "unused"])...)
    num, nd = AC.fromjulia("n", Int64[1, 2, 3])
    for mode in (AC.DenseMode, AC.SparseMode)
        u = AC.Field(
            "u",
            AC.UnionType(mode, Int8[5, 7]);
            nullable=false,
            children=[sym, num],
        )
        buffers = [AC._databuffer(Int8[7, 5, 7])]
        mode == AC.DenseMode && push!(buffers, AC._databuffer(Int32[0, 0, 2]))
        ud = AC.ArrayData(u.type, 2, buffers; offset=1, children=[sd, nd], nullcount=0)
        f = AC.Field("x", AC.StructType(); nullable=true, children=[u])
        d = AC.ArrayData(
            f.type,
            2,
            [AC._bitmapbuffer([false, true])];
            children=[ud],
            nullcount=1,
        )
        x = first(viewed(f, d))
        @test isequal(copy(x), [missing, (u=3,)])
        @test all(isassigned(x.children[1], i) for i = 1:2)
    end
end

@testset "shared pool, null levels, and different batches" begin
    cf, pool =
        labelled("x", Counted, AC.fromjulia("x", Union{Missing,Int64}[1, 3, missing, 4])...)
    t = AC.DictionaryType(AC.IntType(8, true), cf.type, false)
    f = AC.Field("x", t; nullable=false, metadata=cf.metadata)
    batch(codes, levels=pool) = AC.ArrayData(
        t,
        length(codes),
        [AC.BufferSlice(), AC._databuffer(Int8.(codes))];
        dictionary=levels,
        nullcount=0,
    )
    empty!(seen)
    a, b = batch([1, 1]), batch([2, 3])
    x = first(viewed(f, a, b))
    @test isequal(x, [Counted(3), Counted(3), missing, Counted(4)])
    @test eltype(x) === Union{Missing,Counted}
    @test sort(seen) == [1, 3, 4]
    empty!(seen)
    _, other = AC.fromjulia("x", Int64[8, 2])
    @test first(viewed(f, a, batch([0], other))) == Counted.([3, 3, 8])
    @test sort(seen) == [1, 2, 3, 4, 8]

    # Enough rows for the two batches to run on separate tasks.
    schema = AC.Schema([f])
    d = batch(fill(Int8(1), Arrow._VALUES_PER_TASK ÷ 2 + 1))
    bytes = Arrow.writestream(schema, fill(AC.RecordBatch(schema, [d], d.len), 2))
    filter = Arrow.colcmp(==, Arrow.col(:x), Counted(9))
    for kw in ((; filter), (; filter, limit=1))
        empty!(seen)
        t = Arrow.Table(bytes; ntasks=2, kw...)
        @test isempty(t.x)
        @test DataAPI.levels(t.x) == Counted.([1, 3, 4])
        @test seen == [1, 3, 4]
    end
end

@testset "labelled dictionaries keep unused levels" begin
    nlevels(bytes) = Int(Arrow.readstream(bytes).batches[1].columns[1].dictionary.len)
    for pool in ([:a, :b, :c], [(k=:a,), (k=:b,), (k=:c,)])
        bytes = take!(Arrow.tobuffer((; x=PooledArray(pool)[1:2])))
        for kw in ((;), (; limit=1), (; limit=0))
            t = Arrow.Table(bytes; kw...)
            @test DataAPI.levels(t.x) == pool
            @test nlevels(take!(Arrow.tobuffer(t))) == 3
        end
    end
end

@testset "Symbol preflight and the per-read limit" begin
    raw = ["arrow622_$(time_ns())_$i" for i = 1:4]
    sf, _ = labelled("key", Symbol, AC.fromjulia("key", raw)...)
    f = AC.Field("x", AC.StructType(); nullable=false, children=[sf])
    schema = AC.Schema([f])
    function batch(values)
        _, d = AC.fromjulia("key", values)
        s = AC.ArrayData(
            f.type,
            length(values),
            [AC.BufferSlice()];
            children=[d],
            nullcount=0,
        )
        return AC.RecordBatch(schema, [s], s.len)
    end
    bytes = Arrow.writestream(schema, [batch(raw[1:2]), batch(raw[3:4])])
    @test_throws Arrow.ValidationError Arrow.Table(
        bytes;
        limits=Arrow.Limits(max_new_symbols=3),
    )
    @test_throws Arrow.ValidationError Arrow.Table(
        bytes;
        limit=3,
        limits=Arrow.Limits(max_new_symbols=2),
    )
    @test_throws Arrow.ValidationError Arrow.Table(
        bytes;
        filter=Arrow.colcmp(==, Arrow.col(:x), (key=:absent,)),
        limits=Arrow.Limits(max_new_symbols=2),
    )
    # Both snapshots are retained, even if only the first contributes rows.
    t = AC.DictionaryType(AC.IntType(8, true), sf.type, false)
    df = AC.Field("x", t; nullable=false, metadata=sf.metadata)
    ds = AC.Schema([df])
    function dictbatch(names)
        _, pool = AC.fromjulia("x", names)
        return AC.RecordBatch(ds, [Arrow._dictbatch(df, Int64[0], pool)], 1)
    end
    dictbytes = Arrow.writestream(ds, [dictbatch(raw[1:2]), dictbatch(raw[3:4])])
    for limit in (0, 1)
        @test_throws Arrow.ValidationError Arrow.Table(
            dictbytes;
            limit,
            limits=Arrow.Limits(max_new_symbols=2),
        )
        @test all(x -> Arrow._existingjlsymbol(x) === nothing, raw)
    end
    kept = Arrow.Table(
        bytes;
        scan=Tables.Scan(offset=1, limit=1),
        limits=Arrow.Limits(max_new_symbols=1),
    )
    @test only(kept.x).key === Symbol(raw[2])
    @test all(x -> Arrow._existingjlsymbol(x) === nothing, raw[[1, 3, 4]])
    # A windowed filter must evaluate one batch to know if it needs the
    # next. Only the first batch fits. A Stream has a fresh limit per batch.
    for window in ((; limit=1), (; offset=1))
        names = ["window_$(time_ns())_$i" for i = 1:4]
        input = Arrow.writestream(schema, [batch(names[1:2]), batch(names[3:4])])
        limits = Arrow.Limits(max_new_symbols=2)
        filter = Arrow.colcmp(==, Arrow.col(:x), (key=:absent,))
        @test_throws Arrow.ValidationError Arrow.Table(input; filter, limits, window...)
        @test map(x -> Arrow._existingjlsymbol(x) !== nothing, names) ==
              [true, true, false, false]
        # A hit in the first batch must not try to convert the second.
        hit = (key=Symbol(names[1]),)
        firsthit = Arrow.Table(
            input;
            filter=Arrow.colcmp(==, Arrow.col(:x), hit),
            limit=1,
            limits=Arrow.Limits(max_new_symbols=0),
        )
        @test only(firsthit.x) == hit
        @test [length(b.x) for b in Arrow.Stream(input; limits)] == [2, 2]
    end

    long = repeat("v", Arrow._MAX_ARROWTYPE_SCHEMA_NAME_BYTES + 1)
    input = Arrow.writestream(schema, [batch([long, long])])
    for limit in (1, 0)
        t = Arrow.Table(input; limits=Arrow.Limits(max_new_symbols=limit))
        @test String.(getproperty.(t.x, :key)) == [long, long]
    end

    bad, data = labelled("x", Symbol, AC.fromjulia("x", Int64[1])...)
    @test_throws Arrow.ValidationError readcolumn(bad, data)
end

@testset "C dictionary with a labelled struct and labelled children" begin
    # A C dictionary has separate metadata for the indices and pool. The
    # schema children describe the pool, not the childless index array.
    key, data = labelled("key", Symbol, AC.fromjulia("key", ["a", "b"])...)
    attrs = AC.DictionaryValueAttributes("values", false, nothing)
    t = AC.DictionaryType(AC.IntType(8, true), AC.StructType(), false, attrs)
    f = AC.Field(
        "x",
        t;
        nullable=false,
        children=[key],
        metadata=["ARROW:extension:name" => "JuliaLang.Tuple"],
    )
    pool = AC.ArrayData(t.valuetype, 2, [AC.BufferSlice()]; children=[data], nullcount=0)
    d = Arrow._dictbatch(f, Int64[1, 0], pool)
    schema = AC.Schema([f])
    batches = [AC.RecordBatch(schema, [d], 2)]
    table = Arrow._ctable(
        schema,
        batches,
        String,
        1,
        Arrow.Limits(),
        Arrow.AllocationBudget(1 << 20),
    )
    @test table.x == [(:b,), (:a,)]
end

@testset "labelled values written run-end encoded" begin
    id = UUID(1)
    for x in (
        [:a, :a, :b],
        [:a, missing, missing],
        [id, id, UUID(2)],
        [Point(1, 2), Point(1, 2), Point(3, 4)],
        [(k=:a, n=1), (k=:a, n=1), (k=:b, n=2)],
        [(p=Point(1, 2),), (p=Point(1, 2),), (p=Point(3, 4),)],
    )
        column = Arrow.Table(Arrow.tobuffer((x=Arrow.RunEndEncode(x),))).x
        @test isequal(column, x)
        @test eltype(column) === eltype(x)
    end

    # The first batch's converted values can be plain Symbols even though
    # the column admits missing in a later batch.
    encode(v) = Arrow.Table(Arrow.tobuffer((x=Arrow.RunEndEncode(v),); batchsize=2)).x
    x = [:a, :a, missing]
    @test eltype(encode(encode(x[1:2]))) === eltype(x)
    @test isequal(encode(encode(x)), x)
end

@testset "retained typed rows, Writer and append" begin
    x = [missing, (k=:a, id=UUID(1))]
    t = Arrow.Table(Arrow.tobuffer((; x)))
    io = IOBuffer()
    Arrow.Writer(io; file=false) do w
        Arrow.write(w, t)
        Arrow.write(w, t)
    end
    Arrow.append(io, t)
    @test isequal(Arrow.Table(take!(io)).x, repeat(x, 3))
end

@testset "tuples with nullable fields" begin
    for x in (
        Tuple{Union{Missing,Int},Int}[(1, 1), (missing, 2)],
        Tuple{Union{Nothing,Int},String}[(1, "a"), (nothing, "b")],
        Tuple{Union{Missing,Symbol},Int}[(:a, 1), (missing, 2)],
        Union{Missing,Tuple{Union{Missing,Symbol},Int}}[(:a, 1), missing, (missing, 2)],
        [Tuple{Union{Missing,Symbol},Int}[(:a, 1), (missing, 2)]],
        @NamedTuple{k::Tuple{Union{Missing,Symbol},Int}}[(k=(:a, 1),), (k=(missing, 2),)],
    )
        t = Arrow.Table(Arrow.tobuffer((; x)))
        @test isequal(t.x, x)
    end
end

@testset "struct rows keep the label of the schema" begin
    moneys = (C -> Money{C}(1), C -> StoredMoney{C}(1))
    wraps = (
        x -> [x],
        x -> [missing, x],
        x -> [(m=x,)],
        x -> [[x]],
        x -> [(x, 1)],
        x -> Arrow.DictEncode([x]),
        x -> Arrow.RunEndEncode([x]),
    )
    for money in moneys, wrap in wraps
        usd, eur = money(:USD), money(:EUR)
        io = Arrow.tobuffer((x=wrap(usd),))
        @test_throws ArgumentError Arrow.append(io, (x=wrap(eur),))
        io = Arrow.tobuffer((x=wrap(usd),))
        Arrow.append(io, (x=wrap(usd),))
        t = Arrow.Table(take!(io))
        # Its rows read as named tuples, which write back under the same label.
        @test isequal(Arrow.Table(Arrow.tobuffer(t)).x, t.x)
        @test length(t.x) == 2 * length(wrap(usd))
    end
    # A declared type that converts does not hide the label of the others.
    io = Arrow.tobuffer((x=[Money{:USD}(1)],))
    x = Union{Money{:EUR},Symbol}[Money{:EUR}(2)]
    @test_throws ArgumentError Arrow.append(io, (; x))
    # Nor does a dictionary take rows without a label.
    x = Arrow.DictEncode([Money{:USD}(1)])
    io = Arrow.tobuffer((; x); dictreplacement=true)
    @test_throws ArgumentError Arrow.append(io, (x=[Amount(2)],))
    # Nor does a run-end column that has the label itself.
    v, d = Arrow._constructcolumn(:values, [(amount=1,)])
    r, e = AC.fromjulia("run_ends", Int32[1])
    label = ["ARROW:extension:name" => "NotLoaded", "ARROW:extension:metadata" => "USD"]
    ree = AC.RunEndEncodedType()
    f = AC.Field("x", ree; nullable=false, children=[r, v], metadata=label)
    data = AC.ArrayData(ree, 1, AC.BufferSlice[]; children=[e, d], nullcount=0)
    schema = AC.Schema([f])
    io = IOBuffer()
    write(io, Arrow.writestream(schema, [AC.RecordBatch(schema, [data], 1)]))
    @test_throws ArgumentError Arrow.append(io, (x=[Amount(2)],))
    # Values whose storage converts again are not converted twice.
    t = Arrow.Table(Arrow.tobuffer((x=[Price(2)],)))
    @test t.x == [Price(2)]
    @test_throws ArgumentError Arrow.tobuffer(t)
end

@testset "large labelled columns read within the default limits" begin
    n = 300_000
    for x in (
        [Point(i, i) for i = 1:n],
        [i % 2 == 0 ? missing : Point(i, i) for i = 1:n],
        [(p=Point(i, i),) for i = 1:n],
        [Counter(i) for i = 1:n],
        [(i, Float64(i)) for i = 1:n],
        [Symbol('a' + i % 26) for i = 1:n],
        [(k=Symbol('a' + i % 26),) for i = 1:n],
        [event(i) for i = 1:(n ÷ 3)],
    )
        bytes = take!(Arrow.tobuffer((; x)))
        @test isequal(Arrow.Table(bytes).x, x)
        # Reading converts columns, not one boxed value at a time.
        @test (@allocated Arrow.Table(bytes)) < 400 * length(x)
    end
end

end # module
