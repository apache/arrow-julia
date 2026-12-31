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
import ArrowTypes, DataAPI, DataFrames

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

@testset "batches that differ in undeclared nulls" begin
    # The second batch holds a null that its field does not declare.
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a", "b"])...)
    branch, _ = labelled("u", Symbol, uf, ud)
    none, valid = AC.BufferSlice(), AC._bitmapbuffer([true, false])
    int, clock = AC.IntType(64, true), AC.TimeType(AC.MICROSECOND, 64)
    leaf(t, x, null) =
        AC.ArrayData(t, 2, [null ? valid : none, AC._databuffer(x)]; nullcount=Int(null))
    offsets = [none, AC._databuffer(Int32[0, 1, 2])]
    nest(t, ds, buffers) = AC.ArrayData(t, 2, buffers; children=ds, nullcount=0)
    item(t, name) = AC.Field(name, t; nullable=false)
    entries(t) = AC.Field(
        "entries",
        AC.StructType();
        nullable=false,
        children=[item(t, "key"), item(t, "value")],
    )
    layouts = (
        t -> (AC.ListType(false), [item(t, "item")], d -> [d], offsets),
        t -> (AC.FixedSizeListType(1), [item(t, "item")], d -> [d], [none]),
        t -> (AC.StructType(), [item(t, "v")], d -> [d], [none]),
        t -> (
            AC.MapType(false),
            [entries(t)],
            d -> [nest(AC.StructType(), [leaf(t, Int64[1, 2], false), d], [none])],
            offsets,
        ),
    )
    # A fixed-size list's rows are tuples only while no value is missing.
    listed(c) = c isa Tuple ? collect(c) : c
    codes = [none, AC._databuffer(Int8[0, 1])]
    ids = AC._databuffer(Int8[1, 0])
    for layout in layouts, t in (int, clock)
        nt, children, wrap, buffers = layout(t)
        value(k) = nest(nt, wrap(leaf(t, Int64[k, k + 1], k == 3)), buffers)
        dt = AC.DictionaryType(AC.IntType(8, true), nt, false)
        dict(k) = AC.ArrayData(dt, 2, codes; dictionary=value(k), nullcount=0)
        ut = AC.UnionType(AC.SparseMode, Int8[0, 1])
        union(k) = AC.ArrayData(ut, 2, [ids]; children=[value(k), ud], nullcount=0)
        vf = AC.Field("c", nt; nullable=false, children)
        cases = (
            (AC.Field("c", dt; nullable=false, children), dict),
            (AC.Field("c", ut; nullable=false, children=[vf, branch]), union),
        )
        plain = nothing
        for (cf, build) in cases
            f = AC.Field("x", AC.StructType(); nullable=false, children=[uf, cf])
            schema = AC.Schema([f])
            batches = map([1, 3]) do k
                d = nest(f.type, [ud, build(k)], [none])
                return AC.RecordBatch(schema, [d], 2)
            end
            # A file cannot replace a dictionary; a stream can.
            bytes = Arrow.writestream(schema, batches)
            alone = [Arrow.Table(Arrow.writestream(schema, [b])).x for b in batches]
            x = Arrow.Table(bytes).x
            @test [r.u for r in x] == [:a, :b, :a, :b]
            @test isequal([listed(r.c) for r in x], [listed(r.c) for b in alone for r in b])
            build === dict && (plain = [listed(r.c) for r in x])
            @test all(isequal(b.x, x) for (b, x) in zip(Arrow.Stream(bytes), alone))
        end
        # The run-end encoded values of a pool.
        rf, rd = AC.fromjulia("run_ends", Int32[1, 2])
        values = AC.Field("values", nt; nullable=false, children)
        ret = AC.RunEndEncodedType()
        dt = AC.DictionaryType(AC.IntType(8, true), ret, false)
        cf = AC.Field("c", dt; nullable=false, children=[rf, values])
        f = AC.Field("x", AC.StructType(); nullable=false, children=[uf, cf])
        schema = AC.Schema([f])
        batches = map([1, 3]) do k
            pool = AC.ArrayData(ret, 2, AC.BufferSlice[]; children=[rd, value(k)], nullcount=0)
            cd = AC.ArrayData(dt, 2, codes; dictionary=pool, nullcount=0)
            return AC.RecordBatch(schema, [nest(f.type, [ud, cd], [none])], 2)
        end
        x = Arrow.Table(Arrow.writestream(schema, batches)).x
        @test isequal([listed(r.c) for r in x], plain)
    end
end

@testset "union branches that differ only in undeclared nulls" begin
    # `list<int64 or string>` before `list<int64>`, whose second batch holds a null.
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a", "b"])...)
    none, int = AC.BufferSlice(), AC.IntType(64, true)
    offsets = [none, AC._databuffer(Int32[0, 1, 2])]
    list = AC.ListType(false)
    nest(t, ds, buffers) = AC.ArrayData(t, 2, buffers; children=ds, nullcount=0)
    ids(x) = [AC._databuffer(Int8[x...])]
    ut = AC.UnionType(AC.SparseMode, Int8[0, 1])
    sf, sd = AC.fromjulia("s", ["y", "z"])
    ints(x...) = nest(int, AC.ArrayData[], [none, AC._databuffer(Int64[x...])])
    inner = AC.Field(
        "item",
        ut;
        nullable=true,
        children=[AC.Field("i", int; nullable=true), sf],
    )
    plain = AC.Field("item", int; nullable=false)
    af = AC.Field("a", list; nullable=false, children=[inner])
    bf = AC.Field("b", list; nullable=false, children=[plain])
    cf = AC.Field("c", ut; nullable=false, children=[af, bf])
    f = AC.Field("x", AC.StructType(); nullable=false, children=[uf, cf])
    schema = AC.Schema([f])
    batches = map((false, true)) do null
        a = nest(list, [nest(ut, [ints(5, 6), sd], ids((0, 1)))], offsets)
        valid = null ? AC._bitmapbuffer([true, false]) : none
        bits =
            AC.ArrayData(int, 2, [valid, AC._databuffer([7, 8])]; nullcount=Int(null))
        cd = nest(ut, [a, nest(list, [bits], offsets)], ids((0, 1)))
        return AC.RecordBatch(schema, [nest(f.type, [ud, cd], [none])], 2)
    end
    x = Arrow.Table(Arrow.writestream(schema, collect(batches))).x
    @test isequal([r.c for r in x], [[5], [8], [5], [missing]])
end

@testset "an empty selection from a pool with undeclared nulls" begin
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a", "b"])...)
    none, int = AC.BufferSlice(), AC.IntType(64, true)
    bits = AC._bitmapbuffer([true, false])
    vd = AC.ArrayData(int, 2, [bits, AC._databuffer([7, 8])]; nullcount=1)
    children = [uf, AC.Field("v", int; nullable=false)]
    t = AC.DictionaryType(AC.IntType(8, true), AC.StructType(), false)
    pool = AC.ArrayData(AC.StructType(), 2, [none]; children=[ud, vd], nullcount=0)
    d = AC.ArrayData(t, 2, [none, AC._databuffer(Int8[0, 1])]; dictionary=pool, nullcount=0)
    schema = AC.Schema([AC.Field("x", t; nullable=false, children)])
    bytes = Arrow.writestream(schema, [AC.RecordBatch(schema, [d], 2)])
    @test isequal(Arrow.Table(bytes).x, [(u=:a, v=7), (u=:b, v=missing)])
    @test isempty(Arrow.Table(bytes; limit=0).x)
    # Batches with their own pools.
    f = only(schema.fields)
    batches = map([[7, 8], [9, 10]]) do v
        vd = AC.ArrayData(int, 2, [bits, AC._databuffer(v)]; nullcount=1)
        pool = AC.ArrayData(AC.StructType(), 2, [none]; children=[ud, vd], nullcount=0)
        codes = [none, AC._databuffer(Int8[0, 1])]
        d = AC.ArrayData(t, 2, codes; dictionary=pool, nullcount=0)
        return AC.RecordBatch(schema, [d], 2)
    end
    bytes = Arrow.writestream(schema, batches)
    @test isempty(Arrow.Table(bytes; limit=0).x)
    @test isempty(Arrow.Table(bytes; filter=Arrow.isnull(Arrow.col(:x))).x)
end

@testset "filtered map batches with different value types rewrite" begin
    # `Symbol => 1x2 tensor` maps; only the second batch has a missing element, and
    # a tensor's type shows whether it can hold one.
    kf, kd = labelled("key", Symbol, AC.fromjulia("key", ["a", "b"])...)
    none, int, st = AC.BufferSlice(), AC.IntType(64, true), AC.StructType()
    nest(t, n, ds, buffers) = AC.ArrayData(t, n, buffers; children=ds, nullcount=0)
    metadata = [
        "ARROW:extension:name" => "arrow.fixed_shape_tensor",
        "ARROW:extension:metadata" => "{\"shape\":[1,2]}",
    ]
    fixed, map_ = AC.FixedSizeListType(2), AC.MapType(false)
    item = AC.Field("item", int; nullable=true)
    vf = AC.Field("value", fixed; nullable=false, metadata, children=[item])
    entries = AC.Field("entries", st; nullable=false, children=[kf, vf])
    dt = AC.DictionaryType(AC.IntType(8, true), map_, false)
    idf = AC.Field("i", int; nullable=false)
    for t in (map_, dt)
        schema = AC.Schema([AC.Field("x", t; nullable=false, children=[entries]), idf])
        batches = map((false, true)) do null
            valid = null ? AC._bitmapbuffer([true, true, true, false]) : none
            buffers = [valid, AC._databuffer([1, 2, 3, 4])]
            items = AC.ArrayData(int, 4, buffers; nullcount=Int(null))
            pairs = nest(st, 2, [kd, nest(fixed, 2, [items], [none])], [none])
            d = nest(map_, 2, [pairs], [none, AC._databuffer(Int32[0, 1, 2])])
            if t === dt
                codes = [none, AC._databuffer(Int8[0, 1])]
                d = AC.ArrayData(dt, 2, codes; dictionary=d, nullcount=0)
            end
            ids = nest(int, 2, AC.ArrayData[], [none, AC._databuffer([1, 2] .+ 2null)])
            return AC.RecordBatch(schema, [d, ids], 2)
        end
        bytes = Arrow.writestream(schema, collect(batches))
        x = Arrow.Table(bytes).x
        id = Arrow.col(:i)
        for (filter, rows) in (
            !Arrow.isnull(Arrow.col(:x)) => 1:4,
            Arrow.colcmp(==, id, 1) => 1:1,
            Arrow.colcmp(==, id, 4) => 4:4,
        )
            selected = Arrow.Table(bytes; filter)
            @test isequal(selected.x, x[rows])
            again = Arrow.tobuffer(selected)
            @test isequal(Arrow.Table(again).x, x[rows])
            io = IOBuffer()
            write(io, bytes)
            Arrow.append(io, selected)
            @test isequal(Arrow.Table(take!(io)).x, vcat(x, x[rows]))
        end
    end
end

@testset "nulls below missing rows do not change a rewrite's union branch" begin
    # `list<int64 not null>` beside `large_list<int64>`; the missing first list
    # covers a null.
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a", "b", "c"])...)
    none, int = AC.BufferSlice(), AC.IntType(64, true)
    small, large = AC.ListType(false), AC.ListType(true)
    items = [AC._bitmapbuffer([false, true]), AC._databuffer([0, 1])]
    nulls = AC.ArrayData(int, 2, items; nullcount=1)
    buffers = [AC._bitmapbuffer([false, true]), AC._databuffer(Int32[0, 1, 2])]
    a = AC.ArrayData(small, 2, buffers; children=[nulls], nullcount=1)
    item(nullable) = [AC.Field("item", int; nullable)]
    af = AC.Field("a", small; nullable=true, children=item(false))
    empty = AC.ArrayData(int, 0, [none, AC._databuffer(Int64[])]; nullcount=0)
    buffers = [none, AC._databuffer(Int64[0])]
    b = AC.ArrayData(large, 0, buffers; children=[empty], nullcount=0)
    bf = AC.Field("b", large; nullable=true, children=item(true))
    cf, cd = AC.fromjulia("i", [8])
    for (fields, datas) in (([af, bf, cf], [a, b, cd]), ([af, cf], [a, cd]))
        k = length(fields)
        ut = AC.UnionType(AC.DenseMode, Int8.(0:(k - 1)))
        codes = Int8[0, 0, k - 1]
        buffers = [AC._databuffer(codes), AC._databuffer(Int32[0, 1, 0])]
        d = AC.ArrayData(ut, 3, buffers; children=datas, nullcount=0)
        children = [uf, AC.Field("v", ut; nullable=true, children=fields)]
        schema = AC.Schema([AC.Field("x", AC.StructType(); nullable=false, children)])
        d = AC.ArrayData(AC.StructType(), 3, [none]; children=[ud, d], nullcount=0)
        bytes = Arrow.writestream(schema, [AC.RecordBatch(schema, [d], 3)])
        x = Arrow.Table(bytes).x
        @test isequal([r.v for r in x], [missing, [1], 8])
        again = Arrow.readstream(take!(Arrow.tobuffer(Arrow.Table(bytes))))
        v = only(only(again.batches).columns).children[2]
        ids = AC.rolebuffer(v, AC.TYPE_IDS)
        @test Arrow._wrapbuffer(Int8, ids, v.offset, 3)[2:3] == codes[2:3]
    end
end

@testset "byte lists beside binary keep their union branch: $kind" for kind in
                                                                       (:list, :fixed)
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a", "b"])...)
    none, byte = AC.BufferSlice(), AC.IntType(8, false)
    offsets = AC._databuffer(Int32[0, 2])
    bytes = AC.ArrayData(byte, 2, [none, AC._databuffer([0x0b, 0x16])]; nullcount=0)
    two = AC._databuffer([0x01, 0x02])
    fixed = kind === :fixed
    list = fixed ? AC.FixedSizeListType(2) : AC.ListType(false)
    buffers = fixed ? [none] : [none, offsets]
    a = AC.ArrayData(list, 1, buffers; children=[bytes], nullcount=0)
    items = [AC.Field("item", byte; nullable=false)]
    af = AC.Field("a", list; nullable=false, children=items)
    binary = fixed ? AC.FixedSizeBinaryType(2) : AC.BinaryType(false)
    b = AC.ArrayData(binary, 1, fixed ? [none, two] : [none, offsets, two]; nullcount=0)
    bf = AC.Field("b", binary; nullable=false)
    for (f2, d2, v2) in ((bf, b, [0x01, 0x02]), (AC.fromjulia("i", [8])..., 8))
        ut = AC.UnionType(AC.DenseMode, Int8[0, 1])
        buffers = [AC._databuffer(Int8[0, 1]), AC._databuffer(Int32[0, 0])]
        d = AC.ArrayData(ut, 2, buffers; children=[a, d2], nullcount=0)
        children = [uf, AC.Field("v", ut; nullable=true, children=[af, f2])]
        schema = AC.Schema([AC.Field("x", AC.StructType(); nullable=false, children)])
        d = AC.ArrayData(AC.StructType(), 2, [none]; children=[ud, d], nullcount=0)
        source = Arrow.writestream(schema, [AC.RecordBatch(schema, [d], 2)])
        value(x) = x isa Tuple ? collect(x) : x
        for table in (Arrow.Table(source), copy(Arrow.Table(source)))
            again = take!(Arrow.tobuffer(table))
            @test [value(r.v) for r in Arrow.Table(again).x] == [[0x0b, 0x16], v2]
            v = only(only(Arrow.readstream(again).batches).columns).children[2]
            ids = AC.rolebuffer(v, AC.TYPE_IDS)
            @test Arrow._wrapbuffer(Int8, ids, v.offset, 2) == [0, 1]
        end
    end
end

@testset "binary beside byte lists keeps its union branch in a list view" begin
    # A list view of nested values reads its binary values as plain byte vectors.
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a"])...)
    none, byte, list = AC.BufferSlice(), AC.IntType(8, false), AC.ListType(false)
    offsets, two = AC._databuffer(Int32[0, 2]), AC._databuffer([0x01, 0x02])
    binary = AC.BinaryType(false)
    b = AC.ArrayData(binary, 1, [none, offsets, two]; nullcount=0)
    bytes = AC.ArrayData(byte, 2, [none, two]; nullcount=0)
    a = AC.ArrayData(list, 1, [none, offsets]; children=[bytes], nullcount=0)
    items = [AC.Field("item", byte; nullable=false)]
    af = AC.Field("a", list; nullable=false, children=items)
    ut = AC.UnionType(AC.DenseMode, Int8[0, 1, 2])
    buffers = [AC._databuffer(Int8[0, 1, 2]), AC._databuffer(Int32[0, 0, 0])]
    d = AC.ArrayData(ut, 3, buffers; children=[b, a, ud], nullcount=0)
    children = [AC.Field("b", binary; nullable=false), af, uf]
    item = AC.Field("item", ut; nullable=true, children)
    t = AC.ListViewType(false)
    buffers = [none, AC._databuffer(Int32[0]), AC._databuffer(Int32[3])]
    d = AC.ArrayData(t, 1, buffers; children=[d], nullcount=0)
    schema = AC.Schema([AC.Field("x", t; nullable=false, children=[item])])
    source = Arrow.writestream(schema, [AC.RecordBatch(schema, [d], 1)])
    for table in (Arrow.Table(source), copy(Arrow.Table(source)))
        again = Arrow.readstream(take!(Arrow.tobuffer(table)))
        v = only(only(only(again.batches).columns).children)
        ids = AC.rolebuffer(v, AC.TYPE_IDS)
        @test Arrow._wrapbuffer(Int8, ids, v.offset, 3)[[1, 3]] == [0, 2]
    end
end

@testset "nullable byte lists keep their union branch" begin
    x = Union{Vector{Union{Missing,UInt8}},Symbol}[Union{Missing,UInt8}[], :cat]
    t = Arrow.Table(Arrow.tobuffer((; x)))
    @test Arrow.Table(Arrow.tobuffer(t)).x == x
    @test Arrow.Table(Arrow.tobuffer(copy(t))).x == x
end

@testset "tensors of dictionary values with a null level" begin
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a", "b"])...)
    none, int, st = AC.BufferSlice(), AC.IntType(64, true), AC.StructType()
    bits(x...) = AC._bitmapbuffer(Bool[x...])
    pool = AC.ArrayData(int, 2, [bits(1, 0), AC._databuffer([3, 0])]; nullcount=1)
    dt = AC.DictionaryType(AC.IntType(8, true), int, false)
    codes = [bits(1, 1, 0, 0), AC._databuffer(Int8[0, 1, 0, 0])]
    items = AC.ArrayData(dt, 4, codes; dictionary=pool, nullcount=2)
    t = AC.FixedSizeListType(2)
    d = AC.ArrayData(t, 2, [bits(1, 0)]; children=[items], nullcount=1)
    metadata = [
        "ARROW:extension:name" => "arrow.fixed_shape_tensor",
        "ARROW:extension:metadata" => "{\"shape\":[1,2]}",
    ]
    item = AC.Field("item", dt; nullable=true)
    children = [uf, AC.Field("v", t; nullable=true, metadata, children=[item])]
    schema = AC.Schema([AC.Field("x", st; nullable=false, children)])
    d = AC.ArrayData(st, 2, [none]; children=[ud, d], nullcount=0)
    bytes = Arrow.writestream(schema, [AC.RecordBatch(schema, [d], 2)])
    @test isequal([r.v for r in Arrow.Table(bytes).x], [[3 missing], missing])
end

@testset "copies own the values of union and tuple rows" begin
    long(c) = c^20
    pair = (Symbol("s"), (long("a"), long("b")))
    dict = Arrow.DictEncode([pair, pair])
    mixed = Union{String,Symbol}[long("a"), :cat]
    for x in (mixed, [pair, pair], dict, [[mixed[1], :cat], mixed])
        bytes = take!(Arrow.tobuffer((; x)))
        expected = x isa Arrow.DictEncode ? [pair, pair] : x
        owned = copy(Arrow.Table(bytes))
        read = Arrow.read(bytes, Tables.columntable)
        fill!(bytes, 0xff)
        @test owned.x == expected
        @test read.x == expected
    end
end

@testset "copies keep the struct types of union rows" begin
    A = @NamedTuple{a::Union{Missing,Symbol}}
    B = @NamedTuple{b::Symbol, c::Union{Missing,Vector{Int64}}}
    x = Union{A,B}[A((:s,)), B((:t, [1, 2])), A((missing,)), B((:u, missing))]
    bytes = take!(Arrow.tobuffer((; x)))
    for c in (copy(Arrow.Table(bytes)), Arrow.read(bytes, Tables.columntable))
        @test isequal(c.x, x)
        @test eltype(c.x) == Union{A,B}
        @test isequal(copy(Arrow.Table(Arrow.tobuffer((; x=c.x)))).x, x)
    end
end

@testset "copies of a column own its nested rows" begin
    union = Union{Symbol,Vector{Int64}}[[11, 12], :cat]
    structs = [(s=:a, v=[11, 12]), (s=:b, v=[13, 14])]
    for x in (union, structs), batches in (1, 2)
        io = IOBuffer()
        Arrow.write(io, Tables.partitioner([(; x, i=1:2) for _ = 1:batches]))
        bytes = take!(io)
        expected = repeat(x, batches)
        full = Arrow.Table(bytes)
        kept = Arrow.Table(bytes; filter=Arrow.colcmp(>, Arrow.col(:i), 0))
        some = Arrow.Table(bytes; limit=1)
        copies = [
            copy(full.x),
            DataFrames.DataFrame(full).x,
            copy(kept.x),
            DataFrames.DataFrame(kept).x,
        ]
        head = copy(some.x)
        fill!(bytes, 0xff)
        @test all(==(expected), copies)
        @test head == expected[1:1]
        @test eltype(head) == eltype(copies[1])
    end
end

# Converts to an abstract vector type, which a list row's view already is.
struct Scores
    data::Vector{Int64}
end
ArrowTypes.ArrowType(::Type{Scores}) = Vector{Int64}
ArrowTypes.toarrow(x::Scores) = x.data
ArrowTypes.arrowname(::Type{Scores}) = :ScoresLabelledChildren
ArrowTypes.JuliaType(::Val{:ScoresLabelledChildren}) = AbstractVector{Int64}

@testset "copies own rows of an abstract type" begin
    x = Union{Scores,Vector{Int64}}[[11, 12], Scores([3, 4])]
    for batches in (1, 2)
        io = IOBuffer()
        Arrow.write(io, Tables.partitioner([(; x) for _ = 1:batches]))
        bytes = take!(io)
        full, kept = Arrow.Table(bytes), Arrow.Table(bytes; limit=1)
        copies = [copy(full.x), DataFrames.DataFrame(full).x, copy(full).x]
        head = copy(kept.x)
        fill!(bytes, 0xff)
        @test all(==(repeat([[11, 12], [3, 4]], batches)), copies)
        @test head == [[11, 12]]
    end
end

@testset "copies own rows of a requested type" begin
    x = Union{Symbol,Vector{Int64}}[[11, 12], :cat]
    bytes = take!(Arrow.tobuffer((; x)))
    t = Arrow.Table(bytes; select=[:x => AbstractVector{Int64}], limit=1)
    copies = [copy(t.x), DataFrames.DataFrame(t).x, copy(t).x]
    fill!(bytes, 0xff)
    @test all(==([[11, 12]]), copies)
end

# Equality that ignores part of the value.
struct Parity
    id::Int64
end
Base.:(==)(a::Parity, b::Parity) = iseven(a.id) == iseven(b.id)
Base.isequal(a::Parity, b::Parity) = a == b
Base.hash(x::Parity, h::UInt) = hash(iseven(x.id), h)
ArrowTypes.ArrowType(::Type{Parity}) = Int64
ArrowTypes.toarrow(x::Parity) = x.id
ArrowTypes.arrowname(::Type{Parity}) = :ParityLabelledChildren
ArrowTypes.JuliaType(::Val{:ParityLabelledChildren}) = Parity

struct AnyCase
    name::String
end
Base.:(==)(a::AnyCase, b::AnyCase) = lowercase(a.name) == lowercase(b.name)
Base.isequal(a::AnyCase, b::AnyCase) = a == b
Base.hash(x::AnyCase, h::UInt) = hash(lowercase(x.name), h)
ArrowTypes.ArrowType(::Type{AnyCase}) = String
ArrowTypes.toarrow(x::AnyCase) = x.name
ArrowTypes.arrowname(::Type{AnyCase}) = :AnyCaseLabelledChildren
ArrowTypes.JuliaType(::Val{:AnyCaseLabelledChildren}) = AnyCase

@testset "dictionary values that compare equal stay apart" begin
    for x in (Parity.([1, 3, 2, 4]), AnyCase.(["a", "A", "b", "B"]))
        stored(col) = ArrowTypes.toarrow.(col)
        encoded(x) = Arrow.Table(Arrow.tobuffer((; x=Arrow.DictEncode(x))))
        t = encoded(x)
        for col in (t.x, copy(t.x), copy(t).x, DataFrames.DataFrame(t).x, t.x[1:4])
            @test stored(col) == stored(x)
        end
        rows = copy(encoded([(; v) for v in x]).x)
        @test stored([row.v for row in rows]) == stored(x)
        parts = [encoded(x[1:2]), encoded(x[3:4]), encoded(x[2:-1:1])]
        both = Arrow.Table(Arrow.tobuffer(Tables.partitioner(parts))).x
        @test stored(both) == stored(x[[1, 2, 3, 4, 2, 1]])
        mktempdir() do dir
            path = joinpath(dir, "x.arrows")
            Arrow.write(path, (; x=Arrow.DictEncode(x[1:2])); file=false)
            Arrow.append(path, encoded(x[3:4]))
            @test stored(copy(Arrow.Table(path)).x) == stored(x)
        end
    end
end

@testset "tables with different dictionaries write to one file" begin
    names = [:a, :b, :c, :d]
    for x in (names, [(; v) for v in names], [[v] for v in names])
        encoded(x) = Arrow.Table(Arrow.tobuffer((; x=Arrow.DictEncode(x))))
        parts = [encoded(x[1:2]), encoded(x[3:4])]
        @test Arrow.Table(Arrow.tobuffer(Tables.partitioner(parts))).x == x
    end
end

@testset "empty byte lists below a union write as a fresh column" begin
    # `union<uuid, list<uint8 not null>>`; row 2 is an empty list.
    kf, kd = Arrow._constructpart("k", [UUID(1), UUID(2)])
    none, byte = AC.BufferSlice(), AC.IntType(8, false)
    items = AC.ArrayData(byte, 2, [none, AC._databuffer([0x01, 0x02])]; nullcount=0)
    list, buffers = AC.ListType(false), [none, AC._databuffer(Int32[0, 0, 2])]
    ld = AC.ArrayData(list, 2, buffers; children=[items], nullcount=0)
    children = [AC.Field("item", byte; nullable=false)]
    lf = AC.Field("l", list; nullable=false, children)
    ut, codes = AC.UnionType(AC.DenseMode, Int8[0, 1]), Int8[0, 1, 1, 0]
    buffers = [AC._databuffer(codes), AC._databuffer(Int32[0, 0, 1, 1])]
    ud = AC.ArrayData(ut, 4, buffers; children=[kd, ld], nullcount=0)
    uf = AC.Field("x", ut; nullable=false, children=[kf, lf])
    idf, idd = AC.fromjulia("i", [1, 2, 3, 4])
    schema = AC.Schema([idf, uf])
    batch = AC.RecordBatch(schema, [idd, ud], 4)
    source = Arrow.writestream(schema, [batch])
    x = Arrow.Table(source).x
    @test isequal(x, [UUID(1), UInt8[], [0x01, 0x02], UUID(2)])
    id = Arrow.col(:i)
    for rows in (1:4, 1:2, 1:1, 2:2, 4:4)
        lo, hi = Arrow.colcmp(>=, id, first(rows)), Arrow.colcmp(<=, id, last(rows))
        filter = lo & hi
        part = Arrow.Table(source; filter)
        for t in (part, copy(part))
            @test isequal(Arrow.Table(Arrow.tobuffer((; x=t.x))).x, x[rows])
            parts = Tables.partitioner([Arrow.Table(source), t])
            @test isequal(Arrow.Table(Arrow.tobuffer(parts)).x, vcat(x, x[rows]))
        end
    end
end

struct ByteCode
    code::UInt8
end
ArrowTypes.ArrowType(::Type{ByteCode}) = UInt8
ArrowTypes.toarrow(x::ByteCode) = x.code
ArrowTypes.arrowname(::Type{ByteCode}) = :ByteCodeLabelledChildren
ArrowTypes.JuliaType(::Val{:ByteCodeLabelledChildren}) = ByteCode

@testset "values stored as bytes keep their type below a union" begin
    codes = [ByteCode(0x01), ByteCode(0x02)]
    for x in (
        Union{Int,Vector{ByteCode}}[1, codes, ByteCode[]],
        Union{Int,NTuple{2,ByteCode}}[1, Tuple(codes)],
    )
        t = Arrow.Table(Arrow.tobuffer((; x)))
        for table in (t, copy(t), Arrow.Table(Arrow.tobuffer(t)))
            @test isequal(collect(table.x), x)
        end
    end
end

@testset "a label without a Julia type keeps the dictionary" begin
    opaque = """{"type_name":"code","vendor_name":"source"}"""
    metadata = ["ARROW:extension:name" => "arrow.opaque"]
    push!(metadata, "ARROW:extension:metadata" => opaque)
    encode(x) = take!(Arrow.tobuffer((; x); colmetadata=(; x=metadata)))
    values = ["a"^32, "a"^32, "b"^32]
    for x in (values, Vector{UInt8}.(values))
        bytes = encode(Arrow.DictEncode(x))
        t = Arrow.Table(bytes)
        @test t.x isa Arrow.DictEncoded
        @test Arrow.Table(bytes; limit=0).x isa Arrow.DictEncoded
        copies = (copy(t).x, copy(t.x), DataFrames.DataFrame(t).x)
        copyto!(bytes, encode(Arrow.DictEncode(reverse(x))))
        @test t.x == reverse(x)
        @test all(==(x), copies)
    end
end

@testset "copied maps with sorted keys rewrite" begin
    none, t = AC.BufferSlice(), AC.MapType(true)
    names = ["k$i" for i = 10:40]
    for (kf, kd) in
        (labelled("key", Symbol, AC.fromjulia("key", names)...), AC.fromjulia("key", names))
        ids = [UUID(i) for i = 1:31]
        vf, vd = Arrow._constructpart("value", ids)
        entries = AC.Field("entries", AC.StructType(); nullable=false, children=[kf, vf])
        d = AC.ArrayData(AC.StructType(), 31, [none]; children=[kd, vd], nullcount=0)
        field = AC.Field("x", t; nullable=false, children=[entries])
        offsets = AC._databuffer(Int32[0, 29, 31])
        d = AC.ArrayData(t, 2, [none, offsets]; children=[d], nullcount=0)
        schema = AC.Schema([field])
        read = Arrow.Table(Arrow.writestream(schema, [AC.RecordBatch(schema, [d], 2)]))
        bytes = take!(Arrow.tobuffer(copy(read)))
        @test Arrow.readstream(bytes).schema.fields[1].type == t
        back = Arrow.Table(bytes)
        @test [collect(row) for row in back.x] == [collect(row) for row in read.x]
    end
end

@testset "tensors of times outside the selection" begin
    x = [missing, [Time(1) Time(2)]]
    bytes = take!(Arrow.tobuffer((; x, i=[1, 2])))
    @test only(Arrow.Table(bytes; limit=1).x) === missing
    @test only(Arrow.Table(bytes; limit=1, offset=1).x) == x[2]
end

@testset "a nested dictionary whose values are all missing rewrites" begin
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a", "b"])...)
    none, st = AC.BufferSlice(), AC.StructType()
    pf, pd = AC.fromjulia("p", ["y", "z"])
    pool = AC.ArrayData(st, 2, [none]; children=[pd], nullcount=0)
    t = AC.DictionaryType(AC.IntType(8, true), st, false)
    codes = [AC._bitmapbuffer([false, false]), AC._databuffer(Int8[0, 0])]
    d = AC.ArrayData(t, 2, codes; dictionary=pool, nullcount=2)
    children = [uf, AC.Field("v", t; nullable=true, children=[pf])]
    schema = AC.Schema([AC.Field("x", st; nullable=false, children)])
    d = AC.ArrayData(st, 2, [none]; children=[ud, d], nullcount=0)
    source = Arrow.writestream(schema, [AC.RecordBatch(schema, [d], 2)])
    x = Arrow.Table(Arrow.tobuffer(Arrow.Table(source))).x
    @test isequal(x, [(u=:a, v=missing), (u=:b, v=missing)])
end

@testset "maps declared as abstract dictionaries" begin
    A = AbstractDict{String,Int}
    x = Union{Missing,A}[missing, Dict("a" => 1)]
    @test isempty(Arrow.Table(Arrow.tobuffer((x=A[],))).x)
    @test isequal(Arrow.Table(Arrow.tobuffer((; x); batchsize=1)).x, x)
    P = Base.Pairs{Int,Int}
    @test isempty(Arrow.Table(Arrow.tobuffer((x=P[],))).x)
    @test only(Arrow.Table(Arrow.tobuffer((x=Union{Missing,P}[missing],))).x) === missing
end

@testset "undeclared nulls below missing rows: $kind" for kind in
                                                          (:utf8, :large, :view, :dict)
    # The missing first row of batch one covers a null; both batches share a pool.
    uf, ud = labelled("u", Symbol, AC.fromjulia("u", ["a", "b"])...)
    none, bits = AC.BufferSlice(), AC._bitmapbuffer([false, true])
    text, st = AC._databuffer(Vector{UInt8}("firstsecond")), AC.StructType()
    pool = last(AC.fromjulia("v", ["first", "second"]))
    t =
        kind === :dict ? AC.DictionaryType(AC.IntType(8, true), AC.Utf8Type(false), false) :
        kind === :view ? AC.ViewType(true) : AC.Utf8Type(kind === :large)
    function value(null)
        nullcount = Int(null)
        valid = null ? bits : none
        if kind === :dict
            codes = AC._databuffer(null ? Int8[0, 0] : Int8[0, 1])
            return AC.ArrayData(t, 2, [valid, codes]; dictionary=pool, nullcount)
        elseif kind === :view
            word(s) = foldr((b, x) -> x << 8 | b, Vector{UInt8}(s); init=UInt128(0))
            views = [UInt128(5) | word("first") << 32, UInt128(6) | word("second") << 32]
            return AC.ArrayData(t, 2, [valid, AC._databuffer(views)]; nullcount)
        end
        O = kind === :large ? Int64 : Int32
        return AC.ArrayData(t, 2, [valid, AC._databuffer(O[0, 5, 11]), text]; nullcount)
    end
    children = [uf, AC.Field("v", t; nullable=false)]
    schema = AC.Schema([AC.Field("x", st; nullable=true, children)])
    batches = map((true, false)) do null
        d = AC.ArrayData(
            st,
            2,
            [null ? bits : none];
            children=[ud, value(null)],
            nullcount=Int(null),
        )
        return AC.RecordBatch(schema, [d], 2)
    end
    bytes = Arrow.writestream(schema, collect(batches))
    second = kind === :dict ? "first" : "second"
    rows = [missing, (u=:b, v=second), (u=:a, v="first"), (u=:b, v="second")]
    for stringtype in (Arrow.DataStrings.DataString, String)
        @test isequal(Arrow.Table(bytes; stringtype).x, rows)
        filter = !Arrow.isnull(Arrow.col(:x))
        @test isequal(Arrow.Table(bytes; stringtype, filter).x, rows[2:4])
        @test isequal(Arrow.Table(bytes; stringtype, filter, limit=3).x, rows[2:4])
    end
end

@testset "empty labelled strings through the C interface" begin
    for x in ([Symbol("")], [(1, Symbol(""))], [(k=Symbol(""),), missing])
        ptrs = Arrow.to_c_data((; x))
        try
            @test isequal(Arrow.Table(ptrs...).x, x)
        finally
            Arrow.free_c_data!(ptrs...)
        end
    end
end

@testset "batches read by several tasks share a dictionary" begin
    levels = [string("level", i) for i = 1:500]
    parts = [(x=Arrow.DictEncode(levels), k=isodd.(1:500)) for _ = 1:4]
    bytes = take!(Arrow.write(IOBuffer(), Tables.partitioner(parts)))
    for _ = 1:20
        x = Arrow.Table(bytes; filter=Arrow.colcmp(==, Arrow.col(:k), true), ntasks=4).x
        @test DataAPI.refpool(x) !== nothing
    end
end

@testset "rows declared as plain named tuples" begin
    rows = NamedTuple[(a=1,)]
    for x in ([rows], Arrow.DictEncode(rows))
        @test only(Iterators.flatten((roundtrip(x),))) in ([(a=1,)], (a=1,))
    end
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
        @test seen == [1, 3, 4]
    end
end

@testset "labelled dictionaries rewrite their unused levels" begin
    nlevels(bytes) = Int(Arrow.readstream(bytes).batches[1].columns[1].dictionary.len)
    for pool in ([:a, :b, :c], [(k=:a,), (k=:b,), (k=:c,)])
        bytes = take!(Arrow.tobuffer((; x=PooledArray(pool)[1:2])))
        for kw in ((;), (; limit=1), (; limit=0))
            t = Arrow.Table(bytes; kw...)
            @test t.x == pool[1:length(t.x)]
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
