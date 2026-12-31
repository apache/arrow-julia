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

# Writing columns of same-size arrays as `arrow.fixed_shape_tensor`.

using Test, Arrow, Tables, Dates, UUIDs, PooledArrays, ArrowTypes
import DataDecimals

# Arrays with a mapping, and with a layout, of their own.
struct TaggedArray <: AbstractMatrix{Int}
    tag::String
end
Base.size(::TaggedArray) = (1, 2)
Base.getindex(::TaggedArray, i::Int, j::Int) = j
ArrowTypes.ArrowType(::Type{TaggedArray}) = String
ArrowTypes.toarrow(x::TaggedArray) = x.tag
struct FieldsArray <: AbstractMatrix{Int}
    a::Int
    b::Int
end
Base.size(::FieldsArray) = (1, 2)
Base.getindex(::FieldsArray, i::Int, j::Int) = j
ArrowTypes.ArrowKind(::Type{FieldsArray}) = ArrowTypes.StructKind()
struct OffsetFields <: AbstractMatrix{Int}
    a::Int
    b::Int
end
Base.size(::OffsetFields) = (1, 2)
Base.axes(::OffsetFields) = (0:0, 1:2)
Base.getindex(::OffsetFields, i::Int, j::Int) = j
ArrowTypes.ArrowKind(::Type{OffsetFields}) = ArrowTypes.StructKind()

@enum TensorFlag TensorOff TensorOn
struct TensorElement
    value::Any
end
ArrowTypes.ArrowType(::Type{TensorElement}) = Any
ArrowTypes.toarrow(x::TensorElement) = x.value

struct OversizedTensor{T,N} <: AbstractArray{T,N} end
Base.size(::OversizedTensor{T,N}) where {T,N} = ntuple(_ -> 1 << 16, N)
Base.getindex(::OversizedTensor, ::Int...) = error("read an oversized array")

struct TensorMatrix{K} <: AbstractMatrix{Int} end
Base.size(::TensorMatrix) = (1, 2)
Base.getindex(::TensorMatrix{K}, i::Int, j::Int) where {K} = K + j

@testset "tensor writes" begin
    AC = Arrow.AC
    bytesof(t; kw...) = take!(Arrow.write(IOBuffer(), t; kw...))
    fieldof(bytes) = only(getfield(Arrow.Table(bytes), :schema).fields)
    A = [1 2 3; 4 5 6]

    @testset "$(eltype(v)) columns" for v in [
        [A, 2A],
        [Float32.(A), Float32.(A)],
        [reshape(1:24, 2, 3, 4), reshape(24:-1:1, 2, 3, 4)],
        [fill(1), fill(2)],
        [missing, A, missing, 2A],
        [[1 missing; 3 4], [1 2; 3 missing]],
        [[1 missing; 3 4], missing],
        [["a" "a string of over 12 bytes"], missing],
        [AbstractString["a" SubString("b", 1)], missing],
        [[Date(2020) Date(2021)], missing],
        [missing, [Time(1) Time(2)]],
        [missing, [Second(3) missing]],
        [missing, fill(reinterpret(DataDecimals.Decimal{8,2,Int128}, Int128(123)), 1, 2)],
        [trues(2, 2), falses(2, 2)],
        [UInt8[1 2; 3 4], missing],
        Any[A, missing],
        [Any[1 2], missing],
        AbstractMatrix{Float64}[[1.0 2.0], [1.0, 2.0]'],
        [view(A, :, 2:3), view(A, :, 1:2)],
        Any[A, view(2A, :, :), missing],
        AbstractMatrix[A, 2A],
        [zeros(0, 3), zeros(0, 3)],
        [fill(missing, 2, 3), missing],
    ]
        bytes = bytesof((; x=v))
        t = Arrow.Table(bytes)
        @test isequal(collect(t.x), v)
        @test all(x -> ismissing(x) || x isa Array, t.x)
        # A rewrite keeps the bytes; copies write the same field.
        @test bytesof(t) == bytes
        @test isequal(collect(Arrow.Table(bytesof(copy(t))).x), v)
        # One row per batch: a batch of missing rows still knows the size.
        batches = Arrow.Table(bytesof((; x=v); batchsize=1))
        @test isequal(collect(batches.x), v)
        @test isequal(Arrow.Table(bytesof(batches; batchsize=1)).x, v)
    end

    @testset "the field is the canonical extension, in row-major order" begin
        bytes = bytesof((; x=[A, missing]))
        f = fieldof(bytes)
        @test f.type == AC.FixedSizeListType(6) && f.nullable
        @test collect(f.metadata) == [
            "ARROW:extension:name" => "arrow.fixed_shape_tensor",
            "ARROW:extension:metadata" => "{\"shape\":[2,3]}",
        ]
        @test f.children[1].name == "item" && !f.children[1].nullable
        _, d = Arrow._constructcolumn(:x, [A])
        @test AC.materialize(f.children[1], d.children[1]) == 1:6
        # The array implementations need no inferred Union when the common
        # element type and rank are already declared.
        x = AbstractMatrix{Int}[TensorMatrix{i}() for i = 1:9]
        @test Arrow.Table(bytesof((; x))).x == x
        @test Arrow.Table(bytesof((x=Any[x...],); batchsize=1)).x == x
    end

    @testset "columns without an array declare the size zero" begin
        t = Arrow.Table(bytesof((e=Matrix{Int}[],)))
        @test eltype(t.e) == Matrix{Int} && isempty(t.e)
        t = Arrow.Table(bytesof((; m=Union{Missing,Matrix{Int}}[missing])))
        @test eltype(t.m) == Union{Missing,Matrix{Int}} && ismissing(only(t.m))
    end

    @testset "nested arrays" begin
        for v in (
                [[A, 2A], [3A]],
                [(a=1, m=A), missing, (a=2, m=2A)],
                [(A, "x")],
                [(A, A)],
                [(m=A, tag=:a)],
                [Dict(A => 1)],
                [Dict(1 => A)],
                Union{Matrix{Union{Missing,Int}},String}[[missing 5], "x"],
                Arrow.DictEncode([(m=[missing 5],)]),
            ),
            batchsize in (1, 3)

            err = @test_throws ArgumentError bytesof((x=v,); batchsize)
            @test occursin("column x (child ", err.value.msg)
            @test occursin("vec(x)", err.value.msg)
        end
    end

    @testset "arrays with a mapping write as it says" begin
        tags = [TaggedArray("a"), TaggedArray("b")]
        for v in (tags, AbstractMatrix{Int}[tags...], AbstractMatrix[tags...])
            @test Arrow.Table(bytesof((; x=v))).x == ["a", "b"]
        end
        @test Arrow.Table(bytesof((; x=[AbstractMatrix{Int}[tags...]]))).x == [["a", "b"]]
        @test Arrow.Table(bytesof((; x=[FieldsArray(1, 2)]))).x == [(a=1, b=2)]
        row = (m=FieldsArray(100, 200),)
        @test only(Arrow.Table(bytesof((x=[row],))).x).m == (a=100, b=200)
        mapped = Arrow.Table(bytesof((x=AbstractMatrix{Int}[tags...],); dictencode=true))
        @test mapped.x isa Arrow.DictEncoded
        @test mapped.x == ["a", "b"]
    end

    @testset "convert mapped elements first" begin
        x = [missing, fill(TensorElement(42), 1, 2)]
        for v in (
                x,
                reverse(x),
                [[TensorElement(1) TensorElement(missing)]],
                [
                    fill(TensorElement(2), 1, 2),
                    missing,
                    [TensorElement(1) TensorElement(missing)],
                ],
                [missing, fill(TensorElement(missing), 1, 2)],
                [missing, [TensorElement(Int8(1)) TensorElement(Int16(2))]],
                [Union{Int,TensorElement}[1 TensorElement(2)]],
                [[TensorOn TensorOff]],
                [Union{TensorElement,AbstractString}["a" "b"]],
            ),
            mark in (identity, Arrow.RunEndEncode),
            batchsize in (1, 2, 3)

            err = @test_throws ArgumentError bytesof((x=mark(v),); batchsize)
            @test occursin("column x", err.value.msg) &&
                  occursin("convert the elements", err.value.msg)
        end
        nested = fill(TensorElement([1, 2]), 1, 2)
        @test_throws "column x holds Matrix{TensorElement}" bytesof((x=[nested],))
        mixed = [TensorElement(1) TensorElement([2])]
        @test_throws "column x holds Matrix{TensorElement}" bytesof((x=[mixed],))
    end

    @testset "arrays are not dictionary-encoded" begin
        for (x, kw) in [
            (PooledArray([A, 2A, A]), (;)),
            ([A, 2A, A], (; dictencode=true)),
            (Any[A, 2A, A], (; dictencode=:x)),
        ]
            bytes = bytesof((; x); kw...)
            @test fieldof(bytes).type isa AC.FixedSizeListType
            @test Arrow.Table(bytes).x == [A, 2A, A]
        end
        @test_throws "column x holds arrays" bytesof((; x=Arrow.DictEncode([A])))
        # A column that `dictencode` leaves unencoded keeps its field.
        for v in ([A, 2A], [UUID(1), UUID(2)])
            table = (; x=v, y=1:2)
            bytes = bytesof(table; colmetadata=Dict(:x => ["sensor" => "X"]))
            fields = getfield(Arrow.Table(bytes), :schema).fields
            for t in (Arrow.Table(bytes), Arrow.Table(bytes; filter=Arrow.col(:y) > 2))
                again = Arrow.Table(bytesof(t; dictencode=:x))
                f = getfield(again, :schema).fields[1]
                @test f.metadata == fields[1].metadata
                @test ("sensor" => "X") in f.metadata
            end
            emptybytes = bytesof((x=empty(v),); colmetadata=Dict(:x => ["sensor" => "X"]))
            stream = Arrow.Stream(emptybytes)
            rewritten = fieldof(bytesof(stream; dictencode=true))
            @test rewritten.metadata == fieldof(emptybytes).metadata
        end
    end

    @testset "later tables have the first one's size" begin
        io = IOBuffer()
        Arrow.Writer(io) do w
            Arrow.write(w, (; x=[A]))
            Arrow.write(w, (; x=[missing]))
            Arrow.write(w, (; x=Union{Missing,Matrix{Int}}[missing]))
            Arrow.write(w, (; x=[2A, missing]))
            @test_throws "x holds arrays of size (3, 2), but the schema has arrays of size (2, 3)" Arrow.write(
                w,
                (; x=[collect(A')]),
            )
        end
        @test isequal(collect(Arrow.Table(take!(io)).x), [A, missing, missing, 2A, missing])
        Arrow.Writer(io) do w
            Arrow.write(w, (; x=[A]))
            Arrow.write(w, (; x=Union{Missing,Matrix{Any}}[missing]))
        end
        @test isequal(Arrow.Table(take!(io)).x, [A, missing])
        @test_throws "column x" bytesof((x=[[["a" "b"]]],))
        for mark in (identity, Arrow.RunEndEncode), batchsize in (1, 3)
            # Mapped elements lower to the schema's type, as in every column.
            for (first, laters) in (
                "a" => ([:c :d], Any[:c :d], Any[:c "d"]),
                1 => (
                    [TensorElement(5) TensorElement(6)],
                    Any[TensorElement(5) 6],
                    [TensorElement(5) TensorElement(missing)],
                ),
            )
                Arrow.Writer(io; batchsize) do w
                    a = Union{Missing,typeof(first)}[first first]
                    Arrow.write(w, (x=mark([a]), y=mark([a[1]])))
                    for m in laters
                        Arrow.write(w, (x=[m], y=[m[2]]))
                        @test_throws "column x" Arrow.write(w, (x=[[m]], y=[m[2]]))
                    end
                end
                t = Arrow.Table(take!(io))
                @test isequal([m[2] for m in t.x], t.y)
                @test all(isequal(first isa Int ? 5 : "c"), [m[1] for m in t.x[2:end]])
            end
            Arrow.Writer(IOBuffer(); batchsize) do w
                Arrow.write(w, (x=mark([[1 2]]),))
                for m in (FieldsArray(100, 200), TaggedArray("tag"))
                    @test_throws "column x" Arrow.write(w, (x=[m],))
                    @test_throws "column x" Arrow.write(w, (x=Any[missing, m],))
                end
            end
            parts = Tables.partitioner(((x=mark(Any[missing, A]),), (x=[2A],)))
            t = Arrow.Table(bytesof(parts; batchsize))
            @test isequal(t.x, [missing, A, 2A])
            @test isequal(Arrow.Table(bytesof(t)).x, t.x)
        end
    end

    @testset "mapped arrays inside rows are not tensor rows" begin
        f, d = Arrow._constructcolumn(:m, Union{Missing,Matrix{Int}}[[0 0], missing])
        for (name, wrap) in (("m", x -> (m=x,)), ("1", tuple))
            child = AC.Field(name, f.type; f.nullable, f.children, f.metadata)
            row = AC.Field("z", AC.StructType(); nullable=false, children=[child])
            data = AC.ArrayData(row.type, 2, [AC.BufferSlice()]; children=[d], nullcount=0)
            schema = AC.Schema([row])
            bytes = Arrow.writestream(schema, [AC.RecordBatch(schema, [data], 2)])
            append(z) = (io=IOBuffer(); write(io, bytes); Arrow.append(io, (; z)); io)
            T(M) = typeof(wrap(zero(Int))) <: Tuple ? Tuple{M} : @NamedTuple{m::M}
            for M in (OffsetFields, FieldsArray)
                z = T(Union{Missing,M})[wrap(M(100, 200)), wrap(missing)]
                @test_throws "does not conform to the existing schema" append(z)
            end
            z = T(Union{Missing,Matrix{Int}})[wrap([3 4]), wrap(missing)]
            @test isequal(
                [r[1] for r in Arrow.Table(take!(append(z))).z],
                [[0 0], missing, [3 4], missing],
            )
        end
    end

    @testset "tensors of other writers keep their layout" begin
        # Tensors that are never written afresh: of one dimension, or of bytes.
        bin = [UInt8[i, i + 1] for i = 0:11]
        pairs = [(UInt8(i), UInt8(i + 1)) for i = 0:11]
        for (shape, items) in
            (((6,), collect(1:12)), ((6,), bin), ((2, 3), bin), ((2, 3), pairs))
            cf, cd = Arrow._constructpart("item", items)
            meta = [
                "ARROW:extension:name" => "arrow.fixed_shape_tensor",
                "ARROW:extension:metadata" => "{\"shape\":[$(join(shape, ','))]}",
            ]
            f = AC.Field(
                "x",
                AC.FixedSizeListType(6);
                nullable=true,
                metadata=meta,
                children=[cf],
            )
            sch = AC.Schema([f])
            data = AC.ArrayData(f.type, 2, [AC.BufferSlice()]; children=[cd])
            batch = AC.RecordBatch(sch, [data], 2)
            bytes = Arrow.writestream(sch, [batch, batch])
            t = Arrow.Table(bytes)
            @test size(t.x[1]) == shape
            for source in (t, Arrow.Stream(bytes))
                out = Arrow.Table(bytesof(source))
                @test isequal(out.x, t.x)
                @test Arrow._tensorshape(fieldof(bytesof(source)))[1] == shape
            end
            # Rows as read, and as plain Julia arrays.
            plain = items === bin ? map(a -> map(collect, a), t.x) : map(collect, t.x)
            for rows in (collect(t.x), plain, Any[plain...], [missing; plain])
                io = IOBuffer()
                write(io, bytes)
                Arrow.append(io, (x=rows,))
                @test isequal(Arrow.Table(take!(io)).x, [t.x; rows])
            end
        end
    end

    @testset "errors name the column" begin
        @test_throws "column x holds BigInt" bytesof((x=[fill(big(2), 1, 2)],))
        # 2^32 elements, and a product that wraps even in Int128.
        for a in (OversizedTensor{Any,2}(), OversizedTensor{Int,8}())
            @test_throws "column x holds arrays of size" bytesof((x=[a],))
        end
        emptyfield = fieldof(bytesof((x=Matrix{Int}[],)))
        meta = collect(emptyfield.metadata)
        meta[2] = "ARROW:extension:metadata" => "{\"shape\":[65536,65536,65536,65536]}"
        @test Arrow._tensorshape(
            AC.Field("x", emptyfield.type; metadata=meta, children=emptyfield.children),
        ) === nothing
        @test_throws "column x holds arrays of different sizes ((2, 3), then (3, 2) at position 3)" bytesof((;
            x=[A, missing, collect(A')],
        ))
        for v in (Any[A, Float64.(A)], Any[A, fill(1)])
            @test_throws "column x holds arrays of different element types" bytesof((; x=v))
        end
        cyclic = Matrix{Any}(undef, 1, 1)
        cyclic[1, 1] = cyclic
        for v in (
            [[:a :b]],
            [[1im 2im], missing],
            [[UUID(1) UUID(2)]],
            [Real[1 2.5]],
            [fill([1 2], 1, 2)],
            [cyclic],
        )
            T = Base.nonmissingtype(eltype(v))
            @test_throws "column x holds $T values" bytesof((; x=v))
        end
    end

    @testset "run-end encoded" begin
        for x in (
            [missing, missing, [1 2; 3 4], [1 2; 3 4], [5 6; 7 8]],
            Union{Missing,Array{String,0}}[missing, fill("a"), fill("a"), missing],
            [missing, [1 missing], [missing 5]],
            Matrix{Int}[],
        )
            for kw in ((;), (; batchsize=1), (; batchsize=2, dictencode=true))
                b = bytesof((; x=Arrow.RunEndEncode(x)); kw...)
                for bytes in (b, bytesof(Arrow.Table(b)))
                    f = fieldof(bytes)
                    @test f.type isa AC.RunEndEncodedType
                    @test isequal(collect(Arrow.Table(bytes).x), x)
                end
            end
        end
        # Runs of a column read in several batches, rewritten as one.
        x = [missing, missing, [1 2], missing, missing]
        t = Arrow.Table(bytesof((; x); batchsize=4))
        for v in (t.x, Arrow.Table(bytesof((; x=Arrow.RunEndEncode(x)); batchsize=4)).x)
            @test isequal(Arrow.Table(bytesof((; x=Arrow.RunEndEncode(v)))).x, x)
        end
        # Equal arrays are one run, and later tables follow the schema.
        io = IOBuffer()
        Arrow.Writer(io; file=false) do w
            Arrow.write(w, (; x=Arrow.RunEndEncode([[1 2], [1 2], [3 4]])))
            Arrow.write(w, (; x=[[5 6], [5 6]]))
            Arrow.write(w, (; x=[missing]))
        end
        t = Arrow.Table(take!(io))
        @test isequal(collect(t.x), [[1 2], [1 2], [3 4], [5 6], [5 6], missing])
    end
end
