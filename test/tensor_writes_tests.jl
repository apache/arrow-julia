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

# The storage type is inferred from the lowered values.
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
        [[Date(2020) Date(2021)], missing],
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
        @test isequal(collect(Arrow.Table(bytesof((; x=v); batchsize=1)).x), v)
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
    end

    @testset "columns without an array declare the size zero" begin
        t = Arrow.Table(bytesof((e=Matrix{Int}[],)))
        @test eltype(t.e) == Matrix{Int} && isempty(t.e)
        t = Arrow.Table(bytesof((; m=Union{Missing,Matrix{Int}}[missing])))
        @test eltype(t.m) == Union{Missing,Matrix{Int}} && ismissing(only(t.m))
    end

    @testset "nested arrays" begin
        for v in ([[A, 2A], [3A]], [(a=1, m=A), missing, (a=2, m=2A)])
            @test isequal(collect(Arrow.Table(bytesof((; x=v))).x), v)
        end
    end

    @testset "arrays with a mapping write as it says" begin
        tags = [TaggedArray("a"), TaggedArray("b")]
        for v in (tags, AbstractMatrix{Int}[tags...], AbstractMatrix[tags...])
            @test Arrow.Table(bytesof((; x=v))).x == ["a", "b"]
        end
        @test Arrow.Table(bytesof((; x=[AbstractMatrix{Int}[tags...]]))).x == [["a", "b"]]
        @test Arrow.Table(bytesof((; x=[FieldsArray(1, 2)]))).x == [(a=1, b=2)]
        mapped = Arrow.Table(bytesof((x=AbstractMatrix{Int}[tags...],); dictencode=true))
        @test mapped.x isa Arrow.DictEncoded
        @test mapped.x == ["a", "b"]
    end

    @testset "the element mapping must produce a flat field" begin
        x = [missing, fill(TensorElement(42), 1, 2)]
        for batchsize in (1, 2)
            t = Arrow.Table(bytesof((; x); batchsize))
            @test isequal(t.x, [missing, [42 42]])
        end
        nested = fill(TensorElement([1, 2]), 1, 2)
        @test_throws "column x holds Matrix{TensorElement}" bytesof((x=[nested],))
        mixed = [TensorElement(1) TensorElement([2])]
        @test_throws "column x holds Matrix{TensorElement}" bytesof((x=[mixed],))
        promoted = [TensorElement(Int8(1)) TensorElement(Int16(2))]
        for batchsize in (1, 2)
            t = Arrow.Table(bytesof((x=[missing, promoted],); batchsize))
            @test t.x[2] isa Matrix{Int16}
            @test isequal(t.x, [missing, [1 2]])
        end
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
        for wrap in (identity, x -> [x])
            Arrow.Writer(IOBuffer()) do w
                Arrow.write(w, (x=wrap([["a" "b"]]),))
                for m in ([:c :d], Any[:c :d], Any[:c "d"])
                    @test_throws "column x" Arrow.write(w, (x=wrap([m]),))
                end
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
end
