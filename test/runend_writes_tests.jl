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

# Writing Julia columns run-end encoded (`Arrow.RunEndEncode`).

using Test, Arrow, Tables, Dates, UUIDs, PooledArrays, CategoricalArrays

@testset "run-end encoded writes" begin
    AC = Arrow.AC
    bytesof(t; kw...) = take!(Arrow.write(IOBuffer(), t; kw...))
    fieldof(bytes) = only(getfield(Arrow.Table(bytes), :schema).fields)
    marked(v; kw...) = bytesof((; x=Arrow.RunEndEncode(v)); kw...)

    @testset "runs of $(eltype(v)) values" for (v, runends) in [
        ([1, 1, 2, 2, 2], [2, 5]),
        ([1, 1, missing, missing, 2], [2, 4, 5]),
        ([missing, missing], [2]),
        (["a", "a", "a string of over 12 bytes"], [2, 3]),
        (SubString.(["ab", "ab", "b"], 1), [2, 3]),
        ([true, true, false], [2, 3]),
        ([Date(2020), Date(2020)], [2]),
        # Runs keep each value's bits.
        ([NaN, NaN, 0.0, -0.0], [2, 3, 4]),
        ([[1, 2], [1, 2], [3]], [2, 3]),
        ([(a=1,), (a=1,), (a=2,)], [2, 3]),
        (Any[1, 1, 1], [3]),
        (PooledArray(["a", "a", "b"]), [2, 3]),
        (categorical(["a", "a", "b"]), [2, 3]),
        (view([0, 1, 1, 2], 2:4), [2, 3]),
    ]
        bytes = marked(v)
        f = fieldof(bytes)
        @test f.type isa AC.RunEndEncodedType
        @test f.children[1].type == AC.IntType(32, true) && !f.children[1].nullable
        @test f.nullable == any(ismissing, v)
        x = Arrow.Table(bytes).x
        @test x isa Arrow.RunEndEncoded && x.runends == runends
        @test isequal(collect(x), collect(v))
        # A rewrite, and marking the column read, keep the runs.
        @test Arrow.Table(bytesof(Arrow.Table(bytes))).x.runends == runends
        @test Arrow.Table(marked(x)).x.runends == runends
    end

    @testset "labelled values" begin
        for v in ([:a, :a, :b], fill(UUID(1), 3), [:a, missing, :a])
            bytes = marked(v)
            @test fieldof(bytes).type isa AC.RunEndEncodedType
            @test isequal(Arrow.Table(bytes).x, v)
            @test eltype(Arrow.Table(bytes).x) == eltype(v)
        end
    end

    @testset "empty columns, batches, and dictencode" begin
        for v in (Int[], Union{Missing,Int}[])
            bytes = marked(v)
            @test fieldof(bytes).type isa AC.RunEndEncodedType
            @test Arrow.Table(bytes).x == v && eltype(Arrow.Table(bytes).x) == eltype(v)
        end
        bytes = marked([1, 1, 1, 2, 2]; batchsize=2)
        @test [b.x.runends for b in Arrow.Stream(bytes)] == [[2], [1, 2], [1]]
        @test Arrow.Table(bytes).x == [1, 1, 1, 2, 2]
        for dictencode in (true, :x, false)
            bytes = marked([1, 1, 2]; dictencode)
            @test fieldof(bytes).type isa AC.RunEndEncodedType
        end
    end

    @testset "the schema decides a later table's encoding" begin
        io = IOBuffer()
        Arrow.Writer(io) do w
            Arrow.write(w, (; x=Arrow.RunEndEncode([1, 1, 2])))
            Arrow.write(w, (; x=[missing, 3, 3]))
            Arrow.write(w, (; x=Arrow.RunEndEncode(Int32[4, 4])))
            Arrow.write(w, (; x=Int32[4]))
            Arrow.write(w, (; x=[missing]))
            Arrow.write(w, (; x=Arrow.RunEndEncode([missing])))
            @test_throws "x.values" Arrow.write(w, (; x=Arrow.RunEndEncode(["a"])))
        end
        bytes = take!(io)
        @test [b.x.runends for b in Arrow.Stream(bytes)] == [[2, 3], [1, 3], [2], [1], [1], [1]]
        @test isequal(
            Arrow.Table(bytes).x,
            [1, 1, 2, missing, 3, 3, 4, 4, 4, missing, missing],
        )
        for first in ([1, 1], Arrow.DictEncode([1, 1]))
            io = IOBuffer()
            Arrow.Writer(io) do w
                Arrow.write(w, (; x=first))
                Arrow.write(w, (; x=Arrow.RunEndEncode([2, 2])))
            end
            @test Arrow.Table(take!(io)).x == [1, 1, 2, 2]
        end
        io = IOBuffer()
        Arrow.write(io, (; x=Arrow.RunEndEncode([1, 1])); file=false)
        Arrow.append(io, (; x=[2, 2]))
        @test Arrow.Table(take!(io)).x == [1, 1, 2, 2]
    end
end
