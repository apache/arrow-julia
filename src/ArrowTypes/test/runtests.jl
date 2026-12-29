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

using Test, Aqua, ArrowTypes, UUIDs, Sockets, OffsetArrays

include("tests.jl")

@testset "Aqua" begin
    Aqua.test_all(ArrowTypes; unbound_args=false)

    # Union and NTuple signatures can lose T when they collapse to a null type
    # or Tuple{}. tests.jl checks the more specific methods for those cases.
    nullable = (Union{Missing,Int}, Union{Nothing,Int}, Union{Missing,Nothing,Int})
    known = [which(ArrowTypes.ArrowType, (Type{Union{Missing,Int}},))]
    for f in (ArrowTypes.arrowname, ArrowTypes.arrowmetadata, ArrowTypes.default),
        T in nullable

        push!(known, which(f, (Type{T},)))
    end
    for f in (ArrowTypes.ArrowKind, ArrowTypes.arrowname, ArrowTypes.default)
        push!(known, which(f, (Type{NTuple{2,Int}},)))
    end
    @test isempty(setdiff(Test.detect_unbound_args(ArrowTypes), known))
end
