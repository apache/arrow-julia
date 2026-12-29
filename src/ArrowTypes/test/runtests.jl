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

# Package hygiene. Aqua reports every method on `Type{Union{Missing,T}}` or
# `Type{NTuple{N,T}}` as having an unbound parameter, because `Missing` and `Tuple{}`
# match them without a `T`. "Types that leave a Union or NTuple parameter unbound"
# in tests.jl checks that those types reach methods of their own.
@testset "Aqua" begin
    Aqua.test_all(ArrowTypes; unbound_args=false)
end
