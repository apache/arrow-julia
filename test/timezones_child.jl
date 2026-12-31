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

# ArrowTimeZonesExt coverage. Loading TimeZones.jl activates the extension
# for the whole process, so compat_tests.jl re-execs this file as a child:
# the parent process stays extension-free and keeps testing the
# TimeZones-free reads.
module TimeZonesExtChild

using Test, Dates, Tables, TimeZones
import Arrow
import Durations
using Durations: ZonedTimestamp
const AC = Arrow.ArrowCore

struct Stamp
    at::ZonedDateTime
end
struct AnyStamp
    at::ZonedDateTime
end
Arrow.ArrowTypes.ArrowType(::Type{Stamp}) = ZonedDateTime
Arrow.ArrowTypes.ArrowType(::Type{AnyStamp}) = Any
Arrow.ArrowTypes.toarrow(x::Union{Stamp,AnyStamp}) = x.at

# One single-column file-format buffer with a timestamp descriptor built
# directly, exercising the read side independently of the fresh writer.
function tzfile(unit, tz, values::Vector{Int64}; validity=nothing)
    t = AC.TimestampType(unit, tz)
    bufs =
        validity === nothing ? [AC.BufferSlice(), AC._databuffer(values)] :
        [AC._databuffer(validity), AC._databuffer(values)]
    d = AC.ArrayData(t, length(values), bufs; nullcount=validity === nothing ? 0 : -1)
    f = AC.Field("ts", t; nullable=validity !== nothing)
    sch = AC.Schema([f])
    return Arrow.writefile(sch, [AC.RecordBatch(sch, [d])])
end

@testset "ArrowTimeZonesExt" begin
    @test Base.get_extension(Arrow, :ArrowTimeZonesExt) !== nothing
    @test Base.get_extension(Durations, :DurationsTimeZonesExt) !== nothing
    denver = tz"America/Denver"
    Dnv = ZonedTimestamp{Millisecond,Symbol("America/Denver")}

    @testset "zoned reads are ZonedTimestamp; ZonedDateTime compares" begin
        t = Arrow.Table(tzfile(AC.MILLISECOND, "America/Denver", Int64[0, 1_000]))
        @test eltype(t.ts) == Dnv
        @test t.ts[1] == ZonedDateTime(DateTime(1970, 1, 1), denver; from_utc=true)
        @test t.ts[2] == ZonedDateTime(DateTime(1970, 1, 1, 0, 0, 1), denver; from_utc=true)
        @test ZonedDateTime(t.ts[1]) ==
              ZonedDateTime(DateTime(1970, 1, 1), denver; from_utc=true)
        # named-zone local-time operations work with TimeZones loaded
        @test hour(t.ts[1]) == 17  # 1970-01-01T00:00 UTC is 17:00 MST the day before
        @test Date(t.ts[1]) == Date(1969, 12, 31)
    end

    @testset "second unit scales" begin
        t = Arrow.Table(tzfile(AC.SECOND, "UTC", Int64[42]))
        @test eltype(t.ts) == ZonedTimestamp{Second,:UTC}
        @test t.ts[1] ==
              ZonedDateTime(DateTime(1970, 1, 1, 0, 0, 42), tz"UTC"; from_utc=true)
    end

    @testset "fresh ZonedDateTime columns write as timestamps" begin
        zs = [
            ZonedDateTime(DateTime(2020, 1, 1, 12), denver),
            ZonedDateTime(DateTime(2020, 1, 2, 12), denver),
        ]
        io = IOBuffer()
        Arrow.write(io, (; ts=zs))
        t = Arrow.Table(take!(io))
        @test eltype(t.ts) == Dnv
        @test t.ts == zs
        @test ZonedDateTime.(t.ts) == zs
        mixed =
            [ZonedDateTime(DateTime(2020), denver), ZonedDateTime(DateTime(2020), tz"UTC")]
        @test_throws ArgumentError Arrow.write(IOBuffer(), (; ts=mixed))
        io = IOBuffer()
        Arrow.write(io, (; ts=[zs[1], missing]))
        t2 = Arrow.Table(take!(io))
        @test eltype(t2.ts) == Union{Missing,Dnv}
        @test t2.ts[1] == zs[1]
        @test t2.ts[2] === missing

        # A missing tensor cannot supply the zone, even as the entire first batch.
        for batchsize in (1, 2)
            ts = [missing, reshape(zs, 1, 2)]
            nullable = [Union{Missing,ZonedDateTime}[missing missing], [zs[1] missing]]
            for mark in (identity, Arrow.RunEndEncode)
                Arrow.write(io, (ts=mark(ts),); batchsize)
                tensors = Arrow.Table(take!(io)).ts
                @test eltype(tensors) == Union{Missing,Matrix{Dnv}}
                @test isequal(tensors, ts)
                Arrow.Writer(io; batchsize) do w
                    Arrow.write(w, (ts=mark(nullable),))
                    Arrow.write(w, (ts=ts,))
                end
                table = Arrow.Table(take!(io))
                for t in (table, Arrow.Table(take!(Arrow.write(io, table; batchsize))))
                    @test eltype(t.ts) == Union{Missing,Matrix{Union{Missing,Dnv}}}
                    @test isequal(t.ts, vcat(nullable, ts))
                end
                # As in every column, a later table's times take the column's zone.
                later = [Any[a z] for a in (mixed[2], missing, zs[1]) for z in mixed]
                Arrow.Writer(io; batchsize) do w
                    Arrow.write(w, (ts=mark(nullable), t=[zs[1], missing]))
                    for m in later
                        Arrow.write(w, (ts=[m], t=[m[2]]))
                    end
                end
                t = Arrow.Table(take!(io))
                @test eltype(t.ts) == Union{Missing,Matrix{Union{Missing,Dnv}}}
                @test isequal(t.ts, vcat(nullable, later))
                @test eltype(t.t) == Union{Missing,Dnv}
                for S in (Stamp, AnyStamp)
                    @test_throws "convert the elements" Arrow.write(
                        IOBuffer(),
                        (ts=mark([missing, map(S, ts[2])]),);
                        batchsize,
                    )
                end
            end
            for S in (identity, Stamp, AnyStamp)
                msg =
                    S === identity ? "column ts holds ZonedDateTime" :
                    "convert the elements"
                @test_throws msg Arrow.write(
                    IOBuffer(),
                    (ts=[fill(S(z), 1, 1) for z in mixed],);
                    batchsize,
                )
            end
            both = Union{Stamp,ZonedDateTime}[Stamp(zs[1]) zs[2]]
            @test_throws "convert the elements" Arrow.write(
                IOBuffer(),
                (ts=[both],);
                batchsize,
            )
            @test_throws "column ts (child m)" Arrow.write(
                IOBuffer(),
                (ts=[(m=m,) for m in nullable],);
                batchsize,
            )
        end
    end

    @testset "scan filter compares a ZonedDateTime literal" begin
        bytes = tzfile(AC.MILLISECOND, "America/Denver", Int64[0, 1_000, 2_000])
        want = ZonedDateTime(DateTime(1970, 1, 1, 0, 0, 1), denver; from_utc=true)
        for op in (==, <)  # zoned columns push down ordered comparisons too
            t = Arrow.Table(
                bytes;
                scan=Tables.Scan(filter=Tables.colcmp(op, Tables.col(:ts), want)),
            )
            @test length(t.ts) == 1
            @test only(t.ts) == (op === (==) ? want : want - Second(1))
        end
        # a sub-second ZonedDateTime literal against a SECOND column
        sbytes = tzfile(AC.SECOND, "America/Denver", Int64[0, 1, 2])
        subsec = ZonedDateTime(DateTime(1970, 1, 1, 0, 0, 1, 500), denver; from_utc=true)
        t = Arrow.Table(
            sbytes;
            scan=Tables.Scan(filter=Tables.colcmp(<, Tables.col(:ts), subsec)),
        )
        @test length(t.ts) == 2
    end
end

end # module TimeZonesExtChild
