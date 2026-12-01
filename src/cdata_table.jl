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

# The table-level C data interface: `Arrow.Table` and `Arrow.Stream` over
# imported C structs, and `Arrow.to_c_data` and `Arrow.export_stream!` over any
# Tables.jl table. Imports build columns the way an IPC read does; exports
# build record batches the way `Arrow.write` does.

# --- import -----------------------------------------------------------------

# The read keywords, checked before anything is moved out of a C struct, so a
# bad keyword cannot strand an import.
function _creadargs(;
    stringtype::Type=DataStrings.DataString,
    ntasks::Integer=Threads.nthreads(),
    limits::Limits=Limits(),
    unknown...,
)
    isempty(unknown) || throw(
        ArgumentError(
            "a C data import takes the keywords stringtype, ntasks, and limits, not " *
            join(keys(unknown), ", "),
        ),
    )
    _checkstringtype(stringtype)
    return stringtype, _checkntasks(ntasks), limits
end

# The table of `batches` with schema `sch`, built by the scan executor as an IPC
# read builds one. View columns read the producer's memory without checking a flag,
# and the Table contract lets columns outlive `release!`, so `release!(table)` only
# refuses further column access; the producer's release runs when the last column is
# garbage collected, as a mapped file is unmapped.
function _ctable(
    sch::AC.Schema,
    batches::Vector{AC.RecordBatch},
    stringtype,
    ntasks,
    limits,
    budget,
)
    fields = collect(AC.Field, sch.fields)
    plan = _ScanPlan(Tables.Scan(), fields, budget)
    ctx = _ScanContext(_ViewContext(stringtype, budget), _ArrowTypesContext(budget=budget))
    t, _ = _scantable(
        _DecodedRecord[_DecodedRecord(b) for b in batches],
        _importdecoder(fields, limits),
        plan,
        nothing,
        ctx,
        _uniqueschema(sch),
        AC.ReleaseCell(),
        budget;
        ntasks,
        lazy=true,
    )
    return t
end

# A decoder for imported batches, which arrive decoded and validated.
_importdecoder(fields, limits) =
    _Decoder(fields, IdDict{Field,Int64}(), AC._ValidatedDictionaries(), limits)

# The bytes of a batch's buffers, which size the allowance its read charges.
_databytes(b::AC.RecordBatch) = sum(_databytes, b.columns; init=Int64(0))
_databytes(d::AC.ArrayData) =
    sum(x -> Int64(x.len), d.buffers; init=Int64(0)) +
    sum(_databytes, d.children; init=Int64(0)) +
    (d.dictionary === nothing ? Int64(0) : _databytes(d.dictionary))

# An eager C import learns its total input size as batches arrive. Keep the
# bytes already charged when increasing the allowance for the new total.
function _cinputsize!(budget, limits, previous, batch)
    n = AC.checked_add(previous, _databytes(batch))
    new = _readlimit(limits, n)
    old = @atomic budget.limit
    new > old && _setlimit!(budget, old, new)
    return n
end

# Release the batches of a failed import; a batch without columns has nothing to hold.
function _releasebatches!(batches)
    for b in batches
        isempty(b.columns) || release!(b.columns[1].owner::ForeignOwner)
    end
    return nothing
end

# A struct array is a record batch of its fields; any other array is a
# one-column batch named after its schema.

"""
    Arrow.Table(schemaptr::Ptr{Arrow.CArrowSchema}, arrayptr::Ptr{Arrow.CArrowArray};
                stringtype=DataString, ntasks=Threads.nthreads(), limits=Arrow.Limits())

Import one array through the C data interface as a table. A struct array (a record
batch) becomes a table of its fields; any other array becomes a one-column table named
after the schema. The array is moved, as the interface requires, and the schema is read
and released. The columns have the types an IPC read of the same data has. Numbers,
dates, and other fixed-width values are read in the producer's memory, and string and
binary values are copied. `Arrow.release!(table)` refuses further column access, and the
producer's `release` callback runs once the table and its columns are garbage collected.
`stringtype`, `ntasks`, and `limits` mean what they mean for `Arrow.Table`.
"""
function Table(sp::Ptr{CArrowSchema}, ap::Ptr{CArrowArray}; kw...)
    stringtype, ntasks, limits = _creadargs(; kw...)
    c = _CImportBudget(limits)
    f, d = _from_c_data(sp, ap, c)
    try
        sch = _cbatchschema(f)
        b = _cbatch(sch, d)
        _cinputsize!(c.allocations, limits, Int64(0), b)
        return _ctable(sch, AC.RecordBatch[b], stringtype, ntasks, limits, c.allocations)
    catch
        release!(d.owner::ForeignOwner)
        rethrow()
    end
end

"""
    Arrow.Table(streamptr::Ptr{Arrow.CArrowArrayStream};
                stringtype=DataString, ntasks=Threads.nthreads(), limits=Arrow.Limits())

Import a whole C stream as a table. The stream is moved, as the interface requires,
every record batch is read, and the stream is released. The columns chain the batches
as an IPC read's do; fixed-width values stay in the producer's memory, which its
`release` callbacks give back once the table and its columns are garbage collected.
[`Arrow.Stream(streamptr)`](@ref Arrow.Stream) reads one batch at a time instead.
"""
function Table(p::Ptr{CArrowArrayStream}; kw...)
    stringtype, ntasks, limits = _creadargs(; kw...)
    c = _CImportBudget(limits)
    s = _from_c_stream(p, c)
    batches = AC.RecordBatch[]
    inputbytes = Int64(0)
    try
        while (b = _nextcbatch!(s, _CImportBudget(limits, c.allocations))) !== nothing
            push!(batches, b)
            inputbytes = _cinputsize!(c.allocations, limits, inputbytes, b)
        end
        return _ctable(s.schema, batches, stringtype, ntasks, limits, c.allocations)
    catch
        _releasebatches!(batches)
        rethrow()
    finally
        release!(s)
    end
end

# The cell action of an `Arrow.Stream` over a C stream: release the producer's stream.
function _release_imported_stream(p::Ptr{Cvoid})::Cvoid
    release!(unsafe_pointer_to_objref(p)::ImportedStream)
    return nothing
end

"""
    Arrow.Stream(streamptr::Ptr{Arrow.CArrowArrayStream};
                 stringtype=DataString, ntasks=Threads.nthreads(), limits=Arrow.Limits())

Read a C stream one record batch at a time: each iteration pulls the next batch from the
producer and gives it as an [`Arrow.Table`](@ref), built as
[`Arrow.Table(streamptr)`](@ref Arrow.Table) builds its columns. The stream is moved, as the interface requires. It is iterated once,
from one task at a time, and its length is unknown until it is read. As for any
`Arrow.Stream`, [`Arrow.release!`](@ref) of the stream or of a table it yielded
releases the producer's stream and refuses further column access; columns already
taken stay valid.
"""
function Stream(p::Ptr{CArrowArrayStream}; kw...)
    stringtype, ntasks, limits = _creadargs(; kw...)
    src = from_c_stream(p; limits)
    budget = _readbudget(limits, 0)
    closed = AC.ReleaseCell(@cfunction(_release_imported_stream, Cvoid, (Ptr{Cvoid},)), src)
    fields = _batchfields(src)
    return Stream(
        src,
        budget,
        closed,
        _ArrowTypesContext(budget=budget),
        ReentrantLock(),
        _ViewContext(stringtype, budget),
        ntasks,
        nothing,
        _ScanPlan(Tables.Scan(), fields, budget),
        trues(length(fields)),
    )
end

# The imported stream as an `Arrow.Stream` source: its batches arrive as the
# iteration pulls them (`_streambatch`), so their number is unknown until then.
_configuredlimits(s::ImportedStream) = s.limits
_tableschema(s::ImportedStream) = _uniqueschema(s.schema)
_batchfields(s::ImportedStream) = s.schema.fields
_decoder(s::ImportedStream) = _importdecoder(s.schema.fields, s.limits)
_nbatches(::ImportedStream) = throw(
    ArgumentError(
        "the number of batches of a C stream is unknown until it is read; " *
        "iterate the Arrow.Stream",
    ),
)

# --- export -----------------------------------------------------------------

# The schema and record batches of `tbl`: a one-shot IPC stream write to nowhere
# that keeps each batch it builds, so construction, dictionary state, and refusals
# are the writer's own and a C consumer sees what pyarrow reads from the IPC bytes.
# The kept buffers are fresh allocations (`exported` turns off the writer's reusable
# pool), because the consumer holds on to them. One record batch per partition, unless
# `batchsize` splits it or a batch's string data outgrows 32-bit offsets. A first
# partition with no rows still fixes the schema; its empty batch is the only one with
# no rows.
function _exportbatches(tbl; batchsize::Integer=typemax(Int), kw...)
    for k in (:file, :compress, :compresslevel, :dictdeltas, :dictreplacement)
        haskey(kw, k) && throw(ArgumentError("$k does not apply to the C data interface"))
    end
    batches = AC.RecordBatch[]
    w = _writer(devnull; oneshot=true, batchsize, exported=batches, kw...)
    _writeall!(w, tbl)
    return w.schema::AC.Schema, batches
end

"""
    Arrow.to_c_data(table; kw...) -> (Ptr{Arrow.CArrowSchema}, Ptr{Arrow.CArrowArray})

Export a Tables.jl table as one record batch through the C data interface: an
`ArrowSchema` and an `ArrowArray` that Arrow.jl allocates, whose struct array has one
child per column. The columns are built as [`Arrow.write`](@ref) builds them, with the
same keywords (`dictencode`, `stringview`, `largelists`, `metadata`, `colmetadata`), so a
consumer reads what it would read from the IPC bytes. A `Vector` of `Int8` to `Int64`,
`UInt8` to `UInt64`, or `Float16` to `Float64` crosses without copying, as do an
[`Arrow.Table`](@ref) column's integer, float, and boolean values and validity bitmaps;
what crosses without copying must not be modified or resized while the consumer reads
it. Everything else, `Bool` and `missing` in Julia vectors, decimals, dates and
timestamps, string and list offsets, a list's own validity bitmap, and fixed-size list
values included, is built into new buffers, and string bytes may be copied. The consumer
moves or releases the two structs; the table's memory stays reachable until it has
released the array. The caller frees the base structs with [`Arrow.free_c_data!`](@ref)
after the consumer finishes using their addresses. A table that needs more than one record batch (several partitions
with rows, or string data past 2 GiB) is an `ArgumentError`; export it with
[`Arrow.export_stream!`](@ref).
"""
to_c_data(tbl; kw...) = to_c_data(_singleexportbatch(tbl; kw...)...)

"""
    Arrow.export_c_data!(schemaptr, arrayptr, table; kw...)

Fill caller-owned C Data structs with one record batch, using the same table
construction and keywords as [`Arrow.to_c_data`](@ref).
"""
function export_c_data!(sp::Ptr{CArrowSchema}, ap::Ptr{CArrowArray}, tbl; kw...)
    return export_c_data!(sp, ap, _singleexportbatch(tbl; kw...)...)
end

function _singleexportbatch(tbl; kw...)
    sch, batches = _exportbatches(tbl; kw...)
    # An empty first partition only fixed the schema.
    length(batches) > 1 && filter!(b -> b.nrows > 0, batches)
    length(batches) == 1 || throw(
        ArgumentError(
            "the table needs $(length(batches)) record batches; export it with " *
            "Arrow.export_stream!",
        ),
    )
    return _batchfield(sch), _structarray(only(batches))
end

"""
    Arrow.export_stream!(streamptr::Ptr{Arrow.CArrowArrayStream}, table; kw...)

Fill the `ArrowArrayStream` the caller allocated at `streamptr` with the record batches
of a Tables.jl table: one per `Tables.partitions` partition (an [`Arrow.Stream`](@ref)
is a partition per batch read), split only when `batchsize` is given or a batch's string
data outgrows 32-bit offsets. The batches are built as [`Arrow.write`](@ref) builds them,
with the same keywords, before this returns; the consumer pulls them through the stream
and releases it. A single stable partition may share its buffers. A multi-partition
source may reuse its storage, so each batch is copied before advancing the iterator.
Memory stays reachable until the consumer has released the stream and every batch it
pulled.
"""
function export_stream!(sp::Ptr{CArrowArrayStream}, tbl; kw...)
    sch, batches = _exportbatches(tbl; kw...)
    return export_stream!(sp, sch, AC.RecordBatch[b for b in batches if b.nrows > 0])
end
