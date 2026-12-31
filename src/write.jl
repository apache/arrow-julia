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

# =============================================================================
# The write facade: Tables.jl source -> Arrow IPC bytes.
#
# This file owns partition binding, retained-field alignment, schema and batch
# assembly, compression selection, and IPC emission. Column construction is a
# deep module behind `_constructcolumn`.
# =============================================================================

"""
    Arrow.DictEncode(v)

Wrap a column to write it dictionary encoded: each distinct value is stored once, in the
dictionary, and each row as an index into it. A column with a `DataAPI.refpool`
keeps its pool order and unused entries. The wrapper overrides `dictencode=false`
when inferring the schema. Later writes to an [`Arrow.Writer`](@ref) keep the
first table's encoding.
"""
struct DictEncode{T,V<:AbstractVector{T}} <: AbstractVector{T}
    data::V
end
Base.size(d::DictEncode) = size(d.data)
Base.getindex(d::DictEncode, i::Int) = d.data[i]
_dictsource(x::DictEncode) = x.data
_dictsource(x) = x

"""
    Arrow.RunEndEncode(v)

Mark a column for run-end encoding in [`Arrow.write`](@ref). Within each batch,
neighbouring values with identical storage form one run, stored as a value
and the row it ends at. A record batch reads back as an
[`Arrow.RunEndEncoded`](@ref) column, or as a plain `Vector` when its values
convert as they are read (`Symbol`s, `UUID`s). Run ends are `Int32`s.
`dictencode` does not apply to a marked column. In an [`Arrow.Writer`](@ref),
the first table fixes the encoding for later tables.
"""
struct RunEndEncode{T,V<:AbstractVector{T}} <: AbstractVector{T}
    data::V
end
Base.size(r::RunEndEncode) = size(r.data)
Base.axes(r::RunEndEncode) = axes(r.data)
Base.@propagate_inbounds Base.getindex(r::RunEndEncode, i::Int) = r.data[i]

include("columnconstruction.jl")

"""
    Arrow.write(sink, table; file=!(sink isa IO), compress=nothing,
                compresslevel=nothing, batchsize=1_048_576, dictencode=nothing,
                dictdeltas=false, largelists=false, stringview=false, metadata=nothing,
                colmetadata=nothing, ntasks=Threads.nthreads())
    Arrow.write(sink; kwargs...)

Write any Tables.jl source as Arrow IPC to `sink`, a file path or an `IO`, and
return `sink`. A FilePathsBase.jl `SystemPath` has the same behavior as a string path,
including atomic replacement. Any other `sink` that `open(sink, "w")` accepts gets the
file format, written in place through the `IO` that `open` returns. The one-argument
form curries:
`table |> Arrow.write(sink)`.

A whole column of same-size non-vector arrays writes as `arrow.fixed_shape_tensor`,
also under `Arrow.RunEndEncode`. Use one native element type without a mapping
or label and one time zone. Flatten nested arrays with `vec`. An array type's
own ArrowTypes mapping takes precedence at any depth.

Keywords:
- `file`: `true` writes the random-access file format (`ARROW1` magic and
  footer), `false` the stream format. A path gets the file format and an `IO`
  the stream format by default, so a reader at the other end of a pipe or
  socket (`Arrow.Stream`, pyarrow's `ipc.open_stream`) gets each record batch
  as it is written.
- `compress`: `nothing`, `:lz4`, or `:zstd`; `compresslevel` sets the codec's
  level (LZ4 up to 12, Zstandard up to 22; `nothing` keeps the codec's
  default, 0 for LZ4 and 3 for Zstandard).
- `batchsize`: rows per record batch. Each `Tables.partitions` partition
  becomes one or more batches of at most `batchsize` rows. A batch whose
  strings, bytes, or lists would pass the 2 GiB that 32-bit offsets address
  is cut smaller, so the declared types never change.
- `dictencode`: which columns to dictionary-encode. By default, columns with
  a `DataAPI.refpool` (`PooledArray`, `CategoricalArray`, a dictionary column
  read from Arrow) and [`Arrow.DictEncode`](@ref) columns. `true` adds every
  other column, and a column name or a collection of names adds those.
  `false` writes pooled, categorical, and read dictionary columns as their
  values (DuckDB's `read_arrow` refuses dictionaries); `Arrow.DictEncode`
  columns stay encoded. UUID and fixed-shape tensor columns write unencoded
  even when pooled or selected by `dictencode`. Pyarrow cannot read a dictionary
  of `arrow.uuid` or `arrow.fixed_shape_tensor` values, so wrapping either column
  in `Arrow.DictEncode` is an error. A dictionary read from Arrow keeps its
  encoding unless `dictencode=false`. [`Arrow.RunEndEncode`](@ref) takes precedence
  over `dictencode`.
- `dictdeltas`: write the categories a dictionary gains in later partitions
  as delta dictionary batches (see [`Arrow.Writer`](@ref)).
- `largelists`: declare 64-bit offsets (LargeUtf8, LargeBinary, LargeList).
- `stringview`: write strings and bytes as Utf8View/BinaryView instead of
  Utf8/Binary.
- `metadata`, `colmetadata`: schema and per-column key-value pairs (a `Dict`
  or pairs; `colmetadata` maps column names, `Symbol`s or strings, to them;
  values that are not strings are written as they print). They default to
  the table's DataAPI metadata (a `DataFrame`'s `metadata` and `colmetadata`,
  say), without keys under the reserved `ARROW:` prefix. An `Arrow.Table` or
  `Arrow.Stream` keeps its own schema and field metadata.
- `ntasks`: how many tasks build a batch's columns and compress its buffers
  (default `Threads.nthreads()`; `ntasks=1`, or `0`, runs on the calling
  task). The output bytes are the same for any `ntasks`.

Strings, at any depth, must be valid UTF-8, as the format requires: a string
that is not throws an `ArgumentError` naming the column and row. Write bytes
that are not text as `Vector{UInt8}` values, a binary column.

Writing a local regular file stages the output on the same filesystem and
renames it into place when complete. A failed
write leaves the old file unchanged, and an `Arrow.Table` or `Arrow.Stream`
that memory-maps the old file keeps reading it. The file keeps its mode and, on macOS, its ACL and extended attributes.
Other inode metadata follows the filesystem's creation rules. A symlink is written through, and a read-only file is refused with a
`SystemError`, as opening it for writing is. If the operating system refuses
the rename, `write` throws a `Base.IOError` and the old file is kept.

Partitions are read, encoded, and published one at a time, so a partitioned
source such as `CSV.Chunks` writes in about one partition's memory. A
partition with no rows adds a record batch only when it carries dictionary
categories that would otherwise be lost. A single partition declares each
field's nullability from its element type; several
partitions, or an iterator whose length is unknown, take their schema from the first,
with every field nullable, and
later partitions conform to it as later tables of an [`Arrow.Writer`](@ref)
do. So a several-partition source of non-missing values reads back with
`Union{Missing,T}` element types, as pyarrow and Polars write it. If writing
fails, a path destination is left as it was; an `IO` sink may hold a partial
output.

The keywords `alignment`, `dictencodenested`, `denseunions`, and `maxdepth`,
which Arrow 2.x took, are accepted with a one-time warning and ignored.
"""
function write(sink, tbl; kwargs...)
    _writeall!(_writer(sink; oneshot=true, kwargs...), tbl)
    return sink
end

"""
`f(args...; kwargs...)` without inferring the call (it dispatches at run
time, through `invokelatest`). Wherever a column's type is known only at run
time, the reader and the writer call the typed work this way, as they do
code that other packages extend (a table's DataAPI metadata methods): `f`
then compiles for the concrete types alone, and methods loaded later
(DataFrames and its dependencies add some that Base's generic code
dispatches to) invalidate at most that code, instead of making the whole
read or write path compile again.
"""
_uninferred(f, args...; kwargs...) = Base.invokelatest(f, args...; kwargs...)

# One table through a one-shot writer: an error abandons the output (a path
# destination keeps its old bytes or stays absent).
Base.@nospecializeinfer function _writeall!(w, @nospecialize(tbl))
    try
        _writeparts!(w, tbl)
    catch
        _abandon!(w)
        rethrow()
    end
    close(w)
    return nothing
end

# Stage local regular files on their destination filesystem. A failed writer
# removes only its private staging directory. FIFOs, devices, and generic
# openable sinks must be written in place.
struct _PathSink
    io::IO
    path::String                # the destination, symlinks resolved
    tmp::Union{Nothing,String}  # renamed over `path` on commit
end

_opensink(path::AbstractString) = _openpath(path)
function _opensink(sink)
    _checksink(sink)
    return _PathSink(open(sink, "w"), string(sink), nothing)
end

_checksink(sink) =
    sink isa Union{AbstractString,IO} ||
    _openable(sink, "w") ||
    throw(
        ArgumentError(
            "Arrow writes to a file path, an IO, or an object that open(x, \"w\") " *
            "accepts, not $(typeof(sink))",
        ),
    )

function _sinkdest(path::AbstractString)
    dest = abspath(path)
    # Resolve a dangling symlink to its future target, just as open(path, "w") does.
    for _ = 1:40
        ispath(dest) && return realpath(dest)
        islink(dest) || return joinpath(realpath(dirname(dest)), basename(dest))
        dest = abspath(dirname(dest), readlink(dest))
    end
    throw(ArgumentError("too many symbolic links in Arrow destination $(repr(path))"))
end

function _openpath(path::AbstractString)
    dest = _sinkdest(path)
    existing = ispath(dest)
    existing && !isfile(dest) && return _PathSink(open(dest, "w"), dest, nothing)
    existing && close(open(dest, "a"))  # Honor the original file's write permissions.
    # The private directory permits ordinary creation permissions (including umask)
    # for a new file without exposing its incomplete contents.
    staging = mktempdir(dirname(dest))
    tmp = joinpath(staging, "output")
    io = try
        open(tmp, "w")
    catch
        rm(staging)
        rethrow()
    end
    try
        if existing
            chmod(tmp, filemode(dest) & 0o7777)
            if Sys.isapple()
                # COPYFILE_ACL | COPYFILE_XATTR copies Finder tags and access rules.
                status = ccall(
                    :copyfile,
                    Cint,
                    (Cstring, Cstring, Ptr{Cvoid}, UInt32),
                    dest,
                    tmp,
                    C_NULL,
                    0x0005,
                )
                Base.systemerror("copy metadata for $(repr(dest))", status != 0)
            end
        end
    catch
        close(io)
        rm(staging; recursive=true)
        rethrow()
    end
    return _PathSink(io, dest, tmp)
end

function _commitpath(sink::_PathSink)
    try
        close(sink.io)
    catch
        sink.tmp === nothing || rm(dirname(sink.tmp); recursive=true, force=true)
        rethrow()
    end
    sink.tmp === nothing && return nothing
    err = ccall(:jl_fs_rename, Int32, (Cstring, Cstring), sink.tmp, sink.path)
    rm(dirname(sink.tmp); recursive=true, force=true)
    err < 0 || return nothing
    hint = Sys.iswindows() ? " (close programs that hold it open, then retry)" : ""
    throw(
        Base.IOError(
            "Arrow could not replace $(repr(sink.path)); it is unchanged$hint",
            err,
        ),
    )
end

# Error cleanup: the destination keeps its old bytes (or stays absent).
function _abortpath(sink::_PathSink)
    try
        close(sink.io)
    catch
        # Preserve the write error if closing also fails.
    end
    sink.tmp === nothing || rm(dirname(sink.tmp); recursive=true, force=true)
    return nothing
end

function write(sink; kwargs...)
    _checksink(sink)
    return tbl -> write(sink, tbl; kwargs...)
end

"""
    Arrow.tobuffer(table; kwargs...)

Write `table` in the IPC stream format to a new `IOBuffer`, positioned at its
start. The keywords are those of [`Arrow.write`](@ref), except `file`.
"""
function tobuffer(tbl; kwargs...)
    io = IOBuffer()
    write(io, tbl; file=false, kwargs...)
    seekstart(io)
    return io
end

"""
    Arrow.Writer(sink; file=!(sink isa IO), compress=nothing, compresslevel=nothing,
                 batchsize=1_048_576, dictencode=nothing, largelists=false,
                 stringview=false, nullable=true, metadata=nothing, colmetadata=nothing,
                 dictdeltas=false, dictreplacement=false, ntasks=Threads.nthreads())
    Arrow.Writer(f::Function, sink; kwargs...)

An incremental IPC writer: batches publish to `sink` as they are written,
so producing tables one at a time never holds more than one partition of
the current table in memory. `sink` is a file path, or another object that
`open(sink, "w")` accepts (the writer opens and owns the handle), or an `IO`
(borrowed; `close` finishes the IPC output but leaves the `IO` open). The function
form runs `f(writer)` and closes the writer. If `f` throws, the writer is abandoned
instead, so a path's existing file keeps its bytes as after a failed
[`Arrow.write`](@ref), unless the sink is an `IO` that already received a table:
that output is closed, so it holds the tables written before the error. A sink
that is not a path but is written in place (an object `open(sink, "w")` accepts)
holds an incomplete file after an error, as after a failed `Arrow.write`. The
keywords mean what they mean for [`Arrow.write`](@ref), whose metadata rules apply
too. An existing file path is replaced as by [`Arrow.write`](@ref): the output goes
to a temporary file that `close` renames over the old file.

    w = Arrow.Writer(path)
    for tbl in tables
        Arrow.write(w, tbl)
    end
    close(w)

The first table written fixes the schema, with the inference one
`Arrow.write` of that table would use, except that every field is declared
nullable (as pyarrow and Polars do), so later missing values conform;
`nullable=false` keeps the first table's nullability instead. A table from
`Arrow.Table` or `Arrow.Stream` keeps its own schema. Every later table must
have the same column names in the same order and types that fit the schema:
numbers widen losslessly (`Int32` into an `Int64` column, `Float32` into
`Float64`), missing values fill nullable fields (nested ones too), and
anything else is refused with an error naming the column and both types. A
table's partitions publish one at a time: if a later partition is refused,
the batches of its earlier partitions stay in the output, and the writer
stays open.

Dictionary-encoded columns (`Arrow.DictEncode`, `PooledArray`,
`CategoricalArray`) keep one dictionary across tables: a later table's new
categories are added after the earlier ones, and its indices refer to the
combined categories. Such dictionaries use `Int32` indices. In the file
format each dictionary is written once, complete, when the writer closes
(after the record batches; the format allows a dictionary anywhere before
the footer). Streams send new categories as delta dictionaries before the
batch that needs them. `dictdeltas=true` also uses deltas in the file format.
PyArrow reads delta dictionaries. Polars 1.43 refuses them.
With `dictreplacement=true` (stream format only), each table instead replaces
the dictionary with its own categories; the schema then declares the
DictionaryReplacement feature, which strict readers such as nanoarrow refuse.

`close` finishes the output, which then holds every batch written so far;
closing again does nothing. A writer closed before it receives a table writes
an output with no columns; one abandoned without `close` leaves a stream
without its end marker or a file without its footer. A partition with no
rows adds a record batch only when it supplies new dictionary categories.
One task owns a writer: overlapping calls are not synchronized.
"""
mutable struct Writer
    const io::IO
    const ownio::Bool
    const path::Union{Nothing,_PathSink}
    const file::Bool
    const compress::Symbol
    const metadata::Any
    const colmetadata::Any
    const dictreplacement::Bool
    const dictdeltas::Bool
    const compresslevel::Union{Nothing,Int}
    const batchsize::Int
    const largelists::Bool
    const stringview::Bool
    const nullable::Bool
    const dictencode::Any
    const ntasks::Int
    # Arrow.write keeps input nullability and index types for a known
    # single partition; other sources allow later partitions to extend them.
    const oneshot::Bool
    # The buffers each batch's columns rebuild, reused batch to batch.
    const pool::Union{Nothing,_BufferPool}
    # Where a C data export keeps each batch built; it then reuses no buffers.
    const exported::Union{Nothing,Vector{AC.RecordBatch}}
    # Per column, the last dictionary pool a later table grew: the pool, the
    # stored-key index of its categories, and the categories it added.
    const dictgrowth::Vector{Any}
    st::Union{Nothing,IPCWriteState}
    names::Vector{Symbol}
    schema::Union{Nothing,AC.Schema}
    # Arrow.append's writer, whose schema an earlier writer fixed.
    appending::Bool
    @atomic closed::Bool
end

function _writer(
    sink;
    file::Bool=(!isa(sink, IO)),
    compress=nothing,
    metadata=nothing,
    colmetadata=nothing,
    dictreplacement::Bool=false,
    dictdeltas::Bool=false,
    compresslevel::Union{Nothing,Integer}=nothing,
    batchsize::Integer=DEFAULT_BATCHSIZE,
    largelists::Bool=false,
    stringview::Bool=false,
    nullable::Bool=true,
    dictencode=nothing,
    oneshot::Bool=false,
    exported=nothing,
    ntasks::Integer=Threads.nthreads(),
    # Arrow 2.x writer keywords: accepted and ignored (with a one-time
    # warning each) so 2.x call sites keep working during migration.
    alignment=nothing,
    dictencodenested=nothing,
    denseunions=nothing,
    maxdepth=nothing,
    unknown...,
)
    isempty(unknown) || _unknownkeywords("write", keys(unknown))
    for (name, value) in (
        (:alignment, alignment),
        (:dictencodenested, dictencodenested),
        (:denseunions, denseunions),
        (:maxdepth, maxdepth),
    )
        value === nothing || _warnremovedkwarg(name)
    end
    codec = _codec(compress, compresslevel)
    batchsize = _checkbatchsize(batchsize)
    # Arrow 2.x's `ntasks=0` (unbuffered writing) is one task.
    ntasks >= 0 || throw(ArgumentError("ntasks must be at least 1, got $ntasks"))
    dictencode isa Union{Nothing,Bool,Symbol,AbstractString} ||
        all(n -> n isa Union{Symbol,AbstractString}, dictencode) ||
        throw(ArgumentError("dictencode must be true, false, or column names"))
    if dictreplacement && file
        throw(
            ArgumentError(
                "dictreplacement is a stream-format feature; the IPC file " *
                "format carries one dictionary per column, extended only by deltas",
            ),
        )
    end
    # Open only after keyword dispatch and option checks.
    ownio = !(sink isa IO)
    path = ownio ? _opensink(sink) : nothing
    io = ownio ? path.io : sink
    try
        return Writer(
            io,
            ownio,
            path,
            file,
            codec,
            metadata,
            colmetadata,
            dictreplacement,
            dictdeltas,
            compresslevel === nothing ? nothing : Int(compresslevel),
            batchsize,
            largelists,
            stringview,
            nullable,
            dictencode,
            max(Int(ntasks), 1),
            oneshot,
            exported === nothing ? _BufferPool() : nothing,
            exported,
            Any[],
            nothing,
            Symbol[],
            nothing,
            false,
            false,
        )
    catch
        ownio && _abortpath(path)
        rethrow()
    end
end

Writer(sink; kwargs...) = _writer(sink; kwargs...)

function Writer(f::Function, sink; kwargs...)
    w = Writer(sink; kwargs...)
    result = try
        f(w)
    catch
        try
            # A path keeps its old file, as after a failed `Arrow.write`; an
            # `IO` that got a table is ended, so it holds those tables.
            w.ownio || w.st === nothing ? _abandon!(w) : close(w)
        catch
            # Preserve the body error if finalization or sink cleanup fails.
        end
        rethrow()
    end
    close(w)
    return result
end

# The Arrow 2.x opening idiom: `open(Arrow.Writer, sink)` constructs the
# writer (the caller closes it), and the function form is `Writer(f, sink)`.
Base.open(::Type{Writer}, sink; kwargs...) = Writer(sink; kwargs...)
Base.open(f::Function, ::Type{Writer}, sink; kwargs...) = Writer(f, sink; kwargs...)

Base.isopen(w::Writer) = !(@atomic w.closed)

"""
    Arrow.write(writer::Arrow.Writer, table)

Write one Tables.jl source through an incremental [`Arrow.Writer`](@ref):
each `Tables.partitions` partition becomes one or more record batches of at
most the writer's `batchsize` rows, published to the sink before the call
returns. Returns `writer`. See [`Arrow.Writer`](@ref)
for the schema rules.
"""
function write(w::Writer, tbl)
    (@atomic w.closed) && throw(ArgumentError("this Arrow.Writer is closed"))
    _writeparts!(w, tbl)
    return w
end

# Write `tbl` partition by partition: each partition is read, encoded, and
# published before the next one is requested, so memory holds one partition
# (and one record batch of encoded output) at a time.
# The table and partition types are not specialized on: columns dispatch on
# their own types, so a new table type compiles no new writer code.
Base.@nospecializeinfer function _writeparts!(w::Writer, @nospecialize(tbl))
    retained = _uninferred(_retainedschema, tbl)::Union{Nothing,AC.Schema}
    w.dictencode === false &&
        retained !== nothing &&
        (retained = _plainschema(retained, Tables.schema(tbl)))
    parts = Tables.partitions(tbl)
    next = iterate(parts)
    if next === nothing
        w.st === nothing && _writeempty!(w, tbl, retained)
        return nothing
    end
    # An unknown-length source may have later partitions. Do not fetch one
    # to find out: iterators may reuse their column buffers or wait for the
    # current batch to reach the consumer before producing another.
    knownlength = Base.IteratorSize(typeof(parts)) isa Union{Base.HasLength,Base.HasShape}
    several = !knownlength || length(parts) != 1
    k = 1
    try
        while true
            part, state = next
            try
                _writepartition!(w, part, retained, several)
                # Compression tasks may still read the partition's buffers.
                w.st === nothing || drainwrite!(w.st)
            catch err
                err isa _InvalidUTF8 || rethrow()
                msg = _invalidutf8message(err.column, err.row, several ? k : 0)
                throw(ArgumentError(msg))
            end
            next = iterate(parts, state)
            next === nothing && break
            k += 1
        end
    catch
        # The batches written before the failure still publish; the failure
        # is the error to report.
        try
            w.st === nothing || drainwrite!(w.st)
        catch
        end
        rethrow()
    end
    return nothing
end

# A column that dictencode leaves unencoded keeps its retained field, even
# when the source has a schema but no record batches.
function _encodecolumn(@nospecialize(col::AbstractVector), encoded, j)
    encoded[j] &&
    !(col isa Union{DictEncode,RunEndEncode}) &&
    !_uninferred(_hasrefpool, col)::Bool || return col
    _uninferred(_undictable, col)::Bool || return DictEncode(col)
    encoded[j] = false
    return col
end

function _writeempty!(w::Writer, @nospecialize(tbl), retained)
    sch = _uninferred(Tables.schema, tbl)
    (sch === nothing || sch.types === nothing) &&
        throw(ArgumentError("table has no partitions; cannot infer a schema"))
    names = collect(Symbol, sch.names)
    encoded = _dictencodeflags(names, w.dictencode)
    cols = AbstractVector[
        _encodecolumn(Vector{T}(), encoded, j) for (j, T) in enumerate(sch.types)
    ]
    return _writebatch!(
        w,
        tbl,
        names,
        cols,
        0,
        fill(nothing, length(cols)),
        retained,
        encoded,
        false,
    )
end

Base.@nospecializeinfer function _writepartition!(
    w::Writer,
    @nospecialize(part),
    retained,
    several::Bool,
)
    cols = Tables.columns(part)
    names = collect(Symbol, Tables.columnnames(cols))
    w.st === nothing ||
        names == w.names ||
        throw(
            ArgumentError(
                "table column names $(_uninferred(string, names)::String) do not match " *
                "the schema columns $(_uninferred(string, w.names)::String) (same names, " *
                "same order)",
            ),
        )
    # Arrow permits duplicate field names. Tables.getcolumn(cols, name)
    # cannot distinguish them, so bind every column by position.
    columns = AbstractVector[Tables.getcolumn(cols, j) for j in eachindex(names)]
    own = _partitiondictpools(part)
    own === nothing ||
        length(own) == length(names) ||
        throw(
            ArgumentError("retained dictionary pool count does not match partition width"),
        )
    n = Int(Tables.rowcount(cols))
    # A zero-column partition has no column to count rows from, so ask the
    # partition itself: Arrow legally allows zero fields with a positive
    # row count (the reader carries that count on the Table).
    n == 0 && isempty(names) && (n = Int(Tables.rowcount(part)))
    for j in eachindex(columns)
        m = length(columns[j])
        m == n || throw(
            ArgumentError(
                "column $(names[j]) has $m rows, but column $(names[1]) has $n; every " *
                "column of a table must have the same length",
            ),
        )
    end
    # The schema decides the encoding of a later table's columns.
    if w.st !== nothing
        for (j, f) in enumerate((w.schema::AC.Schema).fields)
            col = columns[j]
            col isa RunEndEncode && (col = col.data)
            f.type isa AC.RunEndEncodedType &&
                (col = _uninferred(RunEndEncode, _dictsource(col)))
            columns[j] = col
        end
    end
    # The first partition fixes the schema. Later empty partitions can
    # still contribute unused categories to an IPC dictionary.
    if n == 0 && w.st !== nothing
        w.exported === nothing || return nothing
        fields = (w.schema::AC.Schema).fields
        any(eachindex(columns)) do j
            fields[j].type isa AC.DictionaryType && (
                (own !== nothing && own[j] !== nothing && !isempty(own[j])) ||
                _hasrefpool(_dictsource(columns[j]))
            )
        end || return nothing
    end
    encoded = _dictencodeflags(names, w.dictencode)
    for j in eachindex(columns)
        col = _encodecolumn(columns[j], encoded, j)
        # A retained tensor can have a layout we only read (binary elements,
        # for example). Its field already supplies the shape and element type.
        T = Base.nonmissingtype(_eltypeof(col))
        if retained !== nothing && !encoded[j] && T <: Array && !(T <: Vector)
            columns[j] = col
            continue
        end
        # Inference from values sees the whole partition, not one batch.
        name = String(names[j])
        if w.st !== nothing
            f = (w.schema::AC.Schema).fields[j]
            runs = f.type isa AC.RunEndEncodedType
            runs && (f = f.children[2])
            if _tensorshape(f) !== nothing
                values = runs ? col.data : _dictsource(col)
                data = _uninferred(_latertensor, name, values, f.children[1])
                columns[j] = runs ? _uninferred(RunEndEncode, data) : data
                continue
            end
        end
        columns[j] = _uninferred(_narrowcolumn, name, col)
    end
    # The first partition's dictionaries hold all of its categories, so its
    # batches share one pool. A later partition re-indexes its dictionaries into
    # the written pools, except an Arrow source's, whose retained construction
    # continues them from these hints.
    hints =
        w.st === nothing || retained !== nothing ?
        _uninferred(_partitionhints, w, columns, own)::Vector{Any} :
        Any[nothing for _ in columns]
    # The partition is captured as `Any`, so `_eachbatch` compiles once, not
    # once per table type.
    anypart = Ref{Any}(part)
    _eachbatch(columns, n, w.batchsize) do batchcols, nrows
        _writebatch!(
            w,
            anypart[],
            names,
            batchcols,
            nrows,
            hints,
            retained,
            encoded,
            several,
        )
    end
    return nothing
end

# The schema names a dictionary but does not store its categories. A
# zero-row batch makes a new pool visible to readers that obtain their
# dictionaries from record batches, including for a completely empty table.
function _hasnewcategories(st::IPCWriteState, columns)
    for (field, pool) in dictionarypools(st.schema.fields, columns)
        pool.len == 0 && continue
        old = get(st.current, st.ids[field], nothing)
        old === nothing && return true
        vf = AC.dictvaluefield(field, field.type::AC.DictionaryType)
        _poolsequal(vf, old, pool) || return true
    end
    return false
end

"One record batch: the first fixes the schema; later ones must conform to it."
Base.@nospecializeinfer function _writebatch!(
    w::Writer,
    @nospecialize(part),
    names,
    cols,
    nrows,
    hints,
    retained,
    encoded,
    several,
)
    if w.st === nothing
        colmetadata = w.colmetadata
        colmetadata === nothing &&
            retained === nothing &&
            (colmetadata = _uninferred(_inputcolmetadata, part, names))
        fields, coldata = _constructcolumns(
            names,
            cols,
            hints,
            _retainedfieldfn(retained, names, encoded),
            colmetadata;
            refpools=w.dictencode !== false,
            stringview=w.stringview,
            largelists=w.largelists,
            # A stream can be appended to, so its dictionaries may grow too.
            growable=(!w.oneshot || several || !w.file),
            ntasks=_batchtasks(w, nrows, length(names)),
            w.pool,
        )
        retained === nothing ||
            _checkencodedstructs(fields, _retainedfieldfn(retained, names), names)
        # Fields are nullable so later missing values conform (a Writer, or
        # several input partitions); a retained schema keeps its own.
        nullable = (w.oneshot ? several : w.nullable) && retained === nothing
        nullable && (fields = AC.Field[_nullablefield(f) for f in fields])
        _beginwrite!(w, fields, retained, names; several, input=part)
        batch = AC.RecordBatch(w.schema, coldata, nrows)
        w.exported === nothing || push!(w.exported, several ? copy(batch) : batch)
        st = w.st::IPCWriteState
        nrows == 0 && !_hasnewcategories(st, coldata) && return nothing
        writebatch!(st, batch; recycle=_handoff!(w.pool))
        return nothing
    end
    sch = w.schema::AC.Schema
    st = w.st::IPCWriteState
    shared = w.appending ? _shareddictionarycolumns(sch, st.ids) : ()
    written = Any[
        f.type isa AC.DictionaryType && !w.dictreplacement ?
        get(st.current, st.ids[f], nothing) : nothing for f in sch.fields
    ]
    for (id, js) in shared, j in js
        written[j] = get(st.current, id, nothing)
    end
    growth = w.dictgrowth
    length(growth) == length(written) || fill!(resize!(growth, length(written)), nothing)
    fields, coldata = _constructconforming(
        names,
        cols,
        hints,
        sch,
        part;
        w.stringview,
        w.largelists,
        written,
        growth,
        ntasks=_batchtasks(w, nrows, length(names)),
        w.pool,
        nullhint=_nullhint(w),
    )
    for (id, js) in shared
        _mergesharedpool!(coldata, sch.fields, js, get(st.current, id, nothing))
    end
    nrows == 0 && !_hasnewcategories(st, coldata) && return nothing
    # A fresh Schema over the BUILT fields, so `writebatch!` re-checks them
    # against the writer's schema instead of trusting construction.
    batch = AC.RecordBatch(AC.Schema(fields; metadata=sch.metadata), coldata, nrows)
    deltas = _uninferred(_dictionarydeltas, st, batch, growth)::Dict{Int64,AC.ArrayData}
    w.exported === nothing || push!(w.exported, several ? copy(batch) : batch)
    writebatch!(st, batch; deltas, recycle=_handoff!(w.pool))
    return nothing
end

function _shareddictionarycolumns(sch::AC.Schema, ids)
    groups = Dict{Int64,Vector{Int}}()
    for (j, f) in enumerate(sch.fields)
        f.type isa AC.DictionaryType || continue
        push!(get!(Vector{Int}, groups, ids[f]), j)
    end
    filter!(kv -> length(last(kv)) > 1, groups)
    return groups
end

# Columns sharing an IPC dictionary ID must index the same pool. Keep the
# emitted prefix and add each distinct new value before remapping the columns.
function _mergesharedpool!(cols, fields, js, old)
    firstpool = cols[first(js)].dictionary::AC.ArrayData
    all(j -> cols[j].dictionary === firstpool, js) && return nothing
    f = fields[first(js)]
    vf = AC.dictvaluefield(f, f.type::AC.DictionaryType)
    ranges = _DictionaryRange[]
    count = old === nothing ? Int64(0) : old.len
    old === nothing || push!(ranges, _DictionaryRange(old, 0, count))
    index = old === nothing ? Dict{Any,Int64}() : _poolindex(vf, old)
    remaps = Vector{Int64}[]
    for j in js
        localpool = cols[j].dictionary::AC.ArrayData
        remap = Vector{Int64}(undef, localpool.len)
        for i in eachindex(remap)
            remap[i] = get!(index, _storedkey(vf, localpool, Int64(i))) do
                push!(ranges, _DictionaryRange(localpool, i - 1, 1))
                count += 1
                return count - 1
            end
        end
        push!(remaps, remap)
    end
    pool = count == 0 ? firstpool : _dictionaryconcat(vf, ranges, Limits(), nothing)
    for (j, remap) in zip(js, remaps)
        d = cols[j]
        t = d.type::AC.DictionaryType
        IT = AC.juliatype(t.indextype)
        pool.len - 1 <= typemax(IT) || throw(
            ArgumentError(
                "column $(fields[j].name) has too many categories for $IT indices",
            ),
        )
        cols[j] = _uninferred(_reindexdictionary, d, t, IT, IT, remap, pool)
    end
    return nothing
end

"""
What a conformance refusal adds when the column would conform to its field
declared nullable: how to start a stream that takes missing values later (an
append's stream was started elsewhere), or that this writer kept the first
table's nullability. A writer whose fields are nullable already adds nothing.
"""
_nullhint(w::Writer) =
    w.appending ?
    ", or, to add missing values to a column that had none, start the stream " *
    "with Arrow.Writer(path; file=false), whose columns are all nullable (a " *
    "one-table Arrow.write declares nullability from its values)" :
    !w.oneshot && !w.nullable ?
    "; this Arrow.Writer was created with nullable=false, so each column keeps " *
    "the first table's nullability" : ""

"""
Refuse a `dictencode` column whose retained struct would write as a map: a
reader gives some struct rows as ordered `name => value` pairs (structs with
repeated field names or more than 1,024 fields, structs in a list view), and a
fresh dictionary pool writes those as Arrow maps.
"""
function _checkencodedstructs(fields, retainedfield, names)
    for (j, f) in enumerate(fields)
        f.type isa AC.DictionaryType || continue
        r = retainedfield(j)
        r !== nothing &&
            !(r.type isa AC.DictionaryType) &&
            _structasmap(r, AC.dictvaluefield(f, f.type)) &&
            throw(
                ArgumentError(
                    "column $(names[j]) holds struct rows that read as name => value " *
                    "pairs, which dictionary encoding would write as an Arrow map; " *
                    "write the column without dictionary encoding (leave it out of " *
                    "dictencode)",
                ),
            )
    end
    return nothing
end
_structasmap(r::AC.Field, f::AC.Field) =
    r.type isa AC.StructType && f.type isa AC.MapType ||
    length(r.children) == length(f.children) &&
    any(i -> _structasmap(r.children[i], f.children[i]), eachindex(r.children))

"Fix the schema and publish its message (and the file preamble)."
function _beginwrite!(
    w::Writer,
    fields,
    retained,
    names=nothing;
    several::Bool=false,
    input=nothing,
)
    # The bounded facade interning rule, as when the source was read.
    names === nothing && (names = _fieldnamesymbols(fields))
    sch = AC.Schema(fields; metadata=_writermetadata(w.metadata, retained, input))
    w.st = beginwrite!(
        w.io,
        sch;
        file=w.file,
        compress=w.compress,
        compresslevel=w.compresslevel,
        dictreplacement=w.dictreplacement,
        ntasks=w.ntasks,
        growth=_dictgrowth(w, several),
    )
    w.schema = sch
    w.names = names
    return nothing
end

# `dictencode=false`: a retained top-level dictionary column writes as its
# values, nullable when its values can be missing.
function _plainschema(retained::AC.Schema, sch)
    any(f -> f.type isa AC.DictionaryType, retained.fields) || return retained
    types = sch === nothing ? nothing : sch.types
    fields = AC.Field[
        f.type isa AC.DictionaryType ?
        AC.Field(
            f.name,
            f.type.valuetype;
            nullable=f.nullable ||
                     types === nothing ||
                     length(types) != length(retained.fields) ||
                     Missing <: types[j],
            metadata=f.metadata,
            children=collect(AC.Field, f.children),
        ) : f for (j, f) in enumerate(retained.fields)
    ]
    return AC.Schema(fields; metadata=retained.metadata)
end

"""
How a dictionary that gains categories is written (see `IPCWriteState`).
Files write each final dictionary once, at the end; streams send new
categories as deltas by default. One table with one
partition has all its categories from the start, so it keeps its
dictionaries before the record batches.
"""
function _dictgrowth(w::Writer, several::Bool)
    w.dictdeltas && return :delta
    w.file || return w.dictreplacement ? :replace : :delta
    return w.oneshot && !several ? :delta : :defer
end

"""
Dictionary hints for the first partition, or a partition of an Arrow source:
the categories written so far, then the categories the partition brings (a
pool it retains from its Arrow source, a `DataAPI.refpool`, or the values of
a `DictEncode` column without a pool), so every batch shares one dictionary.
"""
function _partitionhints(w::Writer, columns, own)
    hints = Vector{Any}(undef, length(columns))
    written =
        w.st === nothing || w.dictreplacement ? nothing :
        _uninferred(_writtenpools, w.st::IPCWriteState)::Vector{Any}
    for j in eachindex(columns)
        prior = written === nothing ? nothing : written[j]
        retainedown = own === nothing ? nothing : own[j]
        hint = _extendpool(prior, retainedown)
        # The written categories (or else an Arrow source's own pool) are kept
        # exactly; the categories after them dedupe by storage value.
        prefix =
            prior !== nothing ? length(prior) :
            retainedown !== nothing ? length(retainedown) : 0
        col = columns[j]
        values = _dictsource(col)
        pool = _refpool(values)
        if pool !== nothing &&
           (w.st === nothing || (w.schema::AC.Schema).fields[j].type isa AC.DictionaryType)
            hint = _extendpool(hint, first(_uninferred(_refpoolhint, values, pool)))
        elseif col isa DictEncode && !all(ismissing, values)
            hint = _dictionarypool(values, hint)
        end
        hints[j] = hint === nothing ? nothing : _PoolHint(hint, prefix)
    end
    return hints
end

# A column whose element type no Arrow type holds (`Any`, `Real`) narrowed
# from all its values, so every batch writes the same type.
function _narrowcolumn(name::String, @nospecialize(col::AbstractVector))
    T = _eltypeof(col)
    anylists = T === Any || (T <: AbstractVector && eltype(T) === Any)
    # A dictionary column infers its abstract value type from its pool.
    col isa DictEncode && return anylists ? DictEncode(_narrowlists(col.data, name)) : col
    if col isa RunEndEncode
        data = _uninferred(_narrowcolumn, name, col.data)
        return data === col.data ? col : _uninferred(RunEndEncode, data)
    end
    context = _WriterContext(name)
    if T === Any || Base.nonmissingtype(T) <: AbstractArray
        data = _uninferred(_tensorcolumn, col, name, context)::AbstractVector
        data === col || return data
    end
    anylists && (col = _uninferred(_narrowlists, col, name))
    narrowed = _uninferred(_narrowabstractcolumn, name, col, context)
    return narrowed === nothing ? col : narrowed
end

# The rows of a later table's column for a tensor field, whose builder takes any
# arrays of its shape. It would also take the contents of a mapped array, and
# store mapped elements without their label, so those are refused here.
function _latertensor(name, col, item::AC.Field)
    all(ismissing, col) && return fill(missing, length(col))
    context = _WriterContext(name)
    labelled = _arrowtypesextension(item) !== nothing
    checked = Base.IdSet{Type}()
    for x in col
        x === missing && continue
        T = typeof(x)
        T in checked && continue
        T <: AbstractArray && _unmapped(context, T) || throw(
            ArgumentError(
                "column $name holds $T values, but the schema has a tensor; convert " *
                "the rows to arrays first",
            ),
        )
        E = eltype(T)
        # An abstract element type tells nothing: the elements themselves do.
        types = _arrowtypesconcreteorunion(E) ? Base.uniontypes(E) : _observedtypes(x)
        any(S -> S !== Missing && _mappedelement(context, S), types) &&
            !labelled &&
            throw(
                ArgumentError(
                    "column $name holds $T values, but the schema's tensor elements " *
                    "have no label or mapping; convert the elements first",
                ),
            )
        _arrowtypesconcreteorunion(E) && push!(checked, T)
    end
    return col
end
_observedtypes(x) = unique(typeof(y) for y in x)
_mappedelement(context, T) =
    _writerstoragetype!(context, T) !== T || _writerextension!(context, T) !== nothing

"""
Call `f(cols, nrows)` for consecutive record batches of at most `batchsize`
rows. A batch whose 32-bit offsets would pass the Int32 range throws
`_OffsetOverflow` before it is written; it is then cut at the row that did not
fit (every later batch of the partition too) and built again, so the declared
types never change. A zero-row partition is one empty batch.
"""
function _eachbatch(f::F, cols::Vector{AbstractVector}, n::Int, batchsize::Int) where {F}
    n == 0 && return f(AbstractVector[_uninferred(_rowslice, c, 1:0) for c in cols], 0)
    size = batchsize
    start = 1
    while start <= n
        r = start:min(start + size - 1, n)
        try
            f(AbstractVector[_uninferred(_rowslice, c, r) for c in cols], length(r))
        catch err
            err isa _InvalidUTF8 && throw(
                _InvalidUTF8(err.column, 0, err.row == 0 ? 0 : first(r) - 1 + err.row),
            )
            err isa _OffsetOverflow || rethrow()
            size = min(size, _smallerbatch(length(r), err))
            continue
        end
        start = last(r) + 1
    end
    return nothing
end

"Release a writer after an error without finishing its output."
function _abandon!(w::Writer)
    @atomic w.closed = true
    st = w.st
    st === nothing || abortwrite!(st)
    w.ownio && _abortpath(w.path)
    return nothing
end

function Base.close(w::Writer)
    (@atomic w.closed) && return nothing
    @atomic w.closed = true
    try
        # A writer that got no table writes a valid output with no columns.
        w.st === nothing && _beginwrite!(w, AC.Field[], nothing, Symbol[])
    catch
        w.ownio && _abortpath(w.path)
        rethrow()
    end
    st = w.st
    try
        st === nothing || finishwrite!(st)
    catch
        if st !== nothing
            try
                abortwrite!(st)
            catch
                # Preserve the finalization error if codec cleanup also fails.
            end
        end
        w.ownio && _abortpath(w.path)
        rethrow()
    end
    w.ownio ? _commitpath(w.path) : flush(w.io)
    return nothing
end

"""
    Arrow.append(sink, table; compress=nothing, compresslevel=nothing,
                 batchsize=1_048_576, dictdeltas=false)
    Arrow.append(sink; kwargs...)

Add `table`'s record batches to an existing IPC STREAM (`sink` is a file
path or a seekable read/write `IO`). Writes must honor the seek position to
replace the end marker. An `IOBuffer` with `append=true` is refused before
its contents or position change. The existing stream's message metadata
is checked and its dictionaries are decoded first; its record batch bodies
are not read, so a corrupt batch already in the stream is not detected. The
new columns are constructed against the stream's schema (same
names and order; types fit as for a later table of [`Arrow.Writer`](@ref),
or the append is refused), and the new batches are published after the last
existing message (over its end-of-stream marker, if it has one), followed by a
new end-of-stream marker.

A dictionary-encoded column adds categories as a delta within the range of
its index type. A stream whose schema declares DictionaryReplacement
(`Arrow.Writer(sink; file=false, dictreplacement=true)`) can replace an
unshared dictionary. Append requires V5 stream metadata, and compressed
append requires the schema's CompressedBody feature. Rewrite files and V4
streams with [`Arrow.write`](@ref) before appending. A missing or empty
`sink` starts a new stream, as `Arrow.write(sink, table; file=false)` does.
Only one writer may modify a sink at a time. The one-argument form curries:
`table |> Arrow.append(path)`.
"""
function append(path::AbstractString, tbl; kwargs...)
    dest = _sinkdest(path)
    # Appending to nothing starts a stream.
    if !isfile(dest) || filesize(dest) == 0
        write(dest, tbl; file=false, kwargs...)
        return path
    end
    # Mapped, so only the bytes framing reads (metadata, dictionaries) are read.
    region = open(io -> AC._mmapregion(io, dest; eager=false), dest)
    # The tail is owned bytes, so the mapping goes before the file is written:
    # Windows refuses to delete or replace a mapped file.
    keep, tail = try
        _appendbytes(region, tbl; kwargs...)
    finally
        AC._unmap!(region)
    end
    open(dest, "r+") do io
        _appendtail!(io, keep, tail)
    end
    return path
end

function append(io::IO, tbl; kwargs...)
    # An append-mode buffer seeks for reads but always writes after the
    # end marker, so readers would never reach the new batches.
    io isa Base.GenericIOBuffer &&
        io.append &&
        throw(
            ArgumentError(
                "Arrow.append must overwrite the stream end marker; use a read/write " *
                "IOBuffer with append=false",
            ),
        )
    seekstart(io)
    bytes = Base.read(io)
    isempty(bytes) && return write(io, tbl; file=false, kwargs...)
    keep, tail = _appendbytes(AC.heapregion(bytes), tbl; kwargs...)
    _appendtail!(io, keep, tail)
    return io
end

function _appendtail!(io::IO, keep, tail)
    seek(io, keep)
    original = Base.read(io)  # the original end-of-stream marker, if present
    seek(io, keep)
    try
        _writeexact(io, tail)
    catch
        # Keep a seekable, truncatable sink readable after a partial append.
        # The original write error takes precedence if the sink itself has failed.
        try
            seek(io, keep)
            _writeexact(io, original)
            truncate(io, keep + length(original))
            seekend(io)
        catch
        end
        rethrow()
    end
    return nothing
end

append(sink::Union{AbstractString,IO}; kwargs...) = tbl -> append(sink, tbl; kwargs...)

function _appendbytes(
    region::AC.OwnerRegion,
    tbl;
    compress=nothing,
    compresslevel::Union{Nothing,Integer}=nothing,
    batchsize::Integer=DEFAULT_BATCHSIZE,
    dictdeltas::Bool=false,
    unknown...,
)
    isempty(unknown) || _unknownkeywords("append", keys(unknown))
    region.len >= 6 &&
        AC.slicebytes(AC.BufferSlice(region, 0, 6)) == FILE_MAGIC &&
        throw(
            ArgumentError(
                "Arrow.append supports the IPC stream format; this sink holds " *
                "the file format (ARROW1) — produce it incrementally with " *
                "Arrow.Writer, or rewrite it with Arrow.write",
            ),
        )
    codec = _codec(compress, compresslevel)
    batchsize = _checkbatchsize(batchsize)
    # Check the existing stream's message metadata and dictionaries before
    # extending it (a stream whose schema or dictionaries are corrupt is
    # refused); record batch bodies, which an append never uses, are not read.
    st, msgs = _appendstate(region)
    sch = st.schema
    st.version == Int16(Meta.MetadataVersion.V5) || throw(
        ArgumentError("Arrow.append requires V5 IPC metadata; rewrite the stream first"),
    )
    # Retain the schema's declared features when resuming the writer.
    features = Int64[Int64(x) for x in msgs[1].features]
    if codec !== :none && !(FEATURE_COMPRESSED_BODY in features)
        throw(ArgumentError("the stream's schema does not declare compressed bodies"))
    end
    # New messages start where the last framed message ends: over the
    # end-of-stream marker when the stream has one, else at the end.
    keep = last(msgs).body.offset + last(msgs).body.len
    io = IOBuffer()
    w = _writer(
        io;
        file=false,
        compress,
        compresslevel,
        batchsize,
        dictdeltas,
        dictreplacement=FEATURE_DICTIONARY_REPLACEMENT in features,
        ntasks=1,
    )
    w.schema = sch
    w.names = Symbol[_fieldsymbol(f.name) for f in sch.fields]
    w.appending = true
    w.st = resumestream!(
        io,
        sch,
        st.fielddictids,
        features;
        compress=codec,
        compresslevel,
        current=st.dicts,
        growth=:delta,
    )
    # Build the tail before touching the destination, using the same
    # partition ownership and schema rules as an incremental write.
    _writeall!(w, tbl)
    return keep, take!(io)
end

"""
A stream's state after its last message (schema, dictionaries) and its framed
messages: every message's metadata is checked and every dictionary batch
decoded, but record batch bodies are not read.
"""
function _appendstate(region::AC.OwnerRegion)
    limits = Limits()
    msgs = framemessages(region, limits)
    isempty(msgs) && throw(ValidationError("empty IPC stream"))
    st = _StreamState(msgs[1], limits)
    for fm in Iterators.drop(msgs, 1)
        _checkstreammessage(st, fm)
        header = fm.msg.header
        if header isa Meta.DictionaryBatch
            budget = _readbudget(limits, fm.body.len)
            state = DecodeState(budget)
            try
                _applydictionary!(st, fm, budget, state)
            finally
                close(state)
            end
        elseif !(header isa Meta.RecordBatch)
            throw(ValidationError("unsupported IPC message header $(typeof(header))"))
        end
    end
    return st, msgs
end

# --- dictionaries that grow across tables -----------------------------------

"Each top-level dictionary column's written categories (public values), else nothing."
function _writtenpools(st::IPCWriteState)
    ctx = _ArrowTypesContext(; warn=false)
    return Any[
        f.type isa AC.DictionaryType ?
        _retainedsnapshotpool(f, get(st.current, st.ids[f], nothing), ctx) : nothing for
        f in st.schema.fields
    ]
end

function _extendpool(written, own)
    written === nothing && return own
    own === nothing && return written
    T = _widenedtype(eltype(written), eltype(own))
    return _mergecategorypools(
        AbstractVector[T === eltype(written) ? written : _collectas(T, written), own],
    )
end

"""
`written` with `delta`'s categories after it. A flat pool without nulls
(fixed-width values, utf8, binary) grows in place, in buffers that double
when full, so a table copies only its new categories: the pools written
before keep their prefixes of the same buffers, which are never resized.
Other pools are copied whole. Returns the growth state for the next table and
the pool.
"""
function _growpool(vf::AC.Field, written::AC.ArrayData, delta::AC.ArrayData, grown)
    t = written.type
    var = t isa Union{AC.Utf8Type,AC.BinaryType}
    spec = AC.layoutspec_of(t)
    if !(var || spec.fixedwidth > 0 && spec.buffers == [AC.VALIDITY, AC.DATA]) ||
       AC.nullcount(written) > 0 ||
       AC.nullcount(delta) > 0
        ranges = [
            _DictionaryRange(written, 0, written.len),
            _DictionaryRange(delta, 0, delta.len),
        ]
        return nothing, _dictionaryconcat(vf, ranges, Limits(), nothing)
    end
    if grown === nothing || grown.pool !== written
        O = var && t.large ? Int64 : Int32
        grown = _appendpool!(_GrowingPool{O}(written, 0, O[0], UInt8[]), written)
    end
    return grown, _appendpool!(grown, delta).pool
end

mutable struct _GrowingPool{O}
    pool::AC.ArrayData
    len::Int
    offsets::Vector{O}
    data::Vector{UInt8}
end

# `buf` if it holds `n` more entries after `used`, else a new buffer of twice
# the size with its first `used` entries.
function _room(buf::Vector{T}, used::Int, n::Int) where {T}
    used + n <= length(buf) && return buf
    out = Vector{T}(undef, max(2 * length(buf), used + n, 64))
    copyto!(out, 1, buf, 1, used)
    return out
end

function _appendpool!(g::_GrowingPool{O}, d::AC.ArrayData) where {O}
    t = d.type
    n = Int(d.len)
    var = t isa Union{AC.Utf8Type,AC.BinaryType}
    if var
        wide = t.large
        used = Int(g.offsets[g.len + 1])
        lo = n == 0 ? 0 : Int(first(AC._offsets_at(d, Int64(1), wide)))
        g.offsets = _room(g.offsets, g.len + 1, n)
        for i = 1:n
            g.offsets[g.len + 1 + i] =
                O(used + Int(last(AC._offsets_at(d, Int64(i), wide))) - lo)
        end
        start, nbytes = lo, Int(g.offsets[g.len + 1 + n]) - used
    else
        width = AC.primwidth(t)
        used = g.len * width
        start, nbytes = Int(d.offset) * width, n * width
    end
    g.data = _room(g.data, used, nbytes)
    src = AC.rolebuffer(d, AC.DATA)
    GC.@preserve d g unsafe_copyto!(
        pointer(g.data, used + 1),
        AC.sliceptr(src) + start,
        nbytes,
    )
    g.len += n
    data = AC.BufferSlice(AC.heapregion(g.data), 0, used + nbytes)
    buffers =
        var ?
        [
            AC.BufferSlice(),
            AC.BufferSlice(AC.heapregion(g.offsets), 0, (g.len + 1) * sizeof(O)),
            data,
        ] : [AC.BufferSlice(), data]
    # Its parts passed validation when they were built.
    g.pool = _constructedvalid(AC.ArrayData(t, g.len, buffers; nullcount=0))
    return g
end

"The 0-based index of each distinct stored category of `pool`."
function _poolindex(vf::AC.Field, pool::AC.ArrayData)
    index = Dict{Any,Int64}()
    for i = 1:(pool.len)
        get!(index, _storedkey(vf, pool, Int64(i)), Int64(i - 1))
    end
    return index
end

"""
Delta dictionaries for a batch whose pools extend, value by value, the pools
already written under their ids (`current`): the new categories as storage,
by id.
"""
function _dictionarydeltas(current, fields, ids, batch::AC.RecordBatch, growth=())
    deltas = Dict{Int64,AC.ArrayData}()
    for (f, pool) in dictionarypools(fields, batch.columns)
        id = ids[f]
        old = get(current, id, nothing)
        (old === nothing || old === pool || pool.len <= old.len) && continue
        haskey(deltas, id) && continue
        # A pool `_conformdictionary` grew knows its new categories.
        k = findfirst(g -> g !== nothing && g[1] === pool && g[3] !== nothing, growth)
        if k !== nothing
            deltas[id] = growth[k][3]
            continue
        end
        vf = AC.dictvaluefield(f, f.type::AC.DictionaryType)
        _poolrangeequal(vf, old, Int64(0), pool, Int64(0), old.len) || continue
        deltas[id] = _dictionaryconcat(
            vf,
            [_DictionaryRange(pool, old.len, pool.len - old.len)],
            Limits(),
            nothing,
        )
    end
    return deltas
end
_dictionarydeltas(st::IPCWriteState, batch::AC.RecordBatch, growth=()) =
    _dictionarydeltas(st.current, st.schema.fields, st.ids, batch, growth)

"""
A schema field declared nullable, with its descendants, except the children
the format requires to be non-null (map entries and keys, run ends), also
under a dictionary, whose children are its values'.
"""
function _nullablefield(f::AC.Field)
    t = f.type
    vt = t isa AC.DictionaryType ? t.valuetype : t
    children = if vt isa AC.MapType && length(f.children) == 1
        entries = only(f.children)
        kv = entries.children
        AC.Field[AC.Field(
            entries.name,
            entries.type;
            nullable=false,
            metadata=entries.metadata,
            children=AC.Field[kv[1], (_nullablefield(c) for c in kv[2:end])...],
        )]
    elseif vt isa AC.RunEndEncodedType && length(f.children) == 2
        AC.Field[f.children[1], _nullablefield(f.children[2])]
    else
        AC.Field[_nullablefield(c) for c in f.children]
    end
    return AC.Field(f.name, t; nullable=true, metadata=f.metadata, children=children)
end

# The retained Arrow schema when the source is a facade read, else nothing.
# Called through `_uninferred` with tables of any type, so the writer's
# compiled code does not depend on the Stream scan code (methods other
# packages add there would make it recompile).
_retainedschema(t::Table) = getfield(t, :schema)
_retainedschema(s::Stream) =
    getfield(s, :scan) === nothing ? _tableschema(getfield(s, :src)) :
    getfield(_schematable(s), :schema)
_retainedschema(::Any) = nothing

function _writermetadata(metadata, retained, input=nothing)
    metadata !== nothing && return _metapairs(metadata)
    retained === nothing && return _uninferred(
        _inputmetadata,
        input,
    )::Union{Nothing,Vector{Pair{String,String}}}
    retained.metadata === nothing && return nothing
    # Keep user metadata in order, including duplicate keys.
    return Pair{String,String}[kv for kv in retained.metadata]
end

# A table's DataAPI metadata, as the schema's key-value pairs. Keys under the
# reserved `ARROW:` prefix (an extension label a column was read with, say)
# describe the source's encoding, not the table, and are left out.
Base.@nospecializeinfer function _inputmetadata(@nospecialize(tbl))
    (tbl === nothing || !DataAPI.metadatasupport(typeof(tbl)).read) && return nothing
    out = Pair{String,String}[
        String(string(k)) => string(DataAPI.metadata(tbl, k)) for
        k in DataAPI.metadatakeys(tbl) if !startswith(string(k), "ARROW:")
    ]
    return isempty(out) ? nothing : out
end

Base.@nospecializeinfer function _inputcolmetadata(@nospecialize(tbl), names)
    DataAPI.colmetadatasupport(typeof(tbl)).read || return nothing
    out = Dict{Symbol,Vector{Pair{String,String}}}()
    for name in names
        pairs = Pair{String,String}[
            String(string(k)) => string(DataAPI.colmetadata(tbl, name, k)) for
            k in DataAPI.colmetadatakeys(tbl, name) if !startswith(string(k), "ARROW:")
        ]
        isempty(pairs) || (out[name] = pairs)
    end
    return isempty(out) ? nothing : out
end

"Dictionary pools retained by one facade partition, in column order."
_partitiondictpools(t::Table) = getfield(t, :retainedpools)
_partitiondictpools(::Any) = nothing

# One warning per removed-keyword name for the whole session, so a write
# loop does not flood the log.
function _warnremovedkwarg(name::Symbol)
    @warn "Arrow.write keyword `$(name)` was removed in Arrow 3.0 and is " *
          "ignored; see docs/src/migration.md" _id = Symbol(:arrow_removed_kwarg_, name) maxlog =
        1
    return nothing
end

# Other tools' names for keywords (pyarrow, Polars) and Arrow 2.x's, for
# the unknown-keyword error.
const _KEYWORD_HINTS = Dict(
    :compression => "use `compress`",
    :compression_level => "use `compresslevel`",
    :compressionlevel => "use `compresslevel`",
    :max_chunksize => "use `batchsize`",
    :chunksize => "use `batchsize`",
    :columns => "use `select`",
    :filters => "use `filter`",
    :n_rows => "use `limit`",
    :memory_map => "use `mmap`",
    :use_threads => "use `ntasks`",
    :convert => "removed in Arrow 3.0, which reads Julia values; see the migration guide",
)

const _KEYWORDS = Dict(
    "write" =>
        "file, compress, compresslevel, batchsize, dictencode, dictdeltas, " *
        "largelists, stringview, metadata, colmetadata, and ntasks, plus nullable " *
        "and dictreplacement for Arrow.Writer",
    "append" => "compress, compresslevel, batchsize, and dictdeltas",
    "read" => "select, drop, filter, limit, scan, mmap, stringtype, limits, and ntasks",
)

@noinline function _unknownkeywords(what::String, names)
    listed = join(
        (
            haskey(_KEYWORD_HINTS, name) ? "`$name` ($(_KEYWORD_HINTS[name]))" : "`$name`" for name in names
        ),
        ", ",
    )
    throw(
        ArgumentError(
            "unknown $what keyword$(length(names) == 1 ? "" : "s") $listed. " *
            "The keywords are $(_KEYWORDS[what])",
        ),
    )
end

"The bytes `Arrow.write` writes for `tbl`."
_writebytes(tbl; kwargs...) = take!(write(IOBuffer(), tbl; kwargs...))

"Rows per record batch when `batchsize` is not given: 1,048,576 (as pyarrow's chunks)."
const DEFAULT_BATCHSIZE = 1 << 20

function _checkbatchsize(batchsize::Integer)
    batchsize >= 1 || throw(ArgumentError("batchsize must be at least 1, got $batchsize"))
    return Int(batchsize)
end

function _codec(compress, compresslevel)
    codec = compress === nothing ? :none : compress
    codec isa Symbol && haskey(CODEC_NAMES, codec) || throw(
        ArgumentError(
            "compress must be nothing, :lz4, or :zstd, got $(repr(compress))" * (
                compress isa Symbol ? "" :
                "; Arrow 2.x took a compressor object, Arrow 3.0 takes the codec's name"
            ),
        ),
    )
    compresslevel === nothing ||
        codec !== :none ||
        throw(ArgumentError("compresslevel needs compress=:lz4 or compress=:zstd"))
    return codec
end

# Which top-level columns `dictencode` asks to encode beyond the pooled ones:
# all (`true`), none (`nothing`, `false`), or those named (Symbols or Strings).
function _dictencodeflags(names::Vector{Symbol}, dictencode)
    dictencode === nothing && return fill(false, length(names))
    dictencode isa Bool && return fill(dictencode, length(names))
    dictencode isa Union{Symbol,AbstractString} && (dictencode = (dictencode,))
    wanted = Set{Symbol}(Symbol(n) for n in dictencode)
    for n in wanted
        n in names || throw(
            ArgumentError("dictencode names column $n, which the table does not have"),
        )
    end
    return Bool[n in wanted for n in names]
end

# Cut a batch before the overflowing row (in half when a nested row is unknown).
function _smallerbatch(n::Int, err::_OffsetOverflow)
    hint = "write it with largelists=true, which declares 64-bit offsets"
    err.part > 0 || throw(
        ArgumentError(
            "column $(err.column) holds more than 2 GiB of data that cannot be split " *
            "across record batches (a dictionary pool, say); $hint",
        ),
    )
    (n <= 1 || err.row == 1) &&
        throw(ArgumentError("column $(err.column) has a value of more than 2 GiB; $hint"))
    return err.row > 1 ? err.row - 1 : cld(n, 2)
end

# Rows `r` (1-based positions) of a column, without copying when it can.
function _rowslice(@nospecialize(col::AbstractVector), r::UnitRange{Int})
    length(r) == length(col) && return col
    return _rowview(col, (firstindex(col) - 1) .+ r)
end
_rowview(@nospecialize(col::AbstractVector), r) = view(col, r)
_rowview(col::DictEncode, r) = DictEncode(_rowslice(col.data, r .- (firstindex(col) - 1)))
_rowview(col::RunEndEncode, r) = RunEndEncode(_rowview(col.data, r))
_rowview(col::_TensorColumn, r) = _TensorColumn(
    _rowview(col.data, (firstindex(col.data) - 1) .+ r),
    col.shape,
    col.elements,
    col.zone,
)
# A record batch that is exactly one of a chained column's arrays (one batch it
# was read from, say) is that array.
function _rowview(@nospecialize(col::ChainedVector), r)
    start = 1
    for a in col.arrays
        start > first(r) && break
        stop = start + length(a) - 1
        start == first(r) && stop == last(r) && eltype(a) === eltype(col) && return a
        start = stop + 1
    end
    return view(col, r)
end

"""
Fields for a source with no partitions. A zero-batch `Arrow.Stream` still
carries its retained schema, so the output keeps that schema and has no
record batches; any other partition-free source has no schema to write.
"""
# Position is the only unambiguous identity for a retained field, because
# Arrow permits duplicate names. Fall back to a name match only when the
# name is unique on both sides; otherwise treat the column as un-retained.
function _retainedfieldfn(retained, names, encoded=nothing)
    ncols = length(names)
    retainedaligned =
        retained !== nothing &&
        length(retained.fields) == ncols &&
        all(j -> retained.fields[j].name == String(names[j]), 1:ncols)
    function retainedfield(j)
        retained === nothing && return nothing
        f = _retainedfieldat(retained, names, retainedaligned, j)
        # A column `dictencode` encodes gets a fresh dictionary field.
        f === nothing ||
            encoded === nothing ||
            !encoded[j] ||
            f.type isa AC.DictionaryType ||
            return nothing
        return f
    end
    return retainedfield
end

function _retainedfieldat(retained, names, retainedaligned::Bool, j::Int)
    retainedaligned && return _unsharedfield(retained.fields[j])
    count(==(names[j]), names) == 1 || return nothing
    name = String(names[j])::String
    matches = findall(f -> f.name == name, collect(retained.fields))
    return length(matches) == 1 ? _unsharedfield(retained.fields[only(matches)]) : nothing
end

# The written schema needs one Field object per position (dictionary ids key
# on Field identity), but a retained schema can share child subtrees between
# positions, as a scan that selects one column twice does.
_unsharedfield(f::AC.Field) = AC.Field(
    f.name,
    f.type;
    nullable=f.nullable,
    metadata=f.metadata,
    children=AC.Field[_unsharedfield(c) for c in f.children],
)

# Phase 2: construct each column of the batch. The column module owns
# inference, retained reconstruction, ArrowTypes, dictionary pooling, and
# field metadata.
function _constructcolumns(
    names,
    cols,
    hints,
    retainedfield::F,
    colmetadata;
    refpools::Bool=true,
    stringview::Bool=false,
    largelists::Bool=false,
    growable::Bool=false,
    ntasks::Int=1,
    pool=nothing,
) where {F}
    colmetamap = _colmetadatamap(colmetadata, names)
    built = _tasksmap(length(names), ntasks) do j, _
        columnmeta = colmetamap === nothing ? nothing : get(colmetamap, names[j], nothing)
        return _uninferred(
            _constructcolumn,
            names[j],
            cols[j];
            retained=retainedfield(j),
            poolhint=hints[j],
            metadata=_metapairs(columnmeta),
            refpools=refpools,
            stringview=stringview,
            largelists=largelists,
            growable=growable,
            pool,
        )::Tuple{AC.Field,AC.ArrayData}
    end
    return AC.Field[first(b) for b in built], AC.ArrayData[last(b) for b in built]
end

# Columns build in parallel when a batch holds enough values for the tasks to
# pay for themselves (writing many small tables stays on one task).
const _PARALLEL_CELLS = 1 << 16
_batchtasks(w::Writer, nrows::Int, ncols::Int) =
    nrows * ncols >= _PARALLEL_CELLS ? w.ntasks : 1

# Construct the columns of a table that must conform to an existing schema:
# a later `Arrow.Writer` table or an `Arrow.append` table. A facade source
# (`Arrow.Table`, `Arrow.Stream`) holds public values, which the retained
# construction lowers. Any other source holds writer values (`DateTime`,
# `NamedTuple` rows, tuples, `Dict`s, any `AbstractString`): build each such
# column the way the first batch was built and use it when it conforms to
# the schema field. A dictionary column built that way is re-indexed into
# `written[j]`, the pool its field last wrote (storage; `nothing` starts a
# replacement pool). Columns that cannot be built that way, such as one
# whose own mapping differs from the field, take the retained construction.
Base.@nospecializeinfer function _constructconforming(
    names,
    cols,
    hints,
    sch::AC.Schema,
    @nospecialize(tbl);
    stringview::Bool=false,
    largelists::Bool=false,
    written=nothing,
    growth=nothing,
    ntasks::Int=1,
    pool=nothing,
    nullhint::String="",
)
    retainedfield = j -> sch.fields[j]
    _uninferred(_retainedschema, tbl) === nothing ||
        return _constructcolumns(names, cols, hints, retainedfield, nothing; ntasks, pool)
    built = _tasksmap(length(names), ntasks) do j, _
        w = written === nothing ? nothing : written[j]
        return _uninferred(
            _conformcolumn,
            names[j],
            cols[j],
            hints[j],
            sch.fields[j],
            w;
            stringview,
            largelists,
            pool,
            growth=growth === nothing ? nothing : (growth, j),
            nullhint,
        )::Tuple{AC.Field,AC.ArrayData}
    end
    return AC.Field[first(b) for b in built], AC.ArrayData[last(b) for b in built]
end

"One column of `_constructconforming`: its field and its data."
function _conformcolumn(
    name::Symbol,
    col,
    poolhint,
    expected::AC.Field,
    written;
    stringview::Bool,
    largelists::Bool,
    pool=nothing,
    growth=nothing,
    nullhint::String="",
)
    # DictEncode requests an encoding only when inferring the first schema.
    expected.type isa AC.DictionaryType || (col = _dictsource(col))
    dictmismatch = nothing
    if expected.type isa AC.DictionaryType && written !== nothing
        conformed, dictmismatch =
            _uninferred(_conformdictionary, name, col, expected, written; growth)
        conformed === nothing || return conformed
    end
    if _holdsnull(expected) &&
       !(expected.type isa AC.DictionaryType) &&
       _eltypeof(col) === Missing
        # An all-missing column is all nulls of the field's type.
        context = _WriterContext(String(name))
        return expected, last(_constructhiddenpart(expected, length(col), context))
    end
    fresh =
        expected.type isa AC.DictionaryType ? nothing :
        _freshcolumn(name, col; stringview, largelists, pool)
    mismatch =
        fresh === nothing ? dictmismatch : _conformancemismatch(expected, first(fresh))
    if fresh !== nothing && mismatch !== nothing
        # Missing values conform wherever the field is nullable, nested too.
        fresh = _fillnulls(expected, fresh..., _WriterContext(String(name)))
        mismatch = _conformancemismatch(expected, first(fresh))
    end
    if fresh !== nothing && mismatch !== nothing
        # Numbers widen losslessly into the field's type (Int32 into Int64).
        widened = _uninferred(_widenparts, expected, col)
        if widened !== nothing
            fresh = _freshcolumn(name, widened; stringview, largelists, pool)
            fresh === nothing ||
                _conformancemismatch(expected, first(fresh)) !== nothing ||
                (mismatch = nothing)
        end
    end
    fresh !== nothing && mismatch === nothing && return expected, last(fresh)
    try
        return _constructcolumn(name, col; retained=expected, poolhint, pool)
    catch err
        # Report the schema difference of a column the writer mapping could
        # build instead of the retained construction's value-domain error.
        (err isa ArgumentError && mismatch !== nothing) || rethrow()
        # The hint, only when the column conforms to its field declared nullable.
        hint = try
            isempty(nullhint) || _conformcolumn(
                name,
                col,
                poolhint,
                _nullablefield(expected),
                written;
                stringview,
                largelists,
            )
            nullhint
        catch trial
            trial isa ArgumentError || rethrow()
            ""
        end
        T = Base.nonmissingtype(_eltypeof(col))
        values = T === Union{} ? "" : " of $T values"
        throw(
            ArgumentError(
                "column $name$values does not conform to the existing schema: " *
                "$mismatch. The first table written fixed each column's type and " *
                "nullability: convert the column to the schema's type$hint",
            ),
        )
    end
end

"""
A later table's dictionary column built the way the first table's was (as its
own dictionary, with the large offsets or views of the field's values), then
re-indexed into `written`, the categories its field already wrote (storage;
`nothing` for a replacement pool): those keep their order and new categories
follow, so the column refers to the extended pool.
Returns the field and data, or `nothing` and why the column does not conform
(`nothing` too when the values do not build as a dictionary at all).
"""
function _conformdictionary(name::Symbol, col, expected::AC.Field, written; growth=nothing)
    context = _WriterContext(String(name))
    et = expected.type::AC.DictionaryType
    vf = AC.dictvaluefield(expected, et)
    # The stream may have been started by another writer (an append's), so
    # the field, not this writer, says how its values are laid out.
    stringview = _anytype(t -> t isa AC.ViewType, vf)
    largelists = _anytype(
        t ->
            t isa Union{AC.Utf8Type,AC.BinaryType,AC.ListType,AC.ListViewType} && t.large,
        vf,
    )
    written === nothing && (written = last(_constructhiddenpart(vf, 0, context)))
    if _eltypeof(col) === Missing
        expected.nullable || return nothing, nothing
        return (expected, _nulldictionary(et, length(col), written)), nothing
    end
    dictcol = col isa DictEncode || _hasrefpool(col) ? col : DictEncode(col)
    fresh = try
        _constructcolumn(name, dictcol; stringview, largelists)
    catch err
        err isa ArgumentError || rethrow()
        return nothing, nothing
    end
    field, data = fresh
    ft = field.type
    ft isa AC.DictionaryType || return nothing, nothing
    localvf = AC.dictvaluefield(field, ft)
    mismatch = _conformancemismatch(vf, localvf)
    mismatch === nothing || return nothing, mismatch
    # A dictionary's extension label sits on the dictionary field itself.
    _arrowtypesextension(expected) == _arrowtypesextension(field) ||
        return nothing, "$name has a different extension type than the schema field"
    !expected.nullable &&
        AC.nullcount(data) > 0 &&
        return nothing, "$name holds missing values, but the schema field is not nullable"
    localpool = data.dictionary::AC.ArrayData
    # The written categories keep their indices; the local ones not among
    # them follow. The written pool's index stays on the writer (`growth`),
    # so a table costs its own categories, not the pool's.
    slots, j = something(growth, (Any[nothing], 1))
    cached = slots[j]
    index =
        cached !== nothing && cached[1] === written ? cached[2] : _poolindex(vf, written)
    new = Int[]
    remap = Vector{Int64}(undef, localpool.len)
    for i = 1:(localpool.len)
        remap[i] = get!(index, _storedkey(localvf, localpool, Int64(i))) do
            push!(new, i)
            return Int64(written.len + length(new) - 1)
        end
    end
    delta = isempty(new) ? nothing : _takerows(localvf, localpool, new)
    grown = cached === nothing ? nothing : cached[4]
    grown, pool =
        delta === nothing ? (grown, written) : _growpool(vf, written, delta, grown)
    slots[j] = (pool, index, delta, grown)
    IT = AC.juliatype(et.indextype)
    pool.len - 1 <= typemax(IT) || throw(
        ArgumentError(
            "column $name has $(pool.len) dictionary categories, more than " *
            "its $IT indices address",
        ),
    )
    # The index types are known at run time; see `_uninferred`.
    LT = AC.juliatype((data.type::AC.DictionaryType).indextype)
    reindexed = _uninferred(_reindexdictionary, data, et, IT, LT, remap, pool)
    return (expected, reindexed), nothing
end

# Whether field `f` or a descendant has a type that `pred` accepts.
_anytype(pred, f::AC.Field) = pred(f.type) || any(c -> _anytype(pred, c), f.children)

"`n` null slots of dictionary type `t` that refer to `pool`."
function _nulldictionary(t::AC.DictionaryType, n::Int, pool::AC.ArrayData)
    IT = AC.juliatype(t.indextype)
    validity = n == 0 ? AC.BufferSlice() : AC._databuffer(zeros(UInt8, cld(n, 8)))
    return AC.ArrayData(
        t,
        n,
        # `IT` is known at run time; see `_uninferred`.
        [validity, _uninferred(AC._databuffer, zeros(IT, n))::AC.BufferSlice];
        dictionary=pool,
        nullcount=n,
    )
end

# A dictionary part's `LT` indices mapped through `remap` into index type
# `IT`, referring to `pool`.
function _reindexdictionary(
    d::AC.ArrayData,
    t,
    ::Type{IT},
    ::Type{LT},
    remap::Vector{Int64},
    pool,
) where {IT,LT}
    validity = d.buffers[1]
    codes = reinterpret(LT, AC.slicebytes(d.buffers[2]))
    out = Vector{IT}(undef, d.len)
    for i = 1:(d.len)
        valid = AC.isempty_buffer(validity) || AC.getbit(validity, Int64(i - 1))
        out[i] = valid ? IT(remap[Int(codes[i]) + 1]) : zero(IT)
    end
    return AC.ArrayData(
        t,
        d.len,
        [validity, AC._databuffer(out)];
        dictionary=pool,
        nullcount=AC.nullcount(d),
    )
end

"""
A fresh column (field and data) whose all-missing values inferred the null
type where `expected` (or a descendant) is a nullable typed field: those
values become null slots of the expected type. Anything else is unchanged.
"""
function _fillnulls(expected::AC.Field, actual::AC.Field, d::AC.ArrayData, context)
    # A labelled Null column (`nothing`s) holds values, not nulls.
    if actual.type isa AC.NullType && _holdsnull(actual)
        (expected.type isa AC.NullType || !_holdsnull(expected)) && return actual, d
        return _constructhiddenpart(expected, Int(d.len), context)
    end
    n = length(actual.children)
    (
        actual.type isa AC.DictionaryType ||
        n != length(expected.children) ||
        n != length(d.children)
    ) && return actual, d
    fields = collect(AC.Field, actual.children)
    children = collect(AC.ArrayData, d.children)
    for i = 1:n
        fields[i], children[i] =
            _fillnulls(expected.children[i], fields[i], children[i], context)
    end
    all(i -> fields[i] === actual.children[i], 1:n) && return actual, d
    return AC.Field(
        actual.name,
        actual.type;
        nullable=actual.nullable,
        metadata=_fieldmetadata(actual),
        children=fields,
    ),
    AC.ArrayData(
        d.type,
        d.len,
        d.buffers;
        offset=d.offset,
        children,
        dictionary=d.dictionary,
        nullcount=AC.nullcount(d),
    )
end

"""
A later table's number column converted to a schema field's wider number
type, when every value converts exactly (`Int32` into `Int64`, `Float32` into
`Float64`, `Int32` into `Float64`); nothing otherwise.
"""
function _widenparts(expected::AC.Field, p)
    t = expected.type
    if t isa AC.RunEndEncodedType && p isa RunEndEncode
        widened = _uninferred(_widenparts, expected.children[2], p.data)
        return widened === nothing ? nothing : _uninferred(RunEndEncode, widened)
    end
    t isa Union{AC.IntType,AC.FloatType} || return nothing
    # Widen the same unwrapped values the fresh build used.
    pool = _refpool(p)
    if pool !== nothing
        values = first(_uninferred(_refpoolvalues, p, pool)::Tuple)
        values === p || return _uninferred(_widenparts, expected, values)
    end
    T = AC.juliatype(t)
    S = Base.nonmissingtype(eltype(p))
    S === T && return p
    S === Union{} || _widens(S, T) || return nothing
    return Missing <: eltype(p) ? convert(Vector{Union{Missing,T}}, p) :
           convert(Vector{T}, p)
end
_widens(::Type{S}, ::Type{T}) where {S<:Integer,T<:Integer} =
    S !== Bool && typemin(T) <= typemin(S) && typemax(S) <= typemax(T)
_widens(::Type{S}, ::Type{T}) where {S<:AbstractFloat,T<:AbstractFloat} =
    sizeof(S) <= sizeof(T)
_widens(::Type{S}, ::Type{T}) where {S<:Integer,T<:AbstractFloat} =
    S !== Bool && 8 * sizeof(S) < precision(T)
_widens(::Type, ::Type) = false

function _freshcolumn(
    name::Symbol,
    col;
    stringview::Bool=false,
    largelists::Bool=false,
    pool=nothing,
)
    try
        return _constructcolumn(name, col; refpools=false, stringview, largelists, pool)
    catch err
        # The retained construction reports why this column cannot be written.
        err isa ArgumentError || rethrow()
        return nothing
    end
end

# A schema field's Arrow type, and for a leaf the Julia type it reads as.
function _typename(f::AC.Field)
    isempty(f.children) || return _typename(f.type)
    return "$(_typename(f.type)) (reads as $(Base.nonmissingtype(_declaredeltype(f))))"
end

"An Arrow type's name for messages, as pyarrow spells it."
function _typename(t::AC.ArrowType)
    unit(u) =
        u == AC.SECOND ? "s" :
        u == AC.MILLISECOND ? "ms" : u == AC.MICROSECOND ? "us" : "ns"
    t isa AC.IntType && return (t.signed ? "int" : "uint") * string(t.bits)
    t isa AC.FloatType &&
        return t.bits == 16 ? "halffloat" : t.bits == 32 ? "float" : "double"
    t isa AC.BoolType && return "bool"
    t isa AC.Utf8Type && return t.large ? "large_string" : "string"
    t isa AC.BinaryType && return t.large ? "large_binary" : "binary"
    t isa AC.ViewType && return t.utf8 ? "string_view" : "binary_view"
    t isa AC.FixedSizeBinaryType && return "fixed_size_binary[$(t.nbytes)]"
    t isa AC.DateType && return t.unit == AC.DAY ? "date32" : "date64"
    t isa AC.TimeType && return "time$(t.bits)[$(unit(t.unit))]"
    t isa AC.TimestampType &&
        return "timestamp[$(unit(t.unit))$(t.timezone === nothing ? "" : ", tz=$(t.timezone)")]"
    t isa AC.DurationType && return "duration[$(unit(t.unit))]"
    t isa AC.DecimalType && return "decimal$(t.bits)($(t.precision), $(t.scale))"
    t isa AC.IntervalType && return "interval"
    t isa AC.ListType && return t.large ? "large_list" : "list"
    t isa AC.ListViewType && return t.large ? "large_list_view" : "list_view"
    t isa AC.FixedSizeListType && return "fixed_size_list[$(t.listsize)]"
    t isa AC.StructType && return "struct"
    t isa AC.MapType && return "map"
    t isa AC.UnionType && return "union"
    t isa AC.DictionaryType && return "dictionary<$(_typename(t.valuetype))>"
    t isa AC.RunEndEncodedType && return "run_end_encoded"
    t isa AC.NullType && return "null (all missing)"
    return String(AC.descriptorname(t))
end

"""
Why data built for `actual` is not valid under `expected`, or `nothing`. Valid
data has equal descriptors, child names, and extension types at every level,
with nullability only widened. Nested metadata must match; the top-level user
metadata is `expected`'s. `exact` asks for equal fields instead: nullability
and metadata equal at every level.
"""
function _conformancemismatch(
    expected::AC.Field,
    actual::AC.Field;
    path::String=expected.name,
    top::Bool=true,
    exact::Bool=false,
)
    expected.name == actual.name || return "$path is named $(repr(actual.name))"
    shapes = _tensorshape(expected), _tensorshape(actual)
    all(!isnothing, shapes) &&
        first(shapes[1]) != first(shapes[2]) &&
        return "$path holds arrays of size $(first(shapes[2])), but the schema has " *
               "arrays of size $(first(shapes[1]))"
    if !AC.typeequal(expected.type, actual.type)
        actual.type isa AC.NullType &&
            !_holdsnull(actual) &&
            return "$path writes as null labelled " *
                   "$(first(_arrowtypesextension(actual))), not as missing values, but " *
                   "the schema has $(_typename(expected))"
        expected.type isa AC.NullType &&
            return "$path writes as $(_typename(actual.type)), but the schema " *
                   "declared it null because it held only missing values (or no " *
                   "rows) when the schema was set; give it a concrete element type"
        expected.type isa AC.UnionType &&
            actual.type isa Union{AC.UnionType,AC.NullType} &&
            _holdsnull(actual) &&
            !_holdsnull(expected) &&
            return "$path holds missing values, but no child of the schema's union " *
                   "holds a null (a union column whose element type includes Missing " *
                   "declares one)"
        expected.type isa AC.UnionType &&
            actual.type isa AC.UnionType &&
            return "$path writes as a union with other members than the schema's union"
        actual.type isa AC.NullType &&
            !expected.nullable &&
            return "$path holds only missing values, but the schema field is not nullable"
        return "$path writes as $(_typename(actual.type)), but the schema has " *
               _typename(expected)
    end
    actual.nullable &&
        !expected.nullable &&
        return "$path holds missing values, but the schema field is not nullable"
    exact && expected.nullable && !actual.nullable && return "$path is not nullable"
    _arrowtypesextension(expected) == _arrowtypesextension(actual) ||
        return "$path has a different extension type than the schema field"
    (top && !exact) ||
        something(_fieldmetadata(expected), Pair{String,String}[]) ==
        something(_fieldmetadata(actual), Pair{String,String}[]) ||
        return "$path has different field metadata than the schema"
    length(expected.children) == length(actual.children) ||
        return "$path has $(length(actual.children)) children where the schema has " *
               "$(length(expected.children))"
    for i in eachindex(expected.children)
        child = expected.children[i]
        mismatch = _conformancemismatch(
            child,
            actual.children[i];
            path="$path.$(child.name)",
            top=false,
            exact,
        )
        mismatch === nothing || return mismatch
    end
    return nothing
end

_metapairs(::Nothing) = nothing
function _metapairs(m)
    # A dict iterates as its pairs (`pairs` of one has a single method, which
    # other packages specialize, so a call here would make this recompile).
    entries = m isa NamedTuple ? Base.pairs(m) : m
    out = Pair{String,String}[]
    for kv in entries
        kv isa Pair || throw(ArgumentError("metadata sequences must contain Pair values"))
        # Keys and values that are not strings are written as they print, as
        # DataAPI metadata is.
        push!(out, _metastring(first(kv))::String => _metastring(last(kv))::String)
    end
    return out
end
_metastring(x::AbstractString) = String(x)
_metastring(x) = string(x)

# `colmetadata` keyed by column `Symbol`, given by `Symbol` or string; a name
# that is not a column is an error, as in `dictencode`.
function _colmetadatamap(colmetadata, names)
    colmetadata === nothing && return nothing
    out = Dict{Symbol,Any}()
    for kv in (colmetadata isa NamedTuple ? Base.pairs(colmetadata) : colmetadata)
        kv isa Pair ||
            throw(ArgumentError("colmetadata must map column names to key-value pairs"))
        name = Symbol(first(kv))
        name in names || throw(
            ArgumentError("colmetadata names column $name, which the table does not have"),
        )
        out[name] = last(kv)
    end
    return out
end
