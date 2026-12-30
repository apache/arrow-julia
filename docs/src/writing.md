```@raw html
<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->
```

# Writing

## Write a table

[`Arrow.write(sink, table)`](@ref Arrow.write) writes any Tables.jl source (a
`DataFrame`, a `NamedTuple` of vectors, a `CSV.File`, an `Arrow.Table`) to a path or an
`IO` and returns the sink. FilePathsBase.jl local paths (`SystemPath`) work like string
paths, including atomic replacement and `Arrow.append`. Any other object that
`open(sink, "w")` accepts is written in place. `Arrow.write(sink)` returns a
function, so a table can be piped into it, as in
`CSV.File("trips.csv") |> Arrow.write("trips.arrow")`. With FileIO.jl loaded,
`save("trips.arrow", table)` writes a table as well.

```@example writing
using Arrow, Tables

dir = mktempdir()
path = joinpath(dir, "trips.arrow")
table = (id=[1, 2, 3], fare=[7.5, 12.0, missing])
Arrow.write(path, table)
table |> Arrow.write(path)
Arrow.write(path, table; compress=:zstd)
Arrow.Table(path).fare
```

A path gets the IPC **file** format: the `ARROW1` magic, the record batches, and a footer
that indexes them, so readers can open any batch directly. An `IO` gets the **stream**
format, which has no footer and can be read as it arrives ([Streams and IPC](@ref)).
`file=true` or `file=false` overrides the choice. [`Arrow.tobuffer(table)`](@ref
Arrow.tobuffer) writes the stream format to a new `IOBuffer`.

```@example writing
(String(read(path, 6)), String(take!(Arrow.write(IOBuffer(), table; file=true))[1:6]))
```

Writing to an existing path writes a temporary file in the same directory and renames it
over the old one at the end. A failed write leaves the old file unchanged, a table that
maps the old file keeps reading it, the file keeps its mode and, on macOS, its ACL and extended attributes. Other inode
metadata follows the filesystem's creation rules. A symlink is written
through, and a read-only file is refused. An `IO` is left open.

The keywords:

| keyword | default | |
|:--|:--|:--|
| `file` | `true` for a path, `false` for an `IO` | the file format, or the stream format |
| `compress` | `nothing` | `:lz4` (LZ4 frame) or `:zstd` |
| `compresslevel` | `nothing` | the codec's level: LZ4 up to 12 (default 0), Zstandard up to 22 (default 3) |
| `batchsize` | `1_048_576` | rows per record batch |
| `dictencode` | `nothing` | `true`, or a column name or names: dictionary-encode those columns too; `false`: write pooled columns as values |
| `dictdeltas` | `false` | write the categories a dictionary gains as delta dictionaries |
| `largelists` | `false` | 64-bit offsets: LargeUtf8, LargeBinary, LargeList |
| `stringview` | `false` | write strings and bytes as Utf8View and BinaryView |
| `metadata`, `colmetadata` | the table's | schema and column key-value metadata |
| `ntasks` | `Threads.nthreads()` | tasks that build columns and compress buffers |

[`Arrow.Writer`](@ref) also takes `nullable` and `dictreplacement`. A misspelled keyword is
an `ArgumentError` that lists the valid ones; the Arrow 2.x keywords `alignment`,
`dictencodenested`, `denseunions`, and `maxdepth` are accepted with a warning and ignored.

## Column types

[Type mapping](@ref) lists the Julia and Arrow types. Matrices and other non-vector
arrays write as [fixed-shape tensors](@ref "Matrices and other arrays") only as a
whole column, optionally under `Arrow.RunEndEncode`. Use one size and one native,
unlabelled element type across batches and tables. Flatten nested arrays with `vec`.
An array's own ArrowTypes mapping takes precedence at any depth.

Strings must be valid UTF-8, as the format requires: a string that is not fails the write
with an error naming its column and row. Write bytes that are not text as `Vector{UInt8}`
values, which write as Binary.

Utf8, Binary, and List store 32-bit offsets, which address 2 GiB of data in one record
batch. A batch whose strings, bytes, or list values would pass that is cut into smaller
batches, so the declared types never change. `largelists=true` declares 64-bit offsets
instead; a single value larger than 2 GiB needs it.

## Batches and partitions

Each `Tables.partitions` partition of the source becomes one or more record batches of at
most `batchsize` rows. An empty table usually writes its schema alone. A partition
with no rows writes a zero-row batch if it supplies new dictionary categories, so an
empty result can keep its levels and their order.
`Arrow.write(path, Arrow.Stream(src))` keeps the source's record
batches. Partitions are read, encoded, and written one at a time, so
`Arrow.write("big.arrow", CSV.Chunks("big.csv"))` holds about one chunk in memory.

The first partition fixes the schema. With several partitions, or a source whose
partition count is unknown, every field is declared nullable, since a later partition
may hold missing values the first did not (pyarrow and Polars write partitioned data the
same way), so such a table reads back with
`Union{Missing,T}` columns. Later partitions must have the same columns in the same
order, with values that convert exactly (an `Int32` partition fits an `Int64` column);
anything else is an error naming the column.

## Compression

`compress=:lz4` or `:zstd` compresses each buffer of each record batch and dictionary on
its own, as the format defines; a buffer that does not shrink is stored uncompressed.
pyarrow and Polars read both codecs; DuckDB 1.5's `read_arrow` reads Zstandard but not
LZ4. Zstandard usually writes smaller files; LZ4 is faster to write and read.

## Dictionary encoding

A dictionary-encoded column stores each distinct value once and an integer index per row.
Low-cardinality strings, such as a region or a status, are the usual case. A column is
dictionary encoded when

- it is wrapped in [`Arrow.DictEncode`](@ref);
- it has a `DataAPI.refpool`, as a `PooledArray`, a `CategoricalArray`, and a dictionary
  column read from Arrow do: its pool becomes the dictionary, in pool order and with
  unused entries, and an ordered `CategoricalArray` writes an ordered dictionary; or
- `dictencode` names it, or is `true`.

`dictencode=false` writes pooled and categorical columns, and dictionary columns read
from Arrow, as plain values, for readers that refuse dictionaries such as DuckDB 1.5's
`read_arrow`. An `Arrow.DictEncode` column stays encoded.

Columns of `UUID`s and [fixed-shape tensors](@ref "Matrices and other arrays") write
unencoded even when pooled or selected by `dictencode`. Pyarrow cannot read a dictionary
of `arrow.uuid` or `arrow.fixed_shape_tensor` values, so wrapping either column in
`Arrow.DictEncode` is an error that names the column. An existing dictionary read from
Arrow keeps its encoding unless `dictencode=false`.

The first table fixes each column's encoding. Wrapping a later column in
`Arrow.DictEncode` leaves a plain field plain. If the first table has no rows or
only missing values, give the dictionary a value type, for example
`Arrow.DictEncode(categorical(Union{Missing,String}[missing]))`.

```@example writing
using PooledArrays

Arrow.write(path, (region=Arrow.DictEncode(["east", "west", "east"]),
    status=PooledArray(["open", "closed", "open"]), id=[1, 2, 3]))
t = Arrow.Table(path)
t.region
```

The indices are the narrowest signed integers that hold the dictionary (`Int8` up to 128
values) for a known one-partition table, and `Int32` for several or an unknown number of
partitions and for an `Arrow.Writer`, since later tables may add values. Reading gives a
[`Arrow.DictEncoded`](@ref) column: `DataAPI.refarray`, `DataAPI.refpool`, and
`DataAPI.levels` expose the encoding. `copy` gives a `PooledArray` when Julia equality
preserves distinct categories, and a `Vector` otherwise.

### Dictionaries that grow

When a later partition, or a later table given to an `Arrow.Writer`, has new values, the
column keeps one dictionary: the new values follow the earlier ones. How the growth is
written, and who reads it:

| output | default | `dictdeltas=true` |
|:--|:--|:--|
| file | the whole dictionary once, after the record batches | a delta dictionary with the new values |
| stream | a delta dictionary with the new values | a delta dictionary with the new values |

PyArrow reads either format. Polars 1.43 reads the default file format and rejects
delta dictionaries.

Arrow 2.x reads these layouts. With several threads it can fail on the default file
output with a `KeyError`, decoding a record batch before the dictionary written after it;
write such files with `dictdeltas=true` when Arrow 2.x readers need them. DuckDB 1.5's
`read_arrow` refuses dictionaries in every form.

A stream [`Arrow.Writer`](@ref) created with `dictreplacement=true` instead replaces each
dictionary with the next table's own values. The schema then declares the
DictionaryReplacement feature, which some readers (nanoarrow) refuse.

## Run-end encoding

[`Arrow.RunEndEncode`](@ref) marks a column to store each run of identical neighbouring
values once, with the row it ends at. It suits sorted columns and values that change
rarely, such as a sensor's state.

```@example writing
Arrow.write(path, (state=Arrow.RunEndEncode(["on", "on", "on", "off"]), id=1:4))
Arrow.Table(path).state
```

Any type that writes as a plain column can be run-end encoded. Arrow compares values
as stored. Consecutive `missing`s form one run, while `0.0` and `-0.0` form separate
runs. Runs start over in each record batch. Run ends are `Int32`s, so a batch can
hold at most `typemax(Int32)` rows.

The marker takes precedence over `dictencode`. With an [`Arrow.Writer`](@ref), the
first table fixes the encoding for later tables, whether or not they carry the marker.

The column reads as an [`Arrow.RunEndEncoded`](@ref) column per record batch, or as a
plain `Vector` when its values convert as they are read (`Symbol`s, `UUID`s). Rewriting
its table keeps the encoding. PyArrow supports run-end encoding and Polars 2.2 does not.

## Write in parts

[`Arrow.Writer`](@ref) writes one output from several tables, such as batches that do
not fit in memory together. Each `Arrow.write(writer, table)` encodes that table's record
batches and hands them to the sink before it returns; `close` finishes the output, and the
function form closes it. If the function throws, the writer is abandoned instead, so an
existing file is kept, unless the sink is an `IO` that already received a table: then the
function form closes it, and the `IO` holds the tables written before the error. A writer
to a path writes nothing to that path until `close`: an existing file is replaced then,
from a temporary file beside it, and a new file holds no complete output before.

```@example writing
Arrow.Writer(path) do writer
    Arrow.write(writer, (id=[1, 2], name=["a", "b"]))
    Arrow.write(writer, (id=Int32[3], name=[missing]))
end
Arrow.Table(path).name
```

The first table fixes the column names, order, and types. Every column is declared
nullable unless the writer was created with `nullable=false`, so later tables may hold
missing values. Later tables convert to the first table's types exactly: an `Int32`
column fits an `Int64` one, but a `Float64` column does not. A table that does not conform is
an error naming the column and both types; the batches written before it stay in the
output and the writer stays open. A writer closed before it receives a table writes an
output with no columns. A writer that is never closed leaves an `IO` without its footer or
end marker. A regular destination path is published on close. During the write, the bytes
are staged in a private sibling directory. Replacement keeps the file's mode bits. On
macOS it also copies extended attributes and ACLs to the replacement file.

[`Arrow.append(path, table)`](@ref Arrow.append) adds a table's record batches to an
existing stream-format file or a seekable read/write `IO`. A missing or empty file
starts a new stream. Writes must honor the seek position so the new batches can
replace the end marker. For an `IOBuffer`, use `append=false` (the default).
Use one writer per destination. Append requires V5 stream
metadata. To append compressed batches, start the stream with compression enabled.
Use `Arrow.Writer` to produce a file incrementally, or use `Arrow.write` to rewrite it.

## Metadata

`metadata` sets the schema's key-value pairs and `colmetadata` each column's, as a `Dict`
or a vector of pairs; `colmetadata` maps column names, as `Symbol`s or strings, to them.
Values that are not strings are written as they print. Both default to the
table's DataAPI metadata, so a `DataFrame`'s `metadata` and `colmetadata` are written;
keys under the reserved `ARROW:` prefix are not. Writing an `Arrow.Table` or
`Arrow.Stream` keeps its schema and column metadata.

## Memory and threads

A write holds the partition it is writing, the record batch it is building and that
batch's encoded buffers, and, in the file format, each dictionary that grows until it is
written at the end. Columns that are already Arrow layouts, such as the views of an
`Arrow.Table`, are written from their own memory without a copy.

The columns of a record batch are built and its buffers compressed on up to `ntasks`
tasks (default `Threads.nthreads()`); with compression, a batch compresses while the next
one builds. `ntasks=1` writes on the calling task. The bytes written are the same for
every `ntasks`.
