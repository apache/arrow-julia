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
--->

# Nested public values

## The rule

The public value domain is uniform at every depth. A facade-converted leaf
— Date32/Date64, Time, Timestamp (zone-naive and zone-declared), Duration,
supported Decimal, Interval — materializes as the same public Julia value
whether it is a top-level column, a dictionary pool, a run-end-encoded
values child, a union branch, a struct field, or a list/map element. The
same holds in reverse: the writer accepts those public values at every
depth, fresh and retained.

This replaces the pre-3.0-release rule where only the top level and
dictionary encoding converted, and nested temporal leaves stayed raw
storage integers inside `Vector{Pair{String,Any}}` / `Vector{Any}` rows
(the `converted::Bool` threading through `_declaredeltype`, and
`_rawdeclaredbasetype`). That asymmetry — and the write-side refusal of
nested public values that mirrored it — is removed.

## Layering

* **ArrowCore stays the storage authority, untouched.** `AC._value`,
  `AC.materialize`, and `AC.fromjulia` keep the storage domain: raw counts
  for temporals, raw coefficients for decimals. They serve the C interface
  and conformance. Core
  keeps zero knowledge of Dates/Durations/DataDecimals public types and
  remains trim-compileable on its own.

* **One leaf-conversion authority in the facade.** A single mapping per
  convertible leaf descriptor supplies the triple (public element type,
  storage→public scalar, public→storage scalar). `_facadebasetype` (types),
  `_publicleafvalue` (storage→public; the per-element body `_postconvert`
  loops), and `_exactfacadescalar`/`_facadetoken` (public→storage) are that
  authority. Every reader, writer, and scan-planner rule reads it; no
  second copy of any conversion exists.

* **Typed rows follow the child columns.** `_vieweltype` and `_rowtype`
  determine the public row type across batches, widening it for physical
  nulls. `_nestedbatch` builds lists and maps as views, small fixed-size
  lists with concrete elements as tuples, and structs as named tuples.
  A union selects its child by type id. Dictionaries and run ends index
  columns of the same public values.

* **The dynamic builder remains a fallback.** `_viewablelayout` bounds
  compilation by limiting row depth and struct width. It also excludes
  duplicate struct names and list views of nested values. The fallback
  uses ordered pairs for structs so repeated names survive.
  `_declaredeltype(f, converted)` distinguishes public and storage types
  on this path.

* **The writer is symmetric.** Fresh composite columns accept public leaf
  values (a `NamedTuple` field of `DateTime` or `Timestamp{P}` lowers
  through the authority instead of refusing), and retained write-back
  lowers nested public values through the same public-to-storage authority
  the top level uses (`_retainedstorage`/`_facadetostorage` over
  `_exactfacadevalue`). A value that cannot lower exactly refuses,
  exactly as at the top level.

* **ArrowTypes-labeled subtrees are a different domain on purpose.** An
  extension-labeled field routes through the ArrowTypes contract
  (`ArrowType(T)`-declared storage views); registered mappings written
  against that interface keep working unchanged. The boundary is the
  extension label. Before building parent rows, `_planlabels!` marks the
  physical slots reached by the selected rows and counts distinct new
  Symbol values. Batches planned together share a mask per dictionary
  snapshot. A column's own dictionary keeps every level. A nested labelled
  dictionary keeps reachable levels in storage order and remaps its codes.
  Then `_convertlabels!` converts each reachable slot once under the
  ArrowTypes cache lock. Parent columns can now build typed rows in
  parallel. Hidden slots repeat a live value or the child is empty when
  none exists. `_liftcolumn` converts supported fixed-width values,
  Symbols and small structs in compiled loops over typed storage columns.
  Other labels use the row-by-row `_arrowtypescolumn` fallback.
  List views pay for the sum of their selected lengths, including overlaps,
  both for the gather indices and for the values they copy.

* **The allocation budget covers the dynamic rows' overhead, not just their
  payload.** The per-row builders run dynamically typed, so each value
  leaves transient boxes beside the payload Core's budgeted `getvalue`
  reserves. The facade charges a fixed measured-worst-case reserve at each
  seam: per converted leaf (facade and raw-domain restoration), per
  shared-decimal `_postconvert` element (the one type-unstable `_mapcol`
  body — the stable bodies charge nothing extra), per routed-walker leaf
  (Core's transient estimate object), per value lifted through a
  registered `fromarrow` hook (fixed reserves split three ways: childless
  scalar storage, width-charged container storage, and union or
  transparent-wrapper storage), per struct-hook child (the `applicable`
  probe and the variadic hook call re-splat and re-box every child
  value) plus the row's inline payload size (reconstruction copies isbits
  storage wholesale at each seam, so struct charges scale with
  `sizeof` of the constructed row — heap children count as pointer
  slots), per lifted string's byte length (the default ArrowTypes pointer
  adapter copies it), and per nested restoration call
  (`_chargerestoredelements!`, the dynamic keyword-call tuple, with an
  extra share on the raw-domain struct tail). The other
  half of the model is staying allocation-free where no reserve exists:
  null slots return `missing` before the budgeted extraction (NullType
  first — its layout has no validity buffer), every per-value cache
  lookup (`_arrowtypestarget`, `_hasarrowtypesextension`, the eltype,
  dictionary-field and storage-type memos) returns hits without
  constructing the memoization thunk, the wide-decimal scalar conversion
  runs unboxed behind `_shareddecimalscalar`'s type barrier, restoration
  loops hand child Fields to dynamic calls through the per-Field
  `_arrowtypesboxedchildren` cache instead of re-boxing them per row, the
  struct and map branches read their storage base type from the target
  and eltype caches instead of rebuilding it per row (an unknown label
  keeps the direct computation: its cached slot holds the bounded
  fallback shape), and the row-lifting loop boxes its `Field` once behind
  `_boxonce`, which the optimizer cannot fold away. The reserves were
  sized by measuring
  flat/union/REE/struct/list roots × timestamp/decimal/date leaves ×
  unlabeled/unknown-label/registered-label shapes; a nestedvalues testset
  pins per-value charge floors for each seam and (on current Julia) that a
  warmed read allocates no more than it charges.

## Trim contract

Two tiers, by what the caller knows statically:

* **Dynamic schema** (runtime-discovered): the recursive builder is
  dynamic dispatch over `Any`-shaped rows and is NOT trim-guaranteed.
* **Static schema**: two surfaces. Core's typed `getvalue(::Type{T}, ...)`
  and `materialize(::Type{T}, ...)` claims stay the storage-domain
  monomorphic tier and remain part of the trim workload, unchanged. The
  facade's typed select override (`:col => NamedTuple{...}`, recursively,
  including `Vector{...}` targets) converts each value with `convert`, as
  `Tables.scan` does. It is a convenience over the dynamic rows and is not
  trim-audited; making the whole facade trim-compileable stays future work.

The typed tiers share no code with the dynamic row shapes, so the dynamic
`Pair{String,Any}` containers cost them nothing.

## Scans

Scan filters evaluate on the public values a full read returns, composite
columns included. With a limit or offset, the filter plans one batch at a
time because its results determine whether to fetch the next. Each batch
uses the remaining Symbol allowance for the read. Output fields outside
the filter are planned together once the selected rows are known.
