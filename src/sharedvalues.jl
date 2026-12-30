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

# Shared logical values belong in the facade; ArrowCore keeps wire storage.
_decimalstorage(t::AC.DecimalType) =
    t.bits == 32 ? Int32 :
    t.bits == 64 ? Int64 : t.bits == 128 ? Int128 : DataDecimals.Int256
_shareddecimal(t::AC.DecimalType) = 0 <= t.scale <= t.precision <= 76
_decimalhost(t::AC.DecimalType) =
    DataDecimals.Decimal{t.precision,t.scale,_decimalstorage(t)}
_rawdeclaredbasetype(t::AC.DecimalType) =
    t.bits == 32 ? Int32 : t.bits == 64 ? Int64 : Vector{UInt8}
_rawdeclaredbasetype(t::AC.IntervalType) = AC.juliatype(t)

function _bytescoefficient(::Type{T}, x::AbstractVector{UInt8}) where {T}
    U = unsigned(T)
    u = zero(U)
    for b in Iterators.reverse(x)
        u = (u << 8) | U(b)
    end
    return reinterpret(T, u)
end

"""
One shared-decimal scalar conversion, specialized on the host and storage
types: the coefficient loop, the bound power, and the range check must all
run unboxed, or a wide (128/256-bit) coefficient boxes on every operation.
"""
# A coefficient outside the declared precision reads as stored, as in Arrow
# C++ (`DataDecimals` leaves that invariant to the producer).
function _shareddecimalscalar(::Type{D}, ::Type{T}, precision::Int, x)::D where {D,T}
    x isa D && return x
    u =
        x isa Integer ? T(x) :
        x isa AbstractVector{UInt8} ? _bytescoefficient(T, x) :
        throw(ArgumentError("unsupported decimal storage value"))
    return reinterpret(D, u)
end

function _postconvert(t::AC.DecimalType, col, budget=nothing)
    _shareddecimal(t) || return col
    D = _decimalhost(t)
    # Top-level columns already read as `D` (`_decimalcolumn`).
    eltype(col) <: Union{Missing,D} && return col
    T = _decimalstorage(t)
    precision = Int(t.precision)
    # The per-element call into the specialized converter is dynamic, so
    # each element leaves a few transient boxes behind even over a
    # concretely typed storage column.
    budget === nothing || _charge!(
        budget,
        AC.checked_mul(Int64(length(col)), Int64(64)),
        "facade decimal conversion temporaries",
    )
    return _mapcol(D, x -> _shareddecimalscalar(D, T, precision, x), col, budget)
end

function _postconvert(t::AC.IntervalType, col, budget=nothing)
    return _mapcol(
        Durations.Duration,
        x ->
            t.unit == AC.YEAR_MONTH ? Durations.Duration(x, 0, 0) :
            t.unit == AC.DAY_TIME ?
            Durations.Duration(0, x.days, Int64(x.millis) * 1_000_000) :
            Durations.Duration(x.months, x.days, x.nanos),
        col,
        budget,
    )
end

# Coefficients write as stored, as Arrow C++ writes them; precision is the
# `validate_full` tier's check.
function _shareddecimalraw(t::AC.DecimalType, x::DataDecimals.AbstractDecimal)
    DataDecimals.scale(x) == t.scale ||
        throw(ArgumentError("decimal scale does not match the Arrow schema"))
    u = _decimalstorage(t)(DataDecimals.unscaled(x))
    t.bits == 32 && return Int32(u)
    t.bits == 64 && return Int64(u)
    return UInt8[(u >> (8 * i)) & 0xff for i = 0:(t.bits ÷ 8 - 1)]
end

# Lower public values, leaving already lowered intervals alone.
_sharedintervalraw(t, x, name) = x

function _sharedintervalraw(t::AC.IntervalType, x::Union{Dates.Month,Dates.Year}, name)
    t.unit == AC.YEAR_MONTH && return Int32(_periodmonths(x))
    return _sharedintervalraw(t, Durations.Duration(Int32(_periodmonths(x)), 0, 0), name)
end

# Dates.periods has abstract elements. Keep each sum concrete and wide until
# components have cancelled, and count whole days separately from 24 hours.
function _compoundduration(x::Dates.CompoundPeriod, name)
    months = days = nanos = Int128(0)
    for p in Dates.periods(x)
        if p isa Union{Dates.Year,Dates.Quarter,Dates.Month}
            scale = p isa Dates.Year ? 12 : p isa Dates.Quarter ? 3 : 1
            months = Base.checked_add(months, Int128(Dates.value(p)) * scale)
        elseif p isa Union{Dates.Week,Dates.Day}
            days =
                Base.checked_add(days, Int128(Dates.value(p)) * (p isa Dates.Week ? 7 : 1))
        else
            n = _periodnanos(p)
            n === nothing && throw(
                ArgumentError(
                    "column $name contains an unsupported period of type $(typeof(p))",
                ),
            )
            nanos = Base.checked_add(nanos, n)
        end
    end
    return Durations.Duration(months, days, nanos)
end

function _sharedintervalraw(t::AC.IntervalType, x::Dates.CompoundPeriod, name)
    duration = try
        _compoundduration(x, name)
    catch e
        e isa Union{InexactError,OverflowError} || rethrow()
        throw(
            ArgumentError(
                "column $name contains $x, which does not fit an Arrow interval with Int32 " *
                "months, Int32 days, and Int64 nanoseconds",
            ),
        )
    end
    return _sharedintervalraw(t, duration, name)
end

function _sharedintervalraw(t::AC.IntervalType, x::Durations.Duration, name)
    if t.unit == AC.YEAR_MONTH
        iszero(x.days) && iszero(x.nanoseconds) ||
            throw(ArgumentError("year-month interval cannot hold days or nanoseconds"))
        return x.months
    elseif t.unit == AC.DAY_TIME
        iszero(x.months) && iszero(rem(x.nanoseconds, 1_000_000)) || throw(
            ArgumentError("day-time interval requires zero months and exact milliseconds"),
        )
        return (days=x.days, millis=Int32(div(x.nanoseconds, 1_000_000)))
    end
    return (months=x.months, days=x.days, nanos=x.nanoseconds)
end

# Decimals write as decimal128 (precision <= 38) or decimal256, whatever their
# storage type, as pyarrow, Polars, and DuckDB write them: Arrow 2.x and
# readers on Arrow C++ before 18.0 do not read decimal32/64. A rewrite of an
# Arrow column keeps its retained width.
function _constructdecimalpart(name, v, ::Type{D}) where {D<:DataDecimals.Decimal}
    isconcretetype(D) || throw(
        ArgumentError(
            isempty(v) ?
            "column $name is an empty decimal column, which needs a concrete " *
            "precision, scale, and storage type" :
            "column $name mixes decimal types ($D); an Arrow decimal column has one " *
            "precision and scale, so convert its values to one Decimal{P,S}",
        ),
    )
    P, S, _ = D.parameters
    t = AC.DecimalType(P, S, P <= 38 ? 128 : 256)
    f = AC.Field(name, t; nullable=Missing <: _eltypeof(v))
    # `v`'s type is known at run time; see `_uninferred`.
    return _uninferred(_retaineddecimal, f, v)::Tuple{AC.Field,AC.ArrayData}
end
