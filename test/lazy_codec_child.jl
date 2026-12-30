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

# Start in a fresh process so liblz4 is still unloaded.
using Arrow

const lib = Arrow.CLZ4.liblz4
const input = read(joinpath(@__DIR__, "fixtures2x", "mixed-two-partitions-lz4.arrowbytes"))

# Make both paths wait in dlopen, even on one thread. A third task must
# load liblz4 so neither path can win the race and mask a missing guard.
reader, writer, waited = lock(lib.lock) do
    r = Threads.@spawn Arrow.Table(input; select=[:ints], ntasks=1).ints
    w = Threads.@spawn Arrow.tobuffer((x=collect(1:1000),); compress=:lz4, ntasks=1)
    cond = lib.lock.cond_wait
    bothwaiting() = @lock cond length(cond.waitq) == 2
    ready() = bothwaiting() || istaskdone(r) || istaskdone(w)
    timedwait(ready, 120) === :ok || error("timed out waiting for liblz4")
    blocked = bothwaiting()
    Base.Libc.Libdl.dlopen(lib)
    return r, w, blocked
end

@assert fetch(reader) == repeat(1:5, 2)
@assert Arrow.Table(fetch(writer)).x == 1:1000
@assert waited "expected both tasks to wait for liblz4"

# The writer checks every buffer. A warm check should not box the handle.
@assert minimum(@allocated(Arrow._load_lz4()) for _ = 1:3) == 0
