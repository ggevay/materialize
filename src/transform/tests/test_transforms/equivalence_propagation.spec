# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

define
DefSource name=t0
  - c0: bigint
  - c1: bigint
----
Source defined as t0

# A filter equates `mz_now()` with an expression that a `Map` above it computes.
# Equivalence propagation must not replace that expression with `mz_now()`.
apply pipeline=EquivalencePropagation
Map (greatest(cast_int64_to_mz_timestamp(#0), cast_int64_to_mz_timestamp(#1)))
  Filter greatest(cast_int64_to_mz_timestamp(#0), cast_int64_to_mz_timestamp(#1)) = mz_now()
    Get t0
----
Map (greatest(bigint_to_mz_timestamp(#0), bigint_to_mz_timestamp(#1)))
  Filter (mz_now() = greatest(bigint_to_mz_timestamp(#0), bigint_to_mz_timestamp(#1)))
    Get t0

# The same for an aggregate.
apply pipeline=EquivalencePropagation
Reduce aggregates=[max(greatest(cast_int64_to_mz_timestamp(#0), cast_int64_to_mz_timestamp(#1)))]
  Filter greatest(cast_int64_to_mz_timestamp(#0), cast_int64_to_mz_timestamp(#1)) = mz_now()
    Get t0
----
Reduce aggregates=[max(greatest(bigint_to_mz_timestamp(#0), bigint_to_mz_timestamp(#1)))]
  Filter (mz_now() = greatest(bigint_to_mz_timestamp(#0), bigint_to_mz_timestamp(#1)))
    Get t0
