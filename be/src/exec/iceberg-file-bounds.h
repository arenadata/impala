// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <cstdint>
#include <cstring>

#include "runtime/date-value.h"
#include "runtime/string-value.h"
#include "runtime/types.h"
#include "util/in-list-filter.h"
#include "util/min-max-filter.h"

namespace impala {

/// Decodes an Iceberg lower/upper bound into a native slot value. Integers, floats
/// and dates are little-endian, matching the Iceberg single-value serialization.
/// Strings point at 'data' for the duration of the caller's comparison.
/// TINYINT, SMALLINT, TIMESTAMP and DECIMAL bounds are not decoded. A failed
/// decode keeps the file.
inline bool DecodeIcebergBound(const uint8_t* data, int len, const ColumnType& type,
    void* slot) {
  if (data == nullptr || slot == nullptr || len <= 0) return false;
  switch (type.type) {
    case TYPE_BOOLEAN:
      if (len != 1) return false;
      *reinterpret_cast<bool*>(slot) = data[0] != 0;
      return true;
    case TYPE_TINYINT:
      if (len != 1) return false;
      *reinterpret_cast<int8_t*>(slot) = static_cast<int8_t>(data[0]);
      return true;
    case TYPE_SMALLINT:
      if (len != 2) return false;
      memcpy(slot, data, 2);
      return true;
    case TYPE_INT:
      if (len != 4) return false;
      memcpy(slot, data, 4);
      return true;
    case TYPE_BIGINT:
    case TYPE_FLOAT:
    case TYPE_DOUBLE:
      if (len != type.GetSlotSize()) return false;
      memcpy(slot, data, len);
      return true;
    case TYPE_DATE: {
      if (len != 4) return false;
      int32_t days = 0;
      memcpy(&days, data, 4);
      *reinterpret_cast<DateValue*>(slot) = DateValue(static_cast<int64_t>(days));
      return true;
    }
    case TYPE_STRING:
    case TYPE_VARCHAR:
      reinterpret_cast<StringValue*>(slot)->Assign(
          reinterpret_cast<char*>(const_cast<uint8_t*>(data)), len);
      return true;
    case TYPE_CHAR:
      // Iceberg has no CHAR type, and the CHAR in-list slot layout differs.
      return false;
    default:
      return false;
  }
}

inline bool IcebergBoundsOverlapMinMax(MinMaxFilter* filter, const ColumnType& type,
    void* lower, void* upper) {
  if (filter == nullptr || filter->AlwaysTrue()) return true;
  if (filter->AlwaysFalse()) return false;
  // EvalOverlap, not ComputeOverlapRatio() > 0. For a wide INT or BIGINT range the
  // ratio's denominator overflows and goes negative, which would drop a matching file.
  return filter->EvalOverlap(type, lower, upper);
}

inline bool IcebergBoundsOverlapInList(const InListFilter* filter, const ColumnType& type,
    const void* lower, const void* upper) {
  if (filter == nullptr || filter->AlwaysTrue() || filter->ContainsNull()) return true;
  if (filter->AlwaysFalse()) return false;
  return filter->OverlapsRange(lower, upper, type);
}

} // namespace impala
