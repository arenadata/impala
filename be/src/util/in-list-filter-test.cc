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

#include "testutil/gtest-util.h"
#include "util/in-list-filter.h"

#include "exec/iceberg-file-bounds.h"

#include <atomic>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "runtime/date-value.h"
#include "runtime/test-env.h"
#include "util/min-max-filter.h"

using namespace impala;

template <typename T>
void VerifyItems(InListFilter* f, const ColumnType& col_type, T min_value, T max_value,
    bool contains_null) {
  int num_items = max_value - min_value + 1;
  if (contains_null) ++num_items;
  EXPECT_EQ(num_items, f->NumItems());
  EXPECT_EQ(contains_null, f->ContainsNull());
  for (T v = min_value; v <= max_value; ++v) {
    EXPECT_TRUE(f->Find(&v, col_type)) << v << " not found in " << f->DebugString();
  }
  T i = min_value - 1;
  EXPECT_FALSE(f->Find(&i, col_type));
  i = max_value + 1;
  EXPECT_FALSE(f->Find(&i, col_type));

  EXPECT_FALSE(f->AlwaysFalse());
  EXPECT_FALSE(f->AlwaysTrue());
}

InListFilter* CloneFromProtobuf(InListFilter* filter, ColumnType col_type,
    uint32_t entry_limit, ObjectPool* pool, MemTracker* mem_tracker) {
  InListFilterPB pb;
  InListFilter::ToProtobuf(filter, &pb);
  return InListFilter::Create(pb, std::move(col_type), entry_limit, pool, mem_tracker);
}

template<typename T, PrimitiveType SLOT_TYPE>
void TestNumericInListFilter() {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(SLOT_TYPE);
  InListFilter* filter = InListFilter::Create(col_type, 20, &obj_pool, &mem_tracker);
  EXPECT_TRUE(filter->AlwaysFalse());
  EXPECT_FALSE(filter->AlwaysTrue());

  // Insert 20 values
  for (T v = -10; v < 10; ++v) {
    filter->Insert(&v);
  }
  // Insert some duplicated values again
  for (T v = 9; v >= 0; --v) {
    filter->Insert(&v);
  }
  VerifyItems<T>(filter, col_type, -10, 9, false);

  // Copy the filter through protobuf for testing InsertBatch()
  InListFilter* filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool,
      &mem_tracker);
  VerifyItems<T>(filter2, col_type, -10, 9, false);

  // Insert NULL
  filter->Insert(nullptr);
  VerifyItems<T>(filter, col_type, -10, 9, true);

  filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool, &mem_tracker);
  VerifyItems<T>(filter2, col_type, -10, 9, true);

  // Test falling back to an always_true filter when #items exceeds the limit
  T value = 10;
  filter->Insert(&value);
  filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool, &mem_tracker);

  int i = 0;
  for (InListFilter* f : {filter, filter2}) {
    EXPECT_FALSE(f->AlwaysFalse());
    EXPECT_TRUE(f->AlwaysTrue());
    EXPECT_EQ(0, f->NumItems()) << "Error in filter " << i;
    ++i;
  }
}

TEST(InListFilterTest, TestTinyint) {
  TestNumericInListFilter<int8_t, TYPE_TINYINT>();
}

TEST(InListFilterTest, TestSmallint) {
  TestNumericInListFilter<int16_t, TYPE_SMALLINT>();
}

TEST(InListFilterTest, TestInt) {
  TestNumericInListFilter<int32_t, TYPE_INT>();
}

TEST(InListFilterTest, TestBigint) {
  TestNumericInListFilter<int64_t, TYPE_BIGINT>();
}

TEST(InListFilterTest, TestDate) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_DATE);
  InListFilter* filter = InListFilter::Create(col_type, 5, &obj_pool, &mem_tracker);
  EXPECT_TRUE(filter->AlwaysFalse());
  EXPECT_FALSE(filter->AlwaysTrue());

  vector<DateValue> values;
  for (int i = 1; i <= 5; ++i) {
    values.emplace_back(i * 10000);
  }

  for (const auto& v : values) {
    filter->Insert(&v);
  }
  // Insert duplicated values again
  for (const auto& v : values) {
    filter->Insert(&v);
  }
  EXPECT_EQ(5, filter->NumItems());
  EXPECT_FALSE(filter->ContainsNull());
  InListFilter* filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool,
      &mem_tracker);
  EXPECT_EQ(5, filter2->NumItems());
  EXPECT_FALSE(filter2->ContainsNull());

  filter->Insert(nullptr);
  filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool, &mem_tracker);

  for (InListFilter* f : {filter, filter2}) {
    EXPECT_TRUE(f->ContainsNull());
    EXPECT_EQ(6, f->NumItems());
    for (const auto& v : values) {
      EXPECT_TRUE(f->Find(&v, col_type));
    }
    DateValue d(60000);
    EXPECT_FALSE(f->Find(&d, col_type));
  }
}

void TestStringInListFilter(const ColumnType& col_type) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  InListFilter* filter = InListFilter::Create(col_type, 5, &obj_pool, &mem_tracker);
  EXPECT_TRUE(filter->AlwaysFalse());
  EXPECT_FALSE(filter->AlwaysTrue());

  vector<StringValue> ss1 = { StringValue("aaa"), StringValue("aa") };
  vector<StringValue> ss2 = { StringValue("a"), StringValue("b"), StringValue("c") };

  // Insert the first batch
  for (const StringValue& s : ss1) {
    filter->Insert(&s);
  }
  filter->MaterializeValues();
  // Insert the second batch with some duplicated values
  for (const StringValue& s : ss2) {
    filter->Insert(&s);
  }
  for (const StringValue& s : ss1) {
    filter->Insert(&s);
  }
  filter->MaterializeValues();
  EXPECT_EQ(5, filter->NumItems());
  EXPECT_FALSE(filter->ContainsNull());

  InListFilter* filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool,
      &mem_tracker);
  EXPECT_EQ(5, filter2->NumItems());
  EXPECT_FALSE(filter2->ContainsNull());
  filter2->Close();

  filter->Insert(nullptr);
  filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool, &mem_tracker);

  // Merge ss2 to ss1
  ss1.insert(ss1.end(), ss2.begin(), ss2.end());
  for (InListFilter* f : {filter, filter2}) {
    EXPECT_TRUE(f->ContainsNull());
    EXPECT_EQ(6, f->NumItems());
    for (const StringValue& s : ss1) {
      EXPECT_TRUE(f->Find(&s, col_type));
    }
    StringValue d("d");
    EXPECT_FALSE(f->Find(&d, col_type));
    f->Close();
  }
}

TEST(InListFilterTest, TestString) {
  ColumnType col_type(TYPE_STRING);
  TestStringInListFilter(col_type);
}

TEST(InListFilterTest, TestVarchar) {
  ColumnType col_type = ColumnType::CreateVarcharType(10);
  TestStringInListFilter(col_type);
}

TEST(InListFilterTest, TestChar) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type = ColumnType::CreateCharType(2);
  InListFilter* filter = InListFilter::Create(col_type, 5, &obj_pool, &mem_tracker);
  EXPECT_TRUE(filter->AlwaysFalse());
  EXPECT_FALSE(filter->AlwaysTrue());

  char str_buffer[] = "aabbccddeeff";
  const char* ptr = str_buffer;
  // Insert 3 values first
  for (int i = 0; i < 3; ++i) {
    filter->Insert(ptr);
    ptr += 2;
  }
  filter->MaterializeValues();
  // Insert the 5 all values
  ptr = str_buffer;
  for (int i = 0; i < 5; ++i) {
    filter->Insert(ptr);
    ptr += 2;
  }
  filter->MaterializeValues();

  EXPECT_EQ(5, filter->NumItems());
  EXPECT_FALSE(filter->ContainsNull());
  InListFilter* filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool,
      &mem_tracker);
  EXPECT_EQ(5, filter2->NumItems());
  EXPECT_FALSE(filter2->ContainsNull());
  filter2->Close();

  filter->Insert(nullptr);
  filter2 = CloneFromProtobuf(filter, col_type, 20, &obj_pool, &mem_tracker);
  for (InListFilter* f : {filter, filter2}) {
    EXPECT_TRUE(f->ContainsNull());
    EXPECT_EQ(6, f->NumItems());

    ptr = str_buffer;
    for (int i = 0; i < 5; ++i) {
      EXPECT_TRUE(f->Find(ptr, col_type));
      ptr += 2;
    }
    ptr = "gg";
    EXPECT_FALSE(f->Find(ptr, col_type));
    f->Close();
  }
}

TEST(InListFilterTest, OverlapsRangeSkipsPagesOutsideTheKeySet) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_BIGINT);
  InListFilter* filter = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  int64_t keys[] = {10, 1000, 50000};
  for (int64_t key : keys) filter->Insert(&key);

  int64_t page_min = 0;
  int64_t page_max = 9;
  EXPECT_FALSE(filter->OverlapsRange(&page_min, &page_max, col_type));
  page_min = 1000;
  page_max = 1000;
  EXPECT_TRUE(filter->OverlapsRange(&page_min, &page_max, col_type));
  page_min = 20;
  page_max = 30;
  EXPECT_FALSE(filter->OverlapsRange(&page_min, &page_max, col_type));
  page_min = 40000;
  page_max = 60000;
  EXPECT_TRUE(filter->OverlapsRange(&page_min, &page_max, col_type));
}

TEST(InListFilterTest, OrMergesLocalProducersAndDropsOverTheLimit) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_BIGINT);
  InListFilter* left = InListFilter::Create(col_type, 4, &obj_pool, &mem_tracker);
  int64_t a = 1;
  int64_t b = 2;
  left->Insert(&a);
  left->Insert(&b);
  InListFilter* right = InListFilter::Create(col_type, 4, &obj_pool, &mem_tracker);
  int64_t c = 3;
  right->Insert(&c);
  left->Or(*right);
  EXPECT_FALSE(left->AlwaysTrue());
  EXPECT_TRUE(left->Find(&a, col_type));
  EXPECT_TRUE(left->Find(&c, col_type));

  InListFilter* full = InListFilter::Create(col_type, 2, &obj_pool, &mem_tracker);
  full->Insert(&a);
  full->Insert(&b);
  InListFilter* extra = InListFilter::Create(col_type, 2, &obj_pool, &mem_tracker);
  extra->Insert(&c);
  full->Or(*extra);
  EXPECT_TRUE(full->AlwaysTrue());
}

TEST(InListFilterTest, UnionMergesProducersAndDropsOverTheLimit) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_BIGINT);
  InListFilter* first = InListFilter::Create(col_type, 4, &obj_pool, &mem_tracker);
  int64_t a = 1;
  int64_t b = 2;
  first->Insert(&a);
  first->Insert(&b);
  InListFilterPB accumulated;
  InListFilter::ToProtobuf(first, &accumulated);

  InListFilter* second = InListFilter::Create(col_type, 4, &obj_pool, &mem_tracker);
  int64_t c = 3;
  second->Insert(&c);
  InListFilterPB incoming;
  InListFilter::ToProtobuf(second, &incoming);
  InListFilter::Union(&accumulated, incoming, col_type, 4, &mem_tracker);
  EXPECT_FALSE(accumulated.always_true());
  EXPECT_EQ(3, accumulated.value_size());

  InListFilter* third = InListFilter::Create(col_type, 4, &obj_pool, &mem_tracker);
  int64_t d = 4;
  int64_t e = 5;
  third->Insert(&d);
  third->Insert(&e);
  InListFilterPB overflow;
  InListFilter::ToProtobuf(third, &overflow);
  InListFilter::Union(&accumulated, overflow, col_type, 4, &mem_tracker);
  EXPECT_TRUE(accumulated.always_true());
}

TEST(InListFilterTest, IcebergFileBoundsRejectKeysOutsideTheFile) {
  uint8_t lower_bytes[8];
  uint8_t upper_bytes[8];
  int64_t lower = 100;
  int64_t upper = 200;
  memcpy(lower_bytes, &lower, 8);
  memcpy(upper_bytes, &upper, 8);
  alignas(16) uint8_t lower_slot[16];
  alignas(16) uint8_t upper_slot[16];
  ColumnType col_type(TYPE_BIGINT);
  ASSERT_TRUE(DecodeIcebergBound(lower_bytes, 8, col_type, lower_slot));
  ASSERT_TRUE(DecodeIcebergBound(upper_bytes, 8, col_type, upper_slot));

  MemTracker mem_tracker;
  ObjectPool obj_pool;
  InListFilter* inside = InListFilter::Create(col_type, 4, &obj_pool, &mem_tracker);
  int64_t key = 150;
  inside->Insert(&key);
  EXPECT_TRUE(IcebergBoundsOverlapInList(inside, col_type, lower_slot, upper_slot));

  InListFilter* outside = InListFilter::Create(col_type, 4, &obj_pool, &mem_tracker);
  int64_t far = 1000;
  outside->Insert(&far);
  EXPECT_FALSE(IcebergBoundsOverlapInList(outside, col_type, lower_slot, upper_slot));
}

TEST(InListFilterTest, OverlapsRangeIsSafeAcrossThreads) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_BIGINT);
  InListFilter* f = InListFilter::Create(col_type, 1024, &obj_pool, &mem_tracker);
  for (int64_t k = 0; k < 1000; k += 7) f->Insert(&k);
  f->MaterializeValues();
  std::atomic<int> mismatches{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 8; ++t) {
    threads.emplace_back([&]() {
      for (int64_t lo = 0; lo < 1000; ++lo) {
        int64_t hi = lo + 3;
        bool expected = false;
        for (int64_t v = lo; v <= hi; ++v) expected |= (v % 7 == 0 && v < 1000);
        if (f->OverlapsRange(&lo, &hi, col_type) != expected) ++mismatches;
      }
    });
  }
  for (auto& th : threads) th.join();
  EXPECT_EQ(0, mismatches.load());
}

TEST(InListFilterTest, StringUnionDoesNotDoubleCount) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_STRING);
  InListFilter* first = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  StringValue a("a");
  StringValue b("b");
  first->Insert(&a);
  first->Insert(&b);
  first->MaterializeValues();
  InListFilterPB accumulated;
  InListFilter::ToProtobuf(first, &accumulated);

  InListFilter* second = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  StringValue c("c");
  second->Insert(&b);
  second->Insert(&c);
  second->MaterializeValues();
  InListFilterPB incoming;
  InListFilter::ToProtobuf(second, &incoming);
  InListFilter::Union(&accumulated, incoming, col_type, 8, &mem_tracker);
  EXPECT_FALSE(accumulated.always_true());
  EXPECT_EQ(3, accumulated.value_size());
}

TEST(InListFilterTest, StringUnionReleasesMemory) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_STRING);
  InListFilterPB accumulated;
  for (int i = 0; i < 4; ++i) {
    InListFilter* f = InListFilter::Create(col_type, 32, &obj_pool, &mem_tracker);
    std::string text = "value-" + std::to_string(i);
    StringValue v(text.c_str());
    f->Insert(&v);
    f->MaterializeValues();
    InListFilterPB incoming;
    InListFilter::ToProtobuf(f, &incoming);
    InListFilter::Union(&accumulated, incoming, col_type, 32, &mem_tracker);
    f->Close();
  }
  EXPECT_FALSE(accumulated.always_true());
  EXPECT_EQ(4, accumulated.value_size());
  EXPECT_EQ(0, mem_tracker.consumption());
}

TEST(InListFilterTest, CharOrCopiesTheValueNotTheHeader) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type = ColumnType::CreateCharType(20);
  char left_buf[20];
  char right_buf[20];
  memset(left_buf, 'a', sizeof(left_buf));
  memset(right_buf, 'b', sizeof(right_buf));
  InListFilter* left = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  InListFilter* right = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  left->Insert(left_buf);
  right->Insert(right_buf);
  left->MaterializeValues();
  right->MaterializeValues();
  left->Or(*right);
  EXPECT_FALSE(left->AlwaysTrue());
  EXPECT_TRUE(left->Find(left_buf, col_type));
  EXPECT_TRUE(left->Find(right_buf, col_type));
  left->Close();
  right->Close();
}

TEST(InListFilterTest, StringOrMergesValues) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_STRING);
  InListFilter* left = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  InListFilter* right = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  StringValue a("alpha");
  StringValue b("beta");
  left->Insert(&a);
  right->Insert(&b);
  left->MaterializeValues();
  right->MaterializeValues();
  left->Or(*right);
  EXPECT_TRUE(left->Find(&a, col_type));
  EXPECT_TRUE(left->Find(&b, col_type));
  left->Close();
  right->Close();
}

TEST(InListFilterTest, AnyValueVisitsStoredValues) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_BIGINT);
  InListFilter* f = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  int64_t three = 3;
  int64_t five = 5;
  f->Insert(&three);
  f->Insert(&five);
  EXPECT_TRUE(f->AnyValue([](const void* v) {
    return *reinterpret_cast<const int64_t*>(v) == 5;
  }));
  EXPECT_FALSE(f->AnyValue([](const void* v) {
    return *reinterpret_cast<const int64_t*>(v) == 9;
  }));
}

TEST(InListFilterTest, DateOverlapsRange) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_DATE);
  InListFilter* f = InListFilter::Create(col_type, 8, &obj_pool, &mem_tracker);
  DateValue day(100);
  f->Insert(&day);
  f->MaterializeValues();
  DateValue lo(90);
  DateValue hi(110);
  EXPECT_TRUE(f->OverlapsRange(&lo, &hi, col_type));
  DateValue far_lo(200);
  DateValue far_hi(210);
  EXPECT_FALSE(f->OverlapsRange(&far_lo, &far_hi, col_type));
}

TEST(InListFilterTest, EntryLimitZeroIsAlwaysTrue) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  ColumnType col_type(TYPE_BIGINT);
  InListFilter* f = InListFilter::Create(col_type, 0, &obj_pool, &mem_tracker);
  int64_t key = 1;
  f->Insert(&key);
  EXPECT_TRUE(f->AlwaysTrue());
}

TEST(InListFilterTest, IcebergMinMaxBoundsDoNotOverflow) {
  MemTracker mem_tracker;
  ObjectPool obj_pool;
  {
    ColumnType t(TYPE_INT);
    int32_t lo = -2000000000;
    int32_t hi = 2000000000;
    int32_t key = 5;
    MinMaxFilter* f = MinMaxFilter::Create(t, &obj_pool, &mem_tracker);
    f->Insert(&key);
    f->MaterializeValues();
    EXPECT_TRUE(IcebergBoundsOverlapMinMax(f, t, &lo, &hi));
    int32_t far_lo = 10;
    int32_t far_hi = 2000000000;
    EXPECT_FALSE(IcebergBoundsOverlapMinMax(f, t, &far_lo, &far_hi));
  }
  {
    ColumnType t(TYPE_BIGINT);
    int64_t lo = -5000000000000000000LL;
    int64_t hi = 5000000000000000000LL;
    int64_t key = 5;
    MinMaxFilter* f = MinMaxFilter::Create(t, &obj_pool, &mem_tracker);
    f->Insert(&key);
    f->MaterializeValues();
    EXPECT_TRUE(IcebergBoundsOverlapMinMax(f, t, &lo, &hi));
  }
}