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

// ADH-TSQL
#include "tsql/tsql-child-query.h"

#include <clocale>
#include <cstdio>
#include <limits>
#include <string>

#include "testutil/gtest-util.h"
#include "util/scope-exit-trigger.h"

#include "common/names.h"

namespace impala {

TEST(TsqlChildQuery, DoubleTextRoundTrips) {
  EXPECT_EQ("0.5", TsqlDoubleText(0.5));
  EXPECT_EQ("1", TsqlDoubleText(1.0));
  EXPECT_EQ("-2.75", TsqlDoubleText(-2.75));
  EXPECT_EQ("0.10000000000000001", TsqlDoubleText(0.1));
  EXPECT_EQ("1e+20", TsqlDoubleText(1e20));
  EXPECT_EQ("9.9999999999999995e-08", TsqlDoubleText(1e-7));
  EXPECT_EQ("1.7976931348623157e+308",
      TsqlDoubleText(std::numeric_limits<double>::max()));
}

// DOUBLE cells are sent to the FE as text and parsed there as numbers. They must not use
// the decimal comma of the process locale, or "SELECT @x = CAST(0.5 AS DOUBLE)" fails
// with "Cannot assign '0,5' to numeric @x".
TEST(TsqlChildQuery, DoubleTextUnderCommaDecimalLocale) {
  const char* old_locale = setlocale(LC_NUMERIC, nullptr);
  ASSERT_TRUE(old_locale != nullptr);
  const string saved_locale = old_locale;
  const auto restore_locale = MakeScopeExitTrigger([&saved_locale]() {
    setlocale(LC_NUMERIC, saved_locale.c_str());
  });
  const char* comma_locale = nullptr;
  // en_DK uses a decimal comma too and is present in images with only English locales.
  for (const char* name : {"ru_RU.UTF-8", "de_DE.UTF-8", "fr_FR.UTF-8", "en_DK.UTF-8"}) {
    if (setlocale(LC_NUMERIC, name) != nullptr) {
      comma_locale = name;
      break;
    }
  }
  if (comma_locale == nullptr) {
    GTEST_SKIP() << "No comma-decimal locale (ru_RU, de_DE, fr_FR, en_DK) is installed";
  }
  // Make sure the locale really uses a comma, so the test checks what it means to.
  char buf[32];
  snprintf(buf, sizeof(buf), "%.1f", 0.5);
  const string c_formatted = buf;

  const string half = TsqlDoubleText(0.5);
  const string big = TsqlDoubleText(1234.5);

  EXPECT_EQ("0,5", c_formatted) << comma_locale;
  EXPECT_EQ("0.5", half);
  EXPECT_EQ("1234.5", big);
}

} // namespace impala
