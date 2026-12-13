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

package org.apache.impala.analysis;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.Test;

import com.google.common.collect.ImmutableList;

/**
 * Catalog-free coverage of the MERGE join choice. Planner tests that need the
 * minicluster are in PlannerTest/iceberg-merge.test.
 */
public class IcebergMergeJoinSelectionTest {
  @Test
  public void testChooseJoinOp() {
    assertEquals(JoinOperator.INNER_JOIN,
        IcebergMergeImpl.chooseJoinOp(false, false, true));
    assertEquals(JoinOperator.INNER_JOIN,
        IcebergMergeImpl.chooseJoinOp(false, false, false));
    assertEquals(JoinOperator.RIGHT_OUTER_JOIN,
        IcebergMergeImpl.chooseJoinOp(true, false, true));
    assertEquals(JoinOperator.FULL_OUTER_JOIN,
        IcebergMergeImpl.chooseJoinOp(true, false, false));
    assertEquals(JoinOperator.LEFT_OUTER_JOIN,
        IcebergMergeImpl.chooseJoinOp(false, true, true));
    assertEquals(JoinOperator.FULL_OUTER_JOIN,
        IcebergMergeImpl.chooseJoinOp(false, true, false));
    assertEquals(JoinOperator.FULL_OUTER_JOIN,
        IcebergMergeImpl.chooseJoinOp(true, true, true));
    assertEquals(JoinOperator.FULL_OUTER_JOIN,
        IcebergMergeImpl.chooseJoinOp(true, true, false));
  }

  @Test
  public void testCanSplitNotMatchedBySource() {
    List<Expr> targetOnly = ImmutableList.<Expr>of(
        new SlotRef(ImmutableList.of("tgt", "id")));
    List<Expr> sourceCol = ImmutableList.<Expr>of(
        new SlotRef(ImmutableList.of("src", "id")));
    List<Expr> unqualified = ImmutableList.<Expr>of(new SlotRef(ImmutableList.of("id")));

    assertTrue(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(targetOnly), "src"));
    assertTrue(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(unqualified), "src"));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(sourceCol), "src"));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(Collections.emptyList()), "src"));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, false, Collections.singletonList(targetOnly), "src"));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        false, true, Collections.singletonList(targetOnly), "src"));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.emptyList(), "src"));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Arrays.asList(targetOnly, Collections.emptyList()), "src"));
  }
}
