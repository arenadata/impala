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
import java.util.Set;
import java.util.function.Predicate;

import org.junit.Test;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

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
    String[] tgt = {"tgt"};
    String[] src = {"src"};
    Set<String> cols = ImmutableSet.of("id", "s");
    Predicate<List<String>> p = path -> IcebergMergeImpl.isTargetPath(path, tgt, src, cols);

    assertTrue(p.test(ImmutableList.of("tgt", "id")));
    assertTrue(p.test(ImmutableList.of("tgt", "s", "f")));
    assertFalse(p.test(ImmutableList.of("src", "s", "f")));
    assertTrue(p.test(ImmutableList.of("id")));
    assertFalse(p.test(ImmutableList.of("src_only")));
    assertFalse(p.test(ImmutableList.of("src_col")));
    assertTrue(IcebergMergeImpl.isTargetPath(ImmutableList.of("db", "t", "id"),
        new String[] {"db.t", "t"}, src, cols));

    List<Expr> targetOnly = ImmutableList.<Expr>of(
        new SlotRef(ImmutableList.of("tgt", "id")));
    List<Expr> sourceCol = ImmutableList.<Expr>of(
        new SlotRef(ImmutableList.of("src", "id")));
    List<Expr> unqualified = ImmutableList.<Expr>of(new SlotRef(ImmutableList.of("id")));
    List<Expr> srcCol = ImmutableList.<Expr>of(new SlotRef(ImmutableList.of("src_col")));

    assertTrue(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(targetOnly), p));
    assertTrue(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(unqualified), p));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(srcCol), p));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(sourceCol), p));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.singletonList(Collections.emptyList()), p));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, false, Collections.singletonList(targetOnly), p));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        false, true, Collections.singletonList(targetOnly), p));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Collections.emptyList(), p));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(
        true, true, Arrays.asList(targetOnly, Collections.emptyList()), p));
    assertFalse(IcebergMergeImpl.canSplitNotMatchedBySource(true, true,
        Collections.singletonList(ImmutableList.<Expr>of(new BoolLiteral(true))), p));
  }
}
