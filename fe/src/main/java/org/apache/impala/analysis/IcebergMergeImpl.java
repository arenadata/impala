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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import java.util.Objects;
import org.apache.iceberg.TableProperties;
import org.apache.impala.authorization.Privilege;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.IcebergPositionDeleteTable;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.VirtualColumn;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.Pair;
import org.apache.impala.planner.DataSink;
import org.apache.impala.planner.IcebergBufferedDeleteSink;
import org.apache.impala.planner.IcebergMergeNode;
import org.apache.impala.planner.IcebergMergeSink;
import org.apache.impala.planner.PlanNode;
import org.apache.impala.planner.PlannerContext;
import org.apache.impala.planner.TableSink;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.thrift.TMergeMatchType;
import org.apache.impala.thrift.TSortingOrder;
import org.apache.impala.util.IcebergUtil;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * This class implements analysis of MERGE statements on Iceberg tables.
 * The implementation is creating a SELECT statement that enumerates all columns
 * from the target table and from the source table reference, joins the target
 * and the source by the given ON clause, and adds an auxiliary column
 * called 'row_present' which evaluates to a flag that signals whether the
 * target, the source, or both rows are present in the result set. This marker
 * helps the merge operator to decide which merge case should be evaluated for
 * each row. The implementation also analyzes the merge cases (WHEN MATCHED /
 * NOT MATCHED), and validates the references listed in them. The join is the
 * narrowest one that still produces every row a case can act on (INNER,
 * LEFT OUTER, RIGHT OUTER or FULL OUTER). The Iceberg merge
 * uses a specialized data sink called IcebergMergeSink which handles the
 * update/delete/insert operations for each row. The result set of the merge
 * query also contains an auxiliary tuple called merge action tuple, this tuple
 * holds the information that is required for the IcebergMergeSink to decide if
 * the incoming row should be marked as deleted, written as a new row, or both.
 */
public class IcebergMergeImpl implements MergeImpl {
  private static final String ROW_PRESENT = "row_present";
  private static final String MERGE_ACTION_TUPLE_NAME = "merge-action";

  private final MergeStmt mergeStmt_;
  private TableRef targetTableRef_;
  private TableRef sourceTableRef_;
  private final Expr on_;
  private FeIcebergTable icebergTable_;
  private IcebergPositionDeleteTable icebergPositionalDeleteTable_;
  private QueryStmt queryStmt_;
  // True when NOT MATCHED BY SOURCE is planned as its own anti-join leg.
  private boolean splitPlan_;
  // Identity copies that pad a UNION tuple out to the full select list.
  private List<Expr> materializePrefixExprs_ = Collections.emptyList();
  private List<Expr> materializeSuffixExprs_ = Collections.emptyList();
  // Upsert-leg slot to UNION output slot. Applied to plan-time copies of the cases,
  // not to the cases themselves, so a later re-analysis still has raw paths.
  private ExprSubstitutionMap splitSmap_;
  private int deleteTableId_;
  private final FeTable table_;
  private TupleDescriptor mergeActionTuple_;
  private TupleId targetTupleId_;

  private List<Expr> targetExpressions_;
  private List<Expr> targetPositionMetaExpressions_;
  private List<Expr> targetPartitionMetaExpressions_;
  private List<Expr> targetPartitionExpressions_;
  private MergeSorting targetSorting_;
  private Expr rowPresentExpression_;
  private Expr mergeActionExpression_;

  public IcebergMergeImpl(MergeStmt stmt, TableRef target, TableRef source, Expr on) {
    mergeStmt_ = stmt;
    targetTableRef_ = target;
    sourceTableRef_ = source;
    on_ = on;
    table_ = targetTableRef_.getTable();
    targetExpressions_ = Lists.newArrayList();
    targetPositionMetaExpressions_ = Lists.newArrayList();
    targetPartitionMetaExpressions_ = Lists.newArrayList();
    targetPartitionExpressions_ = Lists.newArrayList();
  }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    // Re-analysis replaces the legs' table refs with unresolved ones. Resolve them
    // before analyze(), including when the previous pass was a split.
    if (queryStmt_ != null) {
      sourceTableRef_ = analyzer.resolveTableRef(sourceTableRef_);
      targetTableRef_ = analyzer.resolveTableRef(targetTableRef_);
      if (!splitPlan_) {
        SelectStmt select = (SelectStmt) queryStmt_;
        Preconditions.checkState(select.fromClause_.size() == 2);
        select.fromClause_.set(0, targetTableRef_);
        select.fromClause_.set(1, sourceTableRef_);
      }
    }
    // Choose the join before the source ref is analyzed. analyzeJoin() records the
    // outer-join state of whatever op is set at that moment.
    splitPlan_ = canSplit(analyzer);
    setJoinParams(analyzer);
    targetTableRef_.analyze(analyzer);

    if (targetTableRef_.isTableMaskingView()) {
      targetTableRef_= ((InlineViewRef)targetTableRef_).getUnMaskedTableRef();
    }

    FeTable table = targetTableRef_.getTable();
    Preconditions.checkState(table instanceof FeIcebergTable);
    icebergTable_ = (FeIcebergTable) table;
    IcebergUtil.validateIcebergTableForInsert(icebergTable_);
    String modifyWriteMode = icebergTable_.getIcebergApiTable().properties()
        .get(TableProperties.MERGE_MODE);
    if (modifyWriteMode != null && !Objects.equals(modifyWriteMode, "merge-on-read")
        && !BackendConfig.INSTANCE.icebergAlwaysAllowMergeOnReadOperations()) {
      throw new AnalysisException(String.format(
          "Unsupported '%s': '%s' for Iceberg table: %s",
          TableProperties.MERGE_MODE, modifyWriteMode, icebergTable_.getFullName()));
    }
    if (!icebergTable_.getContentFileStore().getEqualityDeleteFiles().isEmpty()) {
      throw new AnalysisException(
          "MERGE statement is not supported for Iceberg tables "
              + "containing equality deletes.");
      //TODO: IMPALA-13674
    }
    for (Column column : icebergTable_.getColumns()) {
      Path slotPath =
          new Path(targetTableRef_.desc_, Collections.singletonList(column.getName()));
      slotPath.resolve();
      analyzer.registerSlotRef(slotPath);
    }
    sourceTableRef_.analyze(analyzer);

    if (splitPlan_) {
      queryStmt_ = prepareSplitQuery(analyzer);
    } else {
      queryStmt_ = prepareQuery();
      materializePrefixExprs_ = Collections.emptyList();
      materializeSuffixExprs_ = Collections.emptyList();
      splitSmap_ = null;
    }
    queryStmt_.analyze(analyzer);

    if (splitPlan_) {
      // A slot-bearing ON conjunct can fold to FALSE on the rewrite pass. The
      // delete leg is an anti join, so that marks it empty and the union drops it.
      // A constant-false NOT MATCHED BY SOURCE predicate is different: an empty
      // delete leg is then correct, because no target row should be deleted.
      SetOperationStmt.SetOperand deleteOp =
          ((UnionStmt) queryStmt_).getOperands().get(1);
      Analyzer deleteAnalyzer = deleteOp.getAnalyzer();
      if ((deleteAnalyzer.hasEmptySpjResultSet() || deleteAnalyzer.hasEmptyResultSet())
          && orOfNotMatchedBySource().contains(SlotRef.class)) {
        throw new AnalysisException("MERGE cannot split NOT MATCHED BY SOURCE when the "
            + "ON clause is constant. Set ICEBERG_MERGE_OPTIMIZE_JOIN=false.");
      }
    }

    targetTupleId_ = targetTableRef_.getId();

    addMergeActionTuple(analyzer);

    if (!mergeStmt_.hasOnlyInsertCases()) {
      icebergPositionalDeleteTable_ = new IcebergPositionDeleteTable(icebergTable_);
      deleteTableId_ = analyzer.getDescTbl().addTargetTable(
          icebergPositionalDeleteTable_);
    }

    IcebergUtil.populatePartitionExprs(analyzer, null, table_.getColumns(),
        getResultExprs(), icebergTable_, targetPartitionExpressions_, null);

    analyzer.registerPrivReq(
        builder -> builder.onTable(icebergTable_).allOf(Privilege.ALL).build());

    targetSorting_ = getSorting();
    analyzer.getDescTbl().setTargetTable(icebergTable_);
  }

  /**
   * Chooses the narrowest join that still produces every row a merge case can act on.
   * The target is the probe side and the source the build side (straight_join).
   * Only MATCHED cases: INNER JOIN. NOT MATCHED BY TARGET without NOT MATCHED BY
   * SOURCE: RIGHT OUTER JOIN, which lets runtime filters prune the target scan.
   * NOT MATCHED BY SOURCE without NOT MATCHED BY TARGET: LEFT OUTER JOIN, which lets
   * the source be broadcast. Both unmatched shapes, or the option off: FULL OUTER JOIN.
   * A statement that also has NOT MATCHED BY SOURCE with a target-only predicate is
   * not planned here; canSplit() sends it through a UNION ALL instead.
   */
  static JoinOperator chooseJoinOp(boolean byTarget, boolean bySource, boolean optimize) {
    if (!byTarget && !bySource) return JoinOperator.INNER_JOIN;
    if (!optimize || (byTarget && bySource)) return JoinOperator.FULL_OUTER_JOIN;
    return byTarget ? JoinOperator.RIGHT_OUTER_JOIN : JoinOperator.LEFT_OUTER_JOIN;
  }

  private void setJoinParams(Analyzer analyzer) {
    boolean byTarget = mergeStmt_.hasNotMatchedByTargetCase();
    // The split's upsert leg has no NOT MATCHED BY SOURCE rows, so it is not a
    // full outer join. The delete leg is a separate anti join.
    sourceTableRef_.setJoinOp(splitPlan_
        ? (byTarget ? JoinOperator.RIGHT_OUTER_JOIN : JoinOperator.INNER_JOIN)
        : chooseJoinOp(byTarget, mergeStmt_.hasNotMatchedBySourceCase(),
            analyzer.getQueryOptions().isIceberg_merge_optimize_join()));
    sourceTableRef_.setOnClause(on_);
    sourceTableRef_.setLeftTblRef(targetTableRef_);
  }

  /**
   * Creates a new tuple descriptor that will hold a TINYINT slot which will
   * store the result of whether the resulted row after evaluation should be
   * deleted, inserted, or updated. This tuple is null until the rows pass
   * the IcebergMergeNode.
   * @param analyzer analyzer of the merge statement
   */
  private void addMergeActionTuple(Analyzer analyzer) {
    mergeActionTuple_ =
        analyzer.getDescTbl().createTupleDescriptor(MERGE_ACTION_TUPLE_NAME);

    SlotDescriptor sd = analyzer.addSlotDescriptor(mergeActionTuple_);
    sd.setType(Type.TINYINT);
    sd.setIsMaterialized(true);
    sd.setIsNullable(false);

    mergeActionExpression_ = new SlotRef(sd);
    sd.setSourceExpr(mergeActionExpression_);
  }

  @Override
  public void substituteResultExprs(ExprSubstitutionMap smap, Analyzer analyzer) {
    targetExpressions_ = Expr.substituteList(targetExpressions_, smap, analyzer, true);
    targetPartitionMetaExpressions_ =
        Expr.substituteList(targetPartitionMetaExpressions_, smap, analyzer, true);
    targetPositionMetaExpressions_ =
        Expr.substituteList(targetPositionMetaExpressions_, smap, analyzer, true);
    materializePrefixExprs_ =
        Expr.substituteList(materializePrefixExprs_, smap, analyzer, true);
    materializeSuffixExprs_ =
        Expr.substituteList(materializeSuffixExprs_, smap, analyzer, true);
    mergeActionExpression_ = mergeActionExpression_.substitute(smap, analyzer, true);
    targetPartitionExpressions_ =
        Expr.substituteList(targetPartitionExpressions_, smap, analyzer, true);
    for (MergeCase mergeCase : mergeStmt_.getCases()) {
      mergeCase.substituteResultExprs(smap, analyzer);
    }
  }

  @Override
  public List<Expr> getResultExprs() {
    List<Expr> result = Lists.newArrayList(targetExpressions_);
    result.addAll(targetPositionMetaExpressions_);
    result.addAll(targetPartitionMetaExpressions_);
    result.add(mergeActionExpression_);
    return result;
  }

  @Override
  public List<Expr> getPartitionKeyExprs() { return targetPartitionExpressions_; }

  @Override
  public List<Expr> getSortExprs() { return targetSorting_.sortingExpressions_; }

  @Override
  public TSortingOrder getSortingOrder() { return targetSorting_.order_; }

  @Override
  public QueryStmt getQueryStmt() { return queryStmt_; }

  @Override
  public PlanNode getPlanNode(PlannerContext ctx, PlanNode child, Analyzer analyzer)
      throws ImpalaException {
    // Passing copies to the IcebergMergeNode to handle cases where the row descriptor of
    // the sink and the merge node differs.
    List<MergeCase> copyOfCases =
        mergeStmt_.getCases().stream().map(MergeCase::clone).collect(Collectors.toList());
    if (splitSmap_ != null) {
      for (MergeCase mergeCase : copyOfCases) {
        mergeCase.substituteResultExprs(splitSmap_, analyzer);
      }
    }
    List<Expr> positionMetaExprs = Expr.cloneList(targetPositionMetaExpressions_);
    List<Expr> partitionMetaExprs = Expr.cloneList(targetPartitionMetaExpressions_);
    IcebergMergeNode mergeNode = new IcebergMergeNode(ctx.getNextNodeId(), child,
        copyOfCases, rowPresentExpression_.clone(), positionMetaExprs, partitionMetaExprs,
        Expr.cloneList(materializePrefixExprs_), Expr.cloneList(materializeSuffixExprs_),
        mergeActionTuple_, targetTupleId_);
    mergeNode.init(analyzer);
    return mergeNode;
  }

  @Override
  public void reset() {
    queryStmt_.reset();
    // TableRef resets replace the objects. The upsert leg holds them when split.
    SelectStmt select = splitPlan_
        ? (SelectStmt) ((UnionStmt) queryStmt_).getOperands().get(0).getQueryStmt()
        : (SelectStmt) queryStmt_;
    targetTableRef_ = select.getTableRefs().get(0);
    sourceTableRef_ = select.getTableRefs().get(1);
    targetPartitionExpressions_.clear();
    materializePrefixExprs_ = Collections.emptyList();
    materializeSuffixExprs_ = Collections.emptyList();
    splitSmap_ = null;
  }

  @Override
  public DataSink createDataSink() {
    if (mergeStmt_.hasOnlyDeleteCases()) { return createDeleteSink(); }
    if (mergeStmt_.hasOnlyInsertCases()) { return createInsertSink(); }

    TableSink insertSink = createInsertSink();
    TableSink deleteSink = createDeleteSink();

    return new IcebergMergeSink(
        insertSink, deleteSink, Collections.singletonList(mergeActionExpression_));
  }

  public TableSink createDeleteSink() {
    List<Expr> deletePartitionKeys = Collections.emptyList();
    if (icebergTable_.isPartitioned()) {
      deletePartitionKeys = targetPartitionMetaExpressions_;
    }
    return new IcebergBufferedDeleteSink(icebergPositionalDeleteTable_,
        deletePartitionKeys, targetPositionMetaExpressions_, deleteTableId_);
  }

  public TableSink createInsertSink() {
    return TableSink.create(icebergTable_, TableSink.Op.INSERT,
        targetPartitionExpressions_, targetExpressions_, Collections.emptyList(), false,
        true, targetSorting_.sortingColumnsAndOrder(), -1, null,
        mergeStmt_.maxTableSinks_);
  }

  /**
   * Creates the SELECT statement that contains all target and source columns
   * and the 'row_present' calculated value. Virtual columns for the target
   * table are also included for further use, e.g. writing delete files.
   * Example:
   * SELECT /* +straight_join * /;
   *  CAST(TupleIsNull(0) + TupleIsNull(1) * 2 AS TINYINT) row_present,
   *  target.*
   *  target.file__position, target.partition__spec__id,
   *  target.iceberg__partition__serialized,
   *  source.*
   * FROM
   *  target
   * [INNER | LEFT OUTER | RIGHT OUTER | FULL OUTER] JOIN source
   *  ON target.id = source.id
   *
   * @return Query statement that contains every target and source columns
   */
  public SelectStmt prepareQuery() {
    List<SelectListItem> selectListItems = Lists.newArrayList();
    SelectList selectList = new SelectList(selectListItems);
    // Straight join hint is required to fix the join sides.
    selectList.setPlanHints(Collections.singletonList(new PlanHint("straight_join")));
    List<Expr> targetSlotRefs =
        targetTableRef_.getTable().getColumns().stream()
            .map(column -> new SlotRef(
                ImmutableList.of(targetTableRef_.getUniqueAlias(),
                    column.getName())))
            .collect(Collectors.toList());
    SelectListItem sourceColumns = SelectListItem.createStarItem(
        Collections.singletonList(sourceTableRef_.getUniqueAlias()));

    CastExpr rowPresentExpression =
        createRowPresentExpression(targetTableRef_, sourceTableRef_);

    List<Expr> partitionMetaExpressions = Collections.emptyList();
    if (icebergTable_.isPartitioned()) {
      partitionMetaExpressions = ImmutableList.of(
          new SlotRef(
              ImmutableList.of(targetTableRef_.getUniqueAlias(),
                  VirtualColumn.PARTITION_SPEC_ID.getName())),
          new SlotRef(ImmutableList.of(
              targetTableRef_.getUniqueAlias(),
              VirtualColumn.ICEBERG_PARTITION_SERIALIZED.getName())));
    }

    // Needed by the MERGE node's duplicate check and by UPDATE/DELETE cases.
    // Insert-only statements project them too, so a reused row-batch slot cannot
    // be mistaken for the same target row (IMPALA-13932).
    List<Expr> positionMetaExpressions = ImmutableList.of(
        new SlotRef(ImmutableList.of(targetTableRef_.getUniqueAlias(),
            VirtualColumn.INPUT_FILE_NAME.getName())),
        new SlotRef(ImmutableList.of(targetTableRef_.getUniqueAlias(),
            VirtualColumn.FILE_POSITION.getName())));

    selectListItems.add(new SelectListItem(rowPresentExpression, ROW_PRESENT));
    selectListItems.addAll(
        targetSlotRefs.stream().map(expr -> new SelectListItem(expr, null))
            .collect(Collectors.toList()));
    selectListItems.addAll(positionMetaExpressions.stream()
        .map(expr -> new SelectListItem(expr, null))
        .collect(Collectors.toList()));
    selectListItems.addAll(partitionMetaExpressions.stream()
        .map(expr -> new SelectListItem(expr, null))
        .collect(Collectors.toList()));

    selectListItems.add(sourceColumns);

    rowPresentExpression_ = rowPresentExpression;
    targetPartitionMetaExpressions_ = partitionMetaExpressions;
    targetPositionMetaExpressions_ = positionMetaExpressions;
    targetExpressions_ = targetSlotRefs;

    FromClause fromClause =
        new FromClause(Lists.newArrayList(targetTableRef_, sourceTableRef_));
    return new SelectStmt(selectList, fromClause, null, null, null, null, null);
  }

  /**
   * Creates the 'row_present' expression. It uses the internal
   * TupleIsNullPredicate to create a 3-valued expression where the first bit
   * denotes the target presence and the second the source presence.
   * @param targetTableRef Target table reference
   * @param sourceTableRef Source table reference
   * @return Row present expression
   */
  private CastExpr createRowPresentExpression(
      TableRef targetTableRef, TableRef sourceTableRef) {
    TupleIsNullPredicate targetPresent =
        new TupleIsNullPredicate(targetTableRef.getMaterializedTupleIds());
    TupleIsNullPredicate sourcePresent =
        new TupleIsNullPredicate(sourceTableRef.getMaterializedTupleIds());
    CastExpr targetPresentAsTinyInt =
        new CastExpr(new TypeDef(Type.TINYINT), targetPresent);
    CastExpr sourcePresentAsTinyInt =
        new CastExpr(new TypeDef(Type.TINYINT), sourcePresent);
    ArithmeticExpr sourcePresentShifted =
        new ArithmeticExpr(ArithmeticExpr.Operator.MULTIPLY, sourcePresentAsTinyInt,
            NumericLiteral.create(2));
    return new CastExpr(new TypeDef(Type.TINYINT),
        new ArithmeticExpr(
            ArithmeticExpr.Operator.ADD, targetPresentAsTinyInt, sourcePresentShifted));
  }

  /**
   * Split when the option is on, some case is not NOT MATCHED BY SOURCE, and every
   * NOT MATCHED BY SOURCE case has a predicate that does not mention the source.
   * A missing predicate, or one that uses the source, would scan the target twice
   * without a filter, so the single full or left outer join stays.
   */
  static boolean canSplitNotMatchedBySource(boolean optimize, boolean hasOtherCase,
      List<List<Expr>> notMatchedBySourceFilters, Predicate<List<String>> isTargetPath) {
    if (!optimize || !hasOtherCase || notMatchedBySourceFilters.isEmpty()) return false;
    for (List<Expr> filters : notMatchedBySourceFilters) {
      if (filters == null || filters.isEmpty()) return false;
      List<SlotRef> slots = new ArrayList<>();
      for (Expr filter : filters) {
        if (filter == null) return false;
        filter.collect(SlotRef.class, slots);
      }
      // A constant-only predicate does not name the target, so the delete leg
      // would scan the target without a useful filter.
      if (slots.isEmpty()) return false;
      for (SlotRef slot : slots) {
        if (!isTargetPath.test(slot.getRawPath())) return false;
      }
    }
    return true;
  }

  /**
   * True when 'path' names a target column. Called before analysis, so the
   * decision uses raw paths and table aliases, not resolved tuples.
   * A single-component path is the target only when the target table has that
   * column. A name that exists only on the source, such as src_col, is not.
   */
  static boolean isTargetPath(List<String> path, String[] targetAliases,
      String[] sourceAliases, Set<String> targetColumns) {
    if (path == null || path.isEmpty()) return false;
    if (startsWithAlias(path, sourceAliases)) return false;
    if (startsWithAlias(path, targetAliases)) return true;
    return targetColumns.contains(path.get(0).toLowerCase());
  }

  private static boolean startsWithAlias(List<String> path, String[] aliases) {
    if (aliases == null) return false;
    for (String alias : aliases) {
      String[] parts = alias.split("\\.");
      if (path.size() <= parts.length) continue;
      boolean match = true;
      for (int i = 0; i < parts.length && match; ++i) {
        match = parts[i].equalsIgnoreCase(path.get(i));
      }
      if (match) return true;
    }
    return false;
  }

  private boolean canSplit(Analyzer analyzer) {
    if (!analyzer.getQueryOptions().isIceberg_merge_optimize_join()) return false;
    // The delete leg is an anti join. markConstantConjunct() only exempts
    // outer-join ON conjuncts, so a constant-false one would mark the delete
    // leg empty and the union would drop it.
    for (Expr conjunct : on_.getConjuncts()) {
      if (!conjunct.contains(SlotRef.class) || conjunct.contains(Subquery.class)) {
        return false;
      }
    }
    boolean hasOther = mergeStmt_.hasNotMatchedByTargetCase()
        || mergeStmt_.getCases().stream().anyMatch(
            c -> c.matchType() == TMergeMatchType.MATCHED);
    List<List<Expr>> filters = new ArrayList<>();
    for (MergeCase mergeCase : mergeStmt_.getCases()) {
      if (mergeCase.matchType() != TMergeMatchType.NOT_MATCHED_BY_SOURCE) continue;
      filters.add(mergeCase.getFilterExprs());
    }
    Set<String> targetColumns = table_.getColumns().stream()
        .map(c -> c.getName().toLowerCase()).collect(Collectors.toSet());
    Set<String> sourceColumns = sourceTableRef_ instanceof BaseTableRef
        ? sourceTableRef_.getTable().getColumns().stream()
            .map(c -> c.getName().toLowerCase()).collect(Collectors.toSet())
        : Collections.emptySet();
    Predicate<List<String>> isTarget = path ->
        isTargetPath(path, targetTableRef_.getAliases(), sourceTableRef_.getAliases(),
            targetColumns)
        && !(path != null && path.size() == 1
            && sourceColumns.contains(path.get(0).toLowerCase()));
    return canSplitNotMatchedBySource(
        analyzer.getQueryOptions().isIceberg_merge_optimize_join(), hasOther, filters,
        isTarget);
  }

  /**
   * UNION ALL of an upsert leg (INNER, or RIGHT OUTER when rows are inserted) and a
   * delete leg (target LEFT ANTI JOIN source). The anti join's WHERE is the OR of the
   * NOT MATCHED BY SOURCE predicates, so it is pushed into the target scan.
   * The upsert select is analyzed on this analyzer before the union is, so its slots
   * are the ones the merge cases bind to.
   */
  private UnionStmt prepareSplitQuery(Analyzer analyzer) throws AnalysisException {
    // The source ref was already analyzed with the upsert join op. Clone the ON
    // clause and drop its analysis state so the delete leg binds it to its own tuples.
    Expr deleteOn = on_.clone().reset();
    SelectStmt upsert = buildLeg(targetTableRef_, sourceTableRef_,
        createRowPresentExpression(targetTableRef_, sourceTableRef_),
        Collections.singletonList(SelectListItem.createStarItem(
            Collections.singletonList(sourceTableRef_.getUniqueAlias()))),
        null, true);
    upsert.analyze(analyzer);

    // Keep the resolved path. reset() would null it, and a BaseTableRef is still
    // treated as resolved, so the delete leg would call getRootTable() on null.
    // An inline-view source also has to reset its query statement; otherwise the
    // delete leg reuses the upsert leg's analyzed tuples and the NOT MATCHED BY
    // SOURCE predicate is pushed into the upsert scans.
    TableRef deleteTarget = targetTableRef_.clone();
    deleteTarget.resetAnalysisKeepPath();
    TableRef deleteSource = sourceTableRef_.clone();
    deleteSource.resetAnalysisKeepPath();
    deleteSource.setJoinOp(JoinOperator.LEFT_ANTI_JOIN);
    deleteSource.setOnClause(deleteOn);
    deleteSource.setLeftTblRef(deleteTarget);

    int numTarget = icebergTable_.getColumns().size();
    int numPartition = icebergTable_.isPartitioned() ? 2 : 0;
    int sourceStart = 1 + numTarget + 2 + numPartition;
    List<Expr> upsertExprs = upsert.getResultExprs();
    Preconditions.checkState(upsertExprs.size() > sourceStart);
    List<SelectListItem> sourceNulls = new ArrayList<>();
    for (int i = sourceStart; i < upsertExprs.size(); ++i) {
      Type t = upsertExprs.get(i).getType();
      // CAST(NULL AS NULL) is rejected. An untyped NULL stays NULL, which is
      // also the type the non-split plan carries for that column.
      Expr item = t.isNull() ? new NullLiteral()
          : new CastExpr(new TypeDef(t), new NullLiteral());
      sourceNulls.add(new SelectListItem(item, null));
    }
    Expr rowPresent = new CastExpr(new TypeDef(Type.TINYINT), NumericLiteral.create(2));
    SelectStmt deleteLeg = buildLeg(deleteTarget, deleteSource, rowPresent, sourceNulls,
        orOfNotMatchedBySource(), false);

    // IcebergMergeNode detects a duplicate target row by comparing file path and
    // position with the previous row only. That holds because straight_join keeps
    // the target on the probe side and UnionNode drains its operands one after another.
    List<SetOperationStmt.SetOperand> operands = new ArrayList<>();
    operands.add(new SetOperationStmt.SetOperand(upsert, null, null));
    operands.add(new SetOperationStmt.SetOperand(deleteLeg,
        SetOperationStmt.SetOperator.UNION, SetOperationStmt.Qualifier.ALL));
    return new UnionStmt(operands, null, null);
  }

  @Override
  public void rebindSplitExprs(Analyzer analyzer) throws AnalysisException {
    if (!splitPlan_) return;
    UnionStmt union = (UnionStmt) queryStmt_;
    List<Expr> outer = union.getResultExprs();
    SelectStmt upsert =
        (SelectStmt) union.getOperands().get(0).getQueryStmt();
    List<Expr> inner = upsert.getResultExprs();
    Preconditions.checkState(outer.size() == inner.size());

    splitSmap_ = new ExprSubstitutionMap();
    for (int i = 0; i < inner.size(); ++i) {
      SlotRef slot = inner.get(i).unwrapSlotRef(false);
      if (slot == null) continue;
      splitSmap_.put(slot, outer.get(i));
    }

    int numTarget = icebergTable_.getColumns().size();
    int numPartition = icebergTable_.isPartitioned() ? 2 : 0;
    int posStart = 1 + numTarget;
    int partStart = posStart + 2;
    int sourceStart = partStart + numPartition;
    rowPresentExpression_ = outer.get(0);
    targetExpressions_ = new ArrayList<>(outer.subList(1, posStart));
    targetPositionMetaExpressions_ = new ArrayList<>(outer.subList(posStart, partStart));
    targetPartitionMetaExpressions_ = numPartition == 0 ? Collections.emptyList()
        : new ArrayList<>(outer.subList(partStart, sourceStart));
    materializePrefixExprs_ = Collections.singletonList(outer.get(0));
    materializeSuffixExprs_ = new ArrayList<>(outer.subList(sourceStart, outer.size()));
    targetTupleId_ = union.getTupleId();

    targetPartitionExpressions_.clear();
    IcebergUtil.populatePartitionExprs(analyzer, null, table_.getColumns(),
        getResultExprs(), icebergTable_, targetPartitionExpressions_, null);
    targetSorting_ = getSorting();

    // source.* does not project complex types or virtual columns. A case that
    // reads one of those would otherwise reach the backend unbound.
    List<TupleId> unionTids = Collections.singletonList(union.getTupleId());
    for (MergeCase mergeCase : mergeStmt_.getCases()) {
      MergeCase copy = mergeCase.clone();
      copy.substituteResultExprs(splitSmap_, analyzer);
      for (Expr e : Iterables.concat(copy.getResultExprs(), copy.getFilterExprs())) {
        if (!e.isBoundByTupleIds(unionTids)) {
          throw new AnalysisException("Column " + e.toSql() + " is not available when "
              + "MERGE splits NOT MATCHED BY SOURCE. Set ICEBERG_MERGE_OPTIMIZE_JOIN=false.");
        }
      }
    }
  }

  private Expr orOfNotMatchedBySource() {
    Expr result = null;
    for (MergeCase mergeCase : mergeStmt_.getCases()) {
      if (mergeCase.matchType() != TMergeMatchType.NOT_MATCHED_BY_SOURCE) continue;
      Expr pred = null;
      for (Expr filter : mergeCase.getFilterExprs()) {
        Expr cloned = filter.clone().reset();
        pred = pred == null ? cloned
            : new CompoundPredicate(CompoundPredicate.Operator.AND, pred, cloned);
      }
      result = result == null ? pred
          : new CompoundPredicate(CompoundPredicate.Operator.OR, result, pred);
    }
    return result;
  }

  /**
   * @param recordExprs when true, the leg's expressions become the merge expressions.
   * The delete leg passes false so it does not replace the upsert leg's expressions.
   */
  private SelectStmt buildLeg(TableRef target, TableRef source, Expr rowPresent,
      List<SelectListItem> sourceItems, Expr where, boolean recordExprs) {
    List<SelectListItem> selectListItems = Lists.newArrayList();
    SelectList selectList = new SelectList(selectListItems);
    selectList.setPlanHints(Collections.singletonList(new PlanHint("straight_join")));
    // A reset clone has no resolved table yet. The columns are the target's.
    FeTable columnTable = target.isAnalyzed() ? target.getTable() : icebergTable_;
    List<Expr> targetSlotRefs = columnTable.getColumns().stream()
        .map(column -> new SlotRef(ImmutableList.of(target.getUniqueAlias(),
            column.getName())))
        .collect(Collectors.toList());
    List<Expr> partitionMetaExpressions = Collections.emptyList();
    if (icebergTable_.isPartitioned()) {
      partitionMetaExpressions = ImmutableList.of(
          new SlotRef(ImmutableList.of(target.getUniqueAlias(),
              VirtualColumn.PARTITION_SPEC_ID.getName())),
          new SlotRef(ImmutableList.of(target.getUniqueAlias(),
              VirtualColumn.ICEBERG_PARTITION_SERIALIZED.getName())));
    }
    List<Expr> positionMetaExpressions = ImmutableList.of(
        new SlotRef(ImmutableList.of(target.getUniqueAlias(),
            VirtualColumn.INPUT_FILE_NAME.getName())),
        new SlotRef(ImmutableList.of(target.getUniqueAlias(),
            VirtualColumn.FILE_POSITION.getName())));

    selectListItems.add(new SelectListItem(rowPresent, ROW_PRESENT));
    selectListItems.addAll(targetSlotRefs.stream()
        .map(expr -> new SelectListItem(expr, null)).collect(Collectors.toList()));
    selectListItems.addAll(positionMetaExpressions.stream()
        .map(expr -> new SelectListItem(expr, null)).collect(Collectors.toList()));
    selectListItems.addAll(partitionMetaExpressions.stream()
        .map(expr -> new SelectListItem(expr, null)).collect(Collectors.toList()));
    selectListItems.addAll(sourceItems);

    if (recordExprs) {
      rowPresentExpression_ = rowPresent;
      targetPartitionMetaExpressions_ = partitionMetaExpressions;
      targetPositionMetaExpressions_ = positionMetaExpressions;
      targetExpressions_ = targetSlotRefs;
    }
    return new SelectStmt(selectList,
        new FromClause(Lists.newArrayList(target, source)), where, null, null, null,
        null);
  }

  private MergeSorting getSorting() throws AnalysisException {
    Pair<List<Integer>, TSortingOrder> sortProperties =
        AlterTableSetTblProperties.analyzeSortColumns(
            table_, table_.getMetaStoreTable().getParameters());
    // Assign sortExprs based on sortColumnPositions.
    List<Integer> sortColumnPositions = sortProperties.first;
    List<Expr> sortExpressions =
        sortColumnPositions.stream().map(getResultExprs()::get)
            .collect(Collectors.toList());
    return new MergeSorting(sortColumnPositions, sortExpressions,
        sortProperties.second);
  }

  protected static class MergeSorting {
    private final List<Integer> sortingColumnPositions_;
    private final List<Expr> sortingExpressions_;
    private final TSortingOrder order_;

    public MergeSorting(List<Integer> sortingColumnPositions,
        List<Expr> sortingExpressions, TSortingOrder order) {
      sortingColumnPositions_ = sortingColumnPositions;
      sortingExpressions_ = sortingExpressions;
      order_ = order;
    }

    public Pair<List<Integer>, TSortingOrder> sortingColumnsAndOrder() {
      return Pair.create(sortingColumnPositions_, order_);
    }
  }
}
