---
title: "MySQL 热门面试题与 InnoDB 源码解析"
date: 2026-12-31T22:09:01+08:00
lastmod: 2026-12-31T22:09:01+08:00
draft: false
categories: ["MySQL"]
tags: ["MySQL", "InnoDB", "面试", "源码"]
order: 10
ShowToc: false
---
> 源码基线：MySQL 26.10.0 Innovation trunk（上一 LTS 为 9.7.0，见 [MYSQL_VERSION:1](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/MYSQL_VERSION#L1)）
>
> 源码根目录：`D:\MySQL\mysql-server-trunk\mysql-server-trunk`
>
> 说明：文中行号以当前工作区源码为准；源码升级后行号可能漂移，请以函数名为准。正文代码均为当前源码的逐字摘录，并在代码块上方标注文件与行号。版本差异集中放在附录 B。

---

## 目录

1. 一条 SELECT 怎么执行？优化器怎么选索引？为什么有索引还全表扫？
2. MVCC 怎么实现？ReadView 里有什么？RR 和 RC 的本质区别？RR 能完全防幻读吗？
3. InnoDB 的 Next-Key Lock 加锁规则？为什么唯一索引等值查询可以只加记录锁？RC 下有什么不同？
4. InnoDB 死锁怎么检测？为什么高并发下死锁检测 CPU 高？怎么避免？
5. redo log 为什么快？WAL 和组提交怎么配合？redo 组提交和 binlog 组提交有什么区别？
6. redo 和 binlog 怎么保证一致？两阶段提交过程？崩溃后怎么判断提交还是回滚？
7. Buffer Pool 的 LRU 为什么用 midpoint 插入？如何避免全表扫描污染？预读怎么做？
8. Change Buffer 是什么？为什么唯一二级索引不能缓冲？什么时候 merge？
9. InnoDB 的 B+ 树怎么组织？为什么选 B+ 树？页分裂怎么发生？为什么推荐自增主键？
10. 长事务为什么危险？purge 怎么工作？history list length 是什么？
11. MySQL 的 Commit_order_manager 是什么？它如何保证副本提交顺序？
12. MDL wait-for 图是什么？Commit_stage_manager 如何工作？
13. MySQL binlog group commit 的完整源码流程是什么？

附录：

- 附录 A：源码索引（按主题查函数）
- 附录 B：MySQL 8.0 与当前 trunk 的差异
- 附录 C：诊断命令、指标与参数
- 附录 D：面试表达模板

---

## Q1. 一条 SELECT 怎么执行？优化器怎么选索引？为什么有索引还全表扫？

### 结论

8.0+ 是“解析 → 优化成 access path → 建迭代器树 → 火山模型拉取 → handler → InnoDB B+ 树”的链路；选不选索引是 CBO 用“IO + CPU”成本算出来的，不是“有索引就用”。

### 执行链路

1. 连接线程入口 `dispatch_command()`：[sql/sql_parse.cc:1748](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_parse.cc#L1748)
2. 命令分发 `mysql_execute_command()`：[sql/sql_parse.cc:3031](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_parse.cc#L3031)
3. SELECT/DML 统一走 `Sql_cmd_dml::execute()`：[sql/sql_select.cc:685](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L685)
4. `execute_inner()`：[sql/sql_select.cc:1123](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L1123)
5. `Query_expression::execute()`：[sql/sql_union.cc:1211](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_union.cc#L1211)
6. 迭代器执行：`ExecuteIteratorQuery()`：[sql/sql_union.cc:1068](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_union.cc#L1068)
7. 迭代器树由 `CreateIteratorFromAccessPath()` 构建：[sql/join_optimizer/access_path.cc:696](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/join_optimizer/access_path.cc#L696)
8. 到存储引擎层就是 `handler::ha_index_read_map()` → InnoDB `row_search_mvcc()`

`execute_inner()` 的关键三步：

```cpp
  if (unit->optimize(thd, /*materialize_destination=*/nullptr,
                     /*finalize_access_paths=*/true))
    return true;
```

```cpp
  if (unit->create_iterators(thd)) return true;
```

```cpp
  if (unit->execute(thd)) return true;
```

### 优化器怎么选索引

- 入口 `JOIN::optimize()`：[sql/sql_optimizer.cc:344](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L344)
- 单表访问路径 `best_access_path()`：[sql/sql_planner.cc:983](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L983)
- 连接顺序 `choose_table_order()`：[sql/sql_planner.cc:1953](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L1953)
- 索引成本 `find_cost_for_ref()`：[sql/sql_planner.cc:144](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L144)

覆盖索引分支直接使用索引扫描成本：

```cpp
  if (table->covering_keys.is_set(keyno)) {
    // We can use only index tree
    const Cost_estimate index_read_cost =
        table->file->index_scan_cost(keyno, 1, num_rows);
    return index_read_cost.total_cost();
  }
```

聚簇主键分支使用 `read_cost()` 直接定位行；普通二级索引还要估算回表随机 IO。

### 索引 dive

优化器不只信统计信息，还会调用 `handler::records_in_range()`：

- InnoDB 实现：[storage/innobase/handler/ha_innodb.cc:17002](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L17002)
- 内部走 `btr_estimate_n_rows_in_range()`：[ha_innodb.cc:17087](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L17087)

```cpp
      n_rows = btr_estimate_n_rows_in_range(index, range_start, mode1,
                                            range_end, mode2);
```

估算为 0 时会强行改成 1，避免优化器直接判定 Empty set：

```cpp
  /* The MySQL optimizer seems to believe an estimate of 0 rows is
  always accurate and may return the result 'Empty set' based on that.
  The accuracy is not guaranteed, and even if it were, for a locking
  read we should anyway perform the search to set the next-key lock.
  Add 1 to the value to make sure MySQL does not make the assumption! */

  if (n_rows == 0) {
    n_rows = 1;
  }
```

### 为什么有索引还全表扫

- 范围太大 / 选择性差：回表随机 IO 比顺序扫描还贵
- 没有覆盖索引：二级索引要回表
- 统计信息过期，或者索引 dive 估算失真
- 表很小，全表扫描本来就更便宜
- `max_seeks_for_key` 等成本参数影响
- InnoDB 的 `scan_time()` 甚至直接注释说“假装顺序读和随机读一样快”，说明优化器本身有偏置：[ha_innodb.cc:17169](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L17169)

### 加分：索引条件下推 ICP

SQL 层通过 `idx_cond_push()` 把条件下推给引擎：[sql/sql_select.cc:3169](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L3169)

```cpp
        idx_remainder_cond = tbl->file->idx_cond_push(keyno, idx_cond);
```

InnoDB 在回表前用 `row_search_idx_cond_check()` 先过滤索引列：[storage/innobase/row/row0sel.cc:3787](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L3787)，调用点在同文件 4700 附近：

```cpp
          if (prebuilt->idx_cond) {
            switch (row_search_idx_cond_check(buf, prebuilt, rec, offsets)) {
```

所以 `WHERE a=1 AND b LIKE '%x'` 这类场景，`b` 的条件可以在索引页上先过滤，减少回表。

### 追问准备

- `EXPLAIN` 的 `rows` 是估算值、`filtered` 是过滤比例
- `optimizer_trace` 能看到为什么没选某个索引
- `FORCE INDEX` 有时有效，是因为统计信息或成本模型失真，不是优化器“傻”

### Q1 追问：火山模型、索引选择依据与示例

> 这部分补充 Q1 的执行模型与优化器细节，和正文的“执行链路 / 优化器选索引”对照阅读。

#### 1. 火山模式是什么

火山模型（Volcano / Iterator model）是数据库执行引擎的**拉取式**执行模型：每个算子是迭代器，父算子调用子算子的 `Read()` 拿一行；`Init()` 负责打开/重置，`Read()` 返回 `0=有行 / -1=EOF / 1=错误`。

接口在 `RowIterator`：[sql/iterators/row_iterator.h:82](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/iterators/row_iterator.h#L82)

```cpp
class RowIterator {
 public:
  bool Init() {
    ++m_num_init_calls;
    return DoInit();
  }

  int Read() {
    const int error = DoRead();
    if (error == 0) {
      ++m_num_rows;
    } else if (error == -1) {
      ++m_num_full_reads;
    }
    return error;
  }
```

子类实现 `DoInit()` / `DoRead()`：[row_iterator.h:258](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/iterators/row_iterator.h#L258)

```cpp
 private:
  virtual bool DoInit() = 0;
  virtual int DoRead() = 0;
```

驱动循环在 `Query_expression::ExecuteIteratorQuery()`：[sql/sql_union.cc:1068](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_union.cc#L1068)

```cpp
    if (m_root_iterator->Init()) {
      return true;
    }
```

```cpp
    for (;;) {
      int error = m_root_iterator->Read();
```

```cpp
      if (query_result->send_data(thd, *fields)) {
        return true;
      }
```

根迭代器每次 `Read()` 递归调用子迭代器，直到存储引擎返回一行，再逐层向上返回；最终 `send_data` 发给客户端。

迭代器树由 `AccessPath` 实例化而来：[sql/join_optimizer/access_path.cc:696](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/join_optimizer/access_path.cc#L696)

- 全表扫描：`TABLE_SCAN` → `TableScanIterator`：[access_path.cc:740](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/join_optimizer/access_path.cc#L740)
- 索引范围扫描：`INDEX_RANGE_SCAN` → `IndexRangeScanIterator`：[access_path.cc:828](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/join_optimizer/access_path.cc#L828)
- WHERE 过滤：`FILTER` → `FilterIterator`：[access_path.cc:1177](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/join_optimizer/access_path.cc#L1177)
- 排序：`SORT` → `SortIterator` / Filesort：[access_path.cc:1191](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/join_optimizer/access_path.cc#L1191)

典型树形结构：

```text
LimitOffsetIterator
└── SortIterator（ORDER BY）
    └── FilterIterator（WHERE）
        └── NestedLoopIterator
            ├── IndexRangeScanIterator（t1）
            └── IndexLookupIterator（t2）
```

阻塞算子 vs 流式算子：

- 流式：`TableScanIterator`、`IndexRangeScanIterator`、`FilterIterator`，读一行产一行。
- 阻塞：`SortIterator` 要读完所有输入才能排序；`HashJoinIterator` 先 build 哈希表；`MaterializeIterator`、临时表聚合也要先物化。

注意：这是**行式、拉取式**火山模型，不是向量化执行。`PFSBatchMode` 只是把 performance_schema 的计时批量处理，减少 instrumentation 开销，不是批量执行。`EXPLAIN ANALYZE` 的 profiler 也来自迭代器（`GetProfiler()`）：[row_iterator.h:171](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/iterators/row_iterator.h#L171)

优缺点：

- 优点：算子可组合、计划树任意嵌套、新增算子成本低、`LIMIT` 可短路。
- 缺点：每行一次虚函数调用、行式处理、没有向量化；复杂 join 下 CPU 开销明显。

#### 2. 选不选索引的判断依据

判断链条：

```text
能不能用（usability）
  → 估多少行（cardinality/selectivity）
    → 成本多少（CBO）
      → 规则修正（join order / order by / hints / stats）
```

成本公式：

```text
cost_ref  ≈ prefix_rowcount × find_cost_for_ref(...)
cost_scan ≈ prefix_rowcount × (table_scan_cost + row_evaluate_cost(...))
```

**(1) 能不能用：语义和结构关**

最左前缀：复合索引 `(a,b)` 只能从 `a` 开始用。源码用 `found_part` 位图判断：[sql/sql_planner.cc:500](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L500)

```cpp
      } else if ((found_part & 1) &&
                 (!(table->file->index_flags(key, 0, false) &
                    HA_ONLY_WHOLE_INDEX) ||
                  all_key_parts_covered)) {
```

如果第一个 keypart 没有可用条件，直接判定不可用：[sql_planner.cc:665](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L665)

```cpp
      } else {
        // No useful predicates on the first keypart; cannot use key
        trace_access_idx.add("usable", false).add("chosen", false);
        continue;
      }
```

唯一/聚簇优先：`best_access_path()` 的注释：[sql_planner.cc:170](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L170)

```text
  The best index chosen using the following priority list
  1) A clustered primary key with equality predicates on all keyparts is
     always chosen.
  2) A non nullable unique index with equality predicates on
     all keyparts is preferred over a non-unique index,
     nullable unique index or unique index where there are some
     keyparts without equality predicates.
  3) Otherwise, the index with best cost estimate is chosen.
```

key 类型判定在 [sql_planner.cc:396](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L396)：`CLUSTERED_PK`、`UNIQUE`、`NOT_UNIQUE`。

覆盖索引：`covering_keys` 决定是否只读索引：[sql_planner.cc:152](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L152)

```cpp
  if (table->covering_keys.is_set(keyno)) {
    // We can use only index tree
    const Cost_estimate index_read_cost =
        table->file->index_scan_cost(keyno, 1, num_rows);
    return index_read_cost.total_cost();
  }
```

不可用场景：

- 列上做函数/表达式：`WHERE DATE(created_at) = '2026-01-01'`
- 隐式类型转换：`varchar_col = 123`
- 前导通配符：`LIKE '%abc'`
- 复合索引不满足最左前缀
- 索引不可见、被 hint 排除、`HA_ONLY_WHOLE_INDEX` 限制等

这些最终都会落到“没有可用 keypart”，走 `usable=false`。

**(2) 估多少行：index dive + 统计信息**

range 路径最终调用 `records_in_range()`，入口在 `handler::multi_range_read_info_const()`：[sql/handler.cc:6425](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L6425)

```cpp
    int keyparts_used = 0;
    if ((range.range_flag & UNIQUE_RANGE) &&  // 1)
        !(range.range_flag & NULL_RANGE))
      rows = 1; /* there can be at most one row */
    else if (range.range_flag & SKIP_RECORDS_IN_RANGE) {  // 2)
      if (can_use_index_statistics(table, keyno, range.range_flag,
                                   range.start_key.keypart_map,
                                   &keyparts_used)) {
        rows = static_cast<ha_rows>(
            table->key_info[keyno].records_per_key(keyparts_used - 1));
      } else {
        rows = 1;
      }
    } else {
      rows = table->pos_in_table_list->is_derived_unfinished_materialization()
                 ? HA_POS_ERROR
                 : this->records_in_range(keyno, min_endp, max_endp);
    }
```

关键点：

- 唯一范围直接按 1 行算（[handler.cc:6441](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L6441)）
- `SKIP_RECORDS_IN_RANGE`（如 `FORCE INDEX`）跳过 index dive，用 `records_per_key` 或 1 行
- 否则真正调用存储引擎的 `records_in_range()`，InnoDB 内部是 `btr_estimate_n_rows_in_range()`：[ha_innodb.cc:17002](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L17002)

ref 路径的行数来自 range 优化器的 `quick_rows` 或索引统计 `records_per_key`：[sql_planner.cc:455](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L455)

```cpp
            if (table->quick_keys.is_set(key))
              cur_fanout = (double)table->quick_rows[key];
            else {
              // quick_range couldn't use key
              cur_fanout = (double)tab->records() / distinct_keys_est;
            }
```

```cpp
            if (keyinfo->has_records_per_key(actual_key_parts(keyinfo) - 1)) {
              cur_fanout =
                  keyinfo->records_per_key(actual_key_parts(keyinfo) - 1);
            }
```

见 [sql_planner.cc:463](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L463)。`quick_rows` 本质上也来自 range 优化器的 index dive，所以统计信息过期、数据分布倾斜都会让估算失真。

**(3) 成本多少：CBO 比较 ref 和 scan**

ref 成本：`find_cost_for_ref()`：[sql_planner.cc:144](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L144)

```cpp
double find_cost_for_ref(const THD *thd, TABLE *table, unsigned keyno,
                         double num_rows, double worst_seeks) {
  // Limit the number of matched rows
  num_rows = std::min(num_rows, double(thd->variables.max_seeks_for_key));
  //  The costs can be calculated only if the table is materialized.
  if (table->pos_in_table_list->is_derived_unfinished_materialization()) {
    return worst_seeks;
  }
  if (table->covering_keys.is_set(keyno)) {
    // We can use only index tree
    const Cost_estimate index_read_cost =
        table->file->index_scan_cost(keyno, 1, num_rows);
    return index_read_cost.total_cost();
  }
  if (keyno == table->s->primary_key &&
      table->file->primary_key_is_clustered()) {
    const Cost_estimate table_read_cost =
        table->file->read_cost(keyno, 1, num_rows);
    return table_read_cost.total_cost();
  }
  return min(table->file->page_read_cost(keyno, num_rows), worst_seeks);
}
```

三种分支：

- 覆盖索引：`index_scan_cost()`，只算索引页
- 聚簇主键：`read_cost()`，直接定位聚簇记录
- 普通二级索引：`page_read_cost()`，算回表随机页成本，并用 `worst_seeks` 封顶
- `max_seeks_for_key` 限制参与成本计算的行数

scan 成本：`calculate_scan_cost()`：[sql_planner.cc:771](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L771)

```cpp
    Cost_estimate scan_cost;
    if (table->force_index && !best_ref)  // index scan
      scan_cost = table->file->read_cost(tab->ref().key, 1,
                                         static_cast<double>(tab->records()));
    else
      scan_cost = table->file->table_scan_cost();  // table scan
    const double single_scan_read_cost = scan_cost.total_cost();
```

再加 CPU 过滤成本：[sql_planner.cc:864](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L864)

```cpp
      scan_and_filter_cost =
          prefix_rowcount *
          (single_scan_read_cost + cost_model->row_evaluate_cost(
                                       tab->records() - *rows_after_filtering));
```

底层 IO 成本：

- `handler::table_scan_cost()`：[sql/handler.cc:6225](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L6225)
- `handler::index_scan_cost()`：[sql/handler.cc:6239](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L6239)
- `handler::read_cost()`：[sql/handler.cc:6259](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L6259)
- `Cost_model_table::page_read_cost()`：[sql/opt_costmodel.cc:86](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/opt_costmodel.cc#L86)

```cpp
Cost_estimate handler::table_scan_cost() {
  const double io_cost = scan_time() * table->cost_model()->page_read_cost(1.0);
  Cost_estimate cost;
  cost.add_io(io_cost);
  return cost;
}
```

```cpp
double Cost_model_table::page_read_cost(double pages) const {
  const double in_mem = m_table->file->table_in_memory_estimate();

  const double pages_in_mem = pages * in_mem;
  const double pages_on_disk = pages - pages_in_mem;

  const double cost =
      buffer_block_read_cost(pages_in_mem) + io_block_read_cost(pages_on_disk);

  return cost;
}
```

`page_read_cost` 把页分成“内存命中”和“磁盘读取”两部分，内存命中便宜得多；所以 buffer pool 命中率会直接影响优化器的成本判断。

`worst_seeks` 封顶：`find_worst_seeks()`：[sql/sql_optimizer.cc:5986](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L5986)

```cpp
  const double worst_seeks =
      min(table->file->worst_seek_times(num_rows / 10), table_scan_cost * 3);
  const double min_worst_seek = table->file->worst_seek_times(2.0);
  return std::max(worst_seeks, min_worst_seek);  // Fix for small tables
```

它限制索引 seek 成本不能无限高；小表时还会把下限抬高到至少 2 次 seek，避免优化器迷信索引。

**(4) 规则修正：不是纯成本**

- join order 耦合：ref 成本要乘以前缀表的行数 `prefix_rowcount`：[sql_planner.cc:496](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L496)

```cpp
          cur_read_cost =
              prefix_rowcount *
              find_cost_for_ref(thd, table, key, cur_fanout, tab->worst_seeks);
```

同一张表在不同 join order 下可能选不同索引。

- ORDER BY / LIMIT：`prefer_ordering_index` 会让优化器寻找“能避免排序”的索引：[sql_optimizer.cc:2484](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L2484)

```cpp
    if (thd->optimizer_switch_flag(OPTIMIZER_SWITCH_PREFER_ORDERING_INDEX) ||
        is_force_index || ref_key == -1)
      test_if_cheaper_ordering(
          thd, tab, &order, table, usable_keys, ref_key_hint, select_limit,
          &best_key, &best_key_direction, &select_limit, &best_key_parts,
          &saved_best_key_parts, &best_read_time);
```

另一处同样逻辑在 [sql_optimizer.cc:10091](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L10091)。

- `optimizer_switch`：`index_merge`、`skip_scan`、`index_condition_pushdown`、`mrr`、`hash_join` 等都会改变候选计划和成本：[sys_vars.cc:3331](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sys_vars.cc#L3331)
- `FORCE INDEX` / hint：会设置 `SKIP_RECORDS_IN_RANGE`，跳过 index dive，成本模型被绕过（[handler.cc:6444](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L6444)）。

#### 3. 示例

> 下面是“典型计划”，实际以 `EXPLAIN` / `EXPLAIN ANALYZE` 为准，因为还受数据分布、统计信息、buffer pool、join order 影响。

| 示例 SQL | 典型计划 | 判断依据 |
|---|---|---|
| `SELECT * FROM t WHERE id = 100` | `const` / `eq_ref` | 聚簇主键唯一等值，`find_cost_for_ref()` 走 `read_cost()` 分支；唯一范围 index dive 按 1 行 |
| `SELECT * FROM t WHERE email = 'a@b.com'`，email 唯一非空 | `const` / `eq_ref` | 唯一非空索引等值优先；唯一范围 rows=1 |
| `SELECT * FROM t WHERE gender = 'M'`，gender 索引、50% 行 | 常见 `ALL` | 非覆盖，50% 行回表随机 IO + `page_read_cost` 高于 `table_scan_cost` |
| `SELECT gender, COUNT(*) FROM t GROUP BY gender`，gender 索引 | `index` | 覆盖索引，`covering_keys` 走 `index_scan_cost()`，无回表 |
| `SELECT * FROM t WHERE created_at > '2020-01-01'`，命中 80% | 常见 `ALL` | 范围太大，回表成本高于全表扫描 |
| `SELECT * FROM t WHERE b = 2`，索引 `(a,b)` | `ALL` | 不满足最左前缀，`found_part & 1 == 0`，`usable=false` |
| `SELECT * FROM t WHERE phone = 13800000000`，phone 是 varchar | 常见 `ALL` | 隐式类型转换，索引 keypart 不可用 |
| `SELECT * FROM t WHERE name LIKE '%abc'` | `ALL`；若覆盖索引则 `index` 全索引扫 | B+ 树不能做前导通配符；覆盖索引也只能扫全部索引项 |
| `SELECT * FROM t WHERE status = 1 ORDER BY id LIMIT 10` | 可能选 `id` 索引/`range` | `prefer_ordering_index` 做成本搜索，用小 LIMIT 换掉 filesort |
| `SELECT * FROM t WHERE a = 1 OR b = 2`，a、b 各有索引 | `index_merge` 或 `ALL` | `index_merge` 成本 vs 全表扫描；由 `optimizer_switch` 和 CBO 决定 |
| 小表 `SELECT * FROM t WHERE a = 1` | 常见 `ALL` | 小表扫描便宜；`find_worst_seeks()` 对索引成本做下限/上限修正 |
| 统计信息过期 | 计划可能突变 | `records_in_range()` / `records_per_key` 估算失真；`ANALYZE TABLE` 更新 |

##### 示例 1：唯一等值为什么快

```sql
SELECT * FROM t WHERE id = 100;
```

- `id` 是聚簇主键，搜索元组覆盖全部唯一列。
- `find_cost_for_ref()` 走聚簇主键分支，调用 `read_cost()`，直接定位聚簇记录：[sql_planner.cc:158](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L158)
- range 优化器对唯一范围直接按 1 行估算：[handler.cc:6441](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L6441)

```cpp
    if ((range.range_flag & UNIQUE_RANGE) &&  // 1)
        !(range.range_flag & NULL_RANGE))
      rows = 1; /* there can be at most one row */
```

所以典型是 `const`（单表）或 `eq_ref`（join 内层），而不是 `ALL`。

##### 示例 2：为什么 50% 选择性的索引反而不如全表扫

```sql
SELECT * FROM t WHERE gender = 'M';  -- 假设 50% 行，gender 有索引
```

- `find_cost_for_ref()` 对普通二级索引走 `page_read_cost()`，要算回表：[sql_planner.cc:164](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L164)
- `page_read_cost()` 把页分成内存命中和磁盘读取：[opt_costmodel.cc:86](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/opt_costmodel.cc#L86)
- 50% 行意味着大量随机回表；`calculate_scan_cost()` 用 `table_scan_cost()` 顺序扫全表：[sql_planner.cc:842](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L842)
- 随机 IO 成本 > 顺序扫描成本，于是选 `ALL`。

如果改成覆盖索引：

```sql
SELECT gender, COUNT(*) FROM t GROUP BY gender;
```

`covering_keys` 命中，`find_cost_for_ref()` 走 `index_scan_cost()`，只读索引页、不回表，典型计划变为 `index`。

##### 示例 3：最左前缀、隐式转换、前导通配符

```sql
-- 索引 (a,b)
SELECT * FROM t WHERE b = 2;          -- 不能用的最左前缀
SELECT * FROM t WHERE phone = 13800000000;  -- phone 是 varchar，隐式转换
SELECT * FROM t WHERE name LIKE '%abc';     -- 前导通配符
```

三者的共同点：优化器找不到可用的第一个 keypart，走 `usable=false` 分支：[sql_planner.cc:665](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L665)

```cpp
      } else {
        // No useful predicates on the first keypart; cannot use key
        trace_access_idx.add("usable", false).add("chosen", false);
        continue;
      }
```

所以 `possible_keys` 里可能显示有索引，但 `key` 仍然是 `NULL`，最终 `type=ALL`。这也是面试里“有索引为什么没走”的常见原因。

##### 示例 4：ORDER BY + LIMIT 为什么会选“过滤性不那么好”的索引

```sql
SELECT * FROM t WHERE status = 1 ORDER BY id LIMIT 10;
```

- 优化器除了比较过滤成本，还会用 `prefer_ordering_index` 做一次“有序索引”搜索：[sql_optimizer.cc:2484](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L2484)
- 如果 `id` 索引能避免 filesort，且 `LIMIT 10` 很小，可能选 `id` 索引扫描，即使 `status` 条件选择性更高。
- 这是成本决策，不是固定规则；`ORDER BY ... LIMIT` 的行数、过滤比例、排序成本都会影响结果。

#### 4. 深挖：ORDER BY id + LIMIT 10 的计划选择

> 这是对前面“示例 4”的展开。以 `SELECT * FROM t WHERE status = 1 ORDER BY id LIMIT 10;` 为例，看优化器如何在“有序索引”和“先过滤再排序”之间做选择。

先给结论：

- 这条 SQL 的关键不是“`status` 有没有索引”，而是 **`ORDER BY id + LIMIT 10` 让优化器去寻找“能提供 id 顺序”的索引**。
- 如果 `status = 1` 的行很常见，按 `id` 顺序扫几十行就能凑够 10 条，走有序索引很便宜。
- 如果 `status = 1` 很稀有，按 `id` 顺序可能要扫几万行才凑够 10 条，反而不如先按 `status` 过滤、再 filesort。
- 最理想的索引是 `INDEX(status, id)`；InnoDB 的 `INDEX(status)` 也可能借主键后缀满足 `ORDER BY id`，但要看优化器和 `EXPLAIN`。

##### 4.1 先拆解三个动作

```text
WHERE status = 1   → 过滤，决定要读多少行
ORDER BY id        → 排序，决定能不能利用索引顺序
LIMIT 10           → 限制，决定能不能提前停止
```

如果没有 `LIMIT`，优化器通常不愿意为了排序去扫一个非覆盖索引；有了 `LIMIT 10`，它才会认真计算“按 `id` 顺序扫到 10 条”是否比“先过滤再排序”便宜。

源码里这个判断在 `test_if_cheaper_ordering()`：[sql/sql_select.cc:5233](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L5233)

```cpp
  /*
    Check whether there is an index compatible with the given order
    usage of which is cheaper than usage of the ref_key index (ref_key>=0)
    or a table scan.
    It may be the case if ORDER/GROUP BY is used with LIMIT.
  */
```

注释直接点明：**只有 `ORDER/GROUP BY + LIMIT` 时，才值得考虑用有序索引替代 filesort。**

##### 4.2 可能的执行计划

以 `id` 为主键，讨论几种索引情况。

**情况 A：`INDEX(status, id)` 或 `INDEX(status)` 能提供 id 顺序**

如果 `status` 是等值条件，InnoDB 二级索引 `(status, id)` 中 `status = 1` 的记录本身就是按 `id` 有序的。

即使只建了 `INDEX(status)`，InnoDB 二级索引叶子也会包含主键 `id`。优化器在 `test_if_order_by_key()` 里会尝试把主键当作后缀来满足 `ORDER BY`：[sql/sql_optimizer.cc:1873](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L1873)

```cpp
    if (key_part == key_part_end) {
      /*
        We are at the end of the key. Check if the engine has the primary
        key as a suffix to the secondary keys. If it has continue to check
        the primary key as a suffix.
      */
      if (!on_pk_suffix &&
          (table->file->ha_table_flags() & HA_PRIMARY_KEY_IN_READ_INDEX) &&
          table->s->primary_key != MAX_KEY && table->s->primary_key != idx) {
        on_pk_suffix = true;
        key_part = table->key_info[table->s->primary_key].key_part;
```

InnoDB 的 handler 标志里确实有 `HA_PRIMARY_KEY_IN_READ_INDEX`：[storage/innobase/handler/ha_innodb.cc:2981](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L2981)。

所以典型计划是：

```text
type=ref
key=status
Extra=Using where
```

没有 `Using filesort`。它按 `(status, id)` 顺序读，读到 10 条就停。

**情况 B：`INDEX(status)` 只用于过滤，不提供顺序**

如果优化器没有把主键后缀用于排序（例如 `use_index_extensions` 被关闭，或者索引/排序条件不匹配），就会变成：

```text
type=ref
key=status
Extra=Using where; Using filesort
```

先读出所有 `status = 1` 的行，再按 `id` 排序，最后取 10 条。

**情况 C：走主键顺序扫描**

如果 `status` 没有索引，或者优化器认为主键顺序扫描更便宜，可能选择：

```text
type=index
key=PRIMARY
Extra=Using where
```

它按主键 `id` 顺序扫描聚簇索引，过滤 `status = 1`，凑够 10 条就停。没有 filesort，但可能扫描很多行。

**情况 D：全表扫描 + filesort**

如果 `status = 1` 很稀有，或者 `status` 没有合适索引：

```text
type=ALL
key=NULL
Extra=Using where; Using filesort
```

先全表扫描过滤，再排序。

> `Using filesort` 不一定落盘，也可能是内存排序；关键是它表示“额外排序步骤”。

##### 4.3 优化器怎么算

**（1）什么时候触发“排序索引”搜索**

`test_if_skip_sort_order()` 里：[sql/sql_optimizer.cc:2484](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L2484)

```cpp
    // We try to find an ordering_index alternative over the chosen plan, if:
    // 1. "prefer_ordering_index" switch is on or
    // 2. Force index for order/group is specified or
    // 3. Optimizer has chosen to do table scan currently.
    if (thd->optimizer_switch_flag(OPTIMIZER_SWITCH_PREFER_ORDERING_INDEX) ||
        is_force_index || ref_key == -1)
      test_if_cheaper_ordering(
          thd, tab, &order, table, usable_keys, ref_key_hint, select_limit,
          &best_key, &best_key_direction, &select_limit, &best_key_parts,
          &saved_best_key_parts, &best_read_time);
```

`prefer_ordering_index` 默认开启：[sql/sys_vars.cc:228](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sys_vars.cc#L228)。

但注意：它只是**触发一次成本搜索**，不是强制使用排序索引。搜索后仍然可能认为 filesort 更便宜。

**（2）先看当前 ref 索引能不能直接提供顺序**

`test_if_skip_sort_order()` 会先用 `test_if_order_by_key()` 检查当前 ref/range 索引是否已经满足 `ORDER BY`：[sql/sql_optimizer.cc:2450](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L2450)

```cpp
    if (usable_keys.is_set(ref_key))
      order_direction =
          test_if_order_by_key(&order, table, ref_key, &used_key_parts, &dummy);
```

如果当前索引已经有序，就不需要 filesort，也不需要再找别的排序索引。

对 `INDEX(status)` 来说，`status = 1` 是常量条件，`test_if_order_by_key()` 会跳过常量 keypart，然后用主键后缀 `id` 满足 `ORDER BY id`。这就是为什么有些情况下 `INDEX(status)` 也能避免 filesort。

**（3）如果当前索引不能提供顺序，估算“按顺序扫多少行”**

`test_if_cheaper_ordering()` 的核心估算：

- `refkey_rows_estimate`：`status = 1` 大约有多少行
- `select_limit`：原始 `LIMIT 10`，再按 join fanout 调整
- 按顺序索引要扫多少行：`10 × 表总行数 / status=1 的行数`

源码：[sql/sql_select.cc:5278](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L5278)

```cpp
  if (ref_key >= 0 && cur_access_method == JT_REF) {
    if (table->quick_keys.is_set(ref_key))
      refkey_rows_estimate = static_cast<double>(table->quick_rows[ref_key]);
    else {
      const KEY *ref_keyinfo = table->key_info + ref_key;
      if (ref_keyinfo->has_records_per_key(tab->ref().key_parts - 1))
        refkey_rows_estimate =
            ref_keyinfo->records_per_key(tab->ref().key_parts - 1);
      else
        refkey_rows_estimate = 1.0;  // No index statistics
    }
    assert(refkey_rows_estimate >= 1.0);
  }
```

行数放大：[sql/sql_select.cc:5385](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L5385)

```cpp
        if (select_limit > refkey_rows_estimate)
          select_limit = table_records;
        else if (table_records >= refkey_rows_estimate)
          select_limit = (ha_rows)(select_limit * (double)table_records /
                                   refkey_rows_estimate);
```

也就是说：

```text
要扫的索引行数 ≈ LIMIT × 表总行数 / status=1 的行数
                = LIMIT / status=1 的选择性
```

**（4）算顺序索引的扫描成本**

[sql/sql_select.cc:5404](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L5404)

```cpp
        const Cost_estimate table_scan_time = table->file->table_scan_cost();
        const double index_scan_time =
            select_limit / rec_per_key *
            min<double>(table->file->page_read_cost(nr, rec_per_key),
                        table_scan_time.total_cost());
```

- `rec_per_key`：这个索引平均每个 key 值有多少行
- `page_read_cost(nr, rec_per_key)`：读一个 key 值对应页的成本
- `select_limit / rec_per_key`：大约要处理多少个 key 值/页组
- 最后和 `table_scan_cost` 取较小值，避免估算超过全表扫描

**（5）和当前方案比较**

[sql/sql_select.cc:5420](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L5420)

```cpp
        if (((cur_access_method == JT_ALL ||
              cur_access_method == JT_INDEX_SCAN) &&
             (is_covering || group || table->force_index_order)) ||
            index_scan_time < read_time) {
```

- 当前是 `ALL`/`index` 扫描，且排序索引是覆盖索引/分组/强制排序：可以直接切换
- 否则：只有 `index_scan_time < read_time` 才切换
- `SELECT *` 不是覆盖索引，所以必须“真的更便宜”才会切换

##### 4.4 数字例子

假设表有 **1,000,000 行**，`status = 1` 的比例是 `p`。

**场景一：`status = 1` 占 50%**

- 按 `status` 过滤要读 500,000 行，然后排序 → 很贵。
- 按 `(status, id)` 顺序读：`10 / 0.5 = 20` 行就能凑够 10 条。
- 优化器通常选有序索引，`EXPLAIN` 里没有 `Using filesort`。

```text
type=ref  key=status  Extra=Using where
```

**场景二：`status = 1` 只占 0.01%（100 行）**

- 按 `status` 过滤只读 100 行，排序也很快。
- 按 `(status, id)` 顺序读：`10 / 0.0001 = 100,000` 行才凑够 10 条 → 很贵。
- 优化器通常选 `status` 索引 + filesort。

```text
type=ref  key=status  Extra=Using where; Using filesort
```

或者直接全表扫描 + filesort：

```text
type=ALL  key=NULL  Extra=Using where; Using filesort
```

**粗略的交叉点**

只考虑行数、忽略排序 CPU：

```text
LIMIT / p = N × p
p = sqrt(LIMIT / N)
```

- `N = 1,000,000`、`LIMIT = 10`：`p ≈ 0.316%`
- `N = 10,000,000`、`LIMIT = 10`：`p ≈ 0.1%`

所以 `status = 1` 越常见，越适合“按 id 顺序扫”；越稀有，越适合“先过滤再排序”。实际还有排序 CPU、回表、缓存等因素，交叉点会偏移。

##### 4.5 LIMIT 与深分页

执行阶段由 `LimitOffsetIterator` 控制：[sql/iterators/composite_iterators.cc:164](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/iterators/composite_iterators.cc#L164)

```cpp
int LimitOffsetIterator::DoRead() {
  if (m_seen_rows >= m_limit) {
```

读到 `m_limit` 就返回 EOF，不再向子迭代器要行：[composite_iterators.cc:196](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/iterators/composite_iterators.cc#L196)

```cpp
    if (m_seen_rows >= m_limit) {
      // We really hit LIMIT (or hit LIMIT immediately after OFFSET finished),
      // so EOF.
      if (m_count_all_rows) {
        // Count rows until the end or error (ignore the error if any).
        while (m_source->Read() == 0) {
          ++*m_skipped_rows;
        }
      }
      return -1;
    }
```

所以 `LIMIT 10` 让有序索引可以“读 10 条就停”，这是它便宜的根本原因。

如果是深分页：

```sql
LIMIT 100000, 10
```

`LimitOffsetIterator` 会先丢弃 100,000 行：[composite_iterators.cc:178](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/iterators/composite_iterators.cc#L178)

```cpp
      for (ha_rows row_idx = 0; row_idx < m_offset; ++row_idx) {
        int err = m_source->Read();
```

有序索引要扫 100,010 条匹配行，成本大幅上升，优化器可能改用 filesort 或别的计划。

另外，`SQL_CALC_FOUND_ROWS` 会触发 `m_count_all_rows`，读完整个结果集才能统计总数，提前停止失效，排序索引也可能因此变贵。

##### 4.6 索引设计建议

**推荐：`INDEX(status, id)`**

```sql
ALTER TABLE t ADD INDEX idx_status_id (status, id);
```

这是这条 SQL 的“自然索引”：

- `status` 负责过滤
- `id` 负责顺序
- `LIMIT 10` 直接读到 10 条就停
- `EXPLAIN` 典型是 `type=ref, key=idx_status_id, Extra=Using where`，没有 `Using filesort`

**`INDEX(status)` 也可能够用，但要看优化器**

InnoDB 二级索引叶子包含主键，`test_if_order_by_key()` 会用主键后缀满足 `ORDER BY id`。默认 `use_index_extensions=ON`：[sql/sys_vars.cc:223](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sys_vars.cc#L223)，所以 `INDEX(status)` 有时也能避免 filesort。

但有两个前提：

1. 优化器确实把主键后缀识别为可排序的扩展键
2. `status` 的等值条件能把范围收敛到单个 key 值

如果 `EXPLAIN` 显示 `Using filesort`，说明这次没有走通，显式建 `INDEX(status, id)` 更稳。

**不推荐：`INDEX(id, status)`**

`id` 在前，`status` 在后：

- 不能高效过滤 `status = 1`
- 可能退化成全索引扫描，扫很多 `id` 才能凑够 10 条
- 除非你的查询主要是按 `id` 范围过滤，否则不适合这条 SQL

**关于 `SELECT *`**

- `INDEX(status, id)` 对 `SELECT *` 不是覆盖索引，10 条匹配还是要回表 10 次；但这 10 次回表很便宜。
- 如果改成 `SELECT id, status`，`INDEX(status, id)` 变成覆盖索引，连回表都省了。
- 不要为了这条 SQL 建一个包含所有列的巨型覆盖索引，除非读多写少且列确实固定。

**关于 `ORDER BY id DESC`**

`INDEX(status, id)` 可以反向扫描；`test_if_order_by_key()` 会返回方向，优化器可以选反向索引扫描，`LIMIT` 仍然能提前停止。

##### 4.7 怎么验证

**`EXPLAIN`**

```sql
EXPLAIN SELECT * FROM t WHERE status = 1 ORDER BY id LIMIT 10;
```

重点看：

- `type`：`ref` / `index` / `ALL`
- `key`：实际使用的索引
- `rows`：估算扫描行数（有 LIMIT 时可能被调整）
- `Extra`：
  - `Using where`：引擎返回后还要过滤
  - `Using filesort`：发生了额外排序
  - `Using index`：覆盖索引

`test_if_skip_sort_order()` 在选定索引扫描后会把 `rows_fetched` 设为 `select_limit`：[sql/sql_optimizer.cc:2762](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L2762)

```cpp
    if (tab->type() == JT_INDEX_SCAN &&
        select_limit < table->file->stats.records) {
      assert(select_limit > 0);
      tab->position()->rows_fetched = select_limit;
```

所以 `EXPLAIN` 的 `rows` 不一定是“要扫描的全部行数”，要结合 `type` 和 `Extra` 理解。

**`optimizer_trace`**

```sql
SET optimizer_trace = 'enabled=on';

SELECT * FROM t WHERE status = 1 ORDER BY id LIMIT 10;

SELECT * FROM information_schema.optimizer_trace\G
```

在 trace 里找 `test_if_cheaper_ordering`，会看到：

- `read_cost`
- `fanout`
- `refkey_rows_estimate`
- 每个候选索引的 `select_limit`、`index_scan_cost`、`rows`
- 最终 `selected_index`

这些字段对应源码 [sql/sql_select.cc:5294](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L5294) 和 [sql/sql_select.cc:5410](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L5410)。

**`EXPLAIN ANALYZE`**

```sql
EXPLAIN ANALYZE SELECT * FROM t WHERE status = 1 ORDER BY id LIMIT 10;
```

看实际读了多少行、花了多少时间，验证优化器的估算是否符合现实。

##### 4.8 一句话总结

这条 SQL 的优化器决策可以概括为：

```text
如果当前索引能提供 id 顺序：
    直接按索引顺序读，扫到 10 条就停 → 最优（INDEX(status,id) 或 INDEX(status) + 主键后缀）
否则：
    比较两种方案：
    A. 按 id 顺序扫约 LIMIT/selectivity 行
    B. 先按 status 过滤，再排序
    谁便宜选谁（test_if_cheaper_ordering）
```

所以：

- `status = 1` 很常见 → 倾向有序索引，`INDEX(status, id)` 最稳
- `status = 1` 很稀有 → 倾向 `status` 索引 + filesort，或全表扫描 + filesort
- `LIMIT 10` 是有序索引成立的前提；深分页 `LIMIT 100000, 10` 会让它变贵
- `EXPLAIN` 里有没有 `Using filesort`，是判断走没走有序索引的最直接信号

#### 5. Q1 流程图

> 读图顺序：图 1 端到端链路，图 2 优化器内部索引选择，图 3 `ORDER BY + LIMIT` 专项决策，图 4 火山模型一次 `Read()` 时序。
>
> 以下为 Mermaid 源码：支持 Mermaid 的 Markdown 查看器可直接渲染；不支持的查看器可贴到 Mermaid Live Editor。

##### 图 1：SQL 执行主链路

```mermaid
flowchart TD
    A["客户端发送 SQL"] --> B["dispatch_command()<br/>sql_parse.cc:1748"]
    B --> C["mysql_execute_command()<br/>sql_parse.cc:3031"]
    C --> D["Sql_cmd_dml::execute()<br/>sql_select.cc:685"]
    D --> E["execute_inner()<br/>sql_select.cc:1123"]
    E --> F["unit->optimize()"]
    F --> G["JOIN::optimize()<br/>sql_optimizer.cc:344"]
    G --> H["make_join_plan()<br/>join order + access path"]
    H --> I["索引选择 / 成本比较<br/>见图 2"]
    I --> J["unit->create_iterators()<br/>sql_select.cc:1136"]
    J --> K["CreateIteratorFromAccessPath()<br/>access_path.cc:696"]
    K --> L["RowIterator 树"]
    L --> M["unit->execute()<br/>sql_select.cc:1153"]
    M --> N["Query_expression::execute()<br/>sql_union.cc:1211"]
    N --> O["ExecuteIteratorQuery()<br/>root->Init()"]
    O --> P{"root->Read()"}
    P -- "0 有行" --> Q["send_data() 发给客户端"]
    Q --> P
    P -- "-1 EOF" --> R["send_eof()"]
    P -- "1 错误" --> S["返回错误"]
    P -. "向下拉取" .-> T["子迭代器 Read() 逐层下行"]
    T --> U["InnoDB row_search_mvcc()"]
    U -. "返回一行" .-> T
    T -. "逐层返回" .-> P
```

##### 图 2：优化器如何选索引

```mermaid
flowchart TD
    A["WHERE / JOIN 条件"] --> B{"索引可用?<br/>最左前缀 / 隐式转换 / 通配符 / 索引提示"}
    B -- "否" --> Z["ALL 全表扫描"]
    B -- "是" --> C["估算行数<br/>index dive / quick_rows / records_per_key"]
    C --> D["ref 成本<br/>find_cost_for_ref()<br/>sql_planner.cc:144"]
    C --> E["scan 成本<br/>calculate_scan_cost()<br/>sql_planner.cc:771"]
    D --> F{"ref 成本 < scan 成本?"}
    E --> F
    F -- "否" --> Z
    F -- "是" --> G["选择索引 ref / range"]
    G --> H{"ORDER BY / GROUP BY?"}
    Z --> H
    H -- "是" --> I["test_if_cheaper_ordering()<br/>有序索引 vs filesort<br/>sql_select.cc:5233"]
    H -- "否" --> J["生成 AccessPath"]
    I --> J
```

图 2 的 `ref 成本` 有三种分支：

- 覆盖索引：`index_scan_cost()`
- 聚簇主键：`read_cost()`
- 普通二级索引：`page_read_cost()`，并用 `worst_seeks` 封顶

##### 图 3：ORDER BY id + LIMIT 10 专项决策

```mermaid
flowchart TD
    A["SELECT * FROM t<br/>WHERE status=1<br/>ORDER BY id LIMIT 10"] --> B{"当前索引能提供 id 顺序?"}
    B -- "能" --> C["按索引顺序读<br/>无 Using filesort"]
    B -- "不能" --> D["test_if_cheaper_ordering()"]
    D --> E["估算 status 选择性 p<br/>要扫行数 ≈ LIMIT / p"]
    E --> F{"index_scan_time < read_time?"}
    F -- "是" --> G["选有序索引<br/>type=index / ref"]
    F -- "否" --> H["保留 ref/ALL + filesort<br/>Using filesort"]
    C --> I["LimitOffsetIterator<br/>读满 10 条就停"]
    G --> I
    H --> I
```

##### 图 4：火山模型一次 Read() 时序

```mermaid
sequenceDiagram
    participant L as LimitOffsetIterator
    participant F as Filter/Scan
    participant S as IndexRangeScan
    participant I as InnoDB
    L->>L: Init()
    loop 直到 LIMIT 10
        L->>F: Read()
        F->>S: Read()
        S->>I: row_search_mvcc()
        I-->>S: 一行记录
        S-->>F: 0
        F-->>L: 0
    end
    L->>L: Read() 返回 -1
```

注意：如果中间有 `SortIterator`，它会先读完所有输入再排序，属于阻塞算子；上图时序假设是流式 `Filter/Scan`。

#### 6. 面试总结

- **火山模型**：`Init()` 打开，`Read()` 拉一行，根节点循环驱动；`AccessPath` 树实例化为 `RowIterator` 树；行式、拉取式，不是向量化。
- **索引选择**：`可用性` → `基数估算` → `成本比较` → `规则修正`。
- **成本核心**：覆盖索引走 `index_scan_cost()`，聚簇主键走 `read_cost()`，普通二级索引走 `page_read_cost()`；全表扫描走 `table_scan_cost()`，再加 `row_evaluate_cost()` CPU 成本。
- **典型例子**：唯一等值 → `const/eq_ref`；低选择性非覆盖 → `ALL`；覆盖索引 → `index`；最左前缀/隐式转换/前导通配符 → 索引不可用；`ORDER BY LIMIT` → 可能为排序选索引。

---

## Q2. MVCC 怎么实现？ReadView 里有什么？RR 和 RC 的本质区别？RR 能完全防幻读吗？

### 结论

InnoDB 用“隐藏事务 ID + undo 版本链 + ReadView 可见性判断”实现快照读；RR 在事务第一次快照读时建视图并复用，RC 每条语句结束时关视图、下条语句重新建。

### 行上的隐藏列

聚簇索引记录有 `DB_TRX_ID`（最后修改它的事务 ID）和 `DB_ROLL_PTR`（指向 undo 的指针）。当前记录不可见时，就沿 `DB_ROLL_PTR` 找旧版本，入口是 `row_vers_build_for_consistent_read()`：

- 定义：[storage/innobase/row/row0vers.cc:1228](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0vers.cc#L1228)

```cpp
dberr_t row_vers_build_for_consistent_read(
    const rec_t *rec, mtr_t *mtr, dict_index_t *index, ulint **offsets,
    Read_view_interface *view, mem_heap_t **offset_heap, mem_heap_t *in_heap,
    rec_t **old_vers, const dtuple_t **vrow, lob::undo_vers_t *lob_undo) {
```

### ReadView 的关键字段

- `m_low_limit_id`：高水位，`>=` 它的 trx 一律不可见
- `m_up_limit_id`：低水位，`<` 它的 trx 一律可见
- `m_creator_trx_id`：创建者自己，自己的修改可见
- `m_ids`：创建视图时活跃的读写事务 ID 集合
- `m_low_limit_no`：purge 用的事务编号下限，和 `m_low_limit_id` 不是一回事

字段定义：[storage/innobase/include/read0types.h:247](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/read0types.h#L247)

可见性判断：[read0types.h:159](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/read0types.h#L159)

```cpp
  [[nodiscard]] bool changes_visible(trx_id_t id) const override {
    ut_ad(id > 0);

    if (id < m_up_limit_id || id == m_creator_trx_id) {
      return true;
    }
    if (id >= m_low_limit_id) {
      return false;
    }
    if (m_ids.empty()) {
      return true;
    }

    const ids_t::value_type *p = m_ids.data();

    return !std::binary_search(p, p + m_ids.size(), id);
  }
```

### 视图怎么建

`ReadView::prepare()`：[storage/innobase/read/read0read.cc:441](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/read/read0read.cc#L441)

```cpp
void ReadView::prepare(trx_id_t id) {
  ut_ad(trx_sys_mutex_own());

  m_creator_trx_id = id;

  m_low_limit_no = trx_get_serialisation_min_trx_no();

  m_low_limit_id = trx_sys_get_next_trx_id_or_no();

  ut_a(m_low_limit_no <= m_low_limit_id);

  if (!trx_sys->rw_trx_ids.empty()) {
    copy_trx_ids(trx_sys->rw_trx_ids);
  } else {
    m_ids.clear();
  }

  /* The first active transaction has the smallest id. */
  m_up_limit_id = !m_ids.empty() ? m_ids.front() : m_low_limit_id;

  ut_a(m_up_limit_id <= m_low_limit_id);

  m_closed.store(false);
}
```

### RR 与 RC 的差别

- RR：第一次一致性读时 `trx_assign_read_view()`：[storage/innobase/trx/trx0trx.cc:2360](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L2360)，之后整个事务复用这个视图。
- `row_search_mvcc()` 里只有在“语句开始 + 非锁定读”时才分配视图：[storage/innobase/row/row0sel.cc:4839](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4839)

```cpp
  } else if (prebuilt->select_lock_type == LOCK_NONE) {
    /* This is a consistent read */
    /* Assign a read view for the query */

    if (!srv_read_only_mode) {
      trx_assign_read_view(trx);
      DEBUG_SYNC_C("after_mvcc_assign_read_view");
```

- RC：语句结束时如果事务还活着，就 `view_close()`：[storage/innobase/handler/ha_innodb.cc:19229](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L19229)

```cpp
    } else if (trx->isolation_level <= TRX_ISO_READ_COMMITTED &&
               trx_sys->mvcc->is_view_open(trx->read_view)) {
      trx_sys->mvcc->view_close(trx->read_view, false);
    }
```

- trunk 还有个优化：autocommit 非锁定只读事务，如果期间没有新事务 ID，`view_open()` 可以直接复用已关闭的视图，不必重新分配：[storage/innobase/read/read0read.cc:592](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/read/read0read.cc#L592)。

### 当前读为什么不走 MVCC

`SELECT ... FOR UPDATE`、`UPDATE`、`DELETE` 的 `select_lock_type != LOCK_NONE`，不会分配 ReadView，直接读最新已提交版本并加锁。

### RR 能完全防幻读吗

不能简单这么说。

- 普通 `SELECT`（快照读）在同一个 ReadView 下确实看不到新提交的行。
- 但 `SELECT ... FOR UPDATE`、`UPDATE`、`DELETE` 是当前读，会看到最新已提交版本，并用 next-key lock 阻止区间插入。
- 所以“先快照读没看到，随后当前读又看到了”在 RR 下仍可能发生；这不是 bug，而是快照读和当前读的语义差异。RR 也不等于 Serializable，写偏斜仍可能。

### 追问准备

- 为什么 RC 在复制场景更常用（减少 gap lock 死锁）
- `START TRANSACTION WITH CONSISTENT SNAPSHOT` 的作用
- `m_low_limit_no` 如何限制 purge

### Q2 追问：MVCC 生命周期、可见性示例与 RR/RC 幻读边界

> 这部分补充 Q2 正文的源码细节：隐藏列、undo、ReadView 生命周期、版本链重建、RR/RC 时序与幻读边界。

#### 1. MVCC 的四个角色

MVCC 不是单一结构，而是四样东西配合：

| 角色 | 作用 |
|---|---|
| 隐藏列 `DB_TRX_ID` / `DB_ROLL_PTR` | 记录最后修改它的事务 ID，以及指向 undo 的指针 |
| undo log | 保存旧版本；insert undo 提交后可丢，update undo 要留给 MVCC 和 purge |
| ReadView | 定义“这个事务能看到哪些事务的修改” |
| 可见性函数 | `changes_visible()`，按 ReadView 判断某条记录的 `DB_TRX_ID` 是否可见 |

undo 记录由 `trx_undo_report_row_operation()` 写入：[storage/innobase/trx/trx0rec.cc:2116](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0rec.cc#L2116)

```cpp
/** Writes information to an undo log about an insert, update, or a delete
 marking of a clustered index record. This information is used in a rollback of
 the transaction and in consistent reads that must look to the history of this
 transaction.
 @return DB_SUCCESS or error code */
dberr_t trx_undo_report_row_operation(
```

记录上的事务 ID 读取：[storage/innobase/row/row0vers.cc:1247](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0vers.cc#L1247)

```cpp
  trx_id = row_get_rec_trx_id(rec, index, *offsets);
```

#### 2. ReadView 的生命周期

##### 2.1 `prepare()` 的五个字段

`ReadView::prepare()`：[storage/innobase/read/read0read.cc:441](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/read/read0read.cc#L441)

```cpp
void ReadView::prepare(trx_id_t id) {
  ut_ad(trx_sys_mutex_own());

  m_creator_trx_id = id;

  m_low_limit_no = trx_get_serialisation_min_trx_no();

  m_low_limit_id = trx_sys_get_next_trx_id_or_no();

  ut_a(m_low_limit_no <= m_low_limit_id);

  if (!trx_sys->rw_trx_ids.empty()) {
    copy_trx_ids(trx_sys->rw_trx_ids);
  } else {
    m_ids.clear();
  }

  /* The first active transaction has the smallest id. */
  m_up_limit_id = !m_ids.empty() ? m_ids.front() : m_low_limit_id;

  ut_a(m_up_limit_id <= m_low_limit_id);

  m_closed.store(false);
}
```

| 字段 | 来源 | 含义 |
|---|---|---|
| `m_low_limit_id` | `trx_sys_get_next_trx_id_or_no()` | 高水位；`>=` 它的 trx 一律不可见 |
| `m_up_limit_id` | `m_ids.front()` 或高水位 | 低水位；`<` 它的 trx 一律可见 |
| `m_creator_trx_id` | `trx->id` | 创建者自己；自己的修改可见 |
| `m_ids` | `trx_sys->rw_trx_ids` | 创建视图时活跃的读写事务 ID |
| `m_low_limit_no` | `trx_get_serialisation_min_trx_no()` | 事务编号下限，给 purge 用，不参与 `changes_visible()` |

注意：`m_low_limit_no` 和 `m_low_limit_id` 经常被混淆。前者是“事务编号”（commit order），后者是“事务 ID 高水位”（visibility）。

##### 2.2 RR：第一次快照读创建，事务内复用

RR 下，一致性读第一次需要视图时调用 `trx_assign_read_view()`：[storage/innobase/trx/trx0trx.cc:2360](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L2360)

```cpp
void trx_assign_read_view(trx_t *trx) {
  ut_ad(trx_can_be_handled_by_current_thread_or_is_hp_victim(trx));
  ut_ad(trx->state.load(std::memory_order_relaxed) == TRX_STATE_ACTIVE);

  if (srv_read_only_mode) {
    ut_ad(trx->read_view == nullptr);
    return;
  }

  if (!trx_sys->mvcc->is_view_open(trx->read_view)) {
    trx_sys->mvcc->view_open(trx->read_view, trx);
  }
}
```

`row_search_mvcc()` 里只有在“语句开始 + 非锁定读”时才分配视图：[storage/innobase/row/row0sel.cc:4839](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4839)

```cpp
  } else if (prebuilt->select_lock_type == LOCK_NONE) {
    /* This is a consistent read */
    /* Assign a read view for the query */

    if (!srv_read_only_mode) {
      trx_assign_read_view(trx);
      DEBUG_SYNC_C("after_mvcc_assign_read_view");
```

RR 事务期间，同一个 `trx->read_view` 被复用；事务结束或连接断开时关闭：

- 只读/AC-NL-RO 事务提交时关闭：[storage/innobase/trx/trx0trx.cc:2025](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L2025)
- 只读事务提交时关闭：[trx0trx.cc:2048](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L2048)
- 连接断开时关闭：[trx0trx.cc:697](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L697)

```cpp
    if (trx->read_view != nullptr) {
      trx_sys->mvcc->view_close(trx->read_view, false);
    }
```

##### 2.3 RC：每条语句结束关闭，下条语句重建

RC 下，语句结束时如果事务还活着，就关闭视图：[storage/innobase/handler/ha_innodb.cc:19229](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L19229)

```cpp
    } else if (trx->isolation_level <= TRX_ISO_READ_COMMITTED &&
               trx_sys->mvcc->is_view_open(trx->read_view)) {
      trx_sys->mvcc->view_close(trx->read_view, false);
    }
```

`view_close()` 只是把视图标记为关闭，并放回 free list：[storage/innobase/read/read0read.cc:777](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/read/read0read.cc#L777)

```cpp
void MVCC::view_close(ReadView *&view, bool own_mutex) {
  /* Note: this can be called for a read view that was already closed. */
  if (!view->m_closed.load()) {
    view->m_closed.store(true);
  }
```

所以 RC 是“语句级快照”：同一条语句内一致，跨语句可能看到不同版本。

##### 2.4 `START TRANSACTION WITH CONSISTENT SNAPSHOT`

这个语法让 RR 事务在**事务开始**就创建 ReadView，而不是等第一次 SELECT。入口是 `innobase_start_trx_and_assign_read_view()`：[storage/innobase/handler/ha_innodb.cc:5949](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L5949)

```cpp
  if (trx->isolation_level == TRX_ISO_REPEATABLE_READ) {
    trx_assign_read_view(trx);
  } else {
    push_warning_printf(thd, Sql_condition::SL_WARNING, HA_ERR_UNSUPPORTED,
                        "InnoDB: WITH CONSISTENT SNAPSHOT"
                        " was ignored because this phrase"
                        " can only be used with"
                        " REPEATABLE READ isolation level.");
  }
```

它只在 RR 下生效；RC 下会告警并忽略。

##### 2.5 只读事务可能没有 trx id

`m_creator_trx_id` 的注释说得很清楚：[storage/innobase/include/read0types.h:254](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/read0types.h#L254)

```cpp
  /** If the view is open, then this is a trx->id of the transaction which has
  created this view, used to let this view see the changes of this transaction.
  Note that a transaction might have no trx->id assigned in which case this
  will be 0. A transaction may also get trx->id assigned after it has already
  created a read view, in which case it should call set_view_creator_trx_id to
  update this field.
  It is 0 for read views cloned by clone_oldest_view.
  Otherwise its value doesn't matter. */
  trx_id_t m_creator_trx_id;
```

如果事务后来从只读变成读写，分配了 trx id，会调用 `set_view_creator_trx_id()` 更新视图：[storage/innobase/trx/trx0trx.cc:3462](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L3462)

```cpp
  trx->id = trx_sys_allocate_trx_id();

  trx_sys->rw_trx_ids.push_back(trx->id);

  /* So that we can see our own changes. */
  if (trx_sys->mvcc->is_view_open(trx->read_view)) {
    trx_sys->mvcc->set_view_creator_trx_id(trx->read_view, trx->id);
  }
```

##### 2.6 autocommit 非锁定只读的视图复用

`MVCC::view_open()` 对 autocommit 非锁定只读事务有一个优化：[storage/innobase/read/read0read.cc:592](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/read/read0read.cc#L592)

```cpp
    if (trx_is_autocommit_non_locking(trx) && view->empty()) {
      view->m_closed.store(false);
      DEBUG_SYNC_C("after_setting_m_closed_false");
      if (view->m_low_limit_id == trx_sys_get_next_trx_id_or_no()) {
        return;
      } else {
        view->m_closed.store(true);
      }
    }
```

如果上次关闭后没有新的读写事务 ID，这个视图和新建视图等价，可以直接复用，省掉一次分配和 `prepare()`。

#### 3. 可见性判断示例

假设：

- T1 创建 ReadView
- T2 在视图创建时活跃
- T3 在视图创建后才开始
- T0 在视图创建前已提交

那么：

```text
m_ids            = [T2]
m_up_limit_id    = T2
m_low_limit_id   = T3
m_creator_trx_id = T1
```

可见性判断：[storage/innobase/include/read0types.h:159](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/read0types.h#L159)

```cpp
  [[nodiscard]] bool changes_visible(trx_id_t id) const override {
    ut_ad(id > 0);

    if (id < m_up_limit_id || id == m_creator_trx_id) {
      return true;
    }
    if (id >= m_low_limit_id) {
      return false;
    }
    if (m_ids.empty()) {
      return true;
    }

    const ids_t::value_type *p = m_ids.data();

    return !std::binary_search(p, p + m_ids.size(), id);
  }
```

| 记录的 `DB_TRX_ID` | 判断 | 结果 |
|---|---|---|
| `T0` | `T0 < m_up_limit_id` | 可见 |
| `T1` | `== m_creator_trx_id` | 可见（自己的修改） |
| `T2` | 不小于低水位、小于高水位，且在 `m_ids` 中 | 不可见 |
| `T3` | `>= m_low_limit_id` | 不可见 |

如果 `m_ids` 为空，说明创建视图时没有活跃读写事务，低水位到高水位之间的记录都可见。

#### 4. 版本链重建示例

当前记录不可见时，沿 `DB_ROLL_PTR` 找旧版本，入口是 `row_vers_build_for_consistent_read()`：[storage/innobase/row/row0vers.cc:1228](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0vers.cc#L1228)

```cpp
dberr_t row_vers_build_for_consistent_read(
    const rec_t *rec, mtr_t *mtr, dict_index_t *index, ulint **offsets,
    Read_view_interface *view, mem_heap_t **offset_heap, mem_heap_t *in_heap,
    rec_t **old_vers, const dtuple_t **vrow, lob::undo_vers_t *lob_undo) {
```

核心循环：[row0vers.cc:1272](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0vers.cc#L1272)

```cpp
    bool purge_sees =
        trx_undo_prev_version_build(rec, mtr, version, index, *offsets, heap,
                                    &prev_version, nullptr, vrow, 0, lob_undo);

    err = (purge_sees) ? DB_SUCCESS : DB_MISSING_HISTORY;

    if (prev_heap != nullptr) {
      mem_heap_free(prev_heap);
    }

    if (prev_version == nullptr) {
      /* It was a freshly inserted version */
      *old_vers = nullptr;
      ut_ad(!vrow || !(*vrow));
      break;
    }
```

如果上一版本可见，就拷贝并返回：[row0vers.cc:1296](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0vers.cc#L1296)

```cpp
    trx_id = row_get_rec_trx_id(prev_version, index, *offsets);
    trx_sys_check_id_sanity(trx_id, index->table->name);
    if (view->changes_visible(trx_id)) {
      /* The view already sees this version: we can copy
      it to in_heap and return */

      buf =
          static_cast<byte *>(mem_heap_alloc(in_heap, rec_offs_size(*offsets)));

      *old_vers = rec_copy(buf, prev_version, *offsets);
      rec_offs_make_valid(*old_vers, index, *offsets);

      if (vrow && *vrow) {
        *vrow = dtuple_copy(*vrow, in_heap);
        dtuple_dup_v_fld(*vrow, in_heap);
      }
      break;
    }

    version = prev_version;
```

三种情况：

1. **记录是视图创建后新插入的**：`prev_version == nullptr`，没有旧版本，返回 `old_vers = nullptr`，上层跳过这条记录。
2. **记录被更新过**：沿 `DB_ROLL_PTR` 找到旧版本；如果旧版本的 `DB_TRX_ID` 对视图可见，返回该版本。
3. **旧版本仍不可见**：继续沿 undo 链回溯，直到找到可见版本，或者确认记录是插入。

补充：insert undo 在事务提交后可以清理；update undo 需要保留给 MVCC 和 purge。`trx_undo_report_row_operation()` 的注释明确说它同时服务于回滚和一致性读：[trx0rec.cc:2111](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0rec.cc#L2111)。

#### 5. RR 与 RC 对照

| 场景 | RR | RC |
|---|---|---|
| 普通 `SELECT` 快照 | 事务第一次读时建视图，事务内复用 | 每条语句建视图，语句结束关闭 |
| 同一事务两次 `SELECT` | 同一个快照 | 可能不同快照 |
| `SELECT ... FOR UPDATE/SHARE` | 当前读，不建视图 | 当前读，不建视图 |
| `UPDATE/DELETE` | 当前读，不建视图 | 当前读，不建视图 |
| gap lock | 普通当前读使用 next-key | 普通当前读基本不用 gap lock |
| 半一致读 | 不允许 | 允许（`allow_semi_consistent()`） |
| 幻读/不可重复读 | 快照读不幻读；当前读可能看到新行 | 可能不可重复读/幻读 |
| 典型用途 | 事务级一致性 | 减少锁冲突，复制场景常用 |

普通 SELECT 与当前读：

| 操作 | 读类型 | ReadView | 锁 |
|---|---|---|---|
| `SELECT` | 快照读 | 是 | 否 |
| `SELECT ... FOR UPDATE/SHARE` | 当前读 | 否 | 是 |
| `UPDATE/DELETE` | 当前读 | 否 | 是 |
| `INSERT` | 当前读 | 否 | 唯一性/gap 检查 |

RC 的半一致读：UPDATE 遇到不匹配的行，可以读最新提交版本并释放锁，减少冲突。源码里 `use_semi_consistent` 的判断和 `SELECT_SKIP_LOCKED`：[storage/innobase/row/row0sel.cc:5254](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L5254)

```cpp
    const bool use_semi_consistent =
        prebuilt->row_read_type == ROW_READ_TRY_SEMI_CONSISTENT &&
        !unique_search && index == clust_index && !trx_is_high_priority(trx);
    err = sel_set_rec_lock(
        pcur, rec, index, offsets,
        use_semi_consistent ? SELECT_SKIP_LOCKED : prebuilt->select_mode,
        prebuilt->select_lock_type, lock_type, thr, &mtr);
```

`allow_semi_consistent()` 直接复用 `skip_gap_locks()`：[storage/innobase/include/trx0trx.h:1133](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/trx0trx.h#L1133)

```cpp
  bool allow_semi_consistent() const { return (skip_gap_locks()); }
```

#### 6. 幻读边界

**RR 快照读不幻读，但当前读可能看到新行。**

经典例子：

```sql
-- T1
BEGIN;
SELECT * FROM t WHERE id = 1;  -- 空，快照 V1

-- T2
INSERT INTO t(id) VALUES (1);
COMMIT;

-- T1
UPDATE t SET status = 2 WHERE id = 1;  -- 当前读，看到 T2 插入的行并更新
SELECT * FROM t WHERE id = 1;          -- 看到自己更新的行
```

解释：

- 第一次 `SELECT` 是快照读，使用 V1，看不到 T2 的插入。
- `UPDATE` 是当前读，不建 ReadView，直接读最新已提交版本，所以能看到 T2 插入的行。
- 第二次 `SELECT` 看到的是 T1 自己修改后的行；`m_creator_trx_id` 让自己的修改可见。
- 这不是“快照读幻读”，而是快照读和当前读的语义差异。RR 不等于 Serializable。

**写偏斜（write skew）**：

```sql
-- T1 和 T2 都先快照读
SELECT SUM(balance) FROM accounts WHERE type = 'x';  -- 都看到 100
-- 然后各自更新不同行
T1: UPDATE accounts SET balance = balance - 100 WHERE id = 1;
T2: UPDATE accounts SET balance = balance - 100 WHERE id = 2;
-- 两个事务都提交，总和可能变成 -100
```

RR 的快照读允许这种“读同一组、写不同行”的并发，不能防止写偏斜。要防止，需要：

- `SERIALIZABLE`（InnoDB 会把普通 SELECT 转成加锁读，使用 next-key lock）
- 或显式 `SELECT ... FOR UPDATE` / `LOCK IN SHARE MODE`
- 或应用层锁/版本号

**next-key lock 只作用于当前读**：快照读不加锁，所以不会阻止其他事务插入；当前读的 range 扫描才会用 next-key lock 锁住区间。

#### 7. 长事务与 purge

`ReadView` 的 `m_low_limit_no` 是 purge 能清理 undo 的下限之一。purge 会克隆最老视图：[storage/innobase/trx/trx0purge.cc:261](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L261)

```cpp
  trx_sys->mvcc->clone_oldest_view(purge_sys->view);
```

然后取视图的 `get_lowest_needed_trx_no()` 和 GTID persistor 的最老事务号，较小者作为 `m_lowest_needed_trx_no`。

长事务（尤其是 RR 只读事务）会一直持有老视图：

- purge 不能清理这之后的 undo
- history list length 持续增长
- undo 表空间膨胀，二级索引 delete-mark 记录无法物理删除
- 严重时 `innodb_max_purge_lag` 会延迟 DML

这部分的详细机制见 Q10。

#### 8. 面试追问

- 为什么 RC 不能完全避免幻读？因为每条语句新快照，且普通当前读基本不取 gap lock。
- 为什么 RR 默认？事务级一致性更好，且历史兼容；但 RR 不是 Serializable，写偏斜仍可能。
- `m_low_limit_id` 和 `m_low_limit_no` 有什么区别？前者是事务 ID 高水位，后者是事务编号下限（purge 用）。
- 只读事务有没有 trx id？可能没有；`m_creator_trx_id` 可以为 0，后续写操作会 `set_view_creator_trx_id()`。
- insert undo 和 update undo 的区别？insert undo 提交后可清理；update undo 要保留给 MVCC 和 purge。
- `innodb_locks_unsafe_for_binlog` 还存在吗？已移除；RC 的 gap lock 行为由隔离级别和 `skip_gap_locks()` 决定。
- `START TRANSACTION WITH CONSISTENT SNAPSHOT` 在 RC 下有效吗？无效，会告警并忽略，只有 RR 生效。

#### 9. Q2 流程图

> 读图顺序：图 1 ReadView 生命周期，图 2 可见性判断，图 3 版本链重建，图 4 RR/RC 时序对比。

##### 图 1：ReadView 生命周期

```mermaid
flowchart TD
    A["事务开始"] --> B{"隔离级别 / 读类型"}
    B -- "RR 普通 SELECT" --> C["首次一致性读<br/>trx_assign_read_view()"]
    C --> D["MVCC::view_open()<br/>ReadView::prepare()"]
    D --> E["事务内复用 read_view"]
    E --> F["事务结束 / 断开<br/>view_close()"]
    B -- "RC 普通 SELECT" --> G["每条语句首次读<br/>view_open()"]
    G --> H["语句结束<br/>view_close()"]
    H --> G
    B -- "当前读<br/>FOR UPDATE / UPDATE / DELETE" --> I["不建 ReadView<br/>读最新已提交版本 + 锁"]
    B -- "WITH CONSISTENT SNAPSHOT" --> J["事务开始立即 assign view<br/>仅 RR 生效"]
    J --> E
```

##### 图 2：可见性判断

```mermaid
flowchart TD
    A["读取记录 DB_TRX_ID = id"] --> B{"id == m_creator_trx_id?"}
    B -- "是" --> V["可见"]
    B -- "否" --> C{"id < m_up_limit_id?"}
    C -- "是" --> V
    C -- "否" --> D{"id >= m_low_limit_id?"}
    D -- "是" --> N["不可见"]
    D -- "否" --> E{"id 在 m_ids 中?"}
    E -- "是" --> N
    E -- "否" --> V
```

##### 图 3：版本链重建

```mermaid
flowchart TD
    A["当前记录不可见"] --> B["取 DB_ROLL_PTR"]
    B --> C["trx_undo_prev_version_build()<br/>构造上一版本"]
    C --> D{"prev_version == nullptr?"}
    D -- "是" --> E["记录是视图之后新插入<br/>不可见"]
    D -- "否" --> F{"view->changes_visible(prev_trx_id)?"}
    F -- "是" --> G["返回该版本"]
    F -- "否" --> H["继续沿 roll_ptr 回溯"]
    H --> C
```

##### 图 4：RR / RC 时序对比

```mermaid
sequenceDiagram
    participant RR as T1 RR
    participant RC as T1 RC
    participant T2
    participant DB as InnoDB
    RR->>DB: BEGIN；SELECT -> 建 V1
    RC->>DB: BEGIN；SELECT -> 建 V1
    T2->>DB: UPDATE；COMMIT
    RR->>DB: SELECT -> 复用 V1 -> 旧值
    RC->>DB: SELECT -> 新语句建 V2 -> 新值
    Note over RR,DB: 当前读（FOR UPDATE/UPDATE）不建 ReadView，直接读最新提交版本并加锁
```

#### 10. 通俗版：一张合影 + 一本历史账本

> 这部分用更直白的方式重讲 MVCC 生命周期与 RR/RC，适合面试前快速回顾。

##### 三个比喻

1. **数据行 = 一张会不断修改的纸**
   - 纸背面写着：`最后是谁改的`（`DB_TRX_ID`）
   - 还写着：`上一版在哪里`（`DB_ROLL_PTR`）

2. **undo log = 历史账本**
   - 每次修改，旧版本不直接删，而是存进历史账本。
   - 顺着“上一版在哪里”的指针，可以一页页往前翻。

3. **ReadView = 一张合影 + 一份名单**
   - 它不复制整张表的数据，只记录：
     - 拍照这一刻，**谁还在写**（`m_ids`）
     - 最早还在写的人是谁（`m_up_limit_id`）
     - 拍照之后再来的人从哪个 ID 开始（`m_low_limit_id`）
     - 我自己是谁（`m_creator_trx_id`）

##### 合影怎么判断“谁能看见”

假设 T1 拍了张合影：

- **拍照前已经提交的人**：他的修改可见。
- **拍照时还在写的人**：不可见，哪怕他拍完照后马上提交了。
- **拍照后才来的人**：不可见。
- **我自己**：可见，自己改的东西自己当然能看到。

如果当前这行不可见，数据库就顺着 `DB_ROLL_PTR` 翻历史账本，直到翻到“合影前已经提交”的那个版本。

所以 MVCC 的读，本质是：

> 拿合影名单，去历史账本里挑一个“你当时应该看到”的版本。

##### MVCC 的生命周期（故事版）

**第 1 步：事务开始**

- **RR**：先不拍照，第一次普通 `SELECT` 才拍。
- **RC**：每条语句第一次读时拍一张。
- `START TRANSACTION WITH CONSISTENT SNAPSHOT`：`BEGIN` 的时候立刻拍，不等第一次 `SELECT`（仅 RR 有效）。

**第 2 步：普通 SELECT**

- 拿合影判断：这行最后是谁改的？
- 如果是“合影前已提交的人” → 直接返回。
- 如果是“合影时还在写的人”或“拍照后才来的人” → 当前版本不可见，翻历史账本找旧版本。

**第 3 步：自己修改数据**

- 生成新版本，旧版本进 undo。
- 自己看自己永远可见。
- 如果事务一开始是只读、后来才写，数据库会把“我自己是谁”补进合影名单里。

**第 4 步：事务结束**

- **RR**：合影一直用到事务结束，然后扔掉。
- **RC**：每条语句结束就把合影扔掉，下一条语句重新拍。
- 连接断开时也会扔掉。

**第 5 步：历史账本清理（purge）**

- 历史版本不是永久保留。
- 只有“没有任何合影还需要它”时，旧版本才能被 purge 清理。
- **长事务 = 一直攥着一张老合影**，历史账本清不掉，于是 undo 越来越大、history list length 越来越高。

##### RR 和 RC 的区别

| | RR（可重复读） | RC（读已提交） |
|---|---|---|
| 拍照频率 | 事务第一次读拍一张，用到底 | 每条语句拍一张 |
| 同一事务两次 SELECT | 结果一样 | 可能不一样 |
| 别人中途提交 | 看不到 | 下一条语句能看到 |
| gap lock | 普通当前读会用，死锁概率高 | 基本不用，死锁少 |
| 适合场景 | 需要事务级一致性 | 高并发、复制场景常用 |

时间线例子：

```text
RR：
T1: BEGIN ── 拍合影V1 ── SELECT 看到旧值 ── 再 SELECT 还是旧值 ── COMMIT
T2:              UPDATE + COMMIT（T1 看不见）

RC：
T1: BEGIN ── SELECT 拍V1 看到旧值 ── 语句结束扔V1
              ── 再 SELECT 拍V2 看到新值 ── COMMIT
T2:              UPDATE + COMMIT（T1 下一条语句能看见）
```

一句话：

- **RR = 一张合影用到底。**
- **RC = 每句话重新拍一张。**

##### 快照读和当前读

这是最容易混的地方：

- **快照读**：普通 `SELECT`，看合影。
- **当前读**：`SELECT ... FOR UPDATE`、`UPDATE`、`DELETE`，不看合影，直接看现场，并且加锁。

所以 RR 下会出现这种情况：

```sql
-- T1
SELECT * FROM t WHERE id = 1;  -- 合影里没有，返回空
-- T2 插入 id=1 并提交
UPDATE t SET status = 2 WHERE id = 1;  -- 当前读，看到 T2 插入的行
SELECT * FROM t WHERE id = 1;          -- 看到自己刚改的行
```

这不是“合影失效”，而是：

> **合影只约束普通读；加锁读看的是现场。**

所以：

- RR 的快照读：同一事务里普通 `SELECT` 结果稳定，不会幻读。
- RR 的当前读：能看到最新已提交数据，并用 next-key lock 阻止区间插入。
- RR 不是 Serializable：写偏斜仍然可能发生。

##### 一句话总结

- **MVCC = 每行有历史账本 + 每个事务有合影名单。**
- **读的时候，按合影名单去历史账本里挑版本。**
- **RR = 一张合影用到底；RC = 每条语句重新拍。**
- **合影只影响普通读；加锁读看现场。**
- **长事务一直攥着老合影，purge 就清不掉历史。**

---

## Q3. InnoDB 的 Next-Key Lock 加锁规则？为什么唯一索引等值查询可以只加记录锁？RC 下有什么不同？

### 结论

Next-Key Lock = 记录锁 + 间隙锁；唯一索引等值命中且记录未删除时，能唯一确定一行，所以不需要锁间隙；RC 下普通加锁读基本退化为记录锁。

### 唯一搜索的判定

`unique_search` 的定义在 [storage/innobase/row/row0sel.cc:4625](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4625)，条件是搜索元组覆盖所有唯一列且不含 NULL：

```cpp
      dtuple_get_n_fields(search_tuple) == dict_index_get_n_unique(index) &&
      (index->is_clustered() || !dtuple_contains_null(search_tuple))) {
    /* Note above that a UNIQUE secondary index can contain many
    rows with the same key value if one of the columns is the SQL
    null. A clustered index under MySQL can never contain null
    columns because we demand that all the columns in primary key
    are non-null. */

    unique_search = true;
```

### 唯一命中时为什么不需要 gap lock

唯一命中且未删除，就认为“间隙不可能落在范围内”：[row0sel.cc:4326](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4326)

```cpp
  if (!set_also_gap_locks || trx->skip_gap_locks() ||
      (unique_search && !rec_get_deleted_flag(rec, comp)) ||
      dict_index_is_spatial(index) ||
      (index == clust_index && mode == PAGE_CUR_GE && direction == 0 &&
       dtuple_get_n_fields_cmp(search_tuple) ==
           dict_index_get_n_unique(index) &&
       0 == cmp_dtuple_rec(search_tuple, rec, index, offsets))) {
    row_to_range_relation.gap_can_intersect_range = false;
    return (row_to_range_relation);
  }
```

真正加锁时，唯一条件定位到聚簇记录使用 `LOCK_REC_NOT_GAP`：[row0sel.cc:3286](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L3286)

```cpp
  if (prebuilt->select_lock_type != LOCK_NONE) {
    /* Try to place a lock on the index record; we are searching
    the clust rec with a unique condition, hence
    we set a LOCK_REC_NOT_GAP type lock */

    err = lock_clust_rec_read_check_and_lock(
        lock_duration_t::REGULAR, prebuilt->clust_pcur->get_block(), clust_rec,
        clust_index, *offsets, prebuilt->select_mode,
        static_cast<lock_mode>(prebuilt->select_lock_type), LOCK_REC_NOT_GAP,
        thr);
```

### RR 下的加锁规则

| 场景 | 加锁 |
|---|---|
| 唯一索引等值，记录存在且未删除 | 记录锁 |
| 唯一索引等值，记录不存在 | gap lock（锁住插入位置） |
| 非唯一二级索引等值 | 匹配记录 next-key + 下一条不匹配记录的 gap lock |
| 范围查询 | 扫描范围内的 next-key |
| 无索引的 UPDATE/DELETE | 全表扫描，锁所有记录 + supremum gap |

补充：唯一索引范围查询 `WHERE id >= 100`，如果 100 这条记录存在，起点前的 gap 不需要锁，因为不可能有更小的值插入到范围内；源码里 `PAGE_CUR_GE` + 唯一索引 + 元组完全相等时会把 `gap_can_intersect_range` 置 false，见上面的条件分支。

### RC 下有什么不同

`trx->skip_gap_locks()` 在 RC/READ UNCOMMITTED 返回 true：[storage/innobase/include/trx0trx.h:1120](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/trx0trx.h#L1120)

```cpp
  bool skip_gap_locks() const {
    switch (isolation_level) {
      case READ_UNCOMMITTED:
      case READ_COMMITTED:
        return (true);
      case REPEATABLE_READ:
      case SERIALIZABLE:
        return (false);
    }
    ut_d(ut_error);
    ut_o(return (false));
  }
```

`row_search_mvcc()` 里 RC 会把 `set_also_gap_locks` 置 false：[row0sel.cc:4791](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4791)

```cpp
  if (prebuilt->table->skip_gap_locks() ||
      (trx->skip_gap_locks() && prebuilt->select_lock_type != LOCK_NONE &&
       trx->mysql_thd != nullptr && thd_is_query_block(trx->mysql_thd))) {
    /* It is a plain locking SELECT and the isolation
    level is low: do not lock gaps */

    /* Reads on DD tables dont require gap-locks as serializability
    between different DDL statements is achieved using
    metadata locks */
    set_also_gap_locks = false;
  }
```

加锁类型退化为 `LOCK_REC_NOT_GAP`：[row0sel.cc:870](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L870)

```cpp
    lock_type = trx->skip_gap_locks() ? LOCK_REC_NOT_GAP : LOCK_ORDINARY;
```

RC 下普通加锁读不再用 gap lock；gap lock 只保留在外键检查、唯一性检查等内部路径。RC 还允许半一致读（semi-consistent read）：`allow_semi_consistent()` 直接复用 `skip_gap_locks()`：[trx0trx.h:1133](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/trx0trx.h#L1133)

```cpp
  bool allow_semi_consistent() const { return (skip_gap_locks()); }
```

### 追问准备

- gap lock 之间是兼容的，gap lock 和插入意向锁冲突
- next-key lock 是死锁高发区
- `SELECT ... FOR UPDATE` 与 `UPDATE` 的加锁差异
- 为什么无索引更新会锁全表

### Q3 追问：行锁加锁规则、唯一索引退化与范围扫描

> 这四条规则都来自 `row_search_mvcc()` 的锁类型决策。下面逐条对应源码，并补充边界条件。

#### 1. 先把三句话说得更准确

**“行锁都是加在索引上的”**：正确。InnoDB 没有独立的“行锁表”，行锁是索引记录锁。没有索引时，锁的是聚簇索引记录，也就是全表扫描锁所有行。

**“最终都会落在聚簇索引”**：这是简化说法。更准确地说：

- 如果搜索用的是聚簇索引，直接锁聚簇索引记录。
- 如果搜索用的是二级索引，先锁二级索引记录；非覆盖的锁定读通常还要回表锁对应的聚簇索引记录。
- 覆盖索引的锁定读可能只锁二级索引记录，因为不需要回表。

`sel_set_rec_lock()` 就是按索引类型分流：[storage/innobase/row/row0sel.cc:1164](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L1164)

```cpp
  if (index->is_clustered()) {
    err = lock_clust_rec_read_check_and_lock(
        lock_duration_t::REGULAR, block, rec, index, offsets, sel_mode,
        static_cast<lock_mode>(mode), type, thr);
  } else {
```

```cpp
      err = lock_sec_rec_read_check_and_lock(
          lock_duration_t::REGULAR, block, rec, index, offsets, sel_mode,
          static_cast<lock_mode>(mode), type, thr);
```

**“行加锁过程是一条一条记录加的”**：正确。`row_search_mvcc()` 在扫描循环里每访问一条记录，就调用一次 `sel_set_rec_lock()`。gap lock 也不是“锁一个范围对象”，而是挂在某条索引记录上的 gap 标记。

#### 2. 源码总决策：row_search_mvcc 怎么选锁

真正决定锁类型的是这段：[row0sel.cc:5232](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L5232)

```cpp
  if (prebuilt->select_lock_type != LOCK_NONE) {
    auto row_to_range_relation = row_compare_row_to_range(
        set_also_gap_locks, trx, unique_search, index, clust_index, rec, comp,
        mode, direction, search_tuple, offsets, moves_up, prebuilt);

    ulint lock_type;
    if (row_to_range_relation.row_can_be_in_range) {
      if (row_to_range_relation.gap_can_intersect_range) {
        lock_type = LOCK_ORDINARY;
      } else {
        lock_type = LOCK_REC_NOT_GAP;
      }
    } else {
      if (row_to_range_relation.gap_can_intersect_range) {
        lock_type = LOCK_GAP;
      } else {
        err = DB_RECORD_NOT_FOUND;
        goto normal_return;
      }
    }
```

翻成大白话：

| 情况 | 锁类型 |
|---|---|
| 记录在范围内，且 gap 可能影响范围 | `LOCK_ORDINARY`（next-key） |
| 记录在范围内，但 gap 不可能影响范围 | `LOCK_REC_NOT_GAP`（记录锁） |
| 记录不在范围内，但 gap 可能影响范围 | `LOCK_GAP`（间隙锁） |
| 记录不在范围内，gap 也不影响范围 | 不加锁，直接结束 |

这三条原则和两个优化，都是在这个决策树里体现的。

#### 3. 原则一：基本单位是 next-key lock

RR 下，普通加锁读（`SELECT ... FOR UPDATE`、`UPDATE`、`DELETE`）默认使用 `LOCK_ORDINARY`：

- `LOCK_ORDINARY` = next-key lock = 记录锁 + 记录前面的 gap lock
- 它锁住“这条记录本身 + 它前面的间隙”

例如：

```sql
-- c 上有非唯一索引
SELECT * FROM t WHERE c = 5 FOR UPDATE;
```

在 RR 下，匹配的 `c = 5` 记录会加 next-key lock，锁住：

```text
(前一条记录, 5]
```

如果有多条 `c = 5`，每条匹配记录都会加 next-key lock，间隙会被逐条覆盖。

源码里 RC 才会把 `LOCK_ORDINARY` 退化：[row0sel.cc:870](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L870)

```cpp
    lock_type = trx->skip_gap_locks() ? LOCK_REC_NOT_GAP : LOCK_ORDINARY;
```

`skip_gap_locks()` 在 RC/READ UNCOMMITTED 返回 true：[trx0trx.h:1120](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/trx0trx.h#L1120)。所以：

- RR：默认 next-key
- RC：普通加锁读基本退化为记录锁

#### 4. 原则二：查找过程中访问到的对象才会加锁

InnoDB 不会“预判要锁哪些行”，它是边扫描边加锁：

- 索引扫描访问到哪条记录，就给哪条记录加锁
- 没访问到的记录，不会凭空加锁

所以索引选择直接决定锁范围：

```sql
-- 有索引 c
SELECT * FROM t WHERE c = 5 FOR UPDATE;
-- 只锁 c=5 的记录 + 第一条不满足条件的 gap

-- 没有索引 c
SELECT * FROM t WHERE c = 5 FOR UPDATE;
-- 全表扫描，锁所有聚簇索引记录 + supremum gap

-- 复合索引 (a,b)，查询 WHERE b = 5
SELECT * FROM t WHERE b = 5 FOR UPDATE;
-- 用不上最左前缀，全表扫描，锁所有行
```

`LIMIT` 也会影响：

```sql
SELECT * FROM t WHERE c = 5 LIMIT 1 FOR UPDATE;
```

扫描到第一条满足条件的记录就可能停止，后面的记录不会被访问，也就不会被锁。但如果执行计划需要 filesort，可能会先访问更多行再排序，锁范围会变大。

#### 5. 优化一：唯一索引等值 -> 记录锁

满足以下条件时，`unique_search` 为 true：[row0sel.cc:4624](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4624)

```cpp
  if (match_mode == ROW_SEL_EXACT && dict_index_is_unique(index) &&
      dtuple_get_n_fields(search_tuple) == dict_index_get_n_unique(index) &&
      (index->is_clustered() || !dtuple_contains_null(search_tuple))) {
```

- 搜索模式是精确等值
- 索引是唯一索引
- 搜索元组覆盖全部唯一列
- 聚簇索引，或搜索值不含 NULL

如果记录存在且未被 delete-mark，`row_compare_row_to_range()` 会把 `gap_can_intersect_range` 置 false：[row0sel.cc:4326](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4326)

```cpp
  if (!set_also_gap_locks || trx->skip_gap_locks() ||
      (unique_search && !rec_get_deleted_flag(rec, comp)) ||
      dict_index_is_spatial(index) ||
      (index == clust_index && mode == PAGE_CUR_GE && direction == 0 &&
       dtuple_get_n_fields_cmp(search_tuple) ==
           dict_index_get_n_unique(index) &&
       0 == cmp_dtuple_rec(search_tuple, rec, index, offsets))) {
    row_to_range_relation.gap_can_intersect_range = false;
    return (row_to_range_relation);
  }
```

于是锁类型退化为 `LOCK_REC_NOT_GAP`：

```text
唯一索引等值命中 + 记录未删除  →  记录锁
```

这就是“唯一索引等值查询，next-key lock 退化为 record lock”。

源码里唯一条件定位到聚簇记录时，也明确使用 `LOCK_REC_NOT_GAP`：[row0sel.cc:3286](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L3286)

```cpp
    /* Try to place a lock on the index record; we are searching
    the clust rec with a unique condition, hence
    we set a LOCK_REC_NOT_GAP type lock */

    err = lock_clust_rec_read_check_and_lock(
        lock_duration_t::REGULAR, prebuilt->clust_pcur->get_block(), clust_rec,
        clust_index, *offsets, prebuilt->select_mode,
        static_cast<lock_mode>(prebuilt->select_lock_type), LOCK_REC_NOT_GAP,
        thr);
```

但有三个重要例外：

1. **记录不存在**：唯一等值没找到记录时，仍然需要一个 gap lock 阻止别人插入。走 `ROW_SEL_EXACT` 不匹配分支，给第一条不满足的记录加 `LOCK_GAP`：[row0sel.cc:5155](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L5155)

```cpp
  if (match_mode == ROW_SEL_EXACT) {
    if (0 != cmp_dtuple_rec(search_tuple, rec, index, offsets)) {
      if (set_also_gap_locks && !trx->skip_gap_locks() &&
          prebuilt->select_lock_type != LOCK_NONE &&
          !dict_index_is_spatial(index)) {
        err = sel_set_rec_lock(pcur, rec, index, offsets, prebuilt->select_mode,
                               prebuilt->select_lock_type, LOCK_GAP, thr, &mtr);
```

2. **唯一二级索引含 NULL**：`unique_search` 条件要求 `!dtuple_contains_null(search_tuple)`；唯一索引允许多个 NULL，所以不能退化为记录锁。

3. **delete-marked 记录**：唯一二级索引可能有多个 delete-marked 版本，源码注释明确要求用 next-key：[row0sel.cc:4619](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4619)

```text
  Note that in a unique secondary index there may be different
  delete-marked versions of a record where only the primary key
  values differ: thus in a secondary index we must use next-key
  locks when locking delete-marked records.
```

#### 6. 优化二：等值右遍历，最后一个不满足 -> gap lock

非唯一索引等值查询，例如：

```sql
-- c 上有非唯一索引，c 值有 5,5,5,10
SELECT * FROM t WHERE c = 5 FOR UPDATE;
```

过程：

1. 扫描到 `c = 5` 的记录：`ROW_SEL_EXACT` 匹配，加 next-key lock。
2. 继续向右扫描，遇到第一条 `c = 10`。
3. `c = 10` 不满足等值条件，但它的 gap 可能影响 `c = 5` 的范围。
4. 给 `c = 10` 加 `LOCK_GAP`，只锁 `(5,10)` 这个间隙，不锁 `c = 10` 记录本身。
5. 返回“记录未找到”，扫描结束。

源码就是前面的 `ROW_SEL_EXACT` 不匹配分支：[row0sel.cc:5161](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L5161)

```cpp
    if (0 != cmp_dtuple_rec(search_tuple, rec, index, offsets)) {
      if (set_also_gap_locks && !trx->skip_gap_locks() &&
          prebuilt->select_lock_type != LOCK_NONE &&
          !dict_index_is_spatial(index)) {
        err = sel_set_rec_lock(pcur, rec, index, offsets, prebuilt->select_mode,
                               prebuilt->select_lock_type, LOCK_GAP, thr, &mtr);
```

为什么 `match_mode` 是 `ROW_SEL_EXACT`？因为 handler 把 `HA_READ_KEY_EXACT` 映射成了这个模式：[ha_innodb.cc:10567](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L10567)

```cpp
  if (find_flag == HA_READ_KEY_EXACT) {
    match_mode = ROW_SEL_EXACT;

  } else if (find_flag == HA_READ_PREFIX_LAST) {
    match_mode = ROW_SEL_EXACT_PREFIX;
  }
```

所以“优化二”准确表述是：

```text
非唯一索引等值查询：
  匹配记录 → next-key lock
  向右第一条不满足等值的记录 → gap lock
```

`c = 10` 这条记录本身不会被记录锁锁住；它只是用来锁住 `(5,10)` 这段间隙。

#### 7. 唯一索引范围：会访问第一个不满足条件的值

范围查询和等值查询不同。范围扫描会一直向右，直到遇到“范围终点”：

```sql
SELECT * FROM t WHERE id >= 10 AND id < 15 FOR UPDATE;
```

如果 `id` 是主键，记录有 `10, 15, 20`：

- `id = 10` 在范围内，加锁。
- `id = 15` 是第一个不满足 `id < 15` 的记录。
- InnoDB 会访问到 `id = 15`，并根据 stop tuple 决定给它加什么锁。

源码在 `row_compare_row_to_range()` 里处理范围终点：[row0sel.cc:4362](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4362)

```cpp
  if (index == clust_index && (mode == PAGE_CUR_GE || mode == PAGE_CUR_G) &&
      (direction == 0 || direction == ROW_SEL_NEXT)) {
    ut_a(moves_up);
    const auto stop_len = dtuple_get_n_fields_cmp(prebuilt->m_stop_tuple);
    if (0 < stop_len) {
      const auto index_len = dict_index_get_n_unique(index);
      ut_ad(prebuilt->m_mysql_handler->end_range != nullptr);
      if (stop_len <= index_len) {
        const auto cmp =
            cmp_dtuple_rec(prebuilt->m_stop_tuple, rec, index, offsets);

        if (cmp < 0) {
          row_to_range_relation.row_can_be_in_range = false;
          if (prebuilt->m_stop_tuple_found) {
            ut_ad(stop_len == index_len);
            row_to_range_relation.gap_can_intersect_range = false;
            return (row_to_range_relation);
          }
          return (row_to_range_relation);
        }

        if (cmp == 0) {
          ut_ad(!prebuilt->m_stop_tuple_found);
          row_to_range_relation.row_can_be_in_range =
              prebuilt->m_mysql_handler->end_range->flag != HA_READ_BEFORE_KEY;
          row_to_range_relation.row_must_be_at_end = stop_len == index_len;
          return (row_to_range_relation);
        }
      }
    }
  }
```

关键点：

- 如果记录已经超过 stop tuple（`cmp < 0`）：
  - 如果 stop tuple 已经出现过（`m_stop_tuple_found = true`），gap 不再影响范围，不加 gap lock。
  - 否则，`gap_can_intersect_range` 保持 true，后面会加 `LOCK_GAP`。
- 如果记录正好等于 stop tuple（`cmp == 0`）：
  - `row_can_be_in_range` 取决于 end_range 的 flag（`HA_READ_BEFORE_KEY` 表示不包含终点）。
  - `row_must_be_at_end` 标记这是范围终点，随后 `m_stop_tuple_found = true`。

`row_must_be_at_end` 的处理在 [row0sel.cc:5274](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L5274)

```cpp
        if (row_to_range_relation.row_must_be_at_end) {
          prebuilt->m_stop_tuple_found = true;
        }
```

所以“唯一索引范围查询会访问到不满足条件的第一个值为止”的意思是：

- 范围扫描会访问到范围终点/第一条超出范围的记录。
- 这条记录可能被加 `LOCK_GAP`（尤其是 stop value 不存在时）。
- 这可能导致**过度加锁**：例如 `id >= 10 AND id < 11`，记录有 10、15，访问到 15 时会对 `(10,15)` 加 gap lock，锁住了 11~14 这些本来不在查询范围内的值。

再补一个反向优化：`id >= 10` 且精确命中 `id = 10` 时，记录 10 前面的 gap 不会被锁，因为不可能有更小的值插入到 `id >= 10` 的范围内：[row0sel.cc:4326](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4326)

```cpp
      (index == clust_index && mode == PAGE_CUR_GE && direction == 0 &&
       dtuple_get_n_fields_cmp(search_tuple) ==
           dict_index_get_n_unique(index) &&
       0 == cmp_dtuple_rec(search_tuple, rec, index, offsets))) {
    row_to_range_relation.gap_can_intersect_range = false;
```

这时 `gap_can_intersect_range = false`，锁类型变为 `LOCK_REC_NOT_GAP`，不再锁 10 前面的 gap。

#### 8. 一张表总结

| 场景 | 锁 |
|---|---|
| 非唯一索引等值，匹配记录 | next-key lock |
| 非唯一索引等值，第一条不满足的记录 | gap lock |
| 唯一索引等值，记录存在且未删除 | record lock |
| 唯一索引等值，记录不存在 | gap lock（RR） |
| 唯一二级索引，搜索值含 NULL | 不走唯一优化，next-key/gap |
| 唯一二级索引，记录 delete-marked | 必须 next-key |
| 唯一索引范围，范围内记录 | next-key 或记录锁（看起点是否精确命中） |
| 唯一索引范围，第一条超出范围的记录 | 可能是 gap lock |
| 无索引的加锁读/UPDATE/DELETE | 全表扫描，锁所有记录 + supremum gap |
| RC 下普通加锁读 | 基本退化为记录锁，不用 gap lock |

#### 9. 常见坑

1. **`unique_search` 不只是“唯一索引”**
   还要求搜索覆盖全部唯一列、精确等值、非 NULL。唯一索引 `WHERE nullable_col = 1` 且列可空，可能不走记录锁优化。

2. **唯一等值没命中也会有 gap lock**
   否则别人可以插入这条记录，破坏“等值查询的锁语义”。

3. **非唯一等值的 gap lock 加在下一条记录上**
   不是加在 `c = 5` 上，而是加在第一条 `c != 5` 的记录上，锁住它们之间的间隙。

4. **范围查询可能过度加锁**
   这就是“唯一索引范围会访问第一个不满足条件的值”的副作用。

5. **索引选择决定锁范围**
   同样的 SQL，走二级索引和全表扫描，锁的行数可能完全不同。`EXPLAIN` 是分析锁范围的第一步。

6. **覆盖索引的锁定读可能不回表**
   “最终都落在聚簇索引”对非覆盖锁定读成立；覆盖索引可能只锁二级索引记录。

7. **gap lock 之间兼容**
   gap lock 不会互相阻塞，但会阻塞插入意向锁；所以两个事务可以同时持有同一 gap 的 gap lock，却可能一起阻塞 insert。

#### 10. 流程图

```mermaid
flowchart TD
    A["加锁读 / UPDATE / DELETE"] --> B{"搜索模式"}
    B -- "等值 ROW_SEL_EXACT" --> C{"唯一索引且全唯一列非 NULL?"}
    C -- "是" --> D{"记录存在且未删除?"}
    D -- "是" --> E["LOCK_REC_NOT_GAP<br/>记录锁"]
    D -- "否" --> F["LOCK_GAP<br/>第一条不满足记录"]
    C -- "否" --> G["匹配记录 LOCK_ORDINARY<br/>第一条不满足记录 LOCK_GAP"]
    B -- "范围" --> H["扫描记录 LOCK_ORDINARY"]
    H --> I{"遇到范围终点?"}
    I -- "否" --> H
    I -- "是" --> J["第一条不满足记录<br/>LOCK_GAP / 无锁"]
```

> RC 下 `set_also_gap_locks = false`，普通加锁读不走 gap lock，流程图中的 gap 分支基本退化为记录锁。

#### 11. 面试速记

```text
默认 next-key；
唯一等值命中 → 记录锁；
唯一等值未命中 → gap lock；
非唯一等值 → 匹配记录 next-key，第一条不满足记录 gap lock；
范围扫描 → 会碰第一条不满足条件的记录，可能是 gap lock；
只锁访问到的索引记录；
没有索引 → 全表扫描锁所有行；
RC → 普通加锁读跳过 gap lock。
```

#### 12. 具体示例：四组加锁场景

> 约定：RR 隔离级别；表结构如下。`select id` 走覆盖索引，因为 `idx_c` 叶子包含 `c + id`；`select *` 需要回表。

```sql
CREATE TABLE t (
  id INT PRIMARY KEY,
  c INT,
  d INT,
  KEY idx_c(c)
) ENGINE=InnoDB;

INSERT INTO t VALUES
(0,0,0),
(5,5,5),
(10,10,10),
(15,15,15),
(20,20,20),
(25,25,25);
```

##### 12.1 唯一索引等值：`WHERE id = 7`

| 步骤 | 操作 | 结果 | 原因 |
|---|---|---|---|
| A | `begin; update t set d=d+1 where id=7;` | 锁住 `(5,10)` gap | id=7 不存在，唯一等值未命中 → gap lock |
| B | `insert into t values(8,8,8);` | block | 8 落在 `(5,10)` gap，插入意向锁与 gap 冲突 |
| C | `update t set d=d+1 where id=10;` | ok | 10 本身没有被锁；gap `(5,10)` 不包含 10，gap 与记录锁兼容 |

记忆点：

```text
唯一等值未命中 → gap lock
gap 锁的是“缺口”，不锁缺口边上的已有记录
```

所以 `insert 8` 被挡，`update 10` 不受影响。

源码对应：`ROW_SEL_EXACT` 不匹配时给第一条不满足的记录加 `LOCK_GAP`：[row0sel.cc:5161](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L5161)。

##### 12.2 非唯一索引等值：`WHERE c = 5`

`idx_c` 上锁范围：

```text
(0,5]   → next-key lock，锁住 c=5 记录 + 前面的 gap
(5,10)  → gap lock，锁住 c=5 到 c=10 之间的 gap
```

**情况 1：`select id`（覆盖索引）**

```sql
-- A
select id from t where c = 5 lock in share mode;
```

A 只锁 `idx_c`，不回表，所以不锁主键 id=5。

| 步骤 | 操作 | 结果 | 原因 |
|---|---|---|---|
| B | `update t set d=d+1 where id=5;` | ok | 只改 d，不改 c；主键 5 没被 A 锁，c 索引也没被 B 修改 |
| C | `insert into t values(7,7,7);` | block | c=7 落在 `(5,10)` gap |
| C | `insert into t values(4,4,4);` | block | c=4 落在 `(0,5)` gap，属于 c=5 的 next-key 范围 |
| C | `insert into t values(4,5,6);` | block | c=5，与 c=5 的 next-key/记录锁冲突 |

> 如果实际看到 `(4,4,4)` 或 `(4,5,6)` 成功，通常说明 A 已提交、隔离级别是 RC，或索引/数据定义不同。按上述 RR + 索引定义，它们应被阻塞。

**情况 2：`select *`（非覆盖索引）**

```sql
-- A
select * from t where c = 5 lock in share mode;
```

A 除了锁 `idx_c`，还要回表，所以还会锁主键 `id=5` 的记录。

| 步骤 | 操作 | 结果 | 原因 |
|---|---|---|---|
| B | `update t set d=d+1 where id=5;` | block | 主键 id=5 的记录被 A 回表锁住 |
| C | `insert into t values(7,7,7);` | block | c=7 在 `(5,10)` gap |
| C | `insert into t values(4,4,4);` | block | c=4 在 `(0,5)` gap |

记忆点：

```text
select id  → 覆盖索引，只锁二级索引，不锁主键
select *   → 非覆盖，回表，额外锁主键记录
```

源码对应：非覆盖锁定读回表时，会调用 `lock_clust_rec_read_check_and_lock(..., LOCK_REC_NOT_GAP, ...)`：[row0sel.cc:3286](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L3286)。

##### 12.3 主键索引范围：`id >= 10 AND id < 11`

```sql
-- A
begin;
select * from t where id = 10 for update;
select * from t where id >= 10 and id < 11 for update;
```

锁范围：

```text
id=10 → 记录锁（起点精确命中，10 前面的 gap 不锁）
id=15 → gap lock，锁 (10,15)
```

注意：是 `(10,15)`，不是 `(10,15]`。15 本身没被记录锁。

| 步骤 | 操作 | 结果 | 原因 |
|---|---|---|---|
| B | `update t set d=d+1 where id=15;` | ok | 15 本身没锁，gap `(10,15)` 不包含 15 |
| C | `insert into t values(8,8,8);` | ok | 8 在 10 前面，范围起点前的 gap 没锁 |
| C | `insert into t values(13,13,13);` | block | 13 落在 `(10,15)` gap |

记忆点：

```text
主键范围 + 精确命中起点 → 记录锁起点，不锁起点前的 gap
范围终点之外的第一条记录 → gap lock，只锁缺口，不锁记录本身
```

源码对应：`row_compare_row_to_range()` 处理 stop tuple，第一条超出范围的记录可能得到 `LOCK_GAP`：[row0sel.cc:4362](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4362)。

##### 12.4 非唯一索引范围：`c >= 10 AND c < 11`

```sql
-- A
begin;
select * from t where id = 10 for update;
select * from t where c >= 10 and c < 11 for update;
```

这次走 `idx_c`，而且 `select *` 需要回表。

锁范围：

```text
idx_c 上：
c=10 → next-key (5,10]
c=15 → next-key (10,15]

同时回表：
id=10 → 主键记录锁
id=15 → 主键记录锁（因为 c=15 被访问到，select * 要回表）
```

| 步骤 | 操作 | 结果 | 原因 |
|---|---|---|---|
| B | `update t set d=d+1 where id=15;` | block | `select *` 回表锁住了主键 15 |
| C | `insert into t values(8,8,8);` | block | c=8 落在 `(5,10)` gap |
| C | `insert into t values(13,13,13);` | block | c=13 落在 `(10,15)` gap |

对比主键范围：

```text
主键范围 id>=10 and id<11：
  id=15 只是 gap lock → update 15 ok

非唯一索引范围 c>=10 and c<11 + select *：
  c=15 是 next-key，且回表锁 id=15 → update 15 block
```

如果改成覆盖索引：

```sql
select id from t where c >= 10 and c < 11 for update;
```

B 的 `update id=15`（只改 d、不改 c）可能变成 ok，因为主键 15 没被回表锁；但 `insert 13` 仍然会被 `c=15` 的 next-key 挡住。

记忆点：

```text
二级索引范围 + select * → 二级索引锁 + 回表主键锁
二级索引范围 + select id → 只锁二级索引
```

##### 12.5 一句话记忆

```text
唯一等值命中 → 记录锁
唯一等值未命中 → gap lock

非唯一等值：
  匹配记录 → next-key
  第一条不满足 → gap

主键范围：
  起点精确命中 → 记录锁
  终点外第一条 → gap lock

非唯一索引范围：
  起点/终点外记录 → next-key（可能过度锁）
  select * → 还要回表锁主键

gap 只挡插入，不挡已有记录的 update
```

#### 13. 设计目的：为什么 InnoDB 要这样加锁？

> 前面讲“怎么加”，这里讲“为什么这样设计”，以及这些设计带来的代价。

##### 13.1 总目标：正确性、并发、性能三者取平衡

InnoDB 的加锁设计不是“锁得越少越好”，也不是“锁得越严越好”，而是在三者之间取平衡：

- **正确性**：RR 下要防幻读；唯一索引要防重复；同一行通过不同索引更新要能检测冲突。
- **并发**：尽量只锁必要的索引记录；gap lock 之间兼容；唯一等值尽量退化为记录锁。
- **性能**：利用 B+ 树定位，只锁访问到的记录；覆盖索引避免回表；`LIMIT` 可以提前停止。

关键背景：**InnoDB 没有实现完整的 predicate lock（谓词锁）**。真正的谓词锁要锁住“所有满足条件的行 + 未来可能满足条件的插入”，实现复杂、代价高。InnoDB 用 **next-key lock / gap lock** 做近似。

##### 13.2 为什么锁索引记录，而不是抽象的行

InnoDB 的行就存在聚簇索引里，二级索引叶子又包含主键。所以：

- 锁天然落在索引记录上，锁管理器和 B+ 树访问路径统一。
- 更新一行时，最终要锁聚簇索引记录；否则两个事务通过不同二级索引更新同一行，可能互相看不见冲突。
- 这也是“行锁最终落到聚簇索引”的设计原因。

源码里 `sel_set_rec_lock()` 按索引类型分流：[row0sel.cc:1164](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L1164)，非覆盖锁定读回表时还会锁聚簇记录：[row0sel.cc:3286](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L3286)。

代价：**索引选择直接决定锁范围**。没有索引，就只能全表扫描锁所有行。

##### 13.3 为什么基本单位是 next-key lock

如果只有记录锁：

- 能阻止别人修改/删除已有记录；
- 但不能阻止别人插入一条新记录，让范围查询出现“幻影”。

gap lock 用来锁住“插入位置”，next-key lock = 记录锁 + 记录前面的 gap：

- 既保护已有记录；
- 又阻止在它前面的间隙插入。

这是 RR 下范围稳定性的基础。gap lock 之间兼容，但和插入意向锁冲突，所以“多个事务可以同时持有同一 gap 的 gap lock，但 insert 会排队”。

代价：锁范围变大，容易死锁。这是 next-key lock 的固有成本。

##### 13.4 为什么只锁“访问到的对象”

InnoDB 是边扫描边加锁：

- 索引扫描经过哪条记录，就给哪条记录加锁；
- 没经过的记录不锁；
- `LIMIT` 让扫描提前停止，也就少锁一些。

设计目的：**用访问路径来近似查询谓词**，避免锁全表。

代价：

- 同一个 SQL，走不同索引，锁范围不同；
- 范围扫描可能扫到很多记录，锁很多；
- 无索引的 `UPDATE/DELETE` 会锁全表。

##### 13.5 为什么唯一索引等值可以退化为记录锁

唯一索引等值查询最多命中一行。如果命中且记录未删除：

- 唯一性约束已经保证“不可能再有第二行相同键值”；
- 所以不需要 gap lock 阻止插入；
- 记录锁就足够串行化这一行的修改/删除。

源码条件在 [row0sel.cc:4624](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4624)，退化逻辑在 [row0sel.cc:4326](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4326)。

设计目的：**利用唯一性约束替代 gap lock，减少锁范围，提高并发。**

代价/例外：

- 记录不存在 → 还是需要 gap lock 阻止插入；
- 唯一索引可空、搜索值含 NULL → 可能有多个 NULL，不能退化；
- delete-marked 记录 → 唯一二级索引可能有多个历史版本，需要 next-key。

##### 13.6 为什么非唯一等值最后退化为 gap lock

非唯一索引等值可能匹配多行。要阻止“再插入一个相同 c 值”，只需要锁住：

- 最后一条匹配记录之后的那个间隙。

扫描到第一条不满足等值的记录时：

- 这条记录本身不满足条件，不需要锁记录；
- 但它前面的 gap 是“最后一个可能插入相同 c 值的位置”；
- 所以给它加 gap lock，而不是 next-key lock。

源码就在 `ROW_SEL_EXACT` 不匹配分支：[row0sel.cc:5161](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L5161)。

设计目的：**用最小的 gap 锁住“等值范围”的插入位置，同时不锁不匹配的记录，提高并发。**

代价：gap lock 仍然阻塞 insert，且可能参与死锁。

##### 13.7 为什么范围查询会访问第一个不满足条件的值

范围查询要回答两个问题：

1. 范围内有哪些记录？
2. 范围边界在哪里，哪些插入会落入范围？

InnoDB 没有 predicate lock，只能靠索引顺序扫描到“第一个超出范围的记录”，用它来确定边界：

- 如果 stop value 存在，可能只对边界记录加 gap lock；
- 如果 stop value 不存在，第一条超出范围的记录会被访问，并可能加 gap lock；
- 这会导致**过度加锁**：例如 `id >= 10 AND id < 11`，记录有 10、15，15 会被访问，`(10,15)` 被锁，11~14 这些不在范围内的值也被挡住。

源码在 `row_compare_row_to_range()` 里处理 stop tuple：[row0sel.cc:4362](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4362)。

设计目的：**正确性优先**。宁可多锁一点，也不能漏掉一个可能破坏范围的插入。

代价：范围锁可能比查询范围大；主键范围有“起点精确命中不锁前 gap”的优化，二级索引范围的 stop tuple 处理更保守，`select *` 还可能回表锁主键。

##### 13.8 为什么覆盖索引锁更少

InnoDB 只锁它实际访问的索引：

- `select id from t where c=5`：`idx_c` 覆盖，只锁二级索引，不回表；
- `select * from t where c=5`：非覆盖，回表，额外锁主键记录。

设计目的：**不访问的数据不锁**，减少冲突。

代价/注意：

- 同一个逻辑查询，`select id` 和 `select *` 的锁行为可能不同；
- 如果 update 修改了索引列，就要锁/改二级索引；只改非索引列，可能不碰二级索引；
- 这也是为什么示例里 `update id=5` 有时 ok、有时 block。

##### 13.9 为什么 RC 跳过 gap lock

RC 只需要语句级一致性，允许不可重复读和幻读；跳过 gap lock 可以：

- 减少锁冲突和死锁；
- 提高并发；
- 配合 row-based binlog，减少主从一致性问题。

源码：`skip_gap_locks()` 在 RC 返回 true：[trx0trx.h:1120](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/trx0trx.h#L1120)，`set_also_gap_locks=false`：[row0sel.cc:4791](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4791)。RC 还允许半一致读：[trx0trx.h:1133](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/trx0trx.h#L1133)。

代价：RC 下普通加锁读可能幻读/不可重复读；需要更强一致性时用 RR 或显式锁。

##### 13.10 设计代价与运维启示

| 设计选择 | 好处 | 代价 |
|---|---|---|
| 锁索引记录 | 定位与加锁统一，支持行级并发 | 索引选择决定锁范围 |
| next-key lock | 防幻读、防插入 | 锁范围大，易死锁 |
| 只锁访问记录 | 并发高，`LIMIT` 可提前停 | 计划依赖，范围可能过度锁 |
| 唯一等值记录锁 | 锁范围小 | 未命中/NULL/delete-mark 例外 |
| 非唯一等值末尾 gap | 最小化阻止插入 | gap 仍阻塞 insert，可能死锁 |
| 范围访问第一条不满足记录 | 不遗漏边界插入 | 可能过度加锁 |
| 覆盖索引不回表 | 少锁主键，减少冲突 | 投影不同，锁行为不同 |
| RC 跳过 gap | 减少死锁，提高并发 | 幻读/不可重复读 |

运维启示：

- 给 `WHERE`、`ORDER BY`、`JOIN` 条件建合适索引，避免全表锁。
- 大范围加锁读尽量拆小，配合 `LIMIT`、短事务。
- 用 `EXPLAIN` 确认索引和访问行数，锁范围跟着执行计划走。
- 出现 gap lock 死锁时，优先检查范围条件、索引选择和事务顺序。
- 需要 RC 的并发优势时，接受不可重复读/幻读，或用显式锁补足。

##### 13.11 一句话总结

InnoDB 的锁设计本质是：

> **用“索引记录锁 + next-key/gap”近似谓词锁；用唯一索引、等值退化、覆盖索引等优化减少锁范围；在正确性和并发之间取平衡。**

它不是“锁得最少”，而是“在保证 RR 语义和唯一性的前提下，尽量少锁、尽量让不冲突的事务并行”。

---



## Q4. InnoDB 死锁怎么检测？为什么高并发下死锁检测 CPU 高？怎么避免？

### 结论

trunk 已经不是 8.0 里那个递归 `lock_deadlock_check()` 了，而是独立的 `lock_wait_timeout_thread` 周期性地对“等待事务快照”建 wait-for 图，DFS 找环，选 victim 回滚。

### 源码链路

开关 `innobase_deadlock_detect`：[storage/innobase/lock/lock0lock.cc:71](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0lock.cc#L71)

每个等待事务最多一个等待锁、一个阻塞事务，所以 wait-for 图是“每个节点最多一条出边”：[storage/innobase/include/lock0lock.h:171](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/lock0lock.h#L171)

```text
    -# If there is a conflicting lock already in the queue, then the new lock
       request is put into WAITING state and appended at the TAIL. The
       transaction which requested the conflicting lock found is said to be the
       Blocking Transaction for the incoming transaction. As each transaction
       can have at most one WAITING lock, it also can have at most one Blocking
       Transaction, and thus we store the information about Blocking Transaction
       (if any) in the transaction object itself (as opposed to: separately for
       each lock request).
```

后台线程 `lock_wait_timeout_thread()`：[storage/innobase/lock/lock0wait.cc:1434](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L1434)，主循环里调用 `lock_wait_update_schedule_and_check_for_deadlocks()`：[lock0wait.cc:1453](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L1453)

检测前的准备：

```cpp
  ut::vector<waiting_trx_info_t> infos;
  ut::vector<int> outgoing;
  ut::vector<trx_schedule_weight_t> new_weights;

  auto table_reservations = lock_wait_snapshot_waiting_threads(infos);
  lock_wait_build_wait_for_graph(infos, outgoing);

  /* We don't update trx->lock.schedule_weight for trxs on cycles. */
  lock_wait_compute_and_publish_weights_except_cycles(infos, table_reservations,
                                                      outgoing, new_weights);

  if (innobase_deadlock_detect) {
    /* This will also update trx->lock.schedule_weight for trxs on cycles. */
    lock_wait_find_and_handle_deadlocks(infos, outgoing, new_weights);
  }
```

找环用颜色 DFS：`lock_wait_find_and_handle_deadlocks()`：[lock0wait.cc:1267](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L1267)

```cpp
  for (uint start = 0; start < n; ++start) {
    if (colors[start] != 0) {
      /* This node was already fully processed*/
      continue;
    }
    ++current_color;
    for (int id = start; 0 <= id; id = outgoing[id]) {
      /* We don't expect transaction to deadlock with itself only
      and we do not handle cycles of length=1 correctly */
      ut_ad(id != outgoing[id]);
      if (colors[id] == 0) {
        /* This node was never visited yet */
        colors[id] = current_color;
        continue;
      }
      /* This node was already visited:
      - either it has current_color which means we've visited it during current
        DFS descend, which means we have found a cycle, which we need to verify,
      - or, it has a color used in a previous DFS which means that current DFS
        path merges into an already processed portion of wait-for graph, so we
        can stop now */
      if (colors[id] == current_color) {
        /* found a candidate cycle! */
        lock_wait_extract_cycle_ids(cycle_ids, id, outgoing);
        if (lock_wait_check_candidate_cycle(cycle_ids, infos, new_weights)) {
          MONITOR_INC(MONITOR_DEADLOCK);
```

提取环：`lock_wait_extract_cycle_ids()`：[lock0wait.cc:1240](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L1240)

选 victim：`lock_wait_choose_victim()`：[lock0wait.cc:919](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L919)，按锁权重/优先级选代价小的事务。

处理死锁：`lock_wait_handle_deadlock()`：[lock0wait.cc:1134](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L1134)，通知并回滚 victim。

### 为什么 CPU 高

每次检测都要对所有等待事务做快照、建图、算权重；热点行上大量事务排队时，等待图很大，检测线程会反复做 O(N) 的遍历。高并发下 `innodb_deadlock_detect=ON`（默认）可能成为 CPU 热点。

### 规避手段

- 固定加锁顺序，缩短事务
- 给 WHERE 条件建合适索引，避免锁大量行
- 热点行更新改用队列/分片/乐观锁
- 使用 `NOWAIT` / `SKIP LOCKED` 降低排队
- 极端场景关闭自动死锁检测，依赖 `innodb_lock_wait_timeout`，但会拉长等待时间
- 监控 `lock_deadlocks`、`lock_deadlock_rounds` 等计数器

### 追问准备

- 死锁和锁等待超时的区别
- 为什么 gap lock 容易死锁
- `SHOW ENGINE INNODB STATUS` 的 LATEST DETECTED DEADLOCK 怎么读
- 8.0 与 trunk 的死锁检测实现差异

---

## Q5. redo log 为什么快？WAL 和组提交怎么配合？redo 组提交和 binlog 组提交有什么区别？

### 结论

redo 快在“顺序追加 + WAL + 组提交”：事务提交不要求数据页落盘，只要求 redo 持久化；多个并发事务的 redo 可以合并成一次 write/fsync。

### 源码链路

- MTR 提交时写 redo：`mtr_t::commit()`：[storage/innobase/mtr/mtr0mtr.cc:577](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/mtr/mtr0mtr.cc#L577)
- 底层通过 redo handler 的 `write_mtr()` 分配 LSN 并写日志：[storage/innobase/log/log0handler.cc:270](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0handler.cc#L270)
- 事务提交刷 redo：`trx_flush_log_if_needed_low()`：[storage/innobase/trx/trx0trx.cc:1769](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L1769)
- `innodb_flush_log_at_trx_commit` 的语义就在这个 switch 里：[trx0trx.cc:1781](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L1781)

```cpp
  switch (srv_flush_log_at_trx_commit) {
    case 2:
      /* Write the log but do not flush it to disk */
      flush = false;
      [[fallthrough]];
    case 1:
      ib::redo::must_succeed(
          ib::redo::handler->persist_smaller_than(
              lsn,
              flush ? Durability::FULLY_PERSISTED : Durability::OUTLIVE_PROCESS,
              Origin::TRX_COMMIT),
          UT_LOCATION_HERE);

      return;
    case 0:
      /* Do nothing */
      return;
  }
```

### 新 redo 接口的持久化语义

新接口把“写到 OS 缓存”和“真正 fsync 到稳定存储”分开：[storage/innobase/include/log0handler_interface.h:607](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/log0handler_interface.h#L607)

```cpp
  enum class Durability {
    /** A lower level of durability, which only ensures that the data written,
    should survive, even if the mysqld process crashes, but does not ensure that
    in case of a failure of something outside the process, such as a crash of
    the whole OS, or disc, or machine, or a part of Redo Log Handler which is
    outside current process, say network to its server etc. */
    OUTLIVE_PROCESS,
    /** The default level of durability, which ensures that the data was safely
    written to a stable storage, so that even a crash or unplugging the cord
    can prevent the data from being readable. Of course if the stable storage is
    itself destroyed, then nothing can help. */
    FULLY_PERSISTED,
  };
```

`persist_smaller_than()` 最终调用 `log_write_up_to()`：[storage/innobase/log/log0handler.cc:476](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0handler.cc#L476)

```cpp
Status Handler::persist_smaller_than(Lsn end_lsn, Durability desired_guarantee,
                                     Origin origin) {
  auto wait_stats = log_write_up_to(
      *log_sys, end_lsn, desired_guarantee == Durability::FULLY_PERSISTED);
```

redo 自己的组提交由 `log_writer` 线程写文件：[storage/innobase/log/log0write.cc:2237](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0write.cc#L2237)，`log_flusher` 线程负责 fsync：[log0write.cc:2502](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0write.cc#L2502)，等待逻辑集中在 `log_write_up_to()`：[log0write.cc:1058](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0write.cc#L1058)。

### WAL 的含义

修改数据页前先写 redo；脏页可以延迟刷盘；崩溃后用 redo 从 checkpoint 重放。页 cleaner 刷脏页前也必须保证对应 redo 已持久化（`Origin::PAGE_FLUSHING`），否则崩溃后无法恢复。

### 两个组提交

redo 组提交：多个事务的 `commit_lsn` 落在同一批，writer/flusher 一次 write/fsync 覆盖一批等待者。

binlog 组提交：`ordered_commit()` 分三段：[sql/binlog.cc:7530](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7530)

FLUSH：把各线程 binlog cache 写入文件（7582）

```cpp
  if (change_stage(thd, Commit_stage_manager::BINLOG_FLUSH_STAGE, thd, nullptr,
                   get_log_lock())) {
```

SYNC：`sync_binlog_file()` 落盘（7678）；可配 `binlog_group_commit_sync_delay` / `sync_no_delay_count`（7669）

```cpp
    std::pair<bool, bool> result = sync_binlog_file(false);
    sync_error = result.first;
```

COMMIT：按顺序提交引擎（7724）

```cpp
commit_stage:
  /* Clone needs binlog commit order. */
  if ((opt_binlog_order_commits || Clone_handler::need_commit_order()) &&
      (sync_error == 0 || binlog_error_action != ABORT_SERVER)) {
    if (change_stage(thd, Commit_stage_manager::COMMIT_STAGE, final_queue,
                     leave_mutex_before_commit_stage, get_commit_lock())) {
```

### doublewrite 解决的不是 redo 的问题

redo 解决“已提交但页未刷”的崩溃恢复；doublewrite 解决“页写了一半掉电”的 torn page。两者是不同层次的保护。

### 追问准备

- `innodb_flush_log_at_trx_commit=1/2/0` 的取舍
- redo 文件大小与 checkpoint
- `sync_binlog=1` 的性能
- 为什么 redo 是 physiological logging

---

## Q6. redo 和 binlog 怎么保证一致？两阶段提交过程？崩溃后怎么判断提交还是回滚？

### 结论

binlog 充当事务协调者（TC）；InnoDB 先 prepare 并记下 PREPARED 状态，binlog 写成功并落盘后再提交引擎；崩溃恢复时用 binlog 中的 XID 集合决定 commit 还是 rollback。

### 正常提交流程

1. `ha_commit_trans()` 判断是否需要 2PC：只有“多个引擎参与 + 未声明 no_2pc”才需要：[sql/handler.cc:1844](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L1844)

```cpp
    if (!trn_ctx->no_2pc(trx_scope) && (trn_ctx->rw_ha_count(trx_scope) > 1))
      error = tc_log->prepare(thd, all);
```

2. `tc_log->prepare()` 调 InnoDB 的 `innobase_xa_prepare()`：[storage/innobase/handler/ha_innodb.cc:20335](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L20335)
3. 进入 `trx_prepare()`：[storage/innobase/trx/trx0trx.cc:3033](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L3033)

```cpp
  if (trx->rsegs.m_redo.rseg != nullptr && trx_is_redo_rseg_updated(trx)) {
    lsn = trx_prepare_low(trx, &trx->rsegs.m_redo, false);
  }

  if (trx->rsegs.m_noredo.rseg != nullptr && trx_is_temp_rseg_updated(trx)) {
    trx_prepare_low(trx, &trx->rsegs.m_noredo, true);
  }

  ut_a(trx->state.load(std::memory_order_relaxed) == TRX_STATE_ACTIVE);

  trx_sys_mutex_enter();
  trx->state.store(TRX_STATE_PREPARED, std::memory_order_relaxed);
  trx_sys->n_prepared_trx++;
  trx_sys_mutex_exit();
```

4. `tc_log->commit()`：[sql/handler.cc:1860](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L1860)

```cpp
  if (error || (error = tc_log->commit(thd, all))) {
    ha_rollback_trans(thd, all);
    error = 1;
    goto end;
  }
```

5. binlog 写 XID event：内部 2PC 场景在 [sql/binlog.cc:6972](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6972) 生成 `Xid_log_event`

```cpp
    else if (real_trans && xid && trn_ctx->rw_ha_count(trx_scope) > 1 &&
             !trn_ctx->no_2pc(trx_scope)) {
      Xid_log_event end_evt(thd, xid);
      if (cache_mngr->trx_cache.finalize(thd, &end_evt)) return RESULT_ABORTED;
    }
```

6. `MYSQL_BIN_LOG::commit()`：[sql/binlog.cc:6807](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6807) → `ordered_commit()`
7. binlog 的 COMMIT 阶段由 `process_commit_stage_queue()`：[sql/binlog.cc:7178](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7178) 里的 `finish_transaction_in_engines()`（7217）真正提交引擎。

```cpp
    Thd_backup_and_restore switch_thd(thd, head);
    bool all = head->get_transaction()->m_flags.real_commit;
    assert(!head->get_transaction()->m_flags.commit_low ||
           head->get_transaction()->m_flags.ready_preempt);
    finish_transaction_in_engines(head, all, false);
```

注意：`MYSQL_BIN_LOG::commit()` 末尾的 `commit_in_engines()`（7081）主要处理“不走 binlog”的分支，不要把两者混为一谈。

### 崩溃恢复

binlog 打开时如果发现崩溃标记，会走 `Binlog_recovery::recover()`：[sql/binlog.cc:6662](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6662)，收集 binlog 中的 XID 集合，然后 `ha_recover()`（6637/6677）。

内部 2PC 的恢复函数 `recover_one_internal_trx()`：[sql/xa/recovery.cc:242](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/xa/recovery.cc#L242)

```cpp
  if (info.commit_list ? info.commit_list->count(xid) != 0
                       : tc_heuristic_recover == TC_HEURISTIC_RECOVER_COMMIT) {
```

XID 在 binlog 的 commit_list 里：`commit_by_xid()`（245-251）

```cpp
      exec_status = ht.commit_by_xid(&ht, const_cast<XID *>(&xa_trx.id));
```

不在：`rollback_by_xid()`（265）

```cpp
      exec_status = ht.rollback_by_xid(&ht, const_cast<XID *>(&xa_trx.id));
```

### 四个崩溃窗口

| 崩溃点 | 恢复动作 |
|---|---|
| prepare 还没持久化 | 引擎回滚 |
| prepare 完成，binlog 还没写 | binlog 无 XID，回滚 |
| binlog 已 fsync，引擎还没提交 | binlog 有 XID，恢复时提交引擎 |
| 引擎已提交 | 正常，无需额外动作 |

一个重要前提：binlog 必须真正落盘。如果 `sync_binlog=0`，OS 崩溃可能丢 binlog，而引擎已经提交，2PC 就保证不了一致。所以核心库通常 `sync_binlog=1` + `innodb_flush_log_at_trx_commit=1`。

### 一个高级细节：group prepare

binlog group commit 的 prepare 阶段会把 `HA_IGNORE_DURABILITY` 打开，单事务 prepare 不各自 fsync：[trx0trx.cc:3683](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L3683)

```cpp
  switch (thd_requested_durability(trx->mysql_thd)) {
    case HA_IGNORE_DURABILITY:
      /* We set the HA_IGNORE_DURABILITY during prepare phase of
      binlog group commit to not flush redo log for every transaction
      here. So that we can flush prepared records of transactions to
      redo log in a group right before writing them to binary log
      during flush stage of binlog group commit. */
      break;
```

由 binlog flush stage 在写 binlog 前统一把 redo 刷持久化，这就是 group prepare 的优化。

### 追问准备

- 为什么 binlog 是 TC
- XA 的 `PREPARED_IN_TC` 状态（[sql/xa/recovery.cc:328](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/xa/recovery.cc#L328)）
- 半同步复制与 2PC 的关系
- `binlog_order_commits` 的作用

### Q6 追问：用一笔转账看懂 2PC 与崩溃恢复

> 这部分把 Q6 的 redo/binlog 一致性落到具体事务上，用一笔转账演示正常提交和各个崩溃窗口。

#### 1. 准备一张表

```sql
CREATE TABLE accounts (
  id INT PRIMARY KEY,
  balance INT
) ENGINE=InnoDB;

INSERT INTO accounts VALUES (1, 1000), (2, 1000);
```

```sql
-- T1：从 1 转 100 到 2
BEGIN;
UPDATE accounts SET balance = balance - 100 WHERE id = 1;
UPDATE accounts SET balance = balance + 100 WHERE id = 2;
COMMIT;
```

配置假设：

- binlog 开启
- `sync_binlog=1`
- `innodb_flush_log_at_trx_commit=1`
- RR

#### 2. 正常提交：三个阶段

##### 阶段 1：InnoDB prepare

`ha_commit_trans()` 发现事务涉及多个引擎（InnoDB + binlog），进入 2PC：[handler.cc:1844](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L1844)

```cpp
    if (!trn_ctx->no_2pc(trx_scope) && (trn_ctx->rw_ha_count(trx_scope) > 1))
      error = tc_log->prepare(thd, all);
```

InnoDB 做 prepare：

- 写 prepare undo，把事务标记为 `TRX_STATE_PREPARED`
- 写 redo
- 但还不会让事务变成“已提交”

源码：`innobase_xa_prepare()` → `trx_prepare()`：[trx0trx.cc:3033](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L3033)

```cpp
  trx_sys_mutex_enter();
  trx->state.store(TRX_STATE_PREPARED, std::memory_order_relaxed);
  trx_sys->n_prepared_trx++;
  trx_sys_mutex_exit();
```

此时如果崩溃，InnoDB 里有“准备好的事务”，但 binlog 里还没有提交决定。

##### 阶段 2：写 binlog 并落盘

binlog 组提交 Stage #1 先调用 `ha_flush_logs(true)`，把 prepare redo 刷到引擎日志，再写 binlog：[binlog_tc_log.cc:102](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L102)

```cpp
    ha_flush_logs(true);
```

随后写入 `Xid_log_event`，带上事务 XID：[binlog.cc:6972](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6972)

```cpp
    else if (real_trans && xid && trn_ctx->rw_ha_count(trx_scope) > 1 &&
             !trn_ctx->no_2pc(trx_scope)) {
      Xid_log_event end_evt(thd, xid);
      if (cache_mngr->trx_cache.finalize(thd, &end_evt)) return RESULT_ABORTED;
    }
```

Stage #2 按 `sync_binlog` 执行 fsync：[binlog.cc:7327](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7327)

```cpp
  if (force || (sync_period && ++sync_counter >= sync_period)) {
    sync_counter = 0;

    if (DBUG_EVALUATE_IF("simulate_error_during_sync_binlog_file", 1,
                         m_binlog_file->is_open() && m_binlog_file->sync())) {
      THD *thd = current_thd;
      thd->commit_error = THD::CE_SYNC_ERROR;
      return std::make_pair(true, synced);
    }
    synced = true;
  }
```

`sync_binlog=1` 时，binlog 在这一步真正落盘。这个 XID 就是后续崩溃恢复的“提交决定”。

##### 阶段 3：提交引擎

binlog 落盘后，Stage #3 才提交 InnoDB：[binlog.cc:7217](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7217)

```cpp
    finish_transaction_in_engines(head, all, false);
```

InnoDB 写 commit redo，释放锁，事务对外可见。

所以顺序是：

```text
InnoDB prepare
  → prepare redo 落盘
    → binlog 写 XID + fsync
      → InnoDB commit
```

关键点：**binlog 是协调者，先有 binlog 的提交决定，才有引擎提交。**

#### 3. 四个崩溃窗口

| 崩溃点 | InnoDB 状态 | binlog 状态 | 恢复动作 |
|---|---|---|---|
| prepare 还没持久化 | 没有 prepared 事务 | 没有 XID | 回滚/无事发生 |
| prepare 完成，binlog 还没写 | prepared | 没有 XID | 回滚 prepared 事务 |
| binlog 写了，但还没 fsync | prepared | binlog 可能不完整/未落盘 | 看磁盘上是否有完整 XID：有则提交，没有则回滚 |
| binlog 已 fsync，引擎还没 commit | prepared | 有完整 XID | 用 XID 提交引擎 |
| 引擎已 commit | committed | 有 XID | 无事发生 |

恢复的核心代码在 `recover_one_internal_trx()`：[sql/xa/recovery.cc:242](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/xa/recovery.cc#L242)

```cpp
  if (info.commit_list ? info.commit_list->count(xid) != 0
                       : tc_heuristic_recover == TC_HEURISTIC_RECOVER_COMMIT) {
```

- XID 在 binlog 的 `commit_list` 里：`commit_by_xid()`：[xa/recovery.cc:251](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/xa/recovery.cc#L251)
- 不在：`rollback_by_xid()`：[xa/recovery.cc:265](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/xa/recovery.cc#L265)

binlog 自身的恢复入口：[binlog.cc:6662](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6662)

```text
a) collect logged XIDs;
b) complete the 2PC of the pending XIDs;
c) collect the last valid position.
```

`Binlog_recovery::recover()` 会扫描 binlog，收集完整事务的 XID，并截断不完整的尾部：[binlog.cc:6684](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6684)。

##### 用转账例子看

- 崩在 prepare 之后、binlog 之前：InnoDB 里是 prepared，binlog 没有 T1 的 XID → 回滚，余额不变。
- 崩在 binlog fsync 之后、引擎 commit 之前：binlog 有 T1 的 XID → 恢复时提交，余额一减一加，原子生效。
- 崩在引擎 commit 之后：事务已经提交，binlog 也有 XID，正常。
- 崩在 binlog 写入一半：binlog 尾部不完整，恢复截断；InnoDB prepared 但找不到完整 XID → 回滚。不会出现“扣了钱没加钱”。

#### 4. 组提交示例：T1、T2、T3 同一组

假设三个事务同一批进入 binlog group commit：

```text
T1: 1 号账户 -100
T2: 2 号账户 +100
T3: 3 号账户 +50
```

组提交过程：

1. 三个事务各自 prepare。
2. 一个 leader 统一 `ha_flush_logs(true)`。
3. leader 把三个事务的 binlog cache 一起写入 binlog，写三个 XID。
4. 一次 fsync（`sync_binlog=1`）。
5. leader 按顺序提交三个引擎事务。

崩溃结果：

- **binlog fsync 前崩**：binlog 组可能不完整，恢复截断；三个 prepared 都找不到完整 XID → 全部回滚。
- **binlog fsync 后、引擎 commit 前崩**：binlog 里有 T1/T2/T3 的 XID → 恢复逐个提交，三个事务都生效。
- **引擎 commit 到一半崩**：binlog 里三个 XID 都在；已提交的不再处理，未提交的用 XID 提交，最终三个都生效。

这就是组提交不会破坏 2PC 的原因：**组提交只合并“写 binlog / fsync / commit”的动作，不改变每个事务的 XID 和提交决定。**

#### 5. 参数不对，2PC 也救不了

2PC 只能保证“redo 和 binlog 的提交决定一致”，但前提是两边真的能落盘。

| 配置 | 风险 |
|---|---|
| `sync_binlog=0` | binlog 写 OS 缓存但不 fsync；OS 崩溃可能丢 binlog，而引擎已 commit → 副本/备份缺事务 |
| `innodb_flush_log_at_trx_commit=0` | redo 不保证每次提交落盘；OS 崩溃可能丢已提交事务 |
| `innodb_flush_log_at_trx_commit=2` | redo 写 OS 缓存，进程崩溃可存活，OS 崩溃可能丢 |
| `sync_binlog=1` + `innodb_flush_log_at_trx_commit=1` | 核心库常用，binlog 和 redo 都持久化，2PC 才有完整保障 |

注意：2PC 的“提交决定”在 binlog 里。如果 `sync_binlog=0`，binlog 可能根本不存在，恢复时就无法判断该提交还是回滚。

#### 6. MySQL 保证一致性，不只靠 2PC

Q6 主要讲 redo/binlog 的原子性，但完整的一致性还依赖：

| 层次 | 机制 |
|---|---|
| 原子性 | undo + rollback：事务失败恢复旧版本 |
| 持久性 | redo WAL + fsync；doublewrite 防页撕裂 |
| redo/binlog 一致 | 2PC + XID；binlog 作为协调者 |
| 隔离性 | MVCC + 行锁/next-key lock |
| 约束 | 主键/唯一索引/外键 |
| 复制一致性 | binlog 顺序、GTID、组提交、`sync_binlog` |
| 备份/PITR | 全量备份 + binlog 重放 |

所以“MySQL 怎么保证数据一致性”可以分层回答：

```text
单机事务原子性 → undo
崩溃后的持久性 → redo + doublewrite
redo 与 binlog 的原子性 → 2PC + XID
并发事务一致性 → MVCC + 锁
主从/备份一致性 → binlog + GTID + sync_binlog
```

#### 7. 常见误区

1. **“binlog 写完就提交引擎”**
   错。binlog 要先 fsync（`sync_binlog=1`），引擎才 commit。

2. **“binlog 有 XID 就一定提交”**
   只有在 binlog 完整、XID 事件完整时才算。恢复会先截断不完整尾部。

3. **“开了 2PC 就不会丢数据”**
   错。`sync_binlog=0` 或 `innodb_flush_log_at_trx_commit=0` 时，仍可能丢日志。

4. **“组提交会破坏事务顺序”**
   不会。组提交合并的是物理写/fsync/commit 动作，逻辑顺序和 XID 仍保留。

5. **“binlog 是数据文件”**
   binlog 是逻辑日志；崩溃恢复主要靠 redo，binlog 负责复制、PITR 和 2PC 的提交决定。

#### 8. 一句话记忆

```text
一笔事务，两个日志，三个阶段，四个崩溃点：

两个日志：redo、binlog
三个阶段：prepare redo → binlog 写 XID + fsync → 引擎 commit
四个崩溃点：prepare 前 / prepare 后 binlog 前 / binlog 后 commit 前 / commit 后

恢复看 binlog：
  有 XID → commit_by_xid
  没 XID → rollback_by_xid
```

#### 9. 设计目的：为什么 MySQL 要这样保证一致性？

> 前面讲“怎么做”，这里讲“为什么必须这么做”，以及这套设计的代价。

##### 9.1 问题本质：两套日志，两个持久化世界

MySQL 有两套独立日志：

- **redo log**：InnoDB 的物理/ physiological 日志，面向页恢复，负责崩溃后把数据页恢复到一致状态。
- **binlog**：MySQL 层的逻辑日志，面向复制、备份、PITR，记录 statement/row 事件。

它们服务不同消费者，格式不同，不能互相替代。但一笔事务可能同时修改 InnoDB 数据并写 binlog，于是产生一个核心问题：

> 怎么保证“引擎提交”和“binlog 写入”这两件事，要么都成功，要么都不成功？

这就是 2PC 要解决的问题。

##### 9.2 为什么必须 2PC

如果没有 2PC，只按某种顺序写两套日志，会出两类不一致：

| 崩溃场景 | 后果 |
|---|---|
| 先提交引擎，再写 binlog，写完 binlog 前崩溃 | 主库有数据，binlog/副本/备份没有这笔事务 |
| 先写 binlog，再提交引擎，提交引擎前崩溃 | binlog 有这笔事务，但引擎没有；如果不做恢复协调，副本和主库不一致 |

2PC 的做法是：

1. 引擎先进入 **prepared** 状态，但不提交。
2. binlog 写 XID 并落盘，形成“提交决定”。
3. 引擎再真正 commit。

关键源码：

- 2PC 入口：[handler.cc:1844](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L1844)
- InnoDB prepare + PREPARED 状态：[trx0trx.cc:3033](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L3033)
- binlog XID event：[binlog.cc:6972](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6972)
- 引擎 commit：[binlog.cc:7217](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7217)

##### 9.3 为什么让 binlog 当协调者（TC）

binlog 天然适合做协调者：

- 它是复制和 PITR 的源头，必须记录“这笔事务到底提交没有”。
- 它能看到所有引擎的提交决定。
- 它里面的 XID 可以作为“引擎 prepared 事务”和“binlog 提交记录”的关联键。

源码里 `ha_commit_trans()` 调用 `tc_log->prepare()` / `tc_log->commit()`：[handler.cc:1860](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L1860)

```cpp
  if (error || (error = tc_log->commit(thd, all))) {
    ha_rollback_trans(thd, all);
    error = 1;
    goto end;
  }
```

binlog 开启时，`MYSQL_BIN_LOG` 就是 TC_LOG 的实现；binlog 关闭时，不需要这套跨日志 2PC，引擎直接提交。

条件 `rw_ha_count > 1` 表示有多个事务参与者（InnoDB + binlog），才需要 2PC。

##### 9.4 为什么顺序必须是 prepare → binlog → engine commit

这个顺序不是随便定的，而是由“崩溃后谁能恢复谁”决定的：

- **引擎先 prepare**：崩溃后引擎知道这笔事务处于“待定”状态，可以根据 binlog 决定提交还是回滚。
- **binlog 先落盘**：binlog 是提交决定。只要 binlog 有完整 XID，即使引擎还没 commit，恢复时也能把引擎提交。
- **引擎最后 commit**：如果引擎先 commit、binlog 后写，崩溃可能导致主库有数据但 binlog/副本没有；反过来，binlog 先落盘、引擎后 commit，崩溃后可以用 binlog 补提交。

源码里 Stage #1 先 `ha_flush_logs(true)` 把 prepare redo 刷持久化，再写 binlog：[binlog_tc_log.cc:102](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L102)；Stage #2 再按 `sync_binlog` fsync：[binlog.cc:7327](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7327)。

一句话：

> **binlog 的 fsync 是提交点；引擎 commit 是提交点的“执行”。**

##### 9.5 为什么用 XID，而不是只靠 GTID

- **XID**：MySQL 内部事务 ID，引擎 prepare 时记录，binlog 的 `Xid_log_event` 也记录；它是引擎和 binlog 之间的“对账键”。
- **GTID**：复制身份，标识事务在复制拓扑中的位置；用于 GTID 复制、`gtid_executed`，但不是引擎 2PC 的对账键。

恢复时 `recover_one_internal_trx()` 用 binlog 收集到的 XID 集合判断：[sql/xa/recovery.cc:242](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/xa/recovery.cc#L242)

```cpp
  if (info.commit_list ? info.commit_list->count(xid) != 0
                       : tc_heuristic_recover == TC_HEURISTIC_RECOVER_COMMIT) {
```

XID 在 binlog 的 `commit_list` 里 → `commit_by_xid()`；不在 → `rollback_by_xid()`：[xa/recovery.cc:251](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/xa/recovery.cc#L251)。

GTID 负责“复制到哪里”，XID 负责“引擎和 binlog 是否同一笔事务”。

##### 9.6 为什么还要 group prepare / group commit

如果每笔事务都单独 prepare、单独 fsync、单独 commit，2PC 的成本会很高。group commit 的目的是：

- 把多笔事务的 prepare redo 一起刷；
- 把多笔事务的 binlog 一起写、一起 fsync；
- 把多笔事务的引擎 commit 一起做；
- 但不改变每笔事务的 XID、提交决定和逻辑顺序。

源码里 `Binlog_tc_log::prepare()` 设置 `HA_IGNORE_DURABILITY`：[binlog_tc_log.cc:58](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L58)，把单事务 fsync 推迟到 flush stage 的 `ha_flush_logs(true)`；随后 binlog group commit 的 FLUSH/SYNC/COMMIT 阶段批量处理。

设计目的：**用批量化摊薄 2PC 的 fsync 成本，同时保持每笔事务的原子性。**

##### 9.7 为什么参数必须配合：1/1 才安全

2PC 只协调“提交决定”，不负责“让日志一定落盘”。是否落盘由参数决定：

| 参数 | 作用 | 风险 |
|---|---|---|
| `sync_binlog=1` | 每组提交 fsync binlog | 安全，但有 fsync 成本 |
| `sync_binlog=0` | binlog 写 OS 缓存，不主动 fsync | OS 崩溃可能丢 binlog，主库已提交但副本/备份缺失 |
| `innodb_flush_log_at_trx_commit=1` | 每次提交 fsync redo | 安全，但 IO 成本高 |
| `innodb_flush_log_at_trx_commit=0/2` | 不保证每次提交落盘 | OS 崩溃可能丢已提交事务 |

所以核心库通常：

```text
sync_binlog=1
innodb_flush_log_at_trx_commit=1
```

2PC 保证的是“redo 和 binlog 的提交决定一致”，前提是这两边都能持久化。参数不对，2PC 也救不了。

##### 9.8 设计代价与权衡

| 设计选择 | 目的 | 代价 |
|---|---|---|
| prepare 阶段 | 让引擎有可恢复的“待定”状态 | 多一次 prepare、undo/redo 写入 |
| binlog 当 TC | 统一提交决定，服务复制/PITR | binlog 成为关键路径 |
| XID 关联 | 恢复时精确对账 | 需要额外 XID 事件和状态管理 |
| binlog 先于引擎 commit | 保证副本/备份不丢提交 | 引擎提交被推迟 |
| group commit | 摊薄 fsync 成本 | 组等待、延迟增加 |
| 1/1 持久化 | 最强崩溃安全 | IOPS/延迟成本高 |

运维启示：

- 核心库用 `sync_binlog=1` + `innodb_flush_log_at_trx_commit=1`。
- 监控 prepared XID / XA 事务，避免长期悬挂。
- 大事务会拉长 prepare/commit 窗口，增加恢复时间和锁持有时间。
- 复制链路的一致性还依赖 binlog 顺序、GTID、半同步/组复制，不要只盯着 2PC。

##### 9.9 一句话总结

> **MySQL 用 binlog 当协调者：引擎先 prepared，binlog 写 XID 并落盘，引擎再 commit；崩溃恢复按 XID 是否在 binlog 里决定 commit/rollback。用一次额外的 prepare 和 fsync，换取 redo、binlog、复制、备份之间的原子一致。**

这不是“免费的一致性”：它用额外的写入、fsync、组提交等待和 prepared 状态管理，换来了跨日志的原子性。

---

## Q7. Buffer Pool 的 LRU 为什么用 midpoint 插入？如何避免全表扫描污染？预读怎么做？

### 结论

InnoDB 用的不是严格 LRU，而是“young/old 两段 + midpoint 插入 + old_blocks_time”的抗扫描 LRU；新页先进入 old 区，只有经过时间检验的页才会晋升到 young 区。

### 源码依据

新页插入 LRU：`buf_LRU_add_block_low()`：[storage/innobase/buf/buf0lru.cc:862](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/buf/buf0lru.cc#L862)

```cpp
  if (!old || (UT_LIST_GET_LEN(buf_pool->LRU) < BUF_LRU_OLD_MIN_LEN)) {
    UT_LIST_ADD_FIRST(buf_pool->LRU, bpage);

    bpage->freed_page_clock = buf_pool->freed_page_clock;
  } else {
#ifdef UNIV_LRU_DEBUG
    /* buf_pool->LRU_old must be the first item in the LRU list
    whose "old" flag is set. */
    ut_a(buf_pool->LRU_old->old);
    ut_a(!UT_LIST_GET_PREV(LRU, buf_pool->LRU_old) ||
         !UT_LIST_GET_PREV(LRU, buf_pool->LRU_old)->old);
    ut_a(!UT_LIST_GET_NEXT(LRU, buf_pool->LRU_old) ||
         !UT_LIST_GET_NEXT(LRU, buf_pool->LRU_old)->old);
#endif /* UNIV_LRU_DEBUG */
    UT_LIST_INSERT_AFTER(buf_pool->LRU, buf_pool->LRU_old, bpage);

    buf_pool->LRU_old_len++;
  }
```

默认 old 区比例：`100 * 3 / 8`，即约 37%：[storage/innobase/handler/ha_innodb.cc:23108](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L23108)

```cpp
static MYSQL_SYSVAR_UINT(
    old_blocks_pct, innobase_old_blocks_pct, PLUGIN_VAR_RQCMDARG,
    "Percentage of the buffer pool to reserve for 'old' blocks.", nullptr,
    innodb_old_blocks_pct_update, 100 * 3 / 8, 5, 95, 0);
```

`innodb_old_blocks_time` 默认 1000ms：[ha_innodb.cc:23113](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L23113)

```cpp
static MYSQL_SYSVAR_UINT(
    old_blocks_time, buf_LRU_old_threshold, PLUGIN_VAR_RQCMDARG,
    "Move blocks to the 'new' end of the buffer pool if the first access"
    " was at least this many milliseconds ago."
    " The timeout is disabled if 0.",
    nullptr, nullptr, 1000, 0, UINT32_MAX, 0);
```

页是否晋升：`buf_page_peek_if_too_old()`：[storage/innobase/include/buf0buf.ic:180](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/buf0buf.ic#L180)

```cpp
static inline bool buf_page_peek_if_too_old(const buf_page_t *bpage) {
  buf_pool_t *buf_pool = buf_pool_from_bpage(bpage);

  if (buf_pool->freed_page_clock == 0) {
    /* If eviction has not started yet, do not update the
    statistics or move blocks in the LRU list.  This is
    either the warm-up phase or an in-memory workload. */
    return false;
  } else if (get_buf_LRU_old_threshold() != std::chrono::seconds::zero() &&
             bpage->old) {
    const auto access_time = buf_page_is_accessed(bpage);

    if (access_time != std::chrono::steady_clock::time_point{} &&
        (std::chrono::steady_clock::now() - access_time) >=
            get_buf_LRU_old_threshold()) {
      return true;
    }

    buf_pool->stat.n_pages_not_made_young++;
    return false;
  } else {
    return (!buf_page_peek_if_young(bpage));
  }
}
```

线性预读：`buf_read_ahead_linear()`：[storage/innobase/buf/buf0rea.cc:317](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/buf/buf0rea.cc#L317)，按 extent 边界检测顺序访问模式。

### 抗扫描原理

全表扫描会在短时间内访问大量页；这些页先进入 old 区，如果它们在 `old_blocks_time` 内再次被访问，也不会立刻晋升。扫描结束后，old 区里的冷页优先被淘汰，热数据还在 young 区。这比严格 LRU 更抗“一次性大查询把 buffer pool 冲掉”。

### 追问准备

- 为什么不用严格 LRU
- `innodb_old_blocks_pct` 调大/调小的效果
- 多 buffer pool instance 如何减少锁竞争
- `innodb_buffer_pool_size` 与命中率
- 预读阈值 `innodb_read_ahead_threshold`

---

## Q8. Change Buffer 是什么？为什么唯一二级索引不能缓冲？什么时候 merge？

### 结论

Change Buffer 把“二级索引页不在 buffer pool 时的插入/删除标记”缓存起来，避免随机读页；它只适用于非唯一二级索引的插入（删除可以例外），merge 发生在页被读入、页创建和后台 contract 时。

### 源码依据

是否允许缓冲：`ibuf_should_try()`：[storage/innobase/include/ibuf0ibuf.ic:116](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/ibuf0ibuf.ic#L116)

```cpp
static inline bool ibuf_should_try(
    dict_index_t *index,     /*!< in: index where to insert */
    ulint ignore_sec_unique) /*!< in: if != 0, we should
                             ignore UNIQUE constraint on
                             a secondary index when we
                             decide */
{
  return (innodb_change_buffering != IBUF_USE_NONE && ibuf->max_size != 0 &&
          index->space != dict_sys_t::s_dict_space_id &&
          !index->is_clustered() && !dict_index_is_spatial(index) &&
          !dict_index_has_desc(index) &&
          index->table->quiesce == QUIESCE_NONE &&
          (ignore_sec_unique || !dict_index_is_unique(index)) &&
          srv_force_recovery < SRV_FORCE_NO_IBUF_MERGE);
}
```

插入入口 `ibuf_insert()`：[storage/innobase/ibuf/ibuf0ibuf.cc:3263](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/ibuf/ibuf0ibuf.cc#L3263)，注释明确“聚簇或唯一索引不做”：[ibuf0ibuf.cc:3253](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/ibuf/ibuf0ibuf.cc#L3253)

```cpp
/** Buffer an operation in the insert/delete buffer, instead of doing it
directly to the disk page, if this is possible. Does not do it if the index
is clustered or unique.
```

真正写入 `ibuf_insert_low()`：[ibuf0ibuf.cc:2958](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/ibuf/ibuf0ibuf.cc#L2958)

### 为什么唯一二级索引不能缓冲插入

唯一索引插入必须检查唯一性，必须读叶子页；如果先缓存起来，就无法在插入时判断重复。这里有个容易漏掉的细节：删除（delete-mark）可以缓冲，因为删除不需要唯一性检查。B+ 树搜索里 `ibuf_should_try(index, btr_op != BTR_INSERT_OP)` 就是这个意思：[storage/innobase/btr/btr0cur.cc:945](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0cur.cc#L945)

```cpp
    if (btr_op != BTR_NO_OP &&
        ibuf_should_try(index, btr_op != BTR_INSERT_OP)) {
      /* Try to buffer the operation if the leaf
      page is not in the buffer pool. */

      fetch = btr_op == BTR_DELETE_OP ? Page_fetch::IF_IN_POOL_OR_WATCH
                                      : Page_fetch::IF_IN_POOL;
    }
```

### merge 时机

页被读入时 merge：`buf_page_get_gen()` 里调用 `ibuf_merge_or_delete_for_page()`：[storage/innobase/buf/buf0buf.cc:4073](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/buf/buf0buf.cc#L4073)

```cpp
      ibuf_merge_or_delete_for_page(block, m_page_id, &m_page_size, true);
```

页创建时 merge：[buf0buf.cc:5238](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/buf/buf0buf.cc#L5238)

```cpp
    ibuf_merge_or_delete_for_page(nullptr, page_id, &page_size, true);
```

预读时 merge：[storage/innobase/buf/buf0rea.cc:605](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/buf/buf0rea.cc#L605)

```cpp
      ibuf_merge_or_delete_for_page(nullptr, page_id, nullptr, false);
```

后台 contract：`ibuf_contract()`：[storage/innobase/ibuf/ibuf0ibuf.cc:2365](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/ibuf/ibuf0ibuf.cc#L2365)

### 收益与代价

- 把二级索引的随机写变成 change buffer 的顺序写，减少随机读页
- change buffer 自身是持久化的，并受 redo 保护；崩溃后不会丢
- 代价是页被读入时要 merge，增加读延迟；change buffer 太大也会占用 buffer pool
- 参数：`innodb_change_buffering`、`innodb_change_buffer_max_size`（默认 25%）

### 追问准备

- change buffer、redo、doublewrite 三者的区别
- 为什么二级索引多会放大写放大
- 唯一索引和非唯一索引在写入路径上的差异

---

## Q9. InnoDB 的 B+ 树怎么组织？为什么选 B+ 树？页分裂怎么发生？为什么推荐自增主键？

### 结论

InnoDB 以 16KB 页为节点，非叶子只存键和页指针，叶子存数据并链表相连；B+ 树扇出大、树矮、范围扫描友好。页分裂的方向由插入模式决定，自增主键能让分裂偏向右侧，保持页填充率。

### 源码依据

B+ 树搜索：`btr_cur_search_to_nth_level()`：[storage/innobase/btr/btr0cur.cc:618](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0cur.cc#L618)

```cpp
void btr_cur_search_to_nth_level(
    dict_index_t *index,   /*!< in: index */
    ulint level,           /*!< in: the tree level of search */
    const dtuple_t *tuple, /*!< in: data tuple; NOTE: n_fields_cmp in
                           tuple must be set so that it cannot get
                           compared to the node ptr page number field! */
    page_cur_mode_t mode,  /*!< in: PAGE_CUR_L, ...;
                           Inserts should always be made using
                           PAGE_CUR_LE to search the position! */
```

自适应哈希索引的命中统计就在这个函数附近：[btr0cur.cc:126](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0cur.cc#L126)。

页分裂：`btr_page_split_and_insert()`：[storage/innobase/btr/btr0btr.cc:2315](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L2315)

分裂前先尝试插入右兄弟页，避免不必要的分裂：[btr0btr.cc:2383](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L2383)

```cpp
  /* try to insert to the next page if possible before split */
  rec =
      btr_insert_into_right_sibling(flags, cursor, offsets, *heap, tuple, mtr);

  if (rec != nullptr) {
    return (rec);
  }
```

分裂方向选择：[btr0btr.cc:2407](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L2407)

```cpp
  } else if (btr_page_get_split_rec_to_right(cursor, &split_rec)) {
    direction = FSP_UP;
    hint_page_no = page_no + 1;

  } else if (btr_page_get_split_rec_to_left(cursor, &split_rec)) {
    direction = FSP_DOWN;
    hint_page_no = page_no - 1;
    ut_ad(split_rec);
  } else {
    direction = FSP_UP;
    hint_page_no = page_no + 1;
```

如果插入模式是“连续向右”，`btr_page_get_split_rec_to_right()` 会把新记录分到新页，左页尽量填满：[btr0btr.cc:1713](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L1713)

```cpp
  if (page_header_get_ptr(page, PAGE_LAST_INSERT) == insert_point) {
    rec_t *next_rec;

    next_rec = page_rec_get_next(insert_point);

    if (page_rec_is_supremum(next_rec)) {
    split_at_new:
      /* Split at the new record to insert */
      *split_rec = nullptr;
    } else {
      rec_t *next_next_rec = page_rec_get_next(next_rec);
      if (page_rec_is_supremum(next_next_rec)) {
        goto split_at_new;
      }

      /* If there are >= 2 user records up from the insert
      point, split all but 1 off. We want to keep one because
      then sequential inserts can use the adaptive hash
      index, as they can do the necessary checks of the right
      search position just by looking at the records on this
      page. */

      *split_rec = next_next_rec;
    }

    return true;
  }
```

新页分配、搬记录、挂到父节点（2434、2484）。

根分裂：`btr_root_raise_and_insert()`：[btr0btr.cc:1492](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L1492)，根页清空、层级 +1，树高增加。

```cpp
rec_t *btr_root_raise_and_insert(
    uint32_t flags,        /*!< in: undo logging and locking flags */
    btr_cur_t *cursor,     /*!< in: cursor at which to insert: must be
                           on the root page; when the function returns,
                           the cursor is positioned on the predecessor
                           of the inserted record */
    ulint **offsets,       /*!< out: offsets on inserted record */
    mem_heap_t **heap,     /*!< in/out: pointer to memory heap, or NULL */
    const dtuple_t *tuple, /*!< in: tuple to insert */
    mtr_t *mtr)            /*!< in: mtr */
```

### 为什么选 B+ 树

- 非叶子只存键，扇出大；16KB 页、千万级数据通常 3~4 层
- 叶子链表天然支持范围扫描、ORDER BY
- 所有数据都在叶子，查询路径稳定
- B 树内部节点也存数据，扇出小、树更高；哈希索引不支持范围和排序。InnoDB 的自适应哈希索引只是内存中的等值查找加速，不是替代 B+ 树。

### 自增主键为什么好

- 插入总是落在最右叶子，触发“向右分裂”，左页保持高填充率，页利用率高
- 随机主键会导致中间分裂，页平均填充率下降，产生更多碎片和随机 IO
- InnoDB 二级索引叶子存主键值；主键越宽，所有二级索引都越大。所以“自增 + 短整型”通常是最佳实践

### 追问准备

- 页分裂和页合并
- `innodb_page_size` 的影响
- 为什么 `OPTIMIZE TABLE` 能回收空间
- UUID 主键的优化方案（有序 UUID、前缀索引等）

### Q9 追问：通俗理解 B+ 树、LSM 树与两者区别

> 先记住两句话：
>
> - **B+ 树 = 一本排好序的多级目录书**：查目录定位到页，页内再二分/顺序找。
> - **LSM 树 = 先顺序记账、再后台合并的账本**：写内存和日志，满了刷成有序文件，后台把有序文件合并。

#### 1. B+ 树：用“图书馆索引”来理解

##### 1.1 结构长什么样

```text
                 [ 根页：10 | 20 ]
                /       |        \
      [内部页：1..9]  [内部页：10..19]  [内部页：20..]
        /   \           /   \            /   \
     [叶子] <-> [叶子] <-> [叶子] <-> [叶子] <-> [叶子]
     存数据      存数据      存数据      存数据      存数据
```

InnoDB 里：

- 每个节点是一个 **页**，默认 16KB。
- **非叶子页**：只存“键 + 子页号”，相当于目录。
- **叶子页**：存真正的记录；叶子页之间用指针串成一条有序链表。
- 所有叶子在同一层，树是平衡的。

##### 1.2 查询怎么走

假设找 `id = 13`：

1. 从根页开始，页内二分查找，发现 13 在 10 和 20 之间，走中间子页。
2. 到内部页继续比较，找到 13 所在的叶子页。
3. 到叶子页找到 `id = 13` 的记录。

范围查询 `id BETWEEN 10 AND 19`：

1. 定位到 `id = 10` 的叶子。
2. 沿着叶子页的链表一直往右扫，直到超过 19。

这就是 B+ 树适合范围查询、`ORDER BY`、`LIMIT` 的原因：**叶子有序且相连**。

##### 1.3 为什么它快

- **扇出大**：一个内部页能放很多键和页号，树很矮；千万级数据通常 3～4 层。
- **路径稳定**：所有数据都在叶子，任何查询都走“根到叶子”同样层数。
- **范围友好**：叶子链表直接顺序扫。
- **页内有序**：页内可以二分查找，不需要全页扫描。

##### 1.4 插入和页分裂

插入一条记录，如果目标叶子页满了：

- 申请一个新页；
- 把原页的一部分记录搬到新页；
- 修改父页的指针；
- 如果父页也满了，继续向上分裂；
- 根页分裂时，树高 +1。

源码：

- 搜索：`btr_cur_search_to_nth_level()`：[storage/innobase/btr/btr0cur.cc:618](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0cur.cc#L618)
- 页分裂：`btr_page_split_and_insert()`：[storage/innobase/btr/btr0btr.cc:2315](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L2315)
- 连续向右插入时的“右分裂”优化：`btr_page_get_split_rec_to_right()`：[btr0btr.cc:1713](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L1713)
- 根分裂：`btr_root_raise_and_insert()`：[btr0btr.cc:1492](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L1492)

##### 1.5 聚簇索引和二级索引

- **聚簇索引**：主键 B+ 树，叶子直接存整行数据。表就是这棵树。
- **二级索引**：另一棵 B+ 树，叶子存“二级键 + 主键值”。
- 通过二级索引查 `SELECT *`：先在二级索引找到主键，再回聚簇索引取整行，叫**回表**。

所以：

- 为什么推荐**自增主键**：插入总在最右叶子，触发右分裂，左页尽量填满，页利用率高，随机 IO 少。
- 为什么随机主键/UUID 不好：插入分散到各个叶子，频繁中间分裂，页填充率下降，碎片和随机 IO 增加。
- 为什么主键不能太长：二级索引叶子都要存主键值，主键越宽，所有二级索引越大。

##### 1.6 为什么不用 B 树或哈希

- **B 树**：内部节点也存数据，扇出比 B+ 树小，树更高；范围查询还要中序遍历，不如叶子链表直接。
- **哈希**：等值查找快，但不支持范围、排序、最左前缀；InnoDB 的 AHI 只是内存中的等值加速，不是主索引结构。

#### 2. LSM 树：用“记账本 + 定期合并”来理解

LSM = Log-Structured Merge-tree，不是一棵传统的树，而是：

> **内存表 + 预写日志 + 多层有序文件 + 后台合并（compaction）**

##### 2.1 核心组件

```text
写入：
  WAL（预写日志，保证持久化）
    +
  MemTable（内存中的有序表，如跳表/红黑树）
        |
        | MemTable 满了
        v
  Immutable MemTable → flush 成 L0 SSTable
        |
        | 后台 compaction
        v
  L1 → L2 → L3 → Ln（每层有序，通常越来越大）
```

- **WAL**：先顺序写日志，保证崩溃可恢复。
- **MemTable**：内存中按 key 有序，写入非常快。
- **SSTable**：磁盘上的有序文件；L0 文件之间可能有重叠，L1 以下通常不重叠。
- **Compaction**：后台把多个有序文件归并，合并成更大的有序文件，顺手清理旧版本和删除标记。

##### 2.2 写流程

1. 写 WAL（顺序追加）。
2. 写 MemTable（内存有序结构）。
3. MemTable 满了 → 变成 Immutable MemTable → 刷成 L0 SSTable。
4. 后台 compaction 把 L0/L1/L2… 的文件归并。

所以 LSM 的写基本是**顺序写**，没有 B+ 树的“原地改页 + 页分裂”。

##### 2.3 读流程

要读一个 key，可能需要查：

1. MemTable
2. Immutable MemTable
3. L0 的多个 SSTable（可能重叠）
4. L1、L2……每层做二分/索引查找
5. 用 Bloom Filter 快速排除“不存在的文件”
6. 多个版本按序号/时间戳合并，取最新版本；遇到 tombstone 表示删除

所以 LSM 的读可能比 B+ 树多查几个地方，这叫**读放大**。

##### 2.4 删除和更新

- **更新**：不是原地改，而是追加一个新版本。
- **删除**：写一个 tombstone（删除标记），真正的物理删除等 compaction 合并时做。

##### 2.5 优缺点

**优点：**

- 写吞吐高：顺序写 WAL + MemTable，没有随机页修改和页分裂。
- 压缩效果好：SSTable 是有序的，适合块压缩。
- 适合写多读少、日志、时序、KV、批量导入。

**缺点：**

- **读放大**：可能要查多层、多文件，依赖 Bloom Filter。
- **写放大**：compaction 会反复重写数据。
- **空间放大**：旧版本、tombstone 在 compaction 前会占空间。
- **延迟抖动**：compaction 可能抢占 IO/CPU，造成毛刺。
- 事务/锁模型和 B+ 树引擎不同。

典型代表：RocksDB、LevelDB、MyRocks（MySQL + RocksDB）、TiKV、Cassandra、HBase。

#### 3. B+ 树 vs LSM 树

| 维度 | B+ 树（InnoDB） | LSM 树（RocksDB/MyRocks 等） |
|---|---|---|
| 数据布局 | 原地更新的页，叶子链表 | 内存表 + 多层不可变有序文件 |
| 写入 | 修改页，可能页分裂 | 顺序写 WAL/MemTable，后台 compaction |
| 读取 | 根到叶子一次下降 | 查 MemTable + 多层 SSTable，读放大 |
| 范围查询 | 叶子链表直接扫，效率高 | 多路有序文件归并，成本较高 |
| 更新/删除 | 原地更新/delete-mark | 追加新版本/写 tombstone，compaction 清理 |
| 读放大 | 低，约树高 | 较高，靠 Bloom Filter/索引缓解 |
| 写放大 | 页分裂、redo | compaction 重写 |
| 空间放大 | 页填充率、碎片 | 旧版本、tombstone |
| 延迟 | 较稳定 | compaction 可能造成毛刺 |
| 事务/锁 | 页锁存、next-key lock、MVCC | 引擎自定义，通常基于序列号/MVCC |
| 适合场景 | 读多写少、范围查询、强事务 OLTP | 写多读少、高吞吐写入、压缩、KV |

#### 4. 一句话选型

```text
读多、范围查询多、事务强、延迟稳定 → B+ 树（InnoDB）
写多、顺序写多、压缩要求高、可接受后台合并 → LSM 树（RocksDB/MyRocks）
```

两者不是“谁更高级”，而是针对不同 workload 的取舍：

- B+ 树：**读和范围查询友好，写入要改页，可能分裂**。
- LSM 树：**写入和压缩友好，读取要合并，后台 compaction 有成本**。

#### 5. 面试速记

```text
B+ 树：
  多级目录 + 叶子存数据 + 叶子链表
  树矮、扇出大、范围查询快
  插入可能页分裂，随机写有成本
  InnoDB 聚簇索引叶子存整行，二级索引叶子存主键

LSM 树：
  WAL + MemTable + 多层 SSTable + compaction
  写是顺序追加，读要查多层
  删除是 tombstone，更新是追加新版本
  写放大/读放大/空间放大三者权衡
```

---

## Q10. 长事务为什么危险？purge 怎么工作？history list length 是什么？

### 结论

purge 只能清理“不被任何活跃 ReadView 需要”的 undo；长事务（尤其是 RR 只读事务）会钉住最老视图，导致 undo 无法回收、history list 暴涨，进而拖慢写入、膨胀表空间和二级索引。

### 源码依据

purge 主流程 `trx_purge()`：[storage/innobase/trx/trx0purge.cc:1905](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L1905)

```cpp
ulint trx_purge(ulint n_purge_threads, /*!< in: number of purge tasks
                                       to submit to the work queue */
                ulint batch_size,      /*!< in: the maximum number of records
                                       to purge in one batch */
                bool truncate)         /*!< in: truncate history if true */
```

purge 队列：按事务号排序，取出最老的已提交事务：[trx0purge.cc:134](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L134)

```cpp
      if (m_trx_undo_rsegs.get_trx_no() == UINT64_UNDEFINED) {
        m_trx_undo_rsegs = purge_sys->purge_queue->top();
      } else if (purge_sys->purge_queue->top().get_trx_no() ==
                 m_trx_undo_rsegs.get_trx_no()) {
        m_trx_undo_rsegs.insert(purge_sys->purge_queue->top());
      } else {
        break;
      }
```

最老视图与可清理下限：`trx_purge_update_oldest_needed()`：[trx0purge.cc:261](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L261)

```cpp
  trx_sys->mvcc->clone_oldest_view(purge_sys->view);
  ut_a(purge_sys->view != nullptr);
```

```cpp
  const auto needed_by_purge_view = purge_sys->view->get_lowest_needed_trx_no();
```

```cpp
  const auto needed_by_persistor =
      clone_sys->get_gtid_persistor().get_oldest_trx_no();
  purge_sys->m_lowest_needed_trx_no =
      std::min(needed_by_purge_view, needed_by_persistor);
```

截断 history 时不能超过这个下限：[trx0purge.cc:1096](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L1096)

```cpp
  const auto lowest_needed_trx_no = purge_sys->m_lowest_needed_trx_no;
  /* We play safe and set the truncate limit at most to the purge view
  low_limit number, though this is not necessary */

  if (limit->trx_no >= lowest_needed_trx_no) {
    limit->trx_no = lowest_needed_trx_no;
    limit->undo_no = 0;
    limit->undo_rseg_space = SPACE_UNKNOWN;
  }
```

purge 线程批量取 undo 记录：[trx0purge.cc:1718](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L1718)

```cpp
static ulint trx_purge_attach_undo_recs(const ulint n_purge_threads,
                                        ulint batch_size) {
```

purge 落后时会延迟 DML：`srv_dml_needed_delay = trx_purge_dml_delay()`：[trx0purge.cc:1916](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L1916)

```cpp
  srv_dml_needed_delay = trx_purge_dml_delay();
```

### 长事务的危害链

1. 长事务持有老 ReadView，`m_low_limit_no` 停留在很早的位置
2. purge 无法清理这之后的 undo
3. history list length 持续增长（`SHOW ENGINE INNODB STATUS` 可见）
4. undo 表空间/ibdata 膨胀，purge 需要扫描的 undo 越来越多
5. 二级索引里的 delete-mark 记录无法物理删除，索引膨胀，查询变慢
6. 严重时 `innodb_max_purge_lag` 会主动延迟 DML，业务写入抖动

### 注意

只读的长事务也会钉住视图；`START TRANSACTION WITH CONSISTENT SNAPSHOT` 之后不提交，同样会阻塞 purge。

### 追问准备

- 如何定位长事务（`information_schema.innodb_trx`、`performance_schema`）
- `innodb_purge_threads` 怎么调
- `innodb_max_purge_lag` 的副作用
- 为什么 history list length 高不一定是磁盘问题

---

## Q11. MySQL 的 Commit_order_manager 是什么？它如何保证副本提交顺序？

### 结论

`Commit_order_manager` 是 replica MTS（多线程复制）的“提交排队器”。worker 线程可以并行执行事务，但提交必须按照 relay log 中的顺序进行。它维护每个 channel 的提交队列，用 MDL wait-for 图实现等待/唤醒，并与 binlog group commit 配合。

它和 `Commit_stage_manager` 不是一回事：

- `Commit_order_manager`：管 **replica worker 的提交顺序**
- `Commit_stage_manager`：管 **binlog group commit 的 FLUSH/SYNC/COMMIT 阶段**

两者在 `MYSQL_BIN_LOG::ordered_commit()` 的 Stage #0 交汇。

### 1. 为什么需要它

MTS 下，coordinator 按 relay log 顺序把事务分发给 worker，但 worker 执行速度不同，完成和提交的顺序可能乱掉。

乱序提交会带来两个问题：

1. **破坏源端的应用约束**
   - 源端 T1 先插入 table1，T2 再读 table1 写 table2。
   - 如果副本上 T2 先提交，table2 可能缺少 T1 的数据。

2. **GTID 出现空洞**
   - 乱序提交会让 `gtid_executed` 产生临时区间空洞。
   - 区间越多，GTID 状态维护成本越高。

源码注释里也明确写了这两个动机：[sql/rpl_replica_commit_order_manager.cc:219](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L219)。

参数 `replica_preserve_commit_order` 默认开启：[sql/sys_vars.cc:4099](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sys_vars.cc#L4099)

```cpp
static Sys_var_bool Sys_replica_preserve_commit_order(
    "replica_preserve_commit_order",
    "Force replication worker threads to commit in the same order as on the "
    "source. Enabled by default",
    PERSIST_AS_READONLY GLOBAL_VAR(opt_replica_preserve_commit_order),
    CMD_LINE(OPT_ARG, OPT_REPLICA_PRESERVE_COMMIT_ORDER), DEFAULT(true),
```

只有 `preserve=ON` 且 worker 数大于 1 才创建 manager：[sql/rpl_replica.cc:7179](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica.cc#L7179)

```cpp
      // Only use replica preserve commit order if more than 1 worker exists
      if (opt_replica_preserve_commit_order && !rli->is_parallel_exec() &&
          rli->get_applier_worker_count() > 1) {
        std::size_t com_workers = rli->get_applier_worker_count();
        commit_order_mngr = new Commit_order_manager(com_workers);
      }
```

### 2. 核心数据结构

#### 2.1 Commit_order_manager：每个 channel 一个

类定义：[sql/rpl_replica_commit_order_manager.h:198](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.h#L198)

核心成员：

```cpp
  std::atomic<bool> m_rollback_trx;
  /* It stores order commit order information of all workers. */
  cs::apply::Commit_order_queue m_workers;
```

- `m_rollback_trx`：全局回滚标志。某个 worker 非可重试失败后，后续 worker 都要回滚。
- `m_workers`：提交顺序队列，每个 worker 一个 node。

manager 通过 `Relay_log_info::commit_order_mngr` 挂在 channel 上：[sql/rpl_rli.h:1750](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_rli.h#L1750)

#### 2.2 Commit_order_queue：worker 节点 + 顺序号

队列定义：[sql/changestreams/apply/commit_order_queue.h:55](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/changestreams/apply/commit_order_queue.h#L55)

每个 worker 节点有状态：

```cpp
  enum class enum_worker_stage {
    REGISTERED,         // 事务已交给 worker，开始 apply
    FINISHED_APPLYING,  // 事务执行完成
    REQUESTED_GRANT,    // 请求提交令牌
    WAITED,             // 已等到提交令牌
    WAITED_OVERTAKE,    // 允许乱序提交（GR view change 例外）
    FINISHED            // 已提交，节点空闲
  };
```

节点还保存：

- `m_worker_id`
- `m_mdl_context`
- `m_stage`
- `m_commit_sequence_nr`：提交请求序号
- `m_next_commit_sequence_nr`：后一个 worker 的序号

为什么需要序号？因为队列可能并发变化，必须保证 **只有当前 worker 能唤醒它的直接后继**，不能随便唤醒。序号机制在 [commit_order_queue.h:90](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/changestreams/apply/commit_order_queue.h#L90) 有详细注释。

队列底层是 `Integrals_lockfree_queue`，外层用 `Shared_spin_lock` 协调 `push/pop` 与 `remove/freeze`：[commit_order_queue.h:360](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/changestreams/apply/commit_order_queue.h#L360)

#### 2.3 Parallel_worker_context：worker 抽象

manager 不直接依赖 `Slave_worker`，而是依赖 `Parallel_worker_context`：[sql/changestreams/apply/parallel_worker_context.h:47](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/changestreams/apply/parallel_worker_context.h#L47)

它提供：

- `get_worker_id()`
- `get_transaction_ctx()`：返回 THD
- `get_trx_id()`：事务序号
- `is_same_channel()`
- `found_commit_order_deadlock()`
- `can_be_retried()`
- `is_csa()`：是否 Change Streams Apply worker

这样 MTS worker 和 CSA worker 可以共用同一套提交顺序管理。

### 3. 状态机

头文件里有一张完整状态图：[rpl_replica_commit_order_manager.h:60](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.h#L60)

简化成 Mermaid：

```mermaid
stateDiagram-v2
    [*] --> FINISHED
    FINISHED --> REGISTERED: register_trx()
    REGISTERED --> FINISHED_APPLYING: wait() 开始
    FINISHED_APPLYING --> WAITED: 队首 / 获得 GRANT
    FINISHED_APPLYING --> REQUESTED_GRANT: 不是队首
    REQUESTED_GRANT --> WAITED: MDL GRANTED
    REQUESTED_GRANT --> WAITED_OVERTAKE: GR view change 允许超车
    WAITED --> FINISHED: finish_one()
    WAITED_OVERTAKE --> FINISHED: remove()
```

关键点：

- **REGISTERED**：coordinator 刚把事务交给 worker，worker 可以开始 apply。
- **FINISHED_APPLYING**：事务执行完了，准备提交。
- 如果它是队列第一个，直接进入 **WAITED**。
- 如果不是第一个，进入 **REQUESTED_GRANT**，在 MDL wait 图上等前一个 worker 唤醒。
- 前一个 worker 提交完成后，通过 **finish_one()** 把 `MDL_wait::GRANTED` 设置给下一个 worker。
- 最后进入 **FINISHED**，worker 可以接下一个事务。

### 4. 注册：coordinator 把事务挂到队列

coordinator 分发事务时调用 `register_trx()`：[sql/rpl_mta_submode.cc:631](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_mta_submode.cc#L631)

```cpp
    if (rli->get_commit_order_manager() != nullptr && worker != nullptr)
      rli->get_commit_order_manager()->register_trx(worker);
```

实现：[sql/rpl_replica_commit_order_manager.cc:66](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L66)

```cpp
  /* only transition allowed: FINISHED -> REGISTERED */
  assert(this->m_workers[worker->get_worker_id()].m_stage ==
         cs::apply::Commit_order_queue::enum_worker_stage::FINISHED);
  this->m_workers[worker->get_worker_id()].m_stage =
      cs::apply::Commit_order_queue::enum_worker_stage::REGISTERED;
  this->m_workers.push(worker->get_worker_id());
```

`push()` 会给这个 worker 分配一个单调递增的提交序号：[sql/changestreams/apply/commit_order_queue.cc:170](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/changestreams/apply/commit_order_queue.cc#L170)

```cpp
void cs::apply::Commit_order_queue::push(value_type index) {
  lock::Shared_spin_lock::Guard const push_sentry{
      this->m_push_pop_lock,
      lock::Shared_spin_lock::enum_lock_acquisition::SL_SHARED};
  assert(this->m_workers[index].m_commit_sequence_nr == Node::NO_SEQUENCE_NR);
  sequence_type next{Node::NO_SEQUENCE_NR};
  do {
    next = this->m_commit_sequence_generator->fetch_add(1);
  } while (next <= Node::SEQUENCE_NR_FROZEN);
  this->m_workers[index].m_commit_sequence_nr->store(next);
  this->m_workers[index].m_next_commit_sequence_nr->store(
      get_next_sequence_nr(next));
  this->m_commit_queue << index;
  assert(this->m_commit_queue.get_state() !=
         Commit_order_queue::queue_type::enum_queue_state::NO_SPACE_AVAILABLE);
  this->m_commit_queue.clear_state();
}
```

所以队列顺序就是 coordinator 分发事务的顺序，也就是 relay log 顺序。

### 5. 等待：不是条件变量，而是 MDL wait 图

worker 执行完事务，准备提交时，进入 `wait()`：[sql/rpl_replica_commit_order_manager.cc:297](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L297)

```cpp
bool Commit_order_manager::wait(Parallel_worker_context *worker) {
  if (this->m_workers[worker->get_worker_id()].m_stage ==
      cs::apply::Commit_order_queue::enum_worker_stage::REGISTERED) {

    if (this->wait_on_graph(worker)) return true;
```

`wait_on_graph()` 是核心：[rpl_replica_commit_order_manager.cc:80](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L80)

```cpp
  if (this->m_workers.front() != worker->get_worker_id()) {
    if (worker->found_commit_order_deadlock()) {
      /* purecov: begin inspected */
      rollback_status = true;
      return true;
      /* purecov: end */
    }
    this->m_workers[worker->get_worker_id()].m_stage =
        cs::apply::Commit_order_queue::enum_worker_stage::REQUESTED_GRANT;
```

```cpp
    Commit_order_lock_graph ticket{
        worker_thd->mdl_context, *this,
        static_cast<std::uint32_t>(worker->get_worker_id())};
    worker_thd->mdl_context.will_wait_for(&ticket);
    worker_thd->mdl_context.find_deadlock();
```

然后它在 MDL wait 上循环等待，每次 1 秒：

```cpp
      wait_status = worker_thd->mdl_context.m_wait.timed_wait(
          worker_thd, &abs_timeout, false,
          &stage_worker_waiting_for_its_turn_to_commit);
```

为什么用 MDL wait，而不是普通 condition variable？

因为 worker 在等提交顺序时，可能同时持有行锁，而其他非 worker 线程可能持有 MDL 锁并等待这个 worker。普通的提交队列条件变量无法被 MDL 死锁检测器看到，会形成“看不见的环”。把提交等待建模成 `MDL_wait_for_subgraph` 后，MDL 死锁检测器就能把提交顺序等待和 MDL 等待放在同一张图里检测。

`Commit_order_lock_graph` 就是这张“票”：[rpl_replica_commit_order_manager.h:445](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.h#L445)

```cpp
class Commit_order_lock_graph : public MDL_wait_for_subgraph {
 public:
  bool accept_visitor(MDL_wait_for_graph_visitor *dvisitor) override;
  uint get_deadlock_weight() const override;
```

`accept_visitor()` 会调用 manager 的 `visit_lock_graph()`，遍历当前 worker 之前的所有 worker，检查它们的 MDL context 是否形成依赖边：[rpl_replica_commit_order_manager.cc:630](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L630)

```cpp
  auto src_worker_id = wait_for_commit.get_worker_id();
  for (auto validate : validators) {
    raii::Sentry<> freeze_guard{[&]() -> void { this->m_workers.unfreeze(); }};
    this->m_workers.freeze();

    for (auto w : this->m_workers) {
      assert(w != nullptr);
      if (w->m_worker_id == src_worker_id) break;
      if (w->m_stage ==
          cs::apply::Commit_order_queue::enum_worker_stage::REQUESTED_GRANT)
        continue;
      if (validate(w, visitor)) {
        return true;
      }
    }
  }
```

如果发现死锁，worker 的 deadlock weight 是 `DEADLOCK_WEIGHT_CO`，最低权重，所以 MDL 检测器优先选择 worker 作为 victim：[rpl_replica_commit_order_manager.cc:721](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L721)

```cpp
uint Commit_order_lock_graph::get_deadlock_weight() const {
  return DEADLOCK_WEIGHT_CO;  // Return the lowest weight so that workers are
                              // the threads to back-off because of more
                              // advanced and automated transaction retry
                              // capabilities.
}
```

原因：worker 有自动重试能力，让它回滚比让普通用户线程回滚更合适。

### 6. 唤醒：只有直接前驱能放行

当前 worker 提交完成后，调用 `finish_one()`：[sql/rpl_replica_commit_order_manager.cc:419](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L419)

```cpp
  if (worker_stage ==
          cs::apply::Commit_order_queue::enum_worker_stage::WAITED ||
      worker_stage ==
          cs::apply::Commit_order_queue::enum_worker_stage::WAITED_OVERTAKE) {
    auto this_worker{cs::apply::Commit_order_queue::NO_WORKER};
    cs::apply::Commit_order_queue::sequence_type next_seq_nr{0};

    if (worker_stage ==
        cs::apply::Commit_order_queue::enum_worker_stage::WAITED) {
      assert(this->m_workers.front() == worker->get_worker_id());
      std::tie(this_worker, next_seq_nr) = this->m_workers.pop();
    }

    else if (worker_stage == cs::apply::Commit_order_queue::enum_worker_stage::
                                 WAITED_OVERTAKE) {
      std::tie(this_worker, next_seq_nr) =
          this->m_workers.remove(worker->get_worker_id());
    }
```

唤醒下一个 worker：[rpl_replica_commit_order_manager.cc:444](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L444)

```cpp
    auto next_worker = this->m_workers.front();
    if (next_worker !=
            cs::apply::Commit_order_queue::NO_WORKER &&
        (this->m_workers[next_worker].m_stage ==
             cs::apply::Commit_order_queue::enum_worker_stage::
                 FINISHED_APPLYING ||
         this->m_workers[next_worker].m_stage ==
             cs::apply::Commit_order_queue::enum_worker_stage::
                 REQUESTED_GRANT) &&
        this->m_workers[next_worker].freeze_commit_sequence_nr(
            next_seq_nr)) {
      this->m_workers[next_worker].m_mdl_context->m_wait.set_status(
          MDL_wait::GRANTED);
      this->m_workers[next_worker].unfreeze_commit_sequence_nr(next_seq_nr);
    }
```

这里的关键是 `freeze_commit_sequence_nr(next_seq_nr)`：

- `pop()` 返回“下一个 worker 的提交序号”
- 只有当前 worker 持有这个序号，才能冻结并唤醒下一个
- 如果队列并发变化，序号不匹配，就不能随便唤醒，避免 wake-up 错人

`freeze/unfreeze` 用 CAS 实现：[commit_order_queue.cc:30](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/changestreams/apply/commit_order_queue.cc#L30)

```cpp
bool cs::apply::Commit_order_queue::Node::freeze_commit_sequence_nr(
    Commit_order_queue::sequence_type expected) {
  return this->m_commit_sequence_nr->compare_exchange_strong(
      expected, SEQUENCE_NR_FROZEN, std::memory_order_seq_cst);
}
```

这是整个队列“无锁但正确”的核心：**序号 + CAS + 直接后继**。

### 7. 和 binlog group commit 的配合

#### 7.1 binlog 开启：Stage #0 等待

`MYSQL_BIN_LOG::ordered_commit()` 的 Stage #0 就是给 commit order manager 用的：[sql/binlog.cc:7557](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7557)

```cpp
  /*
    Stage #0: ensure slave threads commit order as they appear in the slave's
              relay log for transactions flushing to binary log.
  */
  if (mysql_bin_log.is_persistence_enabled() &&
      (Commit_order_manager::wait_for_its_turn_before_flush_stage(thd) ||
       ending_trans(thd, all) ||
       Commit_order_manager::get_rollback_status(thd))) {
    if (Commit_order_manager::wait(thd)) {
      return thd->commit_error;
    }
  }
```

`wait_for_its_turn_before_flush_stage()` 只对一类 DDL 返回 true：[rpl_replica_commit_order_manager.cc:684](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L684)

```cpp
  switch (thd->lex->sql_command) {
    case SQLCOM_ALTER_TABLE:
    case SQLCOM_ANALYZE:
    case SQLCOM_DROP_DB:
    case SQLCOM_DROP_EVENT:
    case SQLCOM_DROP_FUNCTION:
    case SQLCOM_DROP_PROCEDURE:
    case SQLCOM_DROP_TRIGGER:
    case SQLCOM_DROP_TABLE:
    case SQLCOM_DROP_VIEW:
    case SQLCOM_OPTIMIZE:
    case SQLCOM_REPAIR:
      return has_commit_order_manager(thd);
```

为什么这些 DDL 特殊？它们有多个中间提交，无法在 `ending_trans()` 里一次判断最后提交点，所以单独放行。

普通事务的 `ending_trans(thd, all)` 为 true，也会在 flush 前等待。

binlog 路径下：

- Stage #0：按 relay log 顺序进入 flush 队列
- Stage #1：flush binlog
- Stage #2：sync binlog
- Stage #3：按顺序提交引擎

因此 `finish()` 在 binlog 开启时只调用 `finish_one()`，不需要自己再刷引擎：[rpl_replica_commit_order_manager.cc:468](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L468)

```cpp
  if (!get_rollback_status() &&
      worker->get_transaction_ctx()->is_current_stmt_binlog_disabled()) {
    flush_engine_and_signal_threads(worker);
  } else {
    finish_one(worker);
  }
```

#### 7.2 binlog 关闭：ha_commit_low 里等待 + 分组刷引擎

如果 binlog 关闭（或 `log_replica_updates` 关闭），引擎提交路径需要自己保证顺序。

`ha_commit_low()` 里：[sql/handler.cc:1985](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L1985)

```cpp
    if (is_ha_commit_low_invoking_commit_order(thd, all) ||
        Commit_order_manager::get_rollback_status(thd)) {
      if (Commit_order_manager::wait(thd)) {
        error = 1;
        Commit_order_manager::wait_and_finish(thd, error);
        goto err;
      }
```

判定函数：[sql/handler.cc:1547](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L1547)

```cpp
bool is_ha_commit_low_invoking_commit_order(THD *thd, bool all) {
  return (!thd->is_operating_substatement_implicitly &&
          !thd->is_operating_gtid_table_implicitly &&
          (thd->is_current_stmt_binlog_log_replica_updates_disabled() ||
           thd->is_low_level_commit_ordering_enabled()) &&
          ending_trans(thd, all));
}
```

`wait()` 在 binlog 关闭时会把事务设置为 `HA_IGNORE_DURABILITY`：[rpl_replica_commit_order_manager.cc:343](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L343)

```cpp
    else if (worker_thd->is_current_stmt_binlog_disabled() ||
             !mysql_bin_log.is_persistence_enabled()) {
      worker_thd->durability_property = HA_IGNORE_DURABILITY;
      worker_thd->tx_commit_pending = true;
      worker_thd->next_to_commit = nullptr;
    }
```

意思是：先不各自 fsync，等一组 worker 都到齐后，由 leader 统一刷。

`finish()` 在 binlog 关闭时调用 `flush_engine_and_signal_threads()`：[rpl_replica_commit_order_manager.cc:356](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L356)

```cpp
  if (!Commit_stage_manager::get_instance().enroll_for(
          Commit_stage_manager::COMMIT_ORDER_FLUSH_STAGE,
          worker->get_transaction_ctx(), nullptr,
          mysql_bin_log.get_log_lock())) {
    m_workers[worker->get_worker_id()].m_stage =
        cs::apply::Commit_order_queue::enum_worker_stage::FINISHED;
    return;
  }
```

```cpp
  ha_flush_logs(true);
  reset_server_status(first);
  gtid_state->update_commit_group(first);
  mysql_mutex_unlock(mysql_bin_log.get_commit_lock());
  Commit_stage_manager::get_instance().signal_done(
      first, Commit_stage_manager::COMMIT_ORDER_FLUSH_STAGE);
```

这里做三件事：

1. 把这一批 worker 的 redo 统一 `ha_flush_logs(true)`
2. 统一更新 GTID `gtid_state->update_commit_group(first)`
3. 唤醒所有等待的 worker

所以 binlog 关闭时，commit order manager 自己也实现了一个“小型的组提交”。

### 8. 错误与回滚传播

`wait_and_finish()`：[rpl_replica_commit_order_manager.cc:559](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L559)

```cpp
    if (error || worker->found_commit_order_deadlock()) {
      if (!worker->can_be_retried(thd)) {
        mngr->wait(worker);
        mngr->set_rollback_status();
        mngr->finish(worker);
      }
    } else {
      mngr->wait(worker);
      mngr->finish(worker);
    }
```

逻辑：

- 如果事务可重试：不让它污染全局 rollback 状态，worker 可以重试。
- 如果不可重试：设置 `m_rollback_trx = true`，后续 worker 在 `wait()` 中看到这个标志，会：
  - `finish_one()` 释放队列
  - 报 `ER_REPLICA_WORKER_STOPPED_PREVIOUS_THD_ERROR`
  - 自己回滚

源码：[rpl_replica_commit_order_manager.cc:327](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L327)

```cpp
    if (rollback_status) {
      finish_one(worker);

      DBUG_PRINT("info", ("thd has seen an error signal from old thread"));
      worker_thd->get_stmt_da()->set_overwrite_status(true);
      my_error(ER_REPLICA_WORKER_STOPPED_PREVIOUS_THD_ERROR, MYF(0));
    }
```

这样保证：前一个事务失败后，后面的 worker 不会“越过去”提交，避免副本状态不一致。

### 9. 两类死锁

#### 9.1 MDL 死锁：提交等待被建模成 MDL 边

前面说过，worker W2 等提交顺序时，可能同时持有行锁；非 worker 线程可能持有 MDL 并等待 W2。普通队列条件变量无法被 MDL 死锁检测器看到。

`Commit_order_lock_graph` 把 W2 的等待变成 MDL wait-for 子图，MDL 死锁检测器遍历时就能看到“W2 -> W1（提交顺序）-> ... -> 非 worker（MDL）-> W2”的环。

#### 9.2 行锁 + 提交顺序死锁

场景：

```text
Worker1(trx1) 持有行锁 A，等 trx2 先提交
Worker2(trx2) 等行锁 A
```

这不是引擎能检测到的普通行锁死锁，因为 Worker1 等的是“提交顺序”，不是行锁。

`thd_report_row_lock_wait()` 在两个会话都是 MTS worker 时会调用 `check_and_report_deadlock()`：[sql/sql_thd_api.cc:707](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_thd_api.cc#L707)

```cpp
  if (self != nullptr && wait_for != nullptr && is_mts_worker(self) &&
      is_mts_worker(wait_for))
    Commit_order_manager::check_and_report_deadlock(self, wait_for);
```

`check_and_report_deadlock()`：[rpl_replica_commit_order_manager.cc:502](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L502)

```cpp
  if (mngr != nullptr && wait_for_w->is_same_channel(self_w) &&
      wait_for_w->get_trx_id() > self_w->get_trx_id()) {
    DBUG_PRINT("info", ("Found replica order commit deadlock"));
    mngr->report_deadlock(wait_for_w);
  }
```

`report_deadlock()` 会把对应 worker 的 MDL wait 状态设为 `VICTIM`（或 CSA 的 deadlock flag）：[rpl_replica_commit_order_manager.cc:526](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L526)

```cpp
void Commit_order_manager::report_deadlock(Parallel_worker_context *worker) {
  worker->report_commit_order_deadlock();
  DBUG_EXECUTE_IF("rpl_fake_cod_deadlock", {
    const char act[] = "now signal reported_deadlock";
    assert(!debug_sync_set_action(current_thd, STRING_WITH_LEN(act)));
  });
  if (!worker->is_csa()) {
    this->m_workers[worker->get_worker_id()].m_mdl_context->m_wait.set_status(
        MDL_wait::VICTIM);
  }
}
```

被选为 victim 的 worker 回滚并重试，另一个 worker 拿到行锁继续提交。

### 10. Group Replication 的“允许超车”例外

Group Replication 在 view change 时可能出现一种特殊死锁：

- 事务 T1、T2 在 source 上顺序是 T1、T2
- 但组播/认证顺序可能变成 T2、T1
- 如果中间发生 view change，严格按 source 顺序提交会卡死

`wait_on_graph()` 里有一个检测：[rpl_replica_commit_order_manager.cc:252](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L252)

```cpp
        if (Commit_stage_manager::get_instance()
                .is_ticket_on_its_turn_and_back_ticket_incremented(
                    worker_thd)) {
          char gtid_buf[Gtid::MAX_TEXT_LENGTH + 1];
          worker_thd->variables.gtid_next.gtid.to_string(global_tsid_map,
                                                         gtid_buf, true);
          LogErr(WARNING_LEVEL, ER_RPL_MTA_ALLOW_COMMIT_OUT_OF_ORDER, gtid_buf);
          allow_commit_out_of_order = true;
          return false;
        }
```

这时 worker 进入 `WAITED_OVERTAKE` 状态，允许乱序提交，避免死锁。队列的 `remove()` 会把它从非队首位置摘掉，并把前一个 worker 的 `next_commit_sequence_nr` 重新链接到后一个：[commit_order_queue.cc:230](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/changestreams/apply/commit_order_queue.cc#L230)

```cpp
  if (value_to_return != NO_WORKER) {
    next_seq_nr = this->m_workers[value_to_return].reset_commit_sequence_nr();

    if (previous_worker != NO_WORKER) {
      this->m_workers[previous_worker].m_next_commit_sequence_nr->store(
          next_seq_nr);
      next_seq_nr = Node::NO_SEQUENCE_NR;
    }
  }
```

这是“提交顺序”的一个明确例外，源码注释也说明了它对应用约束和 GTID 空洞的影响。

### 11. 参数与创建时机

- `replica_preserve_commit_order` 默认 `ON`，只读，修改需要先停 slave：[sys_vars.cc:4099](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sys_vars.cc#L4099)
- `slave_preserve_commit_order` 是废弃别名。
- manager 只在 `preserve=ON` 且 worker 数 > 1 时创建：[rpl_replica.cc:7179](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica.cc#L7179)
- worker 启动时把 THD 的 MDL context 绑定到 manager：[rpl_replica.cc:6260](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica.cc#L6260)

```cpp
  if (rli->get_commit_order_manager() != nullptr)
    rli->get_commit_order_manager()->init_worker_context(
        w->get_worker_id(),
        w->get_transaction_ctx());
```

- Group Replication applier channel 如果 `parallel_workers > 0` 且 `preserve=OFF`，启动会报错：[rpl_replica.cc:11588](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica.cc#L11588)

```cpp
    if (replica_parallel_workers > 0 && !opt_replica_preserve_commit_order &&
        channel_map.is_group_replication_applier_channel_name(channel)) {
      my_error(ER_REPLICA_CHANNEL_OPERATION_NOT_ALLOWED, MYF(0),
               "START REPLICA SQL_THREAD when REPLICA_PARALLEL_WORKERS > 0 "
               "and REPLICA_PRESERVE_COMMIT_ORDER != ON",
               channel);
```

### 12. 源码调用链总结

带 binlog：

```text
coordinator
  -> register_trx()                  // FINISHED -> REGISTERED, push queue
worker apply
  -> MYSQL_BIN_LOG::ordered_commit()
       Stage #0: Commit_order_manager::wait()
       Stage #1: flush binlog
       Stage #2: sync binlog
       Stage #3: commit engines in order
  -> Commit_order_manager::wait_and_finish()
       -> finish()
          -> finish_one()            // 释放下一个 worker
```

不带 binlog：

```text
worker apply
  -> ha_commit_low()
       -> Commit_order_manager::wait()      // 设置 HA_IGNORE_DURABILITY
       -> engine commit
       -> wait_and_finish()
          -> finish()
             -> flush_engine_and_signal_threads()
                -> ha_flush_logs(true)
                -> gtid_state->update_commit_group()
                -> signal_done()
```

### 13. 设计总结

`Commit_order_manager` 的核心设计可以概括为四句话：

1. **执行可以乱序，提交必须有序。** 它只约束 commit，不约束 worker 的 apply 并行度。
2. **每个 channel 一个队列，每个 worker 一个节点。** 节点状态机从 `REGISTERED` 走到 `FINISHED`。
3. **等待/唤醒用 MDL wait-for 图，而不是普通条件变量。** 这样提交顺序等待可以和 MDL 死锁检测统一处理。
4. **提交序号 + CAS 保证“只有直接前驱能唤醒直接后继”。** 队列底层 lock-free，外层用 shared spin lock 协调结构变化。

最容易被忽略的面试点：

- `Commit_order_manager` 和 `Commit_stage_manager` 是两个东西。
- binlog 开启时，等待发生在 group commit 的 Stage #0；binlog 关闭时，等待发生在 `ha_commit_low()`，并由 `flush_engine_and_signal_threads()` 做组刷。
- 它处理的不只是“排队”，还包括 **MDL 死锁、行锁 + 提交顺序死锁、Group Replication view change 超车**。
- `replica_preserve_commit_order` 默认开启，但只有多 worker 时才真正创建 manager。

---

## Q12. MDL wait-for 图是什么？Commit_stage_manager 如何工作？

### 结论

**MDL wait-for 图**不是一张预先建好的全局图，而是按需从 `MDL_context.m_waiting_for` 和 `MDL_lock` 的 granted/waiting 队列遍历出来的动态有向图。节点是 `MDL_context`，边是 `MDL_wait_for_subgraph`（通常是 `MDL_ticket`）。

**Commit_stage_manager** 是 binlog group commit 的全局阶段队列管理器，维护 FLUSH、SYNC、COMMIT、AFTER_COMMIT、COMMIT_ORDER_FLUSH 五个队列，用 leader/follower 模式让一个 leader 代表整组执行阶段工作。

两者在 `Commit_order_manager` 处交汇：commit order 的等待被抽象成一条 MDL wait-for 边，从而能被 MDL 死锁检测器看到。

---

## Part A：MDL wait-for 图

### A.1 一句话概念

MDL（Metadata Lock）保护表结构、schema 等元数据。一个线程等待 MDL 时，就形成一条“我在等谁”的边：

```text
A 等 B 持有的锁  →  A -> B
B 等 C 持有的锁  →  B -> C
C 等 A 持有的锁  →  C -> A  → 环 = 死锁
```

MySQL 不维护一张全局邻接表，而是：

- 每个 `MDL_context` 用 `m_waiting_for` 指向自己的“等待票”
- 等待票通过 `accept_visitor()` 去检查锁的 granted/waiting 队列
- 发现阻塞自己的 `MDL_context`，再递归/迭代遍历

所以它是**按需遍历出来的虚拟图**。

### A.2 节点、边、邻接表

| 图元素 | 对应源码 |
|---|---|
| 节点 | `MDL_context`（一个会话/线程） |
| 出边 | `MDL_context::m_waiting_for`，指向 `MDL_wait_for_subgraph` |
| 具体边 | 通常是 `MDL_ticket`；commit order 用 `Commit_order_lock_graph` |
| 邻接关系 | 由 `MDL_lock` 的 granted/waiting ticket 队列动态计算 |
| 遍历器 | `MDL_wait_for_graph_visitor`，具体实现是 `Deadlock_detection_visitor` |

`MDL_context` 一次最多等一个 MDL 资源，所以每个节点最多一条出边。

`m_waiting_for` 的定义：[sql/mdl.h:1653](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.h#L1653)

```cpp
  MDL_wait_for_subgraph *m_waiting_for;
```

### A.3 关键数据结构

#### A.3.1 MDL_wait_for_subgraph：边的抽象

[sql/mdl.h:949](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.h#L949)

```cpp
class MDL_wait_for_subgraph {
 public:
  virtual ~MDL_wait_for_subgraph();

  virtual bool accept_visitor(MDL_wait_for_graph_visitor *gvisitor) = 0;

  static const uint DEADLOCK_WEIGHT_CO = 0;
  static const uint DEADLOCK_WEIGHT_DML = 25;
  static const uint DEADLOCK_WEIGHT_ULL = 50;
  static const uint DEADLOCK_WEIGHT_DDL = 100;

  virtual uint get_deadlock_weight() const = 0;
};
```

`accept_visitor()` 是“沿着这条边继续遍历”的入口；`get_deadlock_weight()` 决定死锁时谁当 victim。

#### A.3.2 MDL_context：节点 + 等待状态

`will_wait_for()` 安装出边：[sql/mdl.h:1684](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.h#L1684)

```cpp
  void will_wait_for(MDL_wait_for_subgraph *waiting_for_arg) {
    /*
      Before starting wait for any resource we need to materialize
      all "fast path" tickets belonging to this thread. Otherwise
      locks acquired which are represented by these tickets won't
      be present in wait-for graph and could cause missed deadlocks.
    */
    materialize_fast_path_locks();

    mysql_prlock_wrlock(&m_LOCK_waiting_for);
    m_waiting_for = waiting_for_arg;
    mysql_prlock_unlock(&m_LOCK_waiting_for);
  }
```

`done_waiting_for()` 清除出边：[mdl.h:1703](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.h#L1703)

```cpp
  void done_waiting_for() {
    mysql_prlock_wrlock(&m_LOCK_waiting_for);
    m_waiting_for = nullptr;
    mysql_prlock_unlock(&m_LOCK_waiting_for);
  }
```

注意：`will_wait_for()` 会先把 fast-path ticket 物化。否则通过 fast path 拿到的锁不在等待图里，可能漏掉死锁。

等待结果存在 `MDL_wait` 里：[mdl.h:1347](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.h#L1347)

```cpp
  enum enum_wait_status { WS_EMPTY = 0, GRANTED, VICTIM, TIMEOUT, KILLED };
```

#### A.3.3 MDL_wait_for_graph_visitor：遍历器

[sql/mdl.h:923](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.h#L923)

```cpp
class MDL_wait_for_graph_visitor {
 public:
  virtual bool enter_node(MDL_context *node) = 0;
  virtual void leave_node(MDL_context *node) = 0;

  virtual bool inspect_edge(MDL_context *dest) = 0;
  virtual ~MDL_wait_for_graph_visitor();
```

具体实现是 `Deadlock_detection_visitor`：[sql/mdl.cc:294](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L294)

它的核心状态：

- `m_start_node`：从哪个会话开始搜
- `m_victim`：当前选中的 victim
- `m_current_search_depth`：递归深度
- `m_found_deadlock`：是否发现环

`inspect_edge()` 判断是否回到起点：[mdl.cc:389](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L389)

```cpp
bool Deadlock_detection_visitor::inspect_edge(MDL_context *node) {
  m_found_deadlock = node == m_start_node;
  return m_found_deadlock;
}
```

`MAX_SEARCH_DEPTH = 32`：递归太深时保守地判定死锁，避免栈溢出：[mdl.cc:345](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L345)。

### A.4 死锁检测怎么走

入口 `MDL_context::find_deadlock()`：[mdl.cc:4049](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L4049)

```cpp
void MDL_context::find_deadlock() {
  while (true) {
    /*
      The fact that we use fresh instance of gvisitor for each
      search performed by find_deadlock() below is important,
      the code responsible for victim selection relies on this.
    */
    Deadlock_detection_visitor dvisitor(this);
    MDL_context *victim;

    if (!visit_subgraph(&dvisitor)) {
      /* No deadlocks are found! */
      break;
    }

    victim = dvisitor.get_victim();

    (void)victim->m_wait.set_status(MDL_wait::VICTIM);
    victim->unlock_deadlock_victim();

    if (victim == this) break;
    /*
      After adding a new edge to the waiting graph we found that it
      creates a loop (i.e. there is a deadlock). We decided to destroy
      this loop by removing an edge, but not the one that we added.
      Since this doesn't guarantee that all loops created by addition
      of the new edge are destroyed, we have to repeat the search.
    */
  }
}
```

遍历入口 `MDL_context::visit_subgraph()`：[mdl.cc:4029](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L4029)

```cpp
bool MDL_context::visit_subgraph(MDL_wait_for_graph_visitor *gvisitor) {
  bool result = false;

  mysql_prlock_rdlock(&m_LOCK_waiting_for);

  if (m_waiting_for) result = m_waiting_for->accept_visitor(gvisitor);

  mysql_prlock_unlock(&m_LOCK_waiting_for);

  return result;
}
```

对普通 MDL 等待，`m_waiting_for` 是 `MDL_ticket`，它的 `accept_visitor()` 进入锁的队列：[mdl.cc:4009](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L4009)

```cpp
bool MDL_ticket::accept_visitor(MDL_wait_for_graph_visitor *gvisitor) {
  return m_lock->visit_subgraph(this, gvisitor);
}
```

`MDL_lock::visit_subgraph()` 遍历 granted/waiting 队列中与等待类型冲突的 ticket：[mdl.cc:3866](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L3866)

```cpp
  while ((ticket = granted_it++)) {
    /* Filter out edges that point to the same node. */
    if (ticket->get_ctx() != src_ctx &&
        ticket->is_incompatible_when_granted(waiting_ticket->get_type()) &&
        gvisitor->inspect_edge(ticket->get_ctx())) {
      goto end_leave_node;
    }
  }
```

```cpp
  granted_it.rewind();
  while ((ticket = granted_it++)) {
    if (ticket->get_ctx() != src_ctx &&
        ticket->is_incompatible_when_granted(waiting_ticket->get_type()) &&
        ticket->get_ctx()->visit_subgraph(gvisitor)) {
      goto end_leave_node;
    }
  }
```

这就是“邻接表”的来源：不是单独建图，而是遍历锁的队列。

`MDL_lock::visit_subgraph()` 还处理了一个并发竞态：锁已经授予，但 `m_waiting_for` 还没更新，可能产生假死锁。它先检查等待状态：[mdl.cc:3926](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L3926)

```cpp
  if (src_ctx->m_wait.get_status() != MDL_wait::WS_EMPTY) {
    result = false;
    goto end;
  }
```

### A.5 victim 怎么选

`opt_change_victim_to()`：[mdl.cc:401](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/mdl.cc#L401)

```cpp
void Deadlock_detection_visitor::opt_change_victim_to(MDL_context *new_victim) {
  if (m_victim == nullptr ||
      m_victim->get_deadlock_weight() >= new_victim->get_deadlock_weight()) {
    /* Swap victims, unlock the old one. */
    MDL_context *tmp = m_victim;
    m_victim = new_victim;
    m_victim->lock_deadlock_victim();
    if (tmp) tmp->unlock_deadlock_victim();
  }
}
```

权重越低，越容易成为 victim：

```text
DEADLOCK_WEIGHT_CO  = 0    // commit order wait
DEADLOCK_WEIGHT_DML = 25   // 普通 DML
DEADLOCK_WEIGHT_ULL = 50   // user-level lock
DEADLOCK_WEIGHT_DDL = 100  // DDL
```

所以 commit order 等待的 worker 权重是 0，优先被回滚。原因：worker 有自动重试能力。

### A.6 为什么 commit order 能接进 MDL 图

`MDL_wait_for_subgraph` 是抽象边，`MDL_ticket` 只是其中一种实现。`Commit_order_lock_graph` 继承它：[rpl_replica_commit_order_manager.h:445](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.h#L445)

```cpp
class Commit_order_lock_graph : public MDL_wait_for_subgraph {
 public:
  bool accept_visitor(MDL_wait_for_graph_visitor *dvisitor) override;
  uint get_deadlock_weight() const override;
```

它的 `accept_visitor()` 不是去看 MDL_lock，而是去看 commit order 队列：[rpl_replica_commit_order_manager.cc:715](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L715)

```cpp
bool Commit_order_lock_graph::accept_visitor(
    MDL_wait_for_graph_visitor *visitor) {
  DBUG_TRACE;
  return this->m_mngr.visit_lock_graph(*this, *visitor);
}
```

`visit_lock_graph()` 会遍历当前 worker 之前的 worker，检查它们的 MDL context 是否形成依赖边：[rpl_replica_commit_order_manager.cc:630](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L630)

```cpp
  auto src_worker_id = wait_for_commit.get_worker_id();
  for (auto validate : validators) {
    raii::Sentry<> freeze_guard{[&]() -> void { this->m_workers.unfreeze(); }};
    this->m_workers.freeze();

    for (auto w : this->m_workers) {
      assert(w != nullptr);
      if (w->m_worker_id == src_worker_id) break;
      if (w->m_stage ==
          cs::apply::Commit_order_queue::enum_worker_stage::REQUESTED_GRANT)
        continue;
      if (validate(w, visitor)) {
        return true;
      }
    }
  }
```

所以 MDL 死锁检测器可以把：

```text
worker 的提交顺序等待
  + 普通线程的 MDL 等待
  + 行锁等待
```

放进同一张图里检测。

### A.7 MDL 图源码链路

```text
acquire_lock()
  -> will_wait_for(ticket)          // 安装出边，物化 fast-path ticket
  -> find_deadlock()
       -> Deadlock_detection_visitor
       -> MDL_context::visit_subgraph()
            -> m_waiting_for->accept_visitor()
                 -> MDL_ticket::accept_visitor()
                      -> MDL_lock::visit_subgraph()
                           -> 遍历 granted / waiting tickets
                           -> inspect_edge() / 递归 visit_subgraph()
       -> 选 victim，m_wait.set_status(VICTIM)
  -> done_waiting_for()             // 清除出边
```

Mermaid 示意：

```mermaid
flowchart LR
    A["MDL_context A<br/>等待 t1"] -->|"m_waiting_for"| TA["MDL_ticket A<br/>等待票"]
    TA -->|"accept_visitor"| LA["MDL_lock t1"]
    LA -->|"granted queue"| B["MDL_context B<br/>持有 t1"]
    B -->|"m_waiting_for"| TB["MDL_ticket B<br/>等待票"]
    TB -->|"accept_visitor"| LB["MDL_lock t2"]
    LB -->|"granted queue"| C["MDL_context C<br/>持有 t2"]
    C -->|"m_waiting_for"| TC["MDL_ticket C<br/>等待票"]
    TC -->|"accept_visitor"| LA
```

```mermaid
flowchart TD
    A["find_deadlock()"] --> B["Deadlock_detection_visitor"]
    B --> C["MDL_context::visit_subgraph()"]
    C --> D["m_waiting_for->accept_visitor()"]
    D --> E["MDL_lock::visit_subgraph()"]
    E --> F["遍历 granted / waiting tickets"]
    F --> G{"inspect_edge 回到起点?"}
    G -- "是" --> H["选 victim<br/>m_wait.set_status(VICTIM)"]
    G -- "否" --> I["递归 visit_subgraph()"]
    H --> J{"victim == self?"}
    J -- "是" --> K["结束"]
    J -- "否" --> A
```

---

## Part B：Commit_stage_manager

### B.1 一句话定位

`Commit_stage_manager` 是 **binlog group commit 的全局阶段队列管理器**。它不负责“提交顺序”，而负责把同一批事务在 FLUSH、SYNC、COMMIT、AFTER_COMMIT 等阶段之间移动，并用 leader/follower 模式让一个 leader 代表整组完成阶段工作。

类定义：[sql/rpl_commit_stage_manager.h:41](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.h#L41)

它是全局单例：[rpl_commit_stage_manager.cc:590](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L590)

```cpp
Commit_stage_manager &Commit_stage_manager::get_instance() {
  static Commit_stage_manager shared_instance;
  return shared_instance;
}
```

### B.2 为什么需要它

如果没有阶段管理器，每个事务各自 flush、各自 fsync、各自 commit，会有两个问题：

1. **fsync 太多**：每个事务一次 fsync，性能差。
2. **顺序难保证**：多个事务并发进入 commit，引擎提交/GTID 更新顺序可能乱。

group commit 的思路：

- 让一批事务共享一次 binlog flush、一次 fsync、一次引擎 commit。
- 用一个 leader 代表整组执行阶段工作，follower 只等待结果。
- 通过阶段队列把“谁参与这一组”组织起来。

### B.3 数据结构：五个队列

阶段枚举：[rpl_commit_stage_manager.h:166](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.h#L166)

```cpp
  enum StageID {
    BINLOG_FLUSH_STAGE,
    SYNC_STAGE,
    COMMIT_STAGE,
    AFTER_COMMIT_STAGE,
    COMMIT_ORDER_FLUSH_STAGE,
    STAGE_COUNTER
  };
```

五个队列的用途：[rpl_commit_stage_manager.h:424](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.h#L424)

```text
- Binlog flush queue: transactions that are going to be flushed to the
                      engine and written to the binary log.
- Commit order flush queue: transactions that are not going to write the
                            binlog at all, but participate in the beginning
                            of the group commit, up to and including the
                            engine flush.
- Sync queue: transactions that are going to be synced to disk
- Commit queue: transactions that are going to be committed
                (when binlog_order_commit=1).
- After commit queue: transactions for which after commit hook is to be
                      executed.
```

每个队列是一个 `Mutex_queue`：

- `m_first`：队首 THD
- `m_last`：队尾 `next_to_commit` 的地址
- `m_size`
- `m_lock`：队列锁

`THD` 通过 `next_to_commit` 串成链表，`append()` 把一批 THD 挂到队尾：[rpl_commit_stage_manager.cc:42](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L42)

```cpp
  int32 count = 1;
  bool empty = (m_first == nullptr);

  *m_last = first;

  while (first->next_to_commit) {
    count++;
    first = first->next_to_commit;
  }
  m_size += count;

  m_last = &first->next_to_commit;

  assert(m_first || m_last == &m_first);
  return empty;
}
```

注意：`BINLOG_FLUSH_STAGE` 和 `COMMIT_ORDER_FLUSH_STAGE` **共享同一把队列锁**：[rpl_commit_stage_manager.cc:128](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L128)

```cpp
  /**
    Initialize mutex for flush, sync, commit and after commit stage queue. The
    binlog flush stage and commit order flush stage share same mutex.
  */
  mysql_mutex_init(key_LOCK_flush_queue, &m_queue_lock[BINLOG_FLUSH_STAGE],
                   MY_MUTEX_INIT_FAST);
```

### B.4 阶段状态机与 leader/follower

一个事务进入某个阶段时调用 `enroll_for()`：[rpl_commit_stage_manager.cc:238](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L238)

```cpp
bool Commit_stage_manager::enroll_for(StageID stage, THD *thd,
                                      mysql_mutex_t *stage_mutex,
                                      mysql_mutex_t *enter_mutex) {
  DBUG_TRACE;

  // If the queue was empty: we're the leader for this batch
  DBUG_PRINT("debug",
             ("Enqueue 0x%llx to queue for stage %d", (ulonglong)thd, stage));

  thd->rpl_thd_ctx.binlog_group_commit_ctx().assign_ticket();
  bool leader = this->append_to(stage, thd);
```

- 如果队列之前为空，这个线程就是 **leader**。
- 否则它是 **follower**，挂到队尾后等待 leader 处理。

follower 的等待：[rpl_commit_stage_manager.cc:359](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L359)

```cpp
    while (thd->tx_commit_pending) {
      if (stage == COMMIT_ORDER_FLUSH_STAGE) {
        mysql_cond_wait(&m_stage_cond_commit_order, &m_lock_done);
      } else {
        mysql_cond_wait(&m_stage_cond_binlog, &m_lock_done);
      }
    }

    mysql_mutex_unlock(&m_lock_done);
    return false;
```

leader 处理完这一组后调用 `signal_done()`：[rpl_commit_stage_manager.cc:500](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L500)

```cpp
void Commit_stage_manager::signal_done(THD *queue, StageID stage) {
  mysql_mutex_lock(&m_lock_done);

  for (THD *thd = queue; thd; thd = thd->next_to_commit) {
    thd->tx_commit_pending = false;
    thd->rpl_thd_ctx.binlog_group_commit_ctx().reset();
  }

  /* if thread belong to commit order wake only commit order queue threads */
  if (stage == COMMIT_ORDER_FLUSH_STAGE)
    mysql_cond_broadcast(&m_stage_cond_commit_order);
  else
    mysql_cond_broadcast(&m_stage_cond_binlog);

  mysql_mutex_unlock(&m_lock_done);
}
```

所以 follower 的 `tx_commit_pending` 是“我还在等这一组”的标志；leader 清掉它并广播，follower 就醒来继续。

### B.5 典型流程：ordered_commit 的四个阶段

`MYSQL_BIN_LOG::ordered_commit()` 通过 `change_stage()` 进入下一个阶段：[sql/binlog.cc:7278](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7278)

```cpp
  /*
    enroll_for will release the leave_mutex once the sessions are
    queued.
  */
  if (!Commit_stage_manager::get_instance().enroll_for(
          stage, queue, leave_mutex, enter_mutex)) {
    // enroll_for() returns false when this THD became a follower and was
    // signaled by the stage leader. Callers interpret this as "my transaction
    // was processed by the leader" and leave ordered_commit() through
    // finish_commit().
    assert(!thd->tx_commit_pending);
    assert(!thd_get_cache_mngr(thd)->dbug_any_finalized());
    return true;
  }

  return false;
}
```

`change_stage()` 返回 false 表示“我是 leader，继续处理”；返回 true 表示“我是 follower，leader 已经替我处理完，我可以走了”。

整体流程：

```text
Stage #0: Commit_order_manager::wait()          // replica 提交顺序
Stage #1: BINLOG_FLUSH_STAGE                    // 写 binlog
Stage #2: SYNC_STAGE                            // fsync binlog
Stage #3: COMMIT_STAGE                          // 按顺序提交引擎
After:    AFTER_COMMIT_STAGE                    // after_commit hook
```

源码位置：

- Stage #0：[binlog.cc:7557](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7557)
- Stage #1：[binlog.cc:7582](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7582)
- Stage #2：[binlog.cc:7652](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7652)
- Stage #3：[binlog.cc:7724](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7724)

`binlog.h` 的注释也总结了这四个阶段：[sql/binlog.h:574](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.h#L574)

#### SYNC 阶段的等待

SYNC 阶段可以等待“组更大一点”再 fsync：[rpl_commit_stage_manager.cc:456](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L456)

```cpp
void Commit_stage_manager::wait_count_or_timeout(ulong count, long usec,
                                                 StageID stage) {
  long to_wait = DBUG_EVALUATE_IF("bgc_set_infinite_delay", LONG_MAX, usec);
  /*
    For testing purposes while waiting for inifinity
    to arrive, we keep checking the queue size at regular,
    small intervals. Otherwise, waiting 0.1 * infinite
    is too long.
  */
  long delta = DBUG_EVALUATE_IF("bgc_set_infinite_delay", 100000,
                                std::max<long>(1, (to_wait * 0.1)));

  while (
      to_wait > 0 &&
      (count == 0 || static_cast<ulong>(m_queue[stage].get_size()) < count)) {
#ifndef NDEBUG
    if (current_thd) DEBUG_SYNC(current_thd, "bgc_wait_count_or_timeout");
#endif
    my_sleep(delta);
    to_wait -= delta;
  }
}
```

对应参数：

- `binlog_group_commit_sync_delay`：最多等多少微秒
- `binlog_group_commit_sync_no_delay_count`：攒够多少个事务就不再等

调用点：[binlog.cc:7669](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7669)

```cpp
    Commit_stage_manager::get_instance().wait_count_or_timeout(
        opt_binlog_group_commit_sync_no_delay_count,
        opt_binlog_group_commit_sync_delay, Commit_stage_manager::SYNC_STAGE);
```

#### COMMIT 阶段

如果 `binlog_order_commits=1`，COMMIT 阶段由 leader 统一提交整组引擎事务：

- `process_commit_stage_queue()`：[binlog.cc:7178](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7178)
- `finish_transaction_in_engines()`：[binlog.cc:7217](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7217)

如果不是按序提交，每个线程自己提交，但 `signal_done()` 仍然负责唤醒。

### B.6 COMMIT_ORDER_FLUSH_STAGE 的特殊性

`COMMIT_ORDER_FLUSH_STAGE` 是给 `Commit_order_manager` 用的：

- 这些事务**不写 binlog**，但要参与 group commit 的前半段，直到引擎 flush。
- 它和 `BINLOG_FLUSH_STAGE` 共享队列锁。
- 两边的 leader 需要协调：如果 commit order leader 先进来，随后 binlog leader 进来，commit order leader 要把领导权交给 binlog leader，自己变成 follower。

源码注释：[rpl_commit_stage_manager.cc:250](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L250)

```cpp
  /*
   if its FLUSH stage queue (BINLOG_FLUSH_STAGE or COMMIT_ORDER_FLUSH_STAGE)
   and not empty then this thread should not become leader as other queue
   already has leader. The leader acquires enter_mutex.
  */
```

为什么需要换 leader？

> commit order 线程必须在 binlog 线程完成之前离开这个 commit group。

具体过程：

1. commit order 线程先进 flush stage，成为 leader。
2. 它尝试拿 stage mutex，可能等前一组。
3. 这时 binlog 线程进入 flush stage，等待 commit order leader 的信号。
4. commit order leader 拿到 mutex 后，发现 binlog 队列非空，决定换 leader。
5. commit order leader 唤醒 binlog leader，自己变成 follower，等待提交完成。
6. binlog leader 醒来，执行 group commit。

`flush_engine_and_signal_threads()` 里也用了这个阶段：[rpl_replica_commit_order_manager.cc:370](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_replica_commit_order_manager.cc#L370)

```cpp
  if (!Commit_stage_manager::get_instance().enroll_for(
          Commit_stage_manager::COMMIT_ORDER_FLUSH_STAGE,
          worker->get_transaction_ctx(), nullptr,
          mysql_bin_log.get_log_lock())) {
    m_workers[worker->get_worker_id()].m_stage =
        cs::apply::Commit_order_queue::enum_worker_stage::FINISHED;
    return;
  }
```

leader 做引擎 flush 和 GTID 更新后，`process_final_stage_for_ordered_commit_group()` 负责收尾：[rpl_commit_stage_manager.cc:489](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L489)

```cpp
void Commit_stage_manager::process_final_stage_for_ordered_commit_group(
    THD *first) {
  if (first != nullptr) {
    {
      MUTEX_LOCK(commit_lock_guard, mysql_bin_log.get_commit_lock());
      gtid_state->update_commit_group(first);
    }
    signal_done(first, Commit_stage_manager::COMMIT_ORDER_FLUSH_STAGE);
  }
}
```

### B.7 和 Commit_order_manager 的区别

| | Commit_stage_manager | Commit_order_manager |
|---|---|---|
| 作用域 | 全局，binlog group commit | 每个 replica channel |
| 管理对象 | THD / 事务阶段队列 | worker / 提交顺序 |
| 目标 | 批量 flush、fsync、commit | 保证 MTS worker 按 relay log 顺序提交 |
| 关键方法 | `enroll_for()`、`signal_done()` | `register_trx()`、`wait()`、`finish_one()` |
| 交汇点 | Stage #0、`COMMIT_ORDER_FLUSH_STAGE` | 同上 |

一句话：

- `Commit_stage_manager` 管“这一组怎么一起提交”。
- `Commit_order_manager` 管“哪个 worker 先提交”。

### B.8 参数与边界

- `binlog_group_commit_sync_delay`：SYNC 阶段最长等待时间
- `binlog_group_commit_sync_no_delay_count`：攒够多少事务提前结束等待
- `binlog_order_commits`：是否由 leader 统一按顺序提交引擎
- Group Replication 使用 `BgcTicket` 控制组提交窗口：`wait_for_ticket_turn()`、`is_ticket_on_its_turn_and_back_ticket_incremented()`，见 [rpl_commit_stage_manager.cc:167](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L167) 和 [rpl_commit_stage_manager.cc:186](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L186)

### B.9 源码调用链

```text
MYSQL_BIN_LOG::ordered_commit()
  -> Stage #0: Commit_order_manager::wait()
  -> change_stage(BINLOG_FLUSH_STAGE)
       -> Commit_stage_manager::enroll_for()
            -> append_to()
            -> Mutex_queue::append()
            -> leader 处理 / follower 等待
  -> Stage #1: flush binlog
  -> change_stage(SYNC_STAGE)
       -> wait_count_or_timeout()
       -> sync_binlog_file()
  -> change_stage(COMMIT_STAGE)
       -> process_commit_stage_queue()
            -> finish_transaction_in_engines()
  -> change_stage(AFTER_COMMIT_STAGE)
  -> signal_done()
```

Mermaid 示意：

```mermaid
flowchart LR
    A["BINLOG_FLUSH_STAGE"] --> B["SYNC_STAGE"]
    B --> C["COMMIT_STAGE"]
    C --> D["AFTER_COMMIT_STAGE"]
    O["COMMIT_ORDER_FLUSH_STAGE"] --> E["ha_flush_logs + GTID update"]
```

```mermaid
sequenceDiagram
    participant L as Leader
    participant F1 as Follower 1
    participant F2 as Follower 2
    F1->>L: enroll_for(stage)
    F2->>L: enroll_for(stage)
    L->>L: fetch_queue + process group
    L->>F1: signal_done()
    L->>F2: signal_done()
```

### B.10 设计总结

1. **全局单例 + 五个阶段队列**：FLUSH、SYNC、COMMIT、AFTER_COMMIT、COMMIT_ORDER_FLUSH。
2. **leader/follower 模式**：第一个进队列的线程当 leader，代表整组执行；其余 follower 在条件变量上等 `tx_commit_pending` 被清掉。
3. **队列是 THD 链表**：通过 `next_to_commit` 串起来，`Mutex_queue` 维护 first/last/size。
4. **阶段之间用 `change_stage()` 迁移**：leader 继续，follower 直接返回。
5. **和 commit order manager 分工明确**：一个管“组提交阶段”，一个管“副本 worker 提交顺序”。

最容易混的点：

- `Commit_stage_manager` 不是 `Commit_order_manager`。
- Stage #0 是 commit order manager 的等待；Stage #1~#3 才是 binlog group commit 的 FLUSH/SYNC/COMMIT。
- `COMMIT_ORDER_FLUSH_STAGE` 是两者交汇的特殊队列，不是普通的 binlog flush。

---

## Q13. MySQL binlog group commit 的完整源码流程是什么？

### 结论

binlog group commit 不是“每个事务各自写 binlog、各自 fsync、各自 commit”，而是 `MYSQL_BIN_LOG::ordered_commit()` 里的四阶段流水线：

```text
Stage #0  commit order wait
Stage #1  FLUSH  binlog
Stage #2  SYNC   binlog
Stage #3  COMMIT engines
After     AFTER_COMMIT hooks
```

每个阶段由 `Commit_stage_manager` 的队列和 leader/follower 模式驱动：第一个进入阶段队列的线程成为 leader，代表整组执行；其余 follower 只等 `tx_commit_pending` 被清除。

---

### 1. 进入 ordered_commit 之前

`MYSQL_BIN_LOG::commit()`：[sql/binlog.cc:6807](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6807)

它先做两件事：

1. 如果有 binlog cache，把事务缓存 finalize：
   - 内部 2PC 场景写入 `Xid_log_event`：[binlog.cc:6972](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6972)
   - 否则写 `COMMIT` 事件：[binlog.cc:6985](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6985)
2. 调用 `ordered_commit()`：[binlog.cc:7051](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7051)

如果没有 binlog cache，直接走 `commit_in_engines`：[binlog.cc:6849](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6849)

```cpp
  if (cache_mngr == nullptr) {
    if (!skip_commit && trx_coordinator::commit_in_engines(thd, all))
      return RESULT_ABORTED;
    return RESULT_SUCCESS;
  }
```

#### group prepare

在进入 group commit 之前，binlog 的 prepare 会把引擎 prepare 设置为 `HA_IGNORE_DURABILITY`：[sql/binlog/binlog_tc_log.cc:44](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L44)

```cpp
  thd->durability_property = HA_IGNORE_DURABILITY;

  CONDITIONAL_SYNC_POINT_FOR_TIMESTAMP("before_prepare_in_engines");

  int error = ha_prepare_low(thd, all);
```

意思是：单个事务 prepare 时先不各自 fsync，等 flush stage 统一刷。这就是 group prepare。

---

### 2. 四阶段总览

`binlog.h` 的注释：[sql/binlog.h:574](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.h#L574)

```text
Stage#0 implements replica-preserve-commit-order for applier threads that
write the binary log. i.e. it forces threads to enter the queue in the
correct commit order.

The stage#1 flushes the caches to the binary log and under LOCK_log and
marks all threads that were flushed as not pending.

The stage#2 syncs the binary log for all transactions in the group.

The stage#3 executes under LOCK_commit and commits all transactions in
order.
```

Mermaid：

```mermaid
flowchart LR
    A["Stage #0<br/>commit order wait"] --> B["Stage #1<br/>FLUSH binlog"]
    B --> C["Stage #2<br/>SYNC binlog"]
    C --> D["Stage #3<br/>COMMIT engines"]
    D --> E["AFTER_COMMIT<br/>after_commit hook"]
```

源码位置：

- `ordered_commit()`：[binlog.cc:7530](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7530)
- Stage #0：[binlog.cc:7557](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7557)
- Stage #1：[binlog.cc:7582](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7582)
- Stage #2：[binlog.cc:7652](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7652)
- Stage #3：[binlog.cc:7724](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7724)
- AFTER_COMMIT：[binlog.cc:7759](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7759)

阶段切换统一走 `change_stage()`：[binlog.cc:7278](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7278)

```cpp
  /*
    enroll_for will release the leave_mutex once the sessions are
    queued.
  */
  if (!Commit_stage_manager::get_instance().enroll_for(
          stage, queue, leave_mutex, enter_mutex)) {
    // enroll_for() returns false when this THD became a follower and was
    // signaled by the stage leader. Callers interpret this as "my transaction
    // was processed by the leader" and leave ordered_commit() through
    // finish_commit().
    assert(!thd->tx_commit_pending);
    assert(!thd_get_cache_mngr(thd)->dbug_any_finalized());
    return true;
  }

  return false;
```

返回 `false`：我是 leader，继续处理。
返回 `true`：我是 follower，leader 已经替我处理完，可以走了。

---

### 3. Stage #0：commit order wait

```cpp
  if (mysql_bin_log.is_persistence_enabled() &&
      (Commit_order_manager::wait_for_its_turn_before_flush_stage(thd) ||
       ending_trans(thd, all) ||
       Commit_order_manager::get_rollback_status(thd))) {
    if (Commit_order_manager::wait(thd)) {
      return thd->commit_error;
    }
  }
```

见 [binlog.cc:7565](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7565)。

触发条件：

- binlog 持久化开启
- 事务结束（`ending_trans`）
- 或 DDL 这类多提交语句
- 或已经存在 rollback 状态

作用：让 replica worker 按 relay log 顺序进入 flush 队列。

这一步只和 `Commit_order_manager` 有关，普通主库事务在这里通常直接通过。

---

### 4. Stage #1：FLUSH binlog

入口：[binlog.cc:7582](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7582)

leader 调用 `process_flush_stage_queue()`：[binlog.cc:7606](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7606)

实际实现是 `Binlog_tc_log::process_flush_stage_queue()`：[sql/binlog/binlog_tc_log.cc:114](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L114)

它先 `fetch_and_process_flush_stage_queue()`：[binlog_tc_log.cc:72](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L72)

```cpp
  Commit_stage_manager::get_instance().lock_queue(
      Commit_stage_manager::BINLOG_FLUSH_STAGE);

  THD *first_seen =
      Commit_stage_manager::get_instance().fetch_queue_skip_acquire_lock(
          Commit_stage_manager::BINLOG_FLUSH_STAGE);
  assert(first_seen != nullptr);

  THD *commit_order_thd =
      Commit_stage_manager::get_instance().fetch_queue_skip_acquire_lock(
          Commit_stage_manager::COMMIT_ORDER_FLUSH_STAGE);

  Commit_stage_manager::get_instance().unlock_queue(
      Commit_stage_manager::BINLOG_FLUSH_STAGE);
```

然后先刷引擎 redo：[binlog_tc_log.cc:102](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L102)

```cpp
    ha_flush_logs(true);
```

再处理 commit order 队列：[binlog_tc_log.cc:110](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L110)

```cpp
  Commit_stage_manager::get_instance()
      .process_final_stage_for_ordered_commit_group(commit_order_thd);
```

为什么先 `ha_flush_logs` 再写 binlog？

因为 prepare 阶段用了 `HA_IGNORE_DURABILITY`，引擎 redo 还没持久化。必须先把 prepared 记录刷到引擎日志，再写 binlog，否则崩溃恢复时可能出现“binlog 有提交、引擎没 prepare”的不一致。

#### 写各线程的 binlog cache

`process_flush_stage_queue()` 遍历整组线程：[binlog_tc_log.cc:136](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog/binlog_tc_log.cc#L136)

```cpp
  /* Flush thread caches to binary log. */
  for (THD *head = first_seen; head; head = head->next_to_commit) {
    Thd_backup_and_restore switch_thd(current_thd, head);

    const auto [error, flushed_bytes] = binlog->flush_thread_caches(head);
    total_bytes += flushed_bytes;
    if (flush_error == 1) flush_error = error;
```

`flush_thread_caches()`：[binlog.cc:7105](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7105)

```cpp
std::pair<int, my_off_t> MYSQL_BIN_LOG::flush_thread_caches(THD *thd) {
  binlog_cache_mngr *cache_mngr = thd_get_cache_mngr(thd);
  my_off_t bytes = 0;
  bool wrote_xid = false;
  int error = cache_mngr->flush(thd, &bytes, &wrote_xid);
  if (!error && bytes > 0) {
    thd->set_trans_pos(log_file_name, m_binlog_file->position());
    if (wrote_xid) inc_prep_xids(thd);
  }
  DBUG_PRINT("debug", ("bytes: %llu", bytes));
  return std::make_pair(error, bytes);
}
```

注意：这里是 leader 代表整组把所有线程的 cache 写到 binlog 文件，不是每个线程自己写。

写完后再 `flush_cache_to_file()`：[binlog.cc:7314](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7314)

```cpp
int MYSQL_BIN_LOG::flush_cache_to_file(my_off_t *end_pos_var) {
  if (m_binlog_file->flush()) {
    THD *thd = current_thd;
    thd->commit_error = THD::CE_FLUSH_ERROR;
    return ER_ERROR_ON_WRITE;
  }
  *end_pos_var = m_binlog_file->position();
  return 0;
}
```

到这里只是把数据写到 binlog 文件的 OS 缓存，还没有保证落盘。

---

### 5. Stage #2：SYNC binlog

入口：[binlog.cc:7652](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7652)

如果这次要执行 sync，先等待组更大一点：[binlog.cc:7667](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7667)

```cpp
  if ((get_sync_counter() + 1 >= get_sync_period()) && total_bytes > 0 &&
      !flush_error)
    Commit_stage_manager::get_instance().wait_count_or_timeout(
        opt_binlog_group_commit_sync_no_delay_count,
        opt_binlog_group_commit_sync_delay, Commit_stage_manager::SYNC_STAGE);
```

对应参数：

- `binlog_group_commit_sync_delay`：最多等多少微秒
- `binlog_group_commit_sync_no_delay_count`：攒够多少个事务就不再等

然后 leader 调用 `sync_binlog_file()`：[binlog.cc:7327](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7327)

```cpp
std::pair<bool, bool> MYSQL_BIN_LOG::sync_binlog_file(bool force) {
  bool synced = false;
  unsigned int sync_period = get_sync_period();
  if (force || (sync_period && ++sync_counter >= sync_period)) {
    sync_counter = 0;

    if (DBUG_EVALUATE_IF("simulate_error_during_sync_binlog_file", 1,
                         m_binlog_file->is_open() && m_binlog_file->sync())) {
      THD *thd = current_thd;
      thd->commit_error = THD::CE_SYNC_ERROR;
      return std::make_pair(true, synced);
    }
    synced = true;
  }
  return std::make_pair(false, synced);
}
```

`sync_binlog` 的语义：

- `sync_binlog=0`：不主动 fsync，交给 OS
- `sync_binlog=1`：每组提交都 fsync
- `sync_binlog=N`：每 N 次提交/组 fsync 一次

如果是 `sync_binlog=1`，sync 后更新 binlog end position：[binlog.cc:7682](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7682)

```cpp
  if (update_binlog_end_pos_after_sync && total_bytes > 0 && flush_error == 0 &&
      sync_error == 0) {
    THD *tmp_thd = final_queue;
    const char *binlog_file = nullptr;
    my_off_t pos = 0;

    while (tmp_thd != nullptr) {
      if (tmp_thd->commit_error == THD::CE_NONE) {
        tmp_thd->get_trans_fixed_pos(&binlog_file, &pos);
      }
      tmp_thd = tmp_thd->next_to_commit;
    }

    if (binlog_file != nullptr && pos > 0) {
      update_binlog_end_pos(binlog_file, pos);
    }
  }
```

到这里，binlog 已经持久化（取决于 `sync_binlog`）。

---

### 6. Stage #3：COMMIT engines

入口：[binlog.cc:7724](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7724)

是否进入这个阶段由 `binlog_order_commits` 决定：[binlog.cc:7722](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7722)

```cpp
  if ((opt_binlog_order_commits || Clone_handler::need_commit_order()) &&
      (sync_error == 0 || binlog_error_action != ABORT_SERVER)) {
    if (change_stage(thd, Commit_stage_manager::COMMIT_STAGE, final_queue,
                     leave_mutex_before_commit_stage, get_commit_lock())) {
      return finish_commit(thd);
    }
```

leader 调用 `process_commit_stage_queue()`：[binlog.cc:7178](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7178)

```cpp
    Thd_backup_and_restore switch_thd(thd, head);
    bool all = head->get_transaction()->m_flags.real_commit;
    assert(!head->get_transaction()->m_flags.commit_low ||
           head->get_transaction()->m_flags.ready_preempt);
    finish_transaction_in_engines(head, all, false);
```

然后按顺序更新 GTID：[binlog.cc:7227](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7227)

```cpp
  gtid_state->update_commit_group(first);
```

再设置 TC prepared 状态：[binlog.cc:7232](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7232)

```cpp
  for (THD *head = first; head; head = head->next_to_commit) {
    Thd_backup_and_restore switch_thd(thd, head);
    auto all = head->get_transaction()->m_flags.real_commit;
    trx_coordinator::set_prepared_in_tc_in_engines(head, all);
```

为什么 GTID 要在这里按顺序更新？

源码注释：[binlog.cc:7739](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7739)

```text
process_commit_stage_queue will call update_on_commit or
update_on_rollback for the GTID owned by each thd in the queue.

This will be done this way to guarantee that GTIDs are added to
gtid_executed in order, to avoid creating unnecessary temporary
gaps and keep gtid_executed as a single interval at all times.
```

如果 `binlog_order_commits=0`，COMMIT 阶段跳过，每个线程在 `finish_commit()` 里自己提交引擎并更新 GTID：[binlog.cc:7393](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7393)

```cpp
  finish_transaction_in_engines(thd, all, false);

  // If the ordered commit didn't update the GTIDs for this thd yet
  // at process_commit_stage_queue (i.e. --binlog-order-commits=0)
  // the thd still has the ownership of a GTID and we must handle it.
  if (!thd->owned_gtid_is_empty()) {
    if (thd->commit_error == THD::CE_NONE) {
      gtid_state->update_on_commit(thd);
    } else
      gtid_state->update_on_rollback(thd);
  }
```

所以 `binlog_order_commits=1` 是“leader 统一按顺序提交”，`=0` 是“各线程自己提交”，后者可能产生 GTID 空洞、降低并发提交的顺序保证。

---

### 7. AFTER_COMMIT

COMMIT 阶段结束后进入 AFTER_COMMIT：[binlog.cc:7759](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7759)

```cpp
    if (change_stage(thd, Commit_stage_manager::AFTER_COMMIT_STAGE,
                     commit_queue, get_commit_lock(),
                     get_after_commit_lock())) {
      return finish_commit(thd);
    }
```

leader 调用 `process_after_commit_stage_queue()`：[binlog.cc:7250](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7250)

```cpp
  for (THD *head = first; head; head = head->next_to_commit) {
    if (head->get_transaction()->m_flags.run_hooks &&
        head->commit_error != THD::CE_COMMIT_ERROR) {
      Thd_backup_and_restore switch_thd(thd, head);
      bool all = head->get_transaction()->m_flags.real_commit;
      (void)RUN_HOOK(transaction, after_commit, (head, all));
```

之后 leader 唤醒所有 follower：[binlog.cc:7794](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7794)

```cpp
  Commit_stage_manager::get_instance().signal_done(final_queue);
```

leader 自己调用 `finish_commit()`：[binlog.cc:7805](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7805)

```cpp
  (void)finish_commit(thd);
```

follower 则是在 `change_stage()` 返回 true 时调用 `finish_commit()` 离开。

最后如果需要 rotate，再执行 `rotate()`：[binlog.cc:7814](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7814)

```cpp
    DEBUG_SYNC(thd, "ready_to_do_rotation");
    bool check_purge = false;
    mysql_mutex_lock(get_log_lock());
    /*
      If rotate fails then depends on binlog_error_action variable
      appropriate action will be taken inside rotate call.
    */
    int error = rotate(force_rotate, &check_purge);
    mysql_mutex_unlock(get_log_lock());
```

---

### 8. 错误处理

flush/sync 失败时，leader 调用 `handle_binlog_flush_or_sync_error()`：[binlog.cc:7482](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7482)

调用点：

- flush 失败：[binlog.cc:7640](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7640)
- sync 失败：[binlog.cc:7786](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7786)

行为取决于 `binlog_error_action`：

- `IGNORE_ERROR`：记录错误，继续
- `ABORT_SERVER`：严重错误，停止 server

如果 binlog 已经写好、但引擎 commit 失败，`MYSQL_BIN_LOG::commit()` 会返回 `RESULT_INCONSISTENT`，这是“日志已写、引擎未提交”的不一致状态，需要靠恢复处理。

`finish_commit()` 还负责：

- 清理未提交的 cache
- 更新 GTID
- 设置 `prepared in TC`
- 执行 `after_commit` hook（当 `binlog_order_commits=0` 时）

---

### 9. leader/follower 与队列

细节见 Q12 的 `Commit_stage_manager`，这里只强调和 group commit 相关的点：

- `enroll_for()`：[rpl_commit_stage_manager.cc:238](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L238)
- follower 等待 `tx_commit_pending`：[rpl_commit_stage_manager.cc:371](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L371)
- leader 完成后 `signal_done()`：[rpl_commit_stage_manager.cc:500](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/rpl_commit_stage_manager.cc#L500)

```mermaid
sequenceDiagram
    participant L as Leader
    participant F as Follower
    participant CSM as Commit_stage_manager
    participant B as Binlog
    participant E as Engine
    L->>CSM: enroll FLUSH
    F->>CSM: enroll FLUSH
    CSM-->>L: leader
    L->>E: ha_flush_logs(true)
    L->>B: flush thread caches
    L->>CSM: change SYNC
    L->>B: sync_binlog_file()
    L->>CSM: change COMMIT
    L->>E: finish_transaction_in_engines()
    L->>CSM: change AFTER_COMMIT
    L->>F: signal_done()
```

---

### 10. 参数总结

| 参数 | 作用 |
|---|---|
| `sync_binlog` | `0` 不主动 fsync；`1` 每组 fsync；`N` 每 N 次 fsync |
| `binlog_group_commit_sync_delay` | SYNC 阶段最多等待多少微秒，攒更大的组 |
| `binlog_group_commit_sync_no_delay_count` | 攒够多少个事务就提前结束等待 |
| `binlog_order_commits` | 是否由 leader 按顺序统一提交引擎 |
| `binlog_error_action` | flush/sync 失败时继续还是 abort server |
| `max_binlog_size` | 触发 rotate |

---

### 11. 源码调用链总结

```text
MYSQL_BIN_LOG::commit()
  -> finalize trx cache (Xid/COMMIT event)
  -> ordered_commit()
       Stage #0: Commit_order_manager::wait()
       Stage #1: change_stage(BINLOG_FLUSH_STAGE)
                  -> process_flush_stage_queue()
                       -> fetch_and_process_flush_stage_queue()
                            -> ha_flush_logs(true)
                       -> flush_thread_caches() for each THD
                       -> flush_cache_to_file()
       Stage #2: change_stage(SYNC_STAGE)
                  -> wait_count_or_timeout()
                  -> sync_binlog_file()
       Stage #3: change_stage(COMMIT_STAGE)
                  -> process_commit_stage_queue()
                       -> finish_transaction_in_engines()
                       -> gtid_state->update_commit_group()
       AFTER:    change_stage(AFTER_COMMIT_STAGE)
                  -> process_after_commit_stage_queue()
       -> signal_done()
       -> finish_commit()
       -> rotate() if needed
```

---

### 12. 设计总结

1. **group prepare**：prepare 阶段用 `HA_IGNORE_DURABILITY`，不各自 fsync。
2. **group flush**：leader 统一 `ha_flush_logs(true)`，把 prepared redo 刷到引擎日志。
3. **group binlog write**：leader 统一把整组线程的 binlog cache 写到文件。
4. **group sync**：leader 统一 fsync，`sync_binlog` 决定频率。
5. **group commit**：leader 按顺序提交引擎并更新 GTID，减少 `gtid_executed` 空洞。
6. **leader/follower**：每个阶段只有一个 leader 干活，follower 等 `tx_commit_pending` 被清除。
7. **和 redo group commit 的区别**：redo 组提交解决引擎日志 fsync；binlog group commit 解决 binlog 写入/sync 和引擎提交的顺序与批量。

常见误解：

- group commit 不会合并 SQL 执行，只合并提交阶段。
- Stage #0 是 `Commit_order_manager` 的等待，不属于 binlog 的 FLUSH/SYNC/COMMIT。
- `binlog_order_commits=0` 时没有统一的 COMMIT 阶段，GTID 更新由各线程在 `finish_commit()` 完成。
- `sync_binlog=1` 是“每组一次 fsync”，不是“每个事务一次 fsync”；组提交仍然能摊薄 fsync 成本。

---

## 附录 A：源码索引

| 主题 | 关键函数/结构 | 源码位置 |
|---|---|---|
| SQL 入口 | `dispatch_command()` | [sql/sql_parse.cc:1748](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_parse.cc#L1748) |
| SQL 命令分发 | `mysql_execute_command()` | [sql/sql_parse.cc:3031](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_parse.cc#L3031) |
| DML 执行 | `Sql_cmd_dml::execute()` | [sql/sql_select.cc:685](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L685) |
| 优化入口 | `JOIN::optimize()` | [sql/sql_optimizer.cc:344](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_optimizer.cc#L344) |
| 单表路径 | `best_access_path()` | [sql/sql_planner.cc:983](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L983) |
| 连接顺序 | `choose_table_order()` | [sql/sql_planner.cc:1953](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L1953) |
| 索引成本 | `find_cost_for_ref()` | [sql/sql_planner.cc:144](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_planner.cc#L144) |
| 索引 dive | `ha_innobase::records_in_range()` | [storage/innobase/handler/ha_innodb.cc:17002](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L17002) |
| 迭代器执行 | `ExecuteIteratorQuery()` | [sql/sql_union.cc:1068](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_union.cc#L1068) |
| 迭代器构建 | `CreateIteratorFromAccessPath()` | [sql/join_optimizer/access_path.cc:696](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/join_optimizer/access_path.cc#L696) |
| ICP 下推 | `idx_cond_push()` / `row_search_idx_cond_check()` | [sql/sql_select.cc:3169](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/sql_select.cc#L3169) / [storage/innobase/row/row0sel.cc:3787](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L3787) |
| ReadView 可见性 | `ReadView::changes_visible()` | [storage/innobase/include/read0types.h:159](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/read0types.h#L159) |
| ReadView 创建 | `ReadView::prepare()` | [storage/innobase/read/read0read.cc:441](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/read/read0read.cc#L441) |
| 分配快照 | `trx_assign_read_view()` | [storage/innobase/trx/trx0trx.cc:2360](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L2360) |
| RC 关快照 | `MVCC::view_close()` | [storage/innobase/read/read0read.cc:777](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/read/read0read.cc#L777) |
| undo 版本链 | `row_vers_build_for_consistent_read()` | [storage/innobase/row/row0vers.cc:1228](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0vers.cc#L1228) |
| 唯一搜索 | `unique_search` | [storage/innobase/row/row0sel.cc:4625](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4625) |
| gap lock 判定 | `gap_can_intersect_range` | [storage/innobase/row/row0sel.cc:4326](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/row/row0sel.cc#L4326) |
| RC 跳过 gap | `trx->skip_gap_locks()` | [storage/innobase/include/trx0trx.h:1120](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/trx0trx.h#L1120) |
| 死锁开关 | `innobase_deadlock_detect` | [storage/innobase/lock/lock0lock.cc:71](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0lock.cc#L71) |
| 死锁检测线程 | `lock_wait_timeout_thread()` | [storage/innobase/lock/lock0wait.cc:1434](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L1434) |
| 找环 | `lock_wait_find_and_handle_deadlocks()` | [storage/innobase/lock/lock0wait.cc:1267](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L1267) |
| 选 victim | `lock_wait_choose_victim()` | [storage/innobase/lock/lock0wait.cc:919](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/lock/lock0wait.cc#L919) |
| MTR 提交 | `mtr_t::commit()` | [storage/innobase/mtr/mtr0mtr.cc:577](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/mtr/mtr0mtr.cc#L577) |
| redo 写 MTR | `Handler::write_mtr()` | [storage/innobase/log/log0handler.cc:270](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0handler.cc#L270) |
| redo 持久化 | `Handler::persist_smaller_than()` | [storage/innobase/log/log0handler.cc:476](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0handler.cc#L476) |
| redo 等待 | `log_write_up_to()` | [storage/innobase/log/log0write.cc:1058](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0write.cc#L1058) |
| redo writer | `log_writer()` | [storage/innobase/log/log0write.cc:2237](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0write.cc#L2237) |
| redo flusher | `log_flusher()` | [storage/innobase/log/log0write.cc:2502](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/log/log0write.cc#L2502) |
| 2PC prepare | `tc_log->prepare()` | [sql/handler.cc:1844](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/handler.cc#L1844) |
| InnoDB prepare | `innobase_xa_prepare()` | [storage/innobase/handler/ha_innodb.cc:20335](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/handler/ha_innodb.cc#L20335) |
| InnoDB 事务 prepare | `trx_prepare()` | [storage/innobase/trx/trx0trx.cc:3033](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0trx.cc#L3033) |
| binlog 提交 | `MYSQL_BIN_LOG::commit()` | [sql/binlog.cc:6807](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L6807) |
| binlog 组提交 | `MYSQL_BIN_LOG::ordered_commit()` | [sql/binlog.cc:7530](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7530) |
| 引擎提交 | `process_commit_stage_queue()` | [sql/binlog.cc:7178](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/binlog.cc#L7178) |
| 崩溃恢复 | `recover_one_internal_trx()` | [sql/xa/recovery.cc:242](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/sql/xa/recovery.cc#L242) |
| LRU 插入 | `buf_LRU_add_block_low()` | [storage/innobase/buf/buf0lru.cc:862](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/buf/buf0lru.cc#L862) |
| 晋升判定 | `buf_page_peek_if_too_old()` | [storage/innobase/include/buf0buf.ic:180](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/buf0buf.ic#L180) |
| 线性预读 | `buf_read_ahead_linear()` | [storage/innobase/buf/buf0rea.cc:317](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/buf/buf0rea.cc#L317) |
| change buffer 条件 | `ibuf_should_try()` | [storage/innobase/include/ibuf0ibuf.ic:116](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/include/ibuf0ibuf.ic#L116) |
| change buffer 写入 | `ibuf_insert()` / `ibuf_insert_low()` | [storage/innobase/ibuf/ibuf0ibuf.cc:3263](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/ibuf/ibuf0ibuf.cc#L3263) / [storage/innobase/ibuf/ibuf0ibuf.cc:2958](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/ibuf/ibuf0ibuf.cc#L2958) |
| change buffer merge | `ibuf_merge_or_delete_for_page()` | [storage/innobase/ibuf/ibuf0ibuf.cc:3935](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/ibuf/ibuf0ibuf.cc#L3935) |
| B+ 树搜索 | `btr_cur_search_to_nth_level()` | [storage/innobase/btr/btr0cur.cc:618](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0cur.cc#L618) |
| 页分裂 | `btr_page_split_and_insert()` | [storage/innobase/btr/btr0btr.cc:2315](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L2315) |
| 分裂方向 | `btr_page_get_split_rec_to_right()` | [storage/innobase/btr/btr0btr.cc:1713](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L1713) |
| 根分裂 | `btr_root_raise_and_insert()` | [storage/innobase/btr/btr0btr.cc:1492](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/btr/btr0btr.cc#L1492) |
| purge 主流程 | `trx_purge()` | [storage/innobase/trx/trx0purge.cc:1905](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L1905) |
| purge 最老视图 | `trx_purge_update_oldest_needed()` | [storage/innobase/trx/trx0purge.cc:261](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L261) |
| undo 截断上限 | `trx_purge_truncate_history()` | [storage/innobase/trx/trx0purge.cc:1092](file:///D:/MySQL/mysql-server-trunk/mysql-server-trunk/storage/innobase/trx/trx0purge.cc#L1092) |

---

## 附录 B：MySQL 8.0 与当前 trunk 的差异

面试时如果面试官按 8.0 问，而你看的是当前 trunk，主动指出差异是加分项。

| 主题 | MySQL 8.0 | 当前 trunk（26.10 Innovation） |
|---|---|---|
| 死锁检测 | `lock_deadlock_check()` 递归 DFS，按事务权重选 victim | `lock0wait.cc` 的 wait-for 图快照 + 颜色 DFS + CATS 调度权重；`lock_wait_timeout_thread` 驱动 |
| redo 持久化 | `log_write_up_to()` 直接由事务提交路径调用 | `ib::redo::Handler` 抽象，`write_mtr()` / `persist_smaller_than()`，`Durability::OUTLIVE_PROCESS/FULLY_PERSISTED` |
| ReadView | `changes_visible(trx_id, table_name)`，类结构相对简单 | `Read_view_interface` 实现，`changes_visible(trx_id_t)`，`m_closed` 原子化，`view_open()` 有 autocommit 复用优化 |
| RC gap lock | `trx->isolation_level <= TRX_ISO_READ_COMMITTED` 判断 | `trx->skip_gap_locks()` 封装隔离级别，`row_search_mvcc()` 统一使用 |
| 版本号 | 8.0.x / 8.4 LTS | 26.10.0 Innovation，上一 LTS 9.7.0 |

> 注意：trunk 里已经搜不到 `lock_deadlock_check` 这个旧函数；如果面试官追问“死锁检测递归深度”，要说明这是 8.0 的实现，trunk 已改为图算法。

---

## 附录 C：诊断命令、指标与参数

### 常用命令

```sql
-- 最近一次死锁、history list length、buffer pool 状态
SHOW ENGINE INNODB STATUS\G

-- 当前事务与锁等待
SELECT * FROM information_schema.innodb_trx\G

-- 8.0+ 锁与等待关系
SELECT * FROM performance_schema.data_locks;
SELECT * FROM performance_schema.data_lock_waits;

-- 执行计划与优化器追踪
EXPLAIN ANALYZE SELECT ...;
SET optimizer_trace = 'enabled=on';
SELECT ...;
SELECT * FROM information_schema.optimizer_trace\G

-- buffer pool 命中率
SHOW GLOBAL STATUS LIKE 'Innodb_buffer_pool%';
```

### 关键参数

| 参数 | 作用 |
|---|---|
| `innodb_buffer_pool_size` | Buffer Pool 大小 |
| `innodb_old_blocks_pct` | old 区比例，默认约 37% |
| `innodb_old_blocks_time` | old 区晋升时间阈值，默认 1000ms |
| `innodb_flush_log_at_trx_commit` | redo 提交持久化策略 |
| `sync_binlog` | binlog 落盘策略，2PC 一致性的前提 |
| `innodb_deadlock_detect` | 是否开启自动死锁检测 |
| `innodb_lock_wait_timeout` | 锁等待超时 |
| `innodb_purge_threads` | purge 并发线程数 |
| `innodb_max_purge_lag` | purge 落后时对 DML 的延迟策略 |
| `innodb_change_buffering` | change buffer 缓冲哪些操作 |
| `innodb_change_buffer_max_size` | change buffer 占 Buffer Pool 上限 |
| `innodb_page_size` | 页大小，默认 16KB |

### 关键监控项

- `History list length`：purge 落后程度
- `LATEST DETECTED DEADLOCK`：最近死锁现场
- `Innodb_buffer_pool_pages_free` / `Innodb_buffer_pool_read_requests`：buffer pool 命中情况
- `Innodb_row_lock_waits` / `Innodb_row_lock_time`：行锁等待
- `lock_deadlocks` / `lock_deadlock_rounds`：死锁检测次数
- `Innodb_data_pending_fsyncs` / `Innodb_os_log_pending_fsyncs`：IO 压力

---

## 附录 D：面试表达模板

回答这类源码题，建议按四步走：

1. **先给结论**：一句话说清机制，例如“RR 是事务级 ReadView，RC 是语句级 ReadView”。
2. **画链路**：SQL 层 → 优化器 → 执行器 → handler → InnoDB，或者事务提交 → prepare → binlog → commit。
3. **给源码锚点**：函数名 + 文件 + 关键行号，例如 `ReadView::prepare()`、`trx_prepare()`、`process_commit_stage_queue()`。
4. **给边界和版本差异**：说明 8.0 与 trunk 的区别、参数影响、崩溃窗口、异常场景。

如果只能挑三道重点准备：

- **Q2（MVCC / ReadView）**：能讲清快照读、当前读、RR/RC 的区别
- **Q3（Next-Key Lock）**：能讲清唯一索引退化、RC 差异、幻读边界
- **Q6（2PC 与崩溃恢复）**：能讲清 binlog 作为 TC、四个崩溃窗口、`sync_binlog` 的前提

这三题最能区分“背过八股”和“读过源码”。
