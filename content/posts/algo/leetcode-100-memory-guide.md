---
title: "LeetCode 100 题逐题记忆与完整代码手册"
date: 2026-12-15T21:47:06+08:00
lastmod: 2026-12-15T21:47:06+08:00
draft: false
categories: ["算法"]
tags: ["LeetCode", "算法", "面试"]
order: 1
ShowToc: false
---
> 来源：语雀 LeetCode 笔记。15 个算法分类共 106 个条目，去重后 100 题。
>
> 使用方式：先掌握“核心模板”，再按“题目描述 -> 示例 -> 通俗理解 -> 记忆钩子 -> 核心做法 -> 易错点 -> 完整代码”复习每道题。第 2 章每题都有简要题意、示例、通俗解释和完整 Java 代码，第 5 章提供按模型分类的拓展题，第 6 章提供 95 道拓展题的详细解答与完整代码。

## 目录

- [0. 复习总原则](#0-复习总原则)
  - [0.1 算法选择总图](#01-算法选择总图)
- [1. 核心模板](#1-核心模板)
  - [1.15 高频题步骤图](#115-高频题步骤图)
- [2. 逐题记忆讲解](#2-逐题记忆讲解)
  - [2.1 哈希与前缀和（4 题）](#21-哈希与前缀和4-题)
  - [2.2 双指针与滑动窗口（7 题）](#22-双指针与滑动窗口7-题)
  - [2.3 数组、原地算法与技巧（11 题）](#23-数组原地算法与技巧11-题)
  - [2.4 链表（13 题 + 1 个辅助模板）](#24-链表13-题--1-个辅助模板)
  - [2.5 栈、队列与单调栈（7 题）](#25-栈队列与单调栈7-题)
  - [2.6 二分查找（7 题）](#26-二分查找7-题)
  - [2.7 二叉树（15 题）](#27-二叉树15-题)
  - [2.8 回溯、DFS 与 BFS（11 题）](#28-回溯dfs-与-bfs11-题)
  - [2.9 动态规划（15 题）](#29-动态规划15-题)
  - [2.10 贪心、排序、堆与设计题（10 题）](#210-贪心排序堆与设计题10-题)
- [3. 代码体检与优先修复项](#3-代码体检与优先修复项)
- [4. 10 天复习计划](#4-10-天复习计划)
- [5. 相似题拓展清单](#5-相似题拓展清单)
- [6. 相似题详细解答](#6-相似题详细解答)

---

## 0. 复习总原则

每道题只记三样东西：

1. **触发词**：看到题目的哪个特征，想到哪个模型。
2. **不变量**：算法过程中始终成立的性质。
3. **易错点**：自己最容易写错的边界。

做题时按以下顺序回忆：

```text
题目特征 -> 算法模型 -> 关键不变量 -> 边界条件 -> 复杂度
```

不要按题号顺序死记，按模型记。相同模型的题要放在一起对比。

> 文中的图示使用 Mermaid。Typora、VS Code、GitHub 等 Markdown 阅读器可以直接渲染；如果你的阅读器不支持，可以打开预览模式，或使用支持 Mermaid 的工具查看。

### 0.1 算法选择总图

```mermaid
flowchart TD
    Q[看到题目] --> A{数组是否有序或可排序?}
    A -- 是 --> B[二分 / 双指针 / 排序后处理]
    A -- 否 --> C{是否连续子数组或区间?}
    C -- 是 --> D[滑动窗口 / 前缀和 + 哈希]
    C -- 否 --> E{是否树或图?}
    E -- 树 --> F[递归深度 / 全局答案 / BFS 层序]
    E -- 图 --> G[DFS 染色 / BFS / 拓扑排序]
    E -- 否 --> H{是否枚举组合或路径?}
    H -- 是 --> I[回溯 + 剪枝]
    H -- 否 --> J{是否求最优值?}
    J -- 是 --> K[DP / 贪心]
    J -- 否 --> L[哈希 / 栈 / 堆 / 链表]
```

---

## 1. 核心模板

### 1.1 二分：第一个大于等于 x 的位置

记忆：`l=-1`、`r=n`，区间始终是开区间，结束时 `r` 就是答案。

```java
static int lowerBound(int[] a, int x) {
    int l = -1, r = a.length;
    while (l + 1 < r) {
        int mid = (l + r) >>> 1;
        if (a[mid] < x) {
            l = mid;
        } else {
            r = mid;
        }
    }
    return r; // 第一个 >= x 的位置，可能是 a.length
}
```

第一个大于 x 的位置，只改一个条件：

```java
if (a[mid] <= x) l = mid;
else r = mid;
```

用于：34、35、300 的 tails 替换、各种边界二分。

### 1.2 前缀和 + 哈希

记忆：当前前缀和减去目标值，如果以前出现过，就存在一段子数组。

```java
Map<Long, Integer> count = new HashMap<>();
count.put(0L, 1);
long prefix = 0;
int answer = 0;

for (int x : nums) {
    prefix += x;
    answer += count.getOrDefault(prefix - k, 0);
    count.merge(prefix, 1, Integer::sum);
}
```

用于：560、437。

### 1.3 滑动窗口

记忆：右指针负责扩张，左指针负责恢复合法性。

```java
int left = 0;
for (int right = 0; right < n; right++) {
    // 1. 加入 a[right]
    while (/* 窗口不合法 */) {
        // 2. 移除 a[left]
        left++;
    }
    // 3. 更新答案
}
```

变体：

- 固定窗口：438，窗口大小固定，进一个出一个。
- 最小窗口：76，先扩张到合法，再尽量收缩。
- 最长窗口：3，出现重复时收缩左边界。

```mermaid
flowchart LR
    R[右指针加入元素] --> V{窗口是否合法?}
    V -- 否 --> L[左指针移除元素]
    L --> V
    V -- 是 --> U[更新答案]
    U --> N{还有元素?}
    N -- 是 --> R
    N -- 否 --> E[结束]
```

### 1.4 单调栈

记忆：栈里存放“还没有找到答案”的元素；新元素负责结算栈顶。

```java
Deque<Integer> stack = new ArrayDeque<>();
for (int i = 0; i < n; i++) {
    while (!stack.isEmpty() && a[i] > a[stack.peek()]) {
        int j = stack.pop();
        // a[i] 是 a[j] 右边第一个更大的元素
    }
    stack.push(i);
}
```

用于：739、84、42。

```mermaid
flowchart TD
    A[新元素 a i] --> B{栈非空且 a i 大于栈顶?}
    B -- 是 --> C[弹出栈顶并结算答案]
    C --> B
    B -- 否 --> D[当前下标入栈]
    D --> A
```

### 1.5 单调队列

记忆：队头是当前窗口最大值，队尾负责淘汰不可能成为最大值的元素。

```java
Deque<Integer> q = new ArrayDeque<>();
int[] result = new int[n - k + 1];

for (int i = 0; i < n; i++) {
    while (!q.isEmpty() && nums[q.peekLast()] <= nums[i]) {
        q.pollLast();
    }
    q.offerLast(i);

    if (q.peekFirst() <= i - k) {
        q.pollFirst();
    }
    if (i >= k - 1) {
        result[i - k + 1] = nums[q.peekFirst()];
    }
}
```

用于：239。

### 1.6 回溯四件套

记忆：路径、选择列表、结束条件、撤销选择。

```java
void dfs(参数) {
    if (满足结束条件) {
        result.add(new ArrayList<>(path));
        return;
    }

    for (选择 : 当前可选集合) {
        if (需要剪枝) continue;

        path.add(选择);       // 做选择
        dfs(下一层参数);
        path.remove(path.size() - 1); // 撤销选择
    }
}
```

参数决定题型：

- 组合：下一层从 `i + 1` 开始，避免重复顺序。
- 可重复组合：下一层仍从 `i` 开始。
- 排列：每一层都从 0 开始，用 `used` 跳过已选。
- 子集：每个元素选或不选。

```mermaid
flowchart TD
    S[进入 dfs] --> E{达到结束条件?}
    E -- 是 --> A[收集路径并返回]
    E -- 否 --> L[遍历当前候选]
    L --> P[加入路径]
    P --> R[递归下一层]
    R --> U[撤销选择]
    U --> L
```

### 1.7 二叉树递归

记忆：先想递归函数返回什么，再想是否需要在递归过程中更新全局答案。

```java
int dfs(TreeNode root) {
    if (root == null) return 0;

    int left = dfs(root.left);
    int right = dfs(root.right);

    // 需要全局答案时：
    // answer = Math.max(answer, left + right + root.val);

    return Math.max(left, right) + 1;
}
```

三类问题：

- 问深度：返回 `max(左,右)+1`。
- 问路径：递归返回单边贡献，全局答案更新左右合并值。
- 问层：用 BFS 队列，每层按 size 处理。

```mermaid
flowchart TD
    A[dfs root] --> B{root 为空?}
    B -- 是 --> C[返回 0]
    B -- 否 --> D[求左子树]
    D --> E[求右子树]
    E --> F[更新全局答案]
    F --> G[返回 max 左 右 + 1]
```

### 1.8 0/1 背包

记忆：每个物品只能用一次，容量必须倒序。

```java
boolean[] dp = new boolean[target + 1];
dp[0] = true;

for (int x : nums) {
    for (int j = target; j >= x; j--) {
        dp[j] = dp[j] || dp[j - x];
    }
}
```

用于：416。

二维 DP 依赖关系：

```mermaid
flowchart LR
    A[dp i-1 j-1] --> C[dp i j]
    B[dp i-1 j] --> C
    D[dp i j-1] --> C
```

- 相等或匹配：通常看左上 `dp[i-1][j-1]`。
- 不相等：通常看上 `dp[i-1][j]` 和左 `dp[i][j-1]`。
- 0/1 背包：只依赖上一行，所以可以压成一维并倒序遍历。

### 1.9 Top K 小顶堆

记忆：小顶堆只保留最大的 K 个，堆顶是第 K 大。

```java
PriorityQueue<Integer> heap = new PriorityQueue<>();
for (int x : nums) {
    heap.offer(x);
    if (heap.size() > k) {
        heap.poll();
    }
}
return heap.peek();
```

用于：215、347、23。

### 1.10 链表：dummy 与反转

头节点可能变化时，先建 dummy：

```java
ListNode dummy = new ListNode(0);
ListNode tail = dummy;
```

反转链表三件套：

```java
ListNode pre = null;
ListNode cur = head;
while (cur != null) {
    ListNode next = cur.next;
    cur.next = pre;
    pre = cur;
    cur = next;
}
return pre;
```

遍历条件选择：

- 普通遍历：`while (node != null)`。
- 需要前驱节点、插入或删除：`while (node.next != null)`。

```mermaid
flowchart LR
    A[pre = null] --> B[cur = head]
    B --> C[保存 next = cur.next]
    C --> D[cur.next = pre]
    D --> E[pre = cur]
    E --> F[cur = next]
    F --> G{cur 是否为空?}
    G -- 否 --> C
    G -- 是 --> H[返回 pre]
```

### 1.11 拓扑排序

记忆：入度为 0 的先做，做完删边，再把新的入度 0 入队。

```java
Queue<Integer> queue = new ArrayDeque<>();
for (int i = 0; i < n; i++) {
    if (indegree[i] == 0) queue.offer(i);
}

int done = 0;
while (!queue.isEmpty()) {
    int u = queue.poll();
    done++;
    for (int v : graph[u]) {
        if (--indegree[v] == 0) {
            queue.offer(v);
        }
    }
}
return done == n;
```

用于：207。

```mermaid
flowchart TD
    A[所有入度为 0 的节点入队] --> B{队列是否为空?}
    B -- 否 --> C[出队节点 u]
    C --> D[删除 u 的所有出边]
    D --> E{邻接点入度变为 0?}
    E -- 是 --> F[邻接点入队]
    E -- 否 --> B
    F --> B
    B -- 是 --> G{完成节点数等于总数?}
    G -- 是 --> H[无环]
    G -- 否 --> I[有环]
```

### 1.12 多源 BFS

记忆：所有源点先入队，每扩散一层代表时间或距离加一。

```java
Queue<int[]> queue = new ArrayDeque<>();
int step = 0;
while (!queue.isEmpty()) {
    int size = queue.size();
    for (int i = 0; i < size; i++) {
        int[] cur = queue.poll();
        // 向四个方向扩展
    }
    step++;
}
```

用于：994。

### 1.13 LRU 缓存

记忆：哈希表负责 O(1) 找到节点，双向链表负责 O(1) 移动和删除。

关键动作：

1. `get`：不存在返回 -1；存在则把节点移到链表头。
2. `put`：已存在则更新并移到头部；不存在则新建并插入头部。
3. 超过容量：删除链表尾节点，同时从哈希表删除。

```mermaid
flowchart LR
    H[HashMap: key 到节点] --> N[定位节点 O 1]
    N --> D[双向链表]
    D --> A[头部: 最近使用]
    D --> B[尾部: 最久未使用]
    B --> C[超容量时删除尾部]
    A --> E[get 或 put 后移动到头部]
```

### 1.14 Trie

记忆：每个节点有 26 个孩子指针，`end` 表示某个单词在此结束。

```java
class Node {
    Node[] child = new Node[26];
    boolean end;
}
```

- 插入：沿字符路径建节点，最后 `end = true`。
- 查单词：路径完整且终点 `end == true`。
- 查前缀：路径完整即可，不要求 `end`。

### 1.15 高频题步骤图

#### 31. 下一个排列

```mermaid
flowchart LR
    A[从右往左找升点 i] --> B{找到了吗?}
    B -- 否 --> C[整个数组反转]
    B -- 是 --> D[从右找第一个大于 a i 的 j]
    D --> E[交换 i 和 j]
    E --> F[反转 i+1 到末尾]
```

#### 42. 接雨水

```mermaid
flowchart TD
    A[左右指针 l r 和左右最高柱] --> B{height l 小于 height r?}
    B -- 是 --> C[结算左指针: min - height l]
    C --> D[l 右移]
    B -- 否 --> E[结算右指针: min - height r]
    E --> F[r 左移]
    D --> G{l 是否仍小于 r?}
    F --> G
    G -- 是 --> B
    G -- 否 --> H[结束]
```

#### 84. 柱状图中的最大矩形

```mermaid
flowchart TD
    A[高度数组两端补 0] --> B[遍历当前柱子 i]
    B --> C{当前高度小于栈顶高度?}
    C -- 是 --> D[弹出栈顶作为高度 h]
    D --> E[宽度 = i - 新栈顶 - 1]
    E --> F[更新最大面积]
    F --> C
    C -- 否 --> G[当前下标入栈]
    G --> B
```

#### 200. 岛屿数量

```mermaid
flowchart TD
    A[扫描网格] --> B{当前格子是 1?}
    B -- 是 --> C[岛屿数加一]
    C --> D[DFS 把当前格改成 0]
    D --> E[向上下左右扩散]
    E --> D
    B -- 否 --> F[继续扫描]
```

#### 295. 数据流的中位数

```mermaid
flowchart LR
    A[新元素] --> B{与左堆顶比较?}
    B -- 小于等于 --> C[放入左大顶堆]
    B -- 大于 --> D[放入右小顶堆]
    C --> E[平衡两堆数量]
    D --> E
    E --> F[中位数 = 左顶 或 左右顶平均]
```

---

## 2. 逐题记忆讲解

> 每道题按“题目描述 -> 示例 -> 通俗理解 -> 记忆钩子 -> 核心做法 -> 易错点 -> 完整代码”组织，便于先理解再记忆。

### 2.1 哈希与前缀和（4 题）

#### 1. 两数之和

**题目描述**：给一个整数数组和目标值，找出和为目标值的两个数的下标。
**示例**：`nums=[2,7,11,15], target=9` -> `[0,1]`

**通俗理解**：把数组想象成排队的人，你每遇到一个人，就问：刚才有没有人能和它凑成 target？哈希表就是登记簿，记录见过谁、在哪个位置。先查再登记，保证不会把同一个人用两次。

- **记忆钩子**：边走边问“我缺的那个数以前见过吗”。
- **做法**：哈希表保存 `数值 -> 下标`。对每个 `x`，先查 `target - x` 是否存在，再把 `x` 存进去。
- **易错**：必须先查后存，否则同一个元素可能被使用两次。
- **复杂度**：时间 O(n)，空间 O(n)。
- **代码点评**：思路正确。最后的 `return new int[]{0,0}` 实际不可达，可以改成抛异常或返回空数组。

**完整代码**

```java
class Solution {
    public int[] twoSum(int[] nums, int target) {
        Map<Integer, Integer> map = new HashMap<>();
        for (int i = 0; i < nums.length; i++) {
            int need = target - nums[i];
            if (map.containsKey(need)) {
                return new int[]{map.get(need), i};
            }
            map.put(nums[i], i);
        }
        return new int[]{-1, -1};
    }
}
```

#### 49. 字母异位词分组

**题目描述**：把互为字母异位词的字符串分到同一组。
**示例**：`["eat","tea","tan","ate","nat","bat"]` -> 三组：eat/tea/ate、tan/nat、bat

**通俗理解**：如果两个单词字母种类和数量一样，把字母按字母表排好，它们会变成完全相同的字符串。这个排好序的字符串就是分组标签，像把用同样积木拼成的模型放进同一个盒子。

- **记忆钩子**：异位词排序后一定相同。
- **做法**：把每个字符串排序后的结果作为 key，原字符串加入对应列表。
- **易错**：不要用字符出现顺序作为 key；空字符串也要能正常处理。
- **复杂度**：O(n × k log k)，k 为字符串最大长度。
- **代码点评**：`computeIfAbsent` 用法正确。

**完整代码**

```java
class Solution {
    public List<List<String>> groupAnagrams(String[] strs) {
        Map<String, List<String>> map = new HashMap<>();
        for (String s : strs) {
            char[] chars = s.toCharArray();
            Arrays.sort(chars);
            String key = new String(chars);
            map.computeIfAbsent(key, k -> new ArrayList<>()).add(s);
        }
        return new ArrayList<>(map.values());
    }
}
```

#### 128. 最长连续序列

**题目描述**：求未排序数组中最长连续整数序列的长度，元素不必在原数组中相邻。
**示例**：`[100,4,200,1,3,2]` -> `4`，对应序列 `1,2,3,4`

**通俗理解**：把连续整数看成一排排队伍。我们只从队伍最左端开始报数；如果某个数左边还有数，它就不是队头，不用重复数。这样每个数最多被访问一次。

- **记忆钩子**：只从一段连续序列的起点开始数。
- **做法**：所有数放入 Set。遍历 `x`，如果 `x-1` 存在就跳过；否则从 `x` 开始不断查 `x+1`，长度就是 `y-x`。
- **易错**：不要对每个数都向左扩展，否则会退化到 O(n²)。
- **复杂度**：O(n)，空间 O(n)。
- **代码点评**：实现正确，`ans = max(ans, y - x)` 的长度计算也正确。

**完整代码**

```java
class Solution {
    public int longestConsecutive(int[] nums) {
        Set<Integer> set = new HashSet<>();
        for (int x : nums) {
            set.add(x);
        }

        int answer = 0;
        for (int x : set) {
            if (set.contains(x - 1)) {
                continue;
            }
            int y = x;
            while (set.contains(y + 1)) {
                y++;
            }
            answer = Math.max(answer, y - x + 1);
        }
        return answer;
    }
}
```

#### 560. 和为 K 的子数组

**题目描述**：统计和恰好为 k 的连续子数组个数。
**示例**：`[1,1,1], k=2` -> `2`

**通俗理解**：区间和等于两个前缀和之差。把每个位置之前的总和记在账本里，走到当前位置时，只要账本里有“当前和减 k”，说明从那个位置之后到现在的这一段刚好是 k。

- **记忆钩子**：区间和等于两个前缀和之差。
- **做法**：维护前缀和 `pre`，哈希表记录每个前缀和出现次数。当前位置答案为 `count[pre-k]`。
- **易错**：初始化 `count[0]=1`；数组可能有负数，不能用滑动窗口。
- **复杂度**：O(n)，空间 O(n)。
- **代码点评**：当前双重循环结果正确但为 O(n²)，建议升级为前缀和哈希。

**完整代码**

```java
class Solution {
    public int subarraySum(int[] nums, int k) {
        Map<Long, Integer> count = new HashMap<>();
        count.put(0L, 1);

        long prefix = 0;
        int answer = 0;
        for (int x : nums) {
            prefix += x;
            answer += count.getOrDefault(prefix - k, 0);
            count.merge(prefix, 1, Integer::sum);
        }
        return answer;
    }
}
```

### 2.2 双指针与滑动窗口（7 题）

#### 283. 移动零

**题目描述**：把所有 0 移到数组末尾，同时保持非零元素的相对顺序。
**示例**：`[0,1,0,3,12]` -> `[1,3,12,0,0]`

**通俗理解**：把非零元素像整理书架一样依次往前放，空出来的位置最后统一补零。这样既保持非零元素的相对顺序，又不需要额外数组。

- **记忆钩子**：非零元素往前写，剩下的位置补零。
- **做法**：写指针 `j` 从 0 开始，遇到非零就写到 `nums[j++]`，最后把 `j` 到末尾全部置零。
- **易错**：要保持非零元素的相对顺序；不要使用额外数组。
- **复杂度**：O(n)，O(1)。
- **代码点评**：正确，可直接复用。

**完整代码**

```java
class Solution {
    public void moveZeroes(int[] nums) {
        int write = 0;
        for (int x : nums) {
            if (x != 0) {
                nums[write++] = x;
            }
        }
        while (write < nums.length) {
            nums[write++] = 0;
        }
    }
}
```

#### 11. 盛最多水的容器

**题目描述**：选择两条竖线，与 x 轴组成容器，求能装的最大水量。
**示例**：`[1,8,6,2,5,4,8,3,7]` -> `49`

**通俗理解**：水的容量由两边较矮的板决定。移动高板不可能让最矮板变高，所以只能移动矮板，才有机会遇到更高的边界。

- **记忆钩子**：面积由较短的那块板决定，所以移动短边。
- **做法**：左右指针从两端向中间收，面积 `min(h[l],h[r]) × (r-l)`。
- **易错**：宽度是 `r-l`，不是 `r-l+1`；移动长边不会让答案变差，但也没有意义。
- **复杂度**：O(n)，O(1)。
- **代码点评**：宽度多加了 1，需要修正。

**完整代码**

```java
class Solution {
    public int maxArea(int[] height) {
        int left = 0;
        int right = height.length - 1;
        int answer = 0;

        while (left < right) {
            int h = Math.min(height[left], height[right]);
            answer = Math.max(answer, h * (right - left));
            if (height[left] < height[right]) {
                left++;
            } else {
                right--;
            }
        }
        return answer;
    }
}
```

#### 15. 三数之和

**题目描述**：找出所有和为 0 且不重复的三元组。
**示例**：`[-1,0,1,2,-1,-4]` -> `[[-1,-1,2],[-1,0,1]]`

**通俗理解**：固定一个数后，问题变成在它右边找两个数，使它们的和等于这个数的相反数。数组排序后，左右指针可以根据当前和偏大偏小来移动，像拧螺丝一样逐步逼近。

- **记忆钩子**：排序后固定一个数，剩下用两数之和。
- **做法**：排序；固定 `i`，`l=i+1`，`r=n-1`。和小于 0 左移，大于 0 右移，等于 0 收集并去重。
- **易错**：三处去重：`i` 与前一位置、左指针、右指针；`nums[i] > 0` 可以提前结束。
- **复杂度**：O(n²)，O(1) 额外空间（不计结果）。
- **代码点评**：正确，去重逻辑完整。

**完整代码**

```java
class Solution {
    public List<List<Integer>> threeSum(int[] nums) {
        Arrays.sort(nums);
        List<List<Integer>> answer = new ArrayList<>();

        for (int i = 0; i < nums.length - 2; i++) {
            if (nums[i] > 0) {
                break;
            }
            if (i > 0 && nums[i] == nums[i - 1]) {
                continue;
            }

            int left = i + 1;
            int right = nums.length - 1;
            while (left < right) {
                int sum = nums[i] + nums[left] + nums[right];
                if (sum == 0) {
                    answer.add(Arrays.asList(nums[i], nums[left], nums[right]));
                    while (left < right && nums[left] == nums[left + 1]) {
                        left++;
                    }
                    while (left < right && nums[right] == nums[right - 1]) {
                        right--;
                    }
                    left++;
                    right--;
                } else if (sum < 0) {
                    left++;
                } else {
                    right--;
                }
            }
        }
        return answer;
    }
}
```

#### 3. 无重复字符的最长子串

**题目描述**：求不含重复字符的最长子串长度。
**示例**：`s="abcabcbb"` -> `3`，最长子串是 `abc`

**通俗理解**：维护一个没有重复字符的窗口。右边界不断扩张；一旦遇到窗口里已有的字符，左边界就必须跳到这个字符上次出现的后一位。窗口只前进不后退。

- **记忆钩子**：窗口里不能有重复字符。
- **做法**：记录字符最近一次出现位置。右指针扩张；遇到重复时，左边界跳到 `last[c]+1`。
- **易错**：`left = max(left, last[c]+1)`，不能直接赋值，否则左边界可能回退。
- **复杂度**：O(n)，O(字符集大小)。

**完整代码**

```java
class Solution {
    public int lengthOfLongestSubstring(String s) {
        Map<Character, Integer> last = new HashMap<>();
        int left = 0;
        int answer = 0;

        for (int right = 0; right < s.length(); right++) {
            char c = s.charAt(right);
            if (last.containsKey(c)) {
                left = Math.max(left, last.get(c) + 1);
            }
            last.put(c, right);
            answer = Math.max(answer, right - left + 1);
        }
        return answer;
    }
}
```

#### 438. 找到字符串中所有字母异位词

**题目描述**：找出字符串 s 中所有 p 的字母异位词起始下标。
**示例**：`s="cbaebabacd", p="abc"` -> `[0,6]`

**通俗理解**：异位词只是字母顺序不同，字符计数完全一样。固定长度窗口在 s 上滑动，每次进一个字符、出一个字符，比较计数是否和 p 相同。

- **记忆钩子**：固定长度窗口，比较字符计数。
- **做法**：维护长度等于 `p.length()` 的窗口，用 26 位计数数组或差值计数判断是否为异位词。
- **易错**：窗口右移时，加入右字符、移除左字符的顺序要一致。
- **复杂度**：O(n × 26)，字符集固定时可视为 O(n)。

**完整代码**

```java
class Solution {
    public List<Integer> findAnagrams(String s, String p) {
        List<Integer> answer = new ArrayList<>();
        int n = s.length();
        int m = p.length();
        if (n < m) {
            return answer;
        }

        int[] need = new int[26];
        int[] window = new int[26];
        for (char c : p.toCharArray()) {
            need[c - 'a']++;
        }

        for (int i = 0; i < n; i++) {
            window[s.charAt(i) - 'a']++;
            if (i >= m) {
                window[s.charAt(i - m) - 'a']--;
            }
            if (Arrays.equals(need, window)) {
                answer.add(i - m + 1);
            }
        }
        return answer;
    }
}
```

#### 76. 最小覆盖子串

**题目描述**：求 s 中覆盖 t 所有字符的最短子串。
**示例**：`s="ADOBECODEBANC", t="ABC"` -> `BANC`

**通俗理解**：先向右扩张，直到窗口包含 t 的所有字符；然后再从左收缩，尽量去掉多余字符。每次合法时记录最短窗口，像用可伸缩的框套住目标。

- **记忆钩子**：先扩张到满足条件，再收缩求最短。
- **做法**：`need` 记录目标字符需求，`valid` 记录已经满足的字符种类数。右扩；当 `valid == need.size()` 时，记录答案并左缩。
- **易错**：只有某字符计数刚好达到需求时才增加 `valid`；左缩导致不足时减少 `valid`。
- **复杂度**：O(n)，O(字符集大小)。

**完整代码**

```java
class Solution {
    public String minWindow(String s, String t) {
        Map<Character, Integer> need = new HashMap<>();
        Map<Character, Integer> window = new HashMap<>();
        for (char c : t.toCharArray()) {
            need.merge(c, 1, Integer::sum);
        }

        int left = 0;
        int valid = 0;
        int start = 0;
        int length = Integer.MAX_VALUE;

        for (int right = 0; right < s.length(); right++) {
            char c = s.charAt(right);
            if (need.containsKey(c)) {
                window.merge(c, 1, Integer::sum);
                if (window.get(c).intValue() == need.get(c).intValue()) {
                    valid++;
                }
            }

            while (valid == need.size()) {
                if (right - left + 1 < length) {
                    start = left;
                    length = right - left + 1;
                }

                char d = s.charAt(left++);
                if (need.containsKey(d)) {
                    if (window.get(d).intValue() == need.get(d).intValue()) {
                        valid--;
                    }
                    window.put(d, window.get(d) - 1);
                }
            }
        }
        return length == Integer.MAX_VALUE ? "" : s.substring(start, start + length);
    }
}
```

#### 42. 接雨水

**题目描述**：柱子宽度都为 1，求这些柱子之间能接多少雨水。
**示例**：`[0,1,0,2,1,0,1,3,2,1,2,1]` -> `6`

**通俗理解**：每个位置能接多少水，取决于它左边最高柱和右边最高柱中较矮的那个。双指针从两端向中间走，较矮的一侧已经能确定自己的水位，可以立即结算。

- **记忆钩子**：每个位置能接的水由左右最高柱子的较小值决定。
- **做法**：双指针维护 `leftMax`、`rightMax`。哪边最高值更小，就结算哪边。
- **易错**：不是用当前柱子减左右最大值，而是 `min(leftMax,rightMax)-height[i]`。
- **复杂度**：O(n)，O(1)。
- **补充**：也可用单调栈按层计算。

**完整代码**

```java
class Solution {
    public int trap(int[] height) {
        int left = 0;
        int right = height.length - 1;
        int leftMax = 0;
        int rightMax = 0;
        int answer = 0;

        while (left < right) {
            if (height[left] < height[right]) {
                leftMax = Math.max(leftMax, height[left]);
                answer += leftMax - height[left];
                left++;
            } else {
                rightMax = Math.max(rightMax, height[right]);
                answer += rightMax - height[right];
                right--;
            }
        }
        return answer;
    }
}
```

### 2.3 数组、原地算法与技巧（11 题）

#### 31. 下一个排列

**题目描述**：把数组原地改成字典序的下一个排列；若已是最大排列，则变成最小排列。
**示例**：`[1,2,3]` -> `[1,3,2]`

**通俗理解**：字典序的下一个排列，要尽量保留前面的前缀，只改动最靠右的、还能变大的位置。先找右边第一个升点，换一个刚好更大的数，再把后缀变成最小升序，这样增加得最少。

- **记忆钩子**：右找升点，右找更大，交换，反转后缀。
- **做法**：
  1. 从右往左找第一个 `nums[i] < nums[i+1]`。
  2. 若不存在，整个数组降序，直接反转全部。
  3. 从右往左找第一个 `nums[j] > nums[i]`。
  4. 交换 `i`、`j`，再反转 `i+1` 到末尾。
- **易错**：第二步和第三步都是“从右往左找”；最后只反转后缀。
- **复杂度**：O(n)，O(1)。
- **代码点评**：文字思路正确，代码模板待补。

**完整代码**

```java
class Solution {
    public void nextPermutation(int[] nums) {
        int i = nums.length - 2;
        while (i >= 0 && nums[i] >= nums[i + 1]) {
            i--;
        }

        if (i >= 0) {
            int j = nums.length - 1;
            while (nums[j] <= nums[i]) {
                j--;
            }
            swap(nums, i, j);
        }
        reverse(nums, i + 1, nums.length - 1);
    }

    private void swap(int[] nums, int i, int j) {
        int temp = nums[i];
        nums[i] = nums[j];
        nums[j] = temp;
    }

    private void reverse(int[] nums, int left, int right) {
        while (left < right) {
            swap(nums, left++, right--);
        }
    }
}
```

#### 41. 缺失的第一个正数

**题目描述**：找出未排序数组中没有出现的最小正整数。
**示例**：`[3,4,-1,1]` -> `2`

**通俗理解**：长度为 n 的数组里，缺失的正数一定在 1 到 n+1 之间。把每个在范围内的数 x 放到 x-1 号下标上，像给每个人安排座位，最后第一个坐错的位置就是答案。

- **记忆钩子**：把值 `x` 放回 `x-1` 号座位。
- **做法**：遍历数组，当 `1 <= nums[i] <= n` 且 `nums[nums[i]-1] != nums[i]` 时不断交换。最后扫描第一个 `nums[i] != i+1`，答案就是 `i+1`；都正确则答案是 `n+1`。
- **易错**：交换后新值仍可能不在正确位置，必须用 `while` 而不是 `if`。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public int firstMissingPositive(int[] nums) {
        int n = nums.length;
        for (int i = 0; i < n; i++) {
            while (nums[i] > 0 && nums[i] <= n && nums[nums[i] - 1] != nums[i]) {
                int target = nums[i] - 1;
                int temp = nums[i];
                nums[i] = nums[target];
                nums[target] = temp;
            }
        }

        for (int i = 0; i < n; i++) {
            if (nums[i] != i + 1) {
                return i + 1;
            }
        }
        return n + 1;
    }
}
```

#### 75. 颜色分类

**题目描述**：原地把包含 0、1、2 的数组按颜色顺序排好。
**示例**：`[2,0,2,1,1,0]` -> `[0,0,1,1,2,2]`

**通俗理解**：把数组分成三段：左边全是 0，中间是待处理区，右边全是 2。扫描指针遇到 0 就送到左边，遇到 2 就送到右边，遇到 1 就留在中间。

- **记忆钩子**：荷兰国旗，三指针分区。
- **做法**：`zero` 指向 0 区右边界，`two` 指向 2 区左边界，`i` 扫描：
  - 遇到 0：与 `zero` 交换，`zero++`，`i++`。
  - 遇到 1：`i++`。
  - 遇到 2：与 `--two` 交换，`i` 不动。
- **易错**：换到当前位置的 2 还没处理，不能马上 `i++`。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public void sortColors(int[] nums) {
        int zero = 0;
        int two = nums.length - 1;
        int i = 0;

        while (i <= two) {
            if (nums[i] == 0) {
                swap(nums, i++, zero++);
            } else if (nums[i] == 2) {
                swap(nums, i, two--);
            } else {
                i++;
            }
        }
    }

    private void swap(int[] nums, int i, int j) {
        int temp = nums[i];
        nums[i] = nums[j];
        nums[j] = temp;
    }
}
```

#### 73. 矩阵置零

**题目描述**：如果矩阵中某个元素为 0，就把所在行和列全部置为 0。
**示例**：`[[1,1,1],[1,0,1],[1,1,1]]` -> `[[1,0,1],[0,0,0],[1,0,1]]`

**通俗理解**：不希望额外开矩阵，就把第一行和第一列当成记号笔，标记哪些行和列需要清零。为了避免记号本身被覆盖，先记下第一行和第一列原来是否含 0。

- **记忆钩子**：用第一行和第一列当标记数组。
- **做法**：先记录第一行、第一列本身是否需要置零；用第一行/列标记其他行列；根据标记置零；最后处理第一行和第一列。
- **易错**：第一行和第一列的原始状态必须提前保存，否则会被标记覆盖。
- **复杂度**：O(mn)，O(1)。

**完整代码**

```java
class Solution {
    public void setZeroes(int[][] matrix) {
        int rows = matrix.length;
        int cols = matrix[0].length;
        boolean firstRowZero = false;
        boolean firstColZero = false;

        for (int j = 0; j < cols; j++) {
            if (matrix[0][j] == 0) {
                firstRowZero = true;
            }
        }
        for (int i = 0; i < rows; i++) {
            if (matrix[i][0] == 0) {
                firstColZero = true;
            }
        }

        for (int i = 1; i < rows; i++) {
            for (int j = 1; j < cols; j++) {
                if (matrix[i][j] == 0) {
                    matrix[i][0] = 0;
                    matrix[0][j] = 0;
                }
            }
        }

        for (int i = 1; i < rows; i++) {
            for (int j = 1; j < cols; j++) {
                if (matrix[i][0] == 0 || matrix[0][j] == 0) {
                    matrix[i][j] = 0;
                }
            }
        }

        if (firstRowZero) {
            Arrays.fill(matrix[0], 0);
        }
        if (firstColZero) {
            for (int i = 0; i < rows; i++) {
                matrix[i][0] = 0;
            }
        }
    }
}
```

#### 48. 旋转图像

**题目描述**：原地把 n×n 矩阵顺时针旋转 90 度。
**示例**：`[[1,2,3],[4,5,6],[7,8,9]]` -> `[[7,4,1],[8,5,2],[9,6,3]]`

**通俗理解**：旋转 90 度可以拆成两步：先沿主对角线翻转，把行列互换；再左右翻转，让列顺序倒过来。两次翻转合起来就是顺时针旋转。

- **记忆钩子**：转置，再左右翻转。
- **做法**：沿主对角线交换 `matrix[i][j]` 和 `matrix[j][i]`，然后反转每一行。
- **易错**：转置时内层从 `j=i+1` 开始，避免交换两次。
- **复杂度**：O(n²)，O(1)。

**完整代码**

```java
class Solution {
    public void rotate(int[][] matrix) {
        int n = matrix.length;

        for (int i = 0; i < n; i++) {
            for (int j = i + 1; j < n; j++) {
                int temp = matrix[i][j];
                matrix[i][j] = matrix[j][i];
                matrix[j][i] = temp;
            }
        }

        for (int i = 0; i < n; i++) {
            for (int left = 0, right = n - 1; left < right; left++, right--) {
                int temp = matrix[i][left];
                matrix[i][left] = matrix[i][right];
                matrix[i][right] = temp;
            }
        }
    }
}
```

#### 54. 螺旋矩阵

**题目描述**：按顺时针螺旋顺序返回矩阵中的所有元素。
**示例**：`[[1,2,3],[4,5,6],[7,8,9]]` -> `[1,2,3,6,9,8,7,4,5]`

**通俗理解**：螺旋遍历像剥洋葱：先走最上面一行，再走最右一列，再走最下面一行，再走最左一列。每走完一层，就把边界向内收。

- **记忆钩子**：四条边界，每走一条边就收缩。
- **做法**：维护 `up/down/left/right`，依次遍历上边、右边、下边、左边，每完成一条边就检查边界是否越界。
- **易错**：每走完一个方向都要判断是否结束，不能只在循环开头判断。
- **复杂度**：O(mn)，O(1) 额外空间（不计结果）。

**完整代码**

```java
class Solution {
    public List<Integer> spiralOrder(int[][] matrix) {
        List<Integer> answer = new ArrayList<>();
        int top = 0;
        int bottom = matrix.length - 1;
        int left = 0;
        int right = matrix[0].length - 1;

        while (top <= bottom && left <= right) {
            for (int j = left; j <= right; j++) {
                answer.add(matrix[top][j]);
            }
            top++;
            if (top > bottom) break;

            for (int i = top; i <= bottom; i++) {
                answer.add(matrix[i][right]);
            }
            right--;
            if (left > right) break;

            for (int j = right; j >= left; j--) {
                answer.add(matrix[bottom][j]);
            }
            bottom--;
            if (top > bottom) break;

            for (int i = bottom; i >= top; i--) {
                answer.add(matrix[i][left]);
            }
            left++;
        }
        return answer;
    }
}
```

#### 136. 只出现一次的数字

**题目描述**：除了一个数只出现一次，其余数都出现两次，找出这个数。
**示例**：`[4,1,2,1,2]` -> `4`

**通俗理解**：异或有一个性质：相同的数异或会抵消成 0，而 0 和任何数异或还是那个数。所有数一起异或，成对出现的都消失，只剩单独的那个。

- **记忆钩子**：相同数字异或为 0，剩下就是答案。
- **做法**：全部元素异或，`a^a=0`，`0^a=a`。
- **易错**：不要尝试排序；题目要求线性时间和常数空间。
- **复杂度**：O(n)，O(1)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int singleNumber(int[] nums) {
        int answer = 0;
        for (int x : nums) {
            answer ^= x;
        }
        return answer;
    }
}
```

#### 169. 多数元素

**题目描述**：找出出现次数严格超过一半的多数元素。
**示例**：`[2,2,1,1,1,2,2]` -> `2`

**通俗理解**：多数元素出现次数超过一半，可以看成阵营投票。不同阵营的人两两抵消，最后剩下的一定是多数阵营的人。

- **记忆钩子**：不同的票相互抵消，最后留下的一定是多数。
- **做法**：摩尔投票。候选票数为 0 时换候选；相同票数加一，不同减一。
- **易错**：题目保证多数元素存在，否则最后还需要二次验证。
- **复杂度**：O(n)，O(1)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int majorityElement(int[] nums) {
        int candidate = 0;
        int count = 0;

        for (int x : nums) {
            if (count == 0) {
                candidate = x;
            }
            count += (x == candidate) ? 1 : -1;
        }
        return candidate;
    }
}
```

#### 189. 轮转数组

**题目描述**：把数组向右轮转 k 个位置。
**示例**：`[1,2,3,4,5,6,7], k=3` -> `[5,6,7,1,2,3,4]`

**通俗理解**：把数组右移 k 位，相当于把后 k 个元素搬到前面。整体反转后顺序颠倒，再分别反转前后两段，就恢复成正确顺序，而且不需要额外数组。

- **记忆钩子**：整体翻，前 k 翻，后 n-k 翻。
- **做法**：先 `k %= n`；反转整个数组；反转前 k 个；反转剩余部分。
- **易错**：`k` 可能大于 `n`，必须先取模；`k=0` 时不需要操作。
- **复杂度**：O(n)，O(1)。
- **代码点评**：copy 写法正确，但 O(n) 额外空间，建议掌握三次反转。

**完整代码**

```java
class Solution {
    public void rotate(int[] nums, int k) {
        int n = nums.length;
        k %= n;
        reverse(nums, 0, n - 1);
        reverse(nums, 0, k - 1);
        reverse(nums, k, n - 1);
    }

    private void reverse(int[] nums, int left, int right) {
        while (left < right) {
            int temp = nums[left];
            nums[left++] = nums[right];
            nums[right--] = temp;
        }
    }
}
```

#### 238. 除自身以外数组的乘积

**题目描述**：返回一个新数组，每个位置是原数组中除自身外所有元素的乘积，不能使用除法。
**示例**：`[1,2,3,4]` -> `[24,12,8,6]`

**通俗理解**：不能使用除法，就分别计算每个位置左边所有数的乘积和右边所有数的乘积，再相乘。可以先从左往右写前缀积，再从右往左乘后缀积。

- **记忆钩子**：答案 = 左边所有数乘积 × 右边所有数乘积。
- **做法**：先从左往右把前缀积写入答案；再从右往左维护后缀积，与答案相乘。
- **易错**：不能使用除法；结果需要处理 0 的个数，但前后缀积方法天然处理。
- **复杂度**：O(n)，O(1) 额外空间（不计结果）。
- **代码点评**：当前 pre/suf 两个数组正确，但可以压缩为一个结果数组。

**完整代码**

```java
class Solution {
    public int[] productExceptSelf(int[] nums) {
        int n = nums.length;
        int[] answer = new int[n];
        answer[0] = 1;

        for (int i = 1; i < n; i++) {
            answer[i] = answer[i - 1] * nums[i - 1];
        }

        int rightProduct = 1;
        for (int i = n - 1; i >= 0; i--) {
            answer[i] *= rightProduct;
            rightProduct *= nums[i];
        }
        return answer;
    }
}
```

#### 287. 寻找重复数

**题目描述**：数组有 n+1 个数，值都在 1 到 n 之间，只有一个数重复，找出它。
**示例**：`[1,3,4,2,2]` -> `2`

**通俗理解**：把数组看成一个链表：下标 i 指向 nums[i]。因为有一个重复数，所以这个链表一定有环，重复的数就是环的入口。用快慢指针找入口。

- **记忆钩子**：把数组当下一个指针，重复数就是环的入口。
- **做法**：Floyd 判圈。慢指针走一步，快指针走两步；相遇后，一个指针回到 0，再同速前进，相遇点就是重复数。
- **易错**：初始化 `slow=nums[0]`、`fast=nums[nums[0]]`；找到入口后返回的是下标值，不是下标。
- **复杂度**：O(n)，O(1)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int findDuplicate(int[] nums) {
        int slow = nums[0];
        int fast = nums[nums[0]];

        while (slow != fast) {
            slow = nums[slow];
            fast = nums[nums[fast]];
        }

        int p1 = 0;
        int p2 = slow;
        while (p1 != p2) {
            p1 = nums[p1];
            p2 = nums[p2];
        }
        return p1;
    }
}
```

### 2.4 链表（13 题 + 1 个辅助模板）

#### 160. 相交链表

**题目描述**：找出两个单链表相交的起始节点；如果不相交则返回 null。
**示例**：`A=4->1->8->4->5`，`B=5->0->1->8->4->5` -> 值为 `8` 的节点

**通俗理解**：两个人从各自链表头出发，走完自己的就换到对方链表。两人走的总路程一样，如果有交点，一定会在交点相遇；没有交点则同时变成 null。

- **记忆钩子**：走完自己的路，就去走对方的路，总路程相同。
- **做法**：指针 `p`、`q` 分别从两个头出发；到尾后切换到另一个链表头；相遇即交点。
- **易错**：无交点时两个指针最终都会变成 `null`，循环自然结束。
- **复杂度**：O(m+n)，O(1)。
- **代码点评**：正确。

**完整代码**

```java
public class Solution {
    public ListNode getIntersectionNode(ListNode headA, ListNode headB) {
        ListNode p = headA;
        ListNode q = headB;
        while (p != q) {
            p = (p == null) ? headB : p.next;
            q = (q == null) ? headA : q.next;
        }
        return p;
    }
}
```

#### 206. 反转链表

**题目描述**：反转一个单链表。
**示例**：`1->2->3->4->5` -> `5->4->3->2->1`

**通俗理解**：反转链表就是让每个节点转头看向前一个节点。需要三个指针：前一个、当前、下一个。先保存下一个，再改方向，最后整体前移。

- **记忆钩子**：三件套 `pre / cur / next`。
- **做法**：每次先保存 `cur.next`，再把 `cur.next` 指向 `pre`，然后同时前移。
- **易错**：必须先保存 next，否则链表断裂；返回的是 `pre`，不是 `cur`。
- **复杂度**：O(n)，O(1)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public ListNode reverseList(ListNode head) {
        ListNode pre = null;
        ListNode cur = head;
        while (cur != null) {
            ListNode next = cur.next;
            cur.next = pre;
            pre = cur;
            cur = next;
        }
        return pre;
    }
}
```

#### 234. 回文链表

**题目描述**：判断一个单链表是否是回文链表。
**示例**：`1->2->2->1` -> `true`

**通俗理解**：回文链表从两端往中间读应该一样。链表不能倒着走，所以先找中点，把后半段反转，再从两头向中间比较。奇数长度的中心节点不用参与比较。

- **记忆钩子**：找中点 + 反转后半 + 比较。
- **做法**：快慢指针找中点，反转后半段，然后两个指针逐节点比较。
- **易错**：奇数长度时，中心节点不应参与比较；如果 `middleNode` 返回的是中心节点，需要先 `mid = mid.next`。题目通常不要求恢复链表。
- **复杂度**：O(n)，O(1)。
- **代码点评**：主体正确，需要确认你 `middleNode` 对奇数长度的返回值。

**完整代码**

```java
class Solution {
    public boolean isPalindrome(ListNode head) {
        if (head == null || head.next == null) {
            return true;
        }

        ListNode slow = head;
        ListNode fast = head;
        while (fast.next != null && fast.next.next != null) {
            slow = slow.next;
            fast = fast.next.next;
        }

        ListNode second = reverse(slow.next);
        ListNode p1 = head;
        ListNode p2 = second;
        while (p2 != null) {
            if (p1.val != p2.val) {
                return false;
            }
            p1 = p1.next;
            p2 = p2.next;
        }
        return true;
    }

    private ListNode reverse(ListNode head) {
        ListNode pre = null;
        ListNode cur = head;
        while (cur != null) {
            ListNode next = cur.next;
            cur.next = pre;
            pre = cur;
            cur = next;
        }
        return pre;
    }
}
```

- **快慢指针**：`slow=head`，`fast=head`；`fast != null && fast.next != null` 时，慢走一步，快走两步。
- **偶数长度**：慢指针停在“后半段第一个节点”。
- **奇数长度**：慢指针停在中心节点。
- **回文链表**：若返回中心节点，需要再跳过一个节点。

#### 链表辅助模板：中间节点
#### 141. 环形链表

**题目描述**：判断一个单链表中是否存在环。
**示例**：`3->2->0->-4`，且 `-4` 指回节点 `2` -> `true`

**通俗理解**：快慢指针像在环形跑道上跑步。快的人每次跑两步，慢的人跑一步；如果跑道有环，快的人一定会从后面追上慢的人。

- **记忆钩子**：操场跑步，快者迟早追上慢者。
- **做法**：快指针一次两步，慢指针一次一步；相遇则有环。
- **易错**：循环条件要同时判断 `fast != null` 和 `fast.next != null`。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
public class Solution {
    public boolean hasCycle(ListNode head) {
        ListNode slow = head;
        ListNode fast = head;
        while (fast != null && fast.next != null) {
            slow = slow.next;
            fast = fast.next.next;
            if (slow == fast) {
                return true;
            }
        }
        return false;
    }
}
```

#### 142. 环形链表 II

**题目描述**：如果链表有环，返回入环的第一个节点；没有环返回 null。
**示例**：`3->2->0->-4`，且 `-4` 指回节点 `2` -> 值为 `2` 的节点

**通俗理解**：第一次相遇只能说明有环，不一定在入口。相遇后让一个指针回到起点，两个指针同速走，第二次相遇的位置就是入环点。

- **记忆钩子**：相遇后，一个指针回起点，再同速走，第二次相遇就是入环点。
- **做法**：先用快慢指针找到相遇点；然后 `p=head`，`q=meet`，两者每次一步，相遇点为环入口。
- **易错**：不要在第一次相遇时直接返回，第一次相遇点不一定是入口。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
public class Solution {
    public ListNode detectCycle(ListNode head) {
        ListNode slow = head;
        ListNode fast = head;

        while (fast != null && fast.next != null) {
            slow = slow.next;
            fast = fast.next.next;

            if (slow == fast) {
                ListNode p = head;
                while (p != slow) {
                    p = p.next;
                    slow = slow.next;
                }
                return p;
            }
        }
        return null;
    }
}
```

#### 21. 合并两个有序链表

**题目描述**：合并两个升序单链表，返回合并后的升序链表。
**示例**：`1->2->4` 和 `1->3->4` -> `1->1->2->3->4->4`

**通俗理解**：两个有序链表就像两叠已经排好序的牌，每次比较牌顶，取较小的那张接到结果后面。dummy 节点用来避免单独处理第一个节点。

- **记忆钩子**：dummy 头 + tail 尾，谁小接谁。
- **做法**：创建 dummy，`tail` 指向已合并链表尾部；比较两个链表当前节点，接较小的；最后接上未走完的链表。
- **易错**：最后不要忘记接剩余部分；返回 `dummy.next`。
- **复杂度**：O(m+n)，O(1)。

**完整代码**

```java
class Solution {
    public ListNode mergeTwoLists(ListNode list1, ListNode list2) {
        ListNode dummy = new ListNode(0);
        ListNode tail = dummy;

        while (list1 != null && list2 != null) {
            if (list1.val <= list2.val) {
                tail.next = list1;
                list1 = list1.next;
            } else {
                tail.next = list2;
                list2 = list2.next;
            }
            tail = tail.next;
        }

        tail.next = (list1 != null) ? list1 : list2;
        return dummy.next;
    }
}
```

#### 23. 合并 K 个升序链表

**题目描述**：合并 k 个升序链表，返回一个升序链表。
**示例**：`[[1,4,5],[1,3,4],[2,6]]` -> `[1,1,2,3,4,4,5,6]`

**通俗理解**：K 个有序链表合并，可以用小顶堆维护每个链表当前最小的头节点。每次弹出全局最小，再把它的下一个节点放回堆里。

- **记忆钩子**：K 个链表头一起比，用小顶堆。
- **做法**：所有非空头节点入堆；每次弹出最小值接到结果尾部，再把该节点的下一个节点入堆。
- **易错**：空链表不要入堆；堆中比较的是节点值。
- **复杂度**：O(N log k)，N 为节点总数。
- **备选**：分治两两合并，O(N log k)。

**完整代码**

```java
class Solution {
    public ListNode mergeKLists(ListNode[] lists) {
        PriorityQueue<ListNode> heap = new PriorityQueue<>(
                (a, b) -> Integer.compare(a.val, b.val));

        for (ListNode node : lists) {
            if (node != null) {
                heap.offer(node);
            }
        }

        ListNode dummy = new ListNode(0);
        ListNode tail = dummy;
        while (!heap.isEmpty()) {
            ListNode cur = heap.poll();
            tail.next = cur;
            tail = tail.next;
            if (cur.next != null) {
                heap.offer(cur.next);
            }
        }
        return dummy.next;
    }
}
```

#### 2. 两数相加

**题目描述**：两个链表逆序存储两个非负整数，求它们的和，结果也逆序存储。
**示例**：`342 + 465 = 807` -> `7->0->8`

**通俗理解**：模拟小学竖式加法：从低位到高位逐位相加，满十进一。链表长度不同时，短链表缺的位当作 0，最后别忘记最高位的进位。

- **记忆钩子**：dummy + carry，逐位加。
- **做法**：两个指针遍历两个链表，`sum = x + y + carry`；当前位 `sum % 10`，新进位 `sum / 10`。
- **易错**：链表长度不同时缺失位按 0 处理；最后 `carry=1` 还要补一个节点。
- **复杂度**：O(max(m,n))，O(1) 额外空间（不计结果）。

**完整代码**

```java
class Solution {
    public ListNode addTwoNumbers(ListNode l1, ListNode l2) {
        ListNode dummy = new ListNode(0);
        ListNode tail = dummy;
        int carry = 0;

        while (l1 != null || l2 != null || carry != 0) {
            int x = (l1 == null) ? 0 : l1.val;
            int y = (l2 == null) ? 0 : l2.val;
            int sum = x + y + carry;

            carry = sum / 10;
            tail.next = new ListNode(sum % 10);
            tail = tail.next;

            if (l1 != null) l1 = l1.next;
            if (l2 != null) l2 = l2.next;
        }
        return dummy.next;
    }
}
```

#### 19. 删除链表的倒数第 N 个节点

**题目描述**：删除链表倒数第 n 个节点，并返回头节点。
**示例**：`1->2->3->4->5, n=2` -> `1->2->3->5`

**通俗理解**：要删倒数第 n 个节点，先让快指针先走 n 步，制造一个长度差 n 的窗口。快指针到尾时，慢指针正好停在待删节点的前一个。

- **记忆钩子**：dummy + 快慢指针间隔 N。
- **做法**：快指针先走 N 步；快慢同时走，直到快指针到最后一个节点；删除慢指针的下一个节点。
- **易错**：必须用 dummy，因为可能删除头节点；`n` 等于链表长度时删除的是头节点。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public ListNode removeNthFromEnd(ListNode head, int n) {
        ListNode dummy = new ListNode(0);
        dummy.next = head;
        ListNode fast = dummy;
        ListNode slow = dummy;

        for (int i = 0; i < n; i++) {
            fast = fast.next;
        }

        while (fast.next != null) {
            fast = fast.next;
            slow = slow.next;
        }

        slow.next = slow.next.next;
        return dummy.next;
    }
}
```

#### 24. 两两交换链表中的节点

**题目描述**：两两交换链表中相邻的节点。
**示例**：`1->2->3->4` -> `2->1->4->3`

**通俗理解**：两两交换就是每次抓住相邻两个节点，把第二个放到第一个前面，再接回前后。dummy 和 prev 用来处理头节点和链接关系。

- **记忆钩子**：dummy + 三个指针成对翻转。
- **做法**：`pre` 指向待交换对的前一个节点；保存 `first`、`second`；执行 `pre -> second -> first -> next`。
- **易错**：交换后 `pre` 要移动到 `first`；最后不足两个节点时保持原样。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public ListNode swapPairs(ListNode head) {
        ListNode dummy = new ListNode(0);
        dummy.next = head;
        ListNode prev = dummy;

        while (prev.next != null && prev.next.next != null) {
            ListNode first = prev.next;
            ListNode second = first.next;

            first.next = second.next;
            second.next = first;
            prev.next = second;
            prev = first;
        }
        return dummy.next;
    }
}
```

#### 25. K 个一组翻转链表

**题目描述**：每 k 个节点为一组进行翻转，不足 k 个的尾部保持原样。
**示例**：`1->2->3->4->5, k=2` -> `2->1->4->3->5`

**通俗理解**：每 K 个节点是一组，先确认这一组够不够 K 个；够就整组反转，再把前一组尾、新组头、新组尾、下一组头接好。不够 K 个就停止。

- **记忆钩子**：先数够 K 个，翻转这一段，再接回。
- **做法**：从当前段起点向后数 K 个；不足 K 个直接结束；否则反转这 K 个节点，把前一段尾接到新头，当前段尾接到下一段。
- **易错**：dummy 必不可少；每段反转后要更新“上一段尾”和“本段尾”。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public ListNode reverseKGroup(ListNode head, int k) {
        ListNode dummy = new ListNode(0);
        dummy.next = head;
        ListNode groupPrev = dummy;

        while (true) {
            ListNode kth = groupPrev;
            for (int i = 0; i < k && kth != null; i++) {
                kth = kth.next;
            }
            if (kth == null) {
                break;
            }

            ListNode groupNext = kth.next;
            ListNode prev = groupNext;
            ListNode cur = groupPrev.next;
            while (cur != groupNext) {
                ListNode next = cur.next;
                cur.next = prev;
                prev = cur;
                cur = next;
            }

            ListNode newHead = prev;
            ListNode oldHead = groupPrev.next;
            groupPrev.next = newHead;
            groupPrev = oldHead;
        }
        return dummy.next;
    }
}
```

#### 138. 随机链表的复制

**题目描述**：复制一个带 next 和 random 指针的链表，random 可以指向任意节点或 null。
**示例**：节点值 `[[7,null],[13,0],[11,4],[10,2],[1,0]]` -> 返回结构完全相同的深拷贝

**通俗理解**：深拷贝要复制节点本身，还要复制 next 和 random 两条关系。先用哈希表建立旧节点到新节点的映射，第一遍造节点，第二遍连指针。

- **记忆钩子**：先复制人，再复制关系。
- **做法**：HashMap 保存 `原节点 -> 新节点`。第一遍创建所有新节点；第二遍连接新节点的 `next` 和 `random`。
- **易错**：`random` 可能为 `null`；不能直接复制指针，否则仍指向原链表。
- **复杂度**：O(n)，O(n)。

**完整代码**

```java
class Solution {
    public Node copyRandomList(Node head) {
        if (head == null) {
            return null;
        }

        Map<Node, Node> map = new HashMap<>();
        for (Node cur = head; cur != null; cur = cur.next) {
            map.put(cur, new Node(cur.val));
        }

        for (Node cur = head; cur != null; cur = cur.next) {
            Node copy = map.get(cur);
            copy.next = map.get(cur.next);
            copy.random = map.get(cur.random);
        }
        return map.get(head);
    }
}
```

#### 148. 排序链表

**题目描述**：把单链表按升序排序。
**示例**：`4->2->1->3` -> `1->2->3->4`

**通俗理解**：链表不能随机访问，适合归并排序。快慢指针找中点并断开，分别排序左右两半，再合并两个有序链表。

- **记忆钩子**：链表排序用归并，不用快排。
- **做法**：快慢指针找中点并断链；递归排序左右两半；合并两个有序链表。
- **易错**：找中点后要断开 `slow` 前一个节点的 `next`；空链表和单节点直接返回。
- **复杂度**：O(n log n)，O(log n) 递归栈。

**完整代码**

```java
class Solution {
    public ListNode sortList(ListNode head) {
        if (head == null || head.next == null) {
            return head;
        }

        ListNode slow = head;
        ListNode fast = head.next;
        while (fast != null && fast.next != null) {
            slow = slow.next;
            fast = fast.next.next;
        }

        ListNode mid = slow.next;
        slow.next = null;

        ListNode left = sortList(head);
        ListNode right = sortList(mid);
        return merge(left, right);
    }

    private ListNode merge(ListNode left, ListNode right) {
        ListNode dummy = new ListNode(0);
        ListNode tail = dummy;
        while (left != null && right != null) {
            if (left.val <= right.val) {
                tail.next = left;
                left = left.next;
            } else {
                tail.next = right;
                right = right.next;
            }
            tail = tail.next;
        }
        tail.next = (left != null) ? left : right;
        return dummy.next;
    }
}
```

### 2.5 栈、队列与单调栈（7 题）

#### 20. 有效的括号

**题目描述**：判断只包含括号的字符串是否有效：左括号必须正确闭合。
**示例**：`s="()[]{}"` -> `true`

**通俗理解**：括号必须就近匹配。遇到左括号时，把对应的右括号压栈；遇到右括号就检查它是不是栈顶期待的那个。最后栈空才算全部匹配。

- **记忆钩子**：看到左括号，就把对应的右括号压栈。
- **做法**：左括号压入匹配的右括号；右括号必须与栈顶相等；最后栈必须为空。
- **易错**：栈空时遇到右括号直接返回 false；遍历结束栈不为空也返回 false。
- **复杂度**：O(n)，O(n)。
- **代码点评**：正确，写法简洁。

**完整代码**

```java
class Solution {
    public boolean isValid(String s) {
        Deque<Character> stack = new ArrayDeque<>();
        for (char c : s.toCharArray()) {
            if (c == '(') {
                stack.push(')');
            } else if (c == '[') {
                stack.push(']');
            } else if (c == '{') {
                stack.push('}');
            } else {
                if (stack.isEmpty() || stack.pop() != c) {
                    return false;
                }
            }
        }
        return stack.isEmpty();
    }
}
```

#### 32. 最长有效括号

**题目描述**：求只包含左右括号的字符串中最长有效括号子串的长度。
**示例**：`s=")()())"` -> `4`

**通俗理解**：把每个括号的位置放进栈里，并额外放一个 -1 作为边界。遇到右括号就弹出；如果栈空说明这个右括号没匹配，把它当新边界；否则当前位置减去栈顶就是有效长度。

- **记忆钩子**：栈底放一个哨兵 `-1`。
- **做法**：遇 `(` 压入下标；遇 `)` 先弹出；若栈空，把当前下标压入作为新边界；否则用 `i - stack.peek()` 更新答案。
- **易错**：栈底哨兵代表“最后一个未匹配位置”；弹出后栈空说明当前右括号没有匹配。
- **复杂度**：O(n)，O(n)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int longestValidParentheses(String s) {
        Deque<Integer> stack = new ArrayDeque<>();
        stack.push(-1);
        int answer = 0;

        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) == '(') {
                stack.push(i);
            } else {
                stack.pop();
                if (stack.isEmpty()) {
                    stack.push(i);
                } else {
                    answer = Math.max(answer, i - stack.peek());
                }
            }
        }
        return answer;
    }
}
```

#### 394. 字符串解码

**题目描述**：解码形如 `k[encoded_string]` 的字符串，方括号可以嵌套。
**示例**：`s="3[a2[c]]"` -> `"accaccacc"`

**通俗理解**：遇到左方括号说明要进入一层新的重复，需要保存重复次数和进入前的字符串；遇到右方括号就弹出这两样，把当前内容重复若干次接回前缀。

- **记忆钩子**：遇到 `[` 保存现场，遇到 `]` 恢复并展开。
- **做法**：两个栈，一个存重复次数，一个存进入括号前的字符串前缀；维护当前数字 `num` 和当前字符串 `cur`。
- **易错**：数字可能是多位；字母、数字、括号是三类独立判断；嵌套时恢复前缀。
- **复杂度**：O(n)，O(n)。
- **代码点评**：正确。面试时把字符串拼接改成 `StringBuilder`。

**完整代码**

```java
class Solution {
    public String decodeString(String s) {
        Deque<Integer> numbers = new ArrayDeque<>();
        Deque<StringBuilder> prefixes = new ArrayDeque<>();
        StringBuilder current = new StringBuilder();
        int number = 0;

        for (char c : s.toCharArray()) {
            if (Character.isDigit(c)) {
                number = number * 10 + (c - '0');
            } else if (c == '[') {
                numbers.push(number);
                prefixes.push(current);
                number = 0;
                current = new StringBuilder();
            } else if (c == ']') {
                int repeat = numbers.pop();
                StringBuilder prefix = prefixes.pop();
                for (int i = 0; i < repeat; i++) {
                    prefix.append(current);
                }
                current = prefix;
            } else {
                current.append(c);
            }
        }
        return current.toString();
    }
}
```

#### 155. 最小栈

**题目描述**：设计一个栈，支持 push、pop、top 和 O(1) 查询最小值。
**示例**：`push(-2), push(0), push(-3), getMin()` -> `-3`

**通俗理解**：普通栈只能知道最新元素，最小栈还要随时知道当前最小值。可以让每个元素入栈时顺便记录到它为止的最小值，出栈后上一层的记录就是新的最小值。

- **记忆钩子**：每个元素都带一个“到此处为止的最小值”。
- **做法**：双栈：数据栈 + 最小值栈；或一个栈存 `(value, currentMin)`。入栈时更新当前最小值，出栈时两个栈同步弹出。
- **易错**：`getMin` 必须是 O(1)，不能每次扫描栈。
- **复杂度**：所有操作 O(1)，O(n)。

**完整代码**

```java
class MinStack {
    private final Deque<int[]> stack = new ArrayDeque<>();

    public MinStack() {
    }

    public void push(int val) {
        int min = stack.isEmpty() ? val : Math.min(val, stack.peek()[1]);
        stack.push(new int[]{val, min});
    }

    public void pop() {
        stack.pop();
    }

    public int top() {
        return stack.peek()[0];
    }

    public int getMin() {
        return stack.peek()[1];
    }
}
```

#### 239. 滑动窗口最大值

**题目描述**：返回每个长度为 k 的滑动窗口中的最大值。
**示例**：`[1,3,-1,-3,5,3,6,7], k=3` -> `[3,3,5,5,6,7]`

**通俗理解**：窗口里的最大值不需要每次重新找。维护一个递减队列：新元素会把队尾比它小的元素淘汰，队头始终是当前窗口最大值；队头过期就弹出。

- **记忆钩子**：单调递减队列，队头永远是当前窗口最大值。
- **做法**：队列存下标；新元素入队前，从队尾删除所有不大于它的元素；队头下标过期就弹出；窗口形成后记录队头。
- **易错**：必须存下标才能判断过期；比较用 `<=` 或 `<` 都可以，但逻辑要一致。
- **复杂度**：O(n)，O(k)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int[] maxSlidingWindow(int[] nums, int k) {
        Deque<Integer> deque = new ArrayDeque<>();
        int[] answer = new int[nums.length - k + 1];
        int index = 0;

        for (int i = 0; i < nums.length; i++) {
            while (!deque.isEmpty() && nums[deque.peekLast()] <= nums[i]) {
                deque.pollLast();
            }
            deque.offerLast(i);

            if (deque.peekFirst() <= i - k) {
                deque.pollFirst();
            }

            if (i >= k - 1) {
                answer[index++] = nums[deque.peekFirst()];
            }
        }
        return answer;
    }
}
```

#### 739. 每日温度

**题目描述**：每天的温度，返回每天还要等几天才会更暖；之后没有更暖则为 0。
**示例**：`[73,74,75,71,69,72,76,73]` -> `[1,1,4,2,1,1,0,0]`

**通俗理解**：每天的温度都在等未来第一个更暖的日子。把还没等到答案的下标放进单调栈，遇到更高温度时，这些下标就同时找到了答案。

- **记忆钩子**：栈里存“还没等到更暖天气”的日子。
- **做法**：单调递减栈存下标；当前温度大于栈顶温度时，栈顶元素找到答案，弹出并记录下标差。
- **易错**：栈存的是下标，不是温度；剩下的元素答案默认为 0。
- **复杂度**：O(n)，O(n)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int[] dailyTemperatures(int[] temperatures) {
        Deque<Integer> stack = new ArrayDeque<>();
        int[] answer = new int[temperatures.length];

        for (int i = 0; i < temperatures.length; i++) {
            while (!stack.isEmpty() && temperatures[i] > temperatures[stack.peek()]) {
                int j = stack.pop();
                answer[j] = i - j;
            }
            stack.push(i);
        }
        return answer;
    }
}
```

#### 84. 柱状图中最大的矩形

**题目描述**：柱状图中每根柱子宽度为 1，求能勾勒出的最大矩形面积。
**示例**：`[2,1,5,6,2,3]` -> `10`

**通俗理解**：把每根柱子当作矩形高度，向左右扩展直到遇到更矮的柱子。递增栈保存还没确定右边界的柱子；遇到更矮的柱子时，栈顶的右边界就确定了，可以结算面积。

- **记忆钩子**：递增栈，遇到矮柱子就结算。
- **做法**：在高度数组两端各加一个 0 哨兵；维护递增栈。当前高度小于栈顶高度时，弹出栈顶作为矩形高度，宽度为 `i - stack.peek() - 1`。
- **易错**：宽度不是 `i - j`，要排除左右边界；哨兵保证所有柱子最终都能结算。
- **复杂度**：O(n)，O(n)。

**完整代码**

```java
class Solution {
    public int largestRectangleArea(int[] heights) {
        int n = heights.length;
        int[] a = new int[n + 2];
        System.arraycopy(heights, 0, a, 1, n);

        Deque<Integer> stack = new ArrayDeque<>();
        int answer = 0;

        for (int i = 0; i < a.length; i++) {
            while (!stack.isEmpty() && a[stack.peek()] > a[i]) {
                int height = a[stack.pop()];
                int width = i - stack.peek() - 1;
                answer = Math.max(answer, height * width);
            }
            stack.push(i);
        }
        return answer;
    }
}
```

### 2.6 二分查找（7 题）

#### 4. 寻找两个正序数组的中位数

**题目描述**：求两个正序数组的中位数。
**示例**：`nums1=[1,3], nums2=[2]` -> `2.0`

**通俗理解**：把两个数组各切一刀，分成左右两半。中位数只关心左半部分的最大值和右半部分的最小值。因为总长度固定，切完一个数组，另一个数组的切点也就确定了。

- **记忆钩子**：切较短的数组，找一条分割线。
- **做法**：在较短数组上二分分割点 `i`，另一个数组分割点由总长度推出。保证左半最大值 ≤ 右半最小值。
- **易错**：分割线可能在数组边界，需用 `-∞ / +∞` 处理；总长度奇偶决定中位数取左最大还是左右平均。
- **复杂度**：O(log min(m,n))，O(1)。

**完整代码**

```java
class Solution {
    public double findMedianSortedArrays(int[] nums1, int[] nums2) {
        if (nums1.length > nums2.length) {
            return findMedianSortedArrays(nums2, nums1);
        }

        int m = nums1.length;
        int n = nums2.length;
        int half = (m + n + 1) / 2;
        int left = 0;
        int right = m;

        while (left <= right) {
            int i = (left + right) / 2;
            int j = half - i;

            int aLeft = (i == 0) ? Integer.MIN_VALUE : nums1[i - 1];
            int aRight = (i == m) ? Integer.MAX_VALUE : nums1[i];
            int bLeft = (j == 0) ? Integer.MIN_VALUE : nums2[j - 1];
            int bRight = (j == n) ? Integer.MAX_VALUE : nums2[j];

            if (aLeft <= bRight && bLeft <= aRight) {
                if ((m + n) % 2 == 1) {
                    return Math.max(aLeft, bLeft);
                }
                return (Math.max(aLeft, bLeft) + Math.min(aRight, bRight)) / 2.0;
            } else if (aLeft > bRight) {
                right = i - 1;
            } else {
                left = i + 1;
            }
        }
        throw new IllegalArgumentException("Invalid input");
    }
}
```

#### 33. 搜索旋转排序数组

**题目描述**：在旋转过的升序数组中搜索目标值，返回下标。
**示例**：`[4,5,6,7,0,1,2], target=0` -> `4`

**通俗理解**：旋转数组虽然整体无序，但任意一刀切下去，至少有一半是有序的。先判断哪半有序，再看 target 是否在有序那半，就能每次排除一半。

- **记忆钩子**：先判断哪一半有序，再看目标是否在有序半边。
- **做法**：`nums[l] <= nums[mid]` 时左半有序；否则右半有序。判断 target 是否落在有序区间内，决定移动哪边。
- **易错**：判断“有序”与“目标是否在区间内”都要用闭区间比较；重复元素版本另论。
- **复杂度**：O(log n)，O(1)。

**完整代码**

```java
class Solution {
    public int search(int[] nums, int target) {
        int left = 0;
        int right = nums.length - 1;

        while (left <= right) {
            int mid = left + (right - left) / 2;
            if (nums[mid] == target) {
                return mid;
            }

            if (nums[left] <= nums[mid]) {
                if (target >= nums[left] && target < nums[mid]) {
                    right = mid - 1;
                } else {
                    left = mid + 1;
                }
            } else {
                if (target > nums[mid] && target <= nums[right]) {
                    left = mid + 1;
                } else {
                    right = mid - 1;
                }
            }
        }
        return -1;
    }
}
```

#### 34. 在排序数组中查找元素的第一个和最后一个位置

**题目描述**：在有序数组中找出目标值第一次和最后一次出现的位置。
**示例**：`[5,7,7,8,8,10], target=8` -> `[3,4]`

**通俗理解**：要找一段 target 的左右边界，可以找两个分界：第一个大于等于 target 的位置，和第一个大于 target 的位置。后者减一就是最后一个 target。

- **记忆钩子**：两次二分：第一个 `>= target`，第一个 `> target`。
- **做法**：`lowerBound(target)` 得到左边界；若越界或不等于 target 返回 `[-1,-1]`；`lowerBound(target+1)-1` 得到右边界。
- **易错**：右边界是“第一个大于 target 的位置减一”；空数组要特殊处理。
- **复杂度**：O(log n)，O(1)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int[] searchRange(int[] nums, int target) {
        int left = lowerBound(nums, target);
        if (left == nums.length || nums[left] != target) {
            return new int[]{-1, -1};
        }
        int right = lowerBound(nums, target + 1) - 1;
        return new int[]{left, right};
    }

    private int lowerBound(int[] nums, int target) {
        int left = -1;
        int right = nums.length;
        while (left + 1 < right) {
            int mid = (left + right) >>> 1;
            if (nums[mid] < target) {
                left = mid;
            } else {
                right = mid;
            }
        }
        return right;
    }
}
```

#### 35. 搜索插入位置

**题目描述**：在有序数组中搜索目标值；不存在时返回它应插入的位置。
**示例**：`[1,3,5,6], target=5` -> `2`

**通俗理解**：插入位置就是第一个大于等于 target 的位置。即使 target 不存在，二分也能找到它应该插入的槽位。

- **记忆钩子**：本质是求第一个 `>= target` 的位置。
- **做法**：直接使用 `lowerBound`。
- **易错**：target 大于所有元素时返回 `n`。
- **复杂度**：O(log n)，O(1)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int searchInsert(int[] nums, int target) {
        int left = -1;
        int right = nums.length;
        while (left + 1 < right) {
            int mid = (left + right) >>> 1;
            if (nums[mid] < target) {
                left = mid;
            } else {
                right = mid;
            }
        }
        return right;
    }
}
```

#### 74. 搜索二维矩阵

**题目描述**：矩阵每行升序且下一行首元素大于上一行末尾，判断目标值是否存在。
**示例**：`[[1,3,5,7],[10,11,16,20],[23,30,34,60]], target=3` -> `true`

**通俗理解**：二维矩阵按行展开后是一个整体有序的一维数组，所以不需要先找行再找列，直接把 mid 映射成行列坐标做二分即可。

- **记忆钩子**：矩阵拉直就是一维有序数组。
- **做法**：把 `mid` 映射为 `matrix[mid / cols][mid % cols]`，做普通二分。
- **易错**：不要先找行再找列，容易多写一次二分；直接一维映射最简单。
- **复杂度**：O(log(mn))，O(1)。

**完整代码**

```java
class Solution {
    public boolean searchMatrix(int[][] matrix, int target) {
        int rows = matrix.length;
        int cols = matrix[0].length;
        int left = 0;
        int right = rows * cols - 1;

        while (left <= right) {
            int mid = left + (right - left) / 2;
            int value = matrix[mid / cols][mid % cols];
            if (value == target) {
                return true;
            } else if (value < target) {
                left = mid + 1;
            } else {
                right = mid - 1;
            }
        }
        return false;
    }
}
```

#### 153. 寻找旋转排序数组中的最小值

**题目描述**：在无重复元素的旋转升序数组中找最小值。
**示例**：`[3,4,5,1,2]` -> `1`

**通俗理解**：旋转后的最小值在断崖的右侧。把中间值和右端点比较：如果中间更大，说明断崖在右半；否则最小值在左半或就是中间。

- **记忆钩子**：和右端点比较，判断最小值在哪边。
- **做法**：`nums[mid] > nums[right]` 时，最小值在右半，`left=mid+1`；否则最小值在左半或就是 mid，`right=mid`。
- **易错**：循环条件是 `left < right`，最后返回 `nums[left]`；不要和 33 的写法混淆。
- **复杂度**：O(log n)，O(1)。

**完整代码**

```java
class Solution {
    public int findMin(int[] nums) {
        int left = 0;
        int right = nums.length - 1;

        while (left < right) {
            int mid = left + (right - left) / 2;
            if (nums[mid] > nums[right]) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        return nums[left];
    }
}
```

#### 240. 搜索二维矩阵 II

**题目描述**：矩阵每行、每列都升序，判断目标值是否存在。
**示例**：`[[1,4,7,11],[2,5,8,12],[3,6,9,16],[10,13,14,17]], target=5` -> `true`

**通俗理解**：从右上角看，它是当前行的最大值、当前列的最小值。比目标大就排除这一列，往左走；比目标小就排除这一行，往下走。

- **记忆钩子**：从右上角出发，大则左移，小则下移。
- **做法**：初始 `row=0`，`col=cols-1`；比较当前值与 target，逐步缩小范围。
- **易错**：不要用 74 的一维二分，240 的行列只保证分别递增，不保证整体拉直有序。
- **复杂度**：O(m+n)，O(1)。

**完整代码**

```java
class Solution {
    public boolean searchMatrix(int[][] matrix, int target) {
        int row = 0;
        int col = matrix[0].length - 1;

        while (row < matrix.length && col >= 0) {
            int value = matrix[row][col];
            if (value == target) {
                return true;
            } else if (value > target) {
                col--;
            } else {
                row++;
            }
        }
        return false;
    }
}
```

### 2.7 二叉树（15 题）

#### 94. 二叉树的中序遍历

**题目描述**：返回二叉树的中序遍历结果。
**示例**：`[1,null,2,3]` -> `[1,3,2]`

**通俗理解**：中序遍历就是左子树、根、右子树。递归天然适合这个顺序；迭代时用栈模拟递归，先把左链压到底，再弹出访问，最后转向右子树。

- **记忆钩子**：左 -> 根 -> 右。
- **做法**：递归最简单；迭代可用颜色标记法：白色节点拆成“右、自己、左”入栈，灰色节点输出。
- **易错**：入栈顺序与访问顺序相反；`null` 节点不要入栈。
- **复杂度**：O(n)，O(n)。
- **代码点评**：颜色标记法正确，但 `HashSet` 可以换成状态字段或双栈降低常数。

**完整代码**

```java
class Solution {
    public List<Integer> inorderTraversal(TreeNode root) {
        List<Integer> answer = new ArrayList<>();
        inorder(root, answer);
        return answer;
    }

    private void inorder(TreeNode node, List<Integer> answer) {
        if (node == null) {
            return;
        }
        inorder(node.left, answer);
        answer.add(node.val);
        inorder(node.right, answer);
    }
}
```

#### 104. 二叉树的最大深度

**题目描述**：求二叉树的最大深度，根节点深度为 1。
**示例**：`[3,9,20,null,null,15,7]` -> `3`

**通俗理解**：树的最大深度等于左右子树中更深的那棵再加一层：根节点自己算一层，空树深度为 0。

- **记忆钩子**：左右子树最大深度加一。
- **做法**：递归 `1 + max(dfs(left), dfs(right))`。
- **易错**：空节点返回 0；不要忘记加一。
- **复杂度**：O(n)，O(h)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int maxDepth(TreeNode root) {
        if (root == null) {
            return 0;
        }
        return 1 + Math.max(maxDepth(root.left), maxDepth(root.right));
    }
}
```

#### 543. 二叉树的直径

**题目描述**：求二叉树的直径，即任意两个节点之间最长路径的边数。
**示例**：`[1,2,3,4,5]` -> `3`，路径如 `4-2-1-3`

**通俗理解**：直径不一定经过根，而是某个节点左边深度加右边深度。递归求深度时，在每个节点都尝试把它当作转弯点，更新全局最大值。

- **记忆钩子**：直径是某个节点左右深度之和的最大值。
- **做法**：递归计算深度；在每个节点处用 `left + right` 更新全局答案；返回 `max(left,right)+1`。
- **易错**：全局答案不是返回值；直径不一定经过根节点。
- **复杂度**：O(n)，O(h)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    private int answer = 0;

    public int diameterOfBinaryTree(TreeNode root) {
        depth(root);
        return answer;
    }

    private int depth(TreeNode node) {
        if (node == null) {
            return 0;
        }
        int left = depth(node.left);
        int right = depth(node.right);
        answer = Math.max(answer, left + right);
        return Math.max(left, right) + 1;
    }
}
```

#### 226. 翻转二叉树

**题目描述**：翻转二叉树，交换每个节点的左右子树。
**示例**：`[4,2,7,1,3,6,9]` -> `[4,7,2,9,6,3,1]`

**通俗理解**：翻转二叉树就是每个节点都交换左右孩子，然后对左右子树继续做同样的事，直到空节点。

- **记忆钩子**：交换左右孩子，再递归两边。
- **做法**：`tmp=root.left; root.left=root.right; root.right=tmp;` 然后递归。
- **易错**：先递归后交换也可以，但不要漏掉一边。
- **复杂度**：O(n)，O(h)。

**完整代码**

```java
class Solution {
    public TreeNode invertTree(TreeNode root) {
        if (root == null) {
            return null;
        }

        TreeNode temp = root.left;
        root.left = root.right;
        root.right = temp;

        invertTree(root.left);
        invertTree(root.right);
        return root;
    }
}
```

#### 101. 对称二叉树

**题目描述**：判断二叉树是否轴对称。
**示例**：`[1,2,2,3,4,4,3]` -> `true`

**通俗理解**：对称不是左右两棵子树完全相同，而是像照镜子：左的左对右的右，左的右对右的左，所有镜像位置都相等。

- **记忆钩子**：镜像比较，不是比较左右子树是否相同。
- **做法**：递归 `isMirror(left,right)`：都空为 true；一个空为 false；值相等且 `left.left` 对 `right.right`、`left.right` 对 `right.left`。
- **易错**：比较对象是交叉的，不是同一侧。
- **复杂度**：O(n)，O(h)。

**完整代码**

```java
class Solution {
    public boolean isSymmetric(TreeNode root) {
        if (root == null) {
            return true;
        }
        return mirror(root.left, root.right);
    }

    private boolean mirror(TreeNode left, TreeNode right) {
        if (left == null && right == null) {
            return true;
        }
        if (left == null || right == null) {
            return false;
        }
        return left.val == right.val
                && mirror(left.left, right.right)
                && mirror(left.right, right.left);
    }
}
```

#### 102. 二叉树的层序遍历

**题目描述**：按层返回二叉树的节点值。
**示例**：`[3,9,20,null,null,15,7]` -> `[[3],[9,20],[15,7]]`

**通俗理解**：层序遍历是一层一层访问。队列先进先出，每轮先记录当前队列大小，只处理这一层的节点，把下一层孩子放到队尾。

- **记忆钩子**：队列 + 每层 size。
- **做法**：根入队；每轮先记录 `size`，处理这一层的所有节点，把非空孩子入队。
- **易错**：不要在循环中直接用 `queue.size()` 当结束条件，否则会混入下一层。
- **复杂度**：O(n)，O(n)。

**完整代码**

```java
class Solution {
    public List<List<Integer>> levelOrder(TreeNode root) {
        List<List<Integer>> answer = new ArrayList<>();
        if (root == null) {
            return answer;
        }

        Queue<TreeNode> queue = new ArrayDeque<>();
        queue.offer(root);

        while (!queue.isEmpty()) {
            int size = queue.size();
            List<Integer> level = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                TreeNode node = queue.poll();
                level.add(node.val);
                if (node.left != null) queue.offer(node.left);
                if (node.right != null) queue.offer(node.right);
            }
            answer.add(level);
        }
        return answer;
    }
}
```

#### 108. 将有序数组转换为二叉搜索树

**题目描述**：把升序数组转换成一棵高度平衡的二叉搜索树。
**示例**：`[-10,-3,0,5,9]` -> `[0,-3,9,-10,null,5]`（答案不唯一）

**通俗理解**：有序数组的中点做根，左右两半分别做左右子树，就能保证高度平衡，同时满足二叉搜索树左小右大的关系。

- **记忆钩子**：中点当根，左右递归。
- **做法**：取 `mid=(l+r)>>>1` 建根；递归 `[l,mid-1]` 和 `[mid+1,r]`。
- **易错**：区间为空时返回 null；选择左中点或右中点都可以，只要平衡。
- **复杂度**：O(n)，O(log n)。

**完整代码**

```java
class Solution {
    public TreeNode sortedArrayToBST(int[] nums) {
        return build(nums, 0, nums.length - 1);
    }

    private TreeNode build(int[] nums, int left, int right) {
        if (left > right) {
            return null;
        }
        int mid = left + (right - left) / 2;
        TreeNode root = new TreeNode(nums[mid]);
        root.left = build(nums, left, mid - 1);
        root.right = build(nums, mid + 1, right);
        return root;
    }
}
```

#### 98. 验证二叉搜索树

**题目描述**：判断一棵树是否是有效的二叉搜索树。
**示例**：`[5,1,4,null,null,3,6]` -> `false`，因为节点 3 在 4 的左子树却小于 5

**通俗理解**：二叉搜索树要求每个节点都落在允许的上下界之间，不只是比父节点大或小。递归时把父节点的限制传给子树：左子树收紧上界，右子树收紧下界。

- **记忆钩子**：中序遍历必须严格递增。
- **做法**：中序遍历记录前一个值，若当前值小于等于前一个值则失败；或递归带上下界。
- **易错**：不能只比较父子节点；需要保证整棵左子树都小于根、整棵右子树都大于根。
- **复杂度**：O(n)，O(h)。

**完整代码**

```java
class Solution {
    public boolean isValidBST(TreeNode root) {
        return validate(root, Long.MIN_VALUE, Long.MAX_VALUE);
    }

    private boolean validate(TreeNode node, long lower, long upper) {
        if (node == null) {
            return true;
        }
        if (node.val <= lower || node.val >= upper) {
            return false;
        }
        return validate(node.left, lower, node.val)
                && validate(node.right, node.val, upper);
    }
}
```

#### 230. 二叉搜索树中第 K 小的元素

**题目描述**：求二叉搜索树中第 k 小的元素。
**示例**：`[3,1,4,null,2], k=1` -> `1`

**通俗理解**：二叉搜索树的中序遍历是升序，所以第 K 小就是中序遍历访问到的第 K 个节点。用栈迭代可以找到后立刻停止。

- **记忆钩子**：中序序列就是升序序列。
- **做法**：中序遍历计数，数到第 K 个返回。
- **易错**：可以提前终止递归；K 从 1 开始。
- **复杂度**：O(h+k)，最坏 O(n)。

**完整代码**

```java
class Solution {
    public int kthSmallest(TreeNode root, int k) {
        Deque<TreeNode> stack = new ArrayDeque<>();
        TreeNode cur = root;

        while (true) {
            while (cur != null) {
                stack.push(cur);
                cur = cur.left;
            }
            cur = stack.pop();
            if (--k == 0) {
                return cur.val;
            }
            cur = cur.right;
        }
    }
}
```

#### 199. 二叉树的右视图

**题目描述**：返回二叉树从右侧能看到的节点值。
**示例**：`[1,2,3,null,5,null,4]` -> `[1,3,4]`

**通俗理解**：右视图就是每层最右边那个节点。层序遍历每层最后一个节点加入答案即可，不是一直走右孩子。

- **记忆钩子**：层序遍历，每层最后一个节点。
- **做法**：BFS 按层处理，记录每层最后一个节点的值。
- **易错**：不是一直走右孩子；右子树可能为空。
- **复杂度**：O(n)，O(n)。

**完整代码**

```java
class Solution {
    public List<Integer> rightSideView(TreeNode root) {
        List<Integer> answer = new ArrayList<>();
        if (root == null) {
            return answer;
        }

        Queue<TreeNode> queue = new ArrayDeque<>();
        queue.offer(root);

        while (!queue.isEmpty()) {
            int size = queue.size();
            for (int i = 0; i < size; i++) {
                TreeNode node = queue.poll();
                if (i == size - 1) {
                    answer.add(node.val);
                }
                if (node.left != null) queue.offer(node.left);
                if (node.right != null) queue.offer(node.right);
            }
        }
        return answer;
    }
}
```

#### 114. 二叉树展开为链表

**题目描述**：把二叉树原地展开成只有右指针的单链表，顺序为先序遍历。
**示例**：`[1,2,5,3,4,null,6]` -> `1->2->3->4->5->6`

**通俗理解**：展开后的链表是先序顺序。可以递归先把左右子树拉平，再把左子树移到右边，原右子树接到左子树末尾。

- **记忆钩子**：按先序拉平，用 `prev.right` 串联。
- **做法**：递归或迭代先序遍历；保存右孩子，把左孩子接到右边，原右孩子接到当前链表尾部。
- **易错**：必须先把左子树清空；不要丢失原右子树。
- **复杂度**：O(n)，O(h)。

**完整代码**

```java
class Solution {
    public void flatten(TreeNode root) {
        if (root == null) {
            return;
        }

        flatten(root.left);
        flatten(root.right);

        TreeNode left = root.left;
        TreeNode right = root.right;

        root.left = null;
        root.right = left;

        TreeNode tail = root;
        while (tail.right != null) {
            tail = tail.right;
        }
        tail.right = right;
    }
}
```

#### 105. 从前序与中序遍历序列构造二叉树

**题目描述**：根据前序遍历和中序遍历构造原二叉树。
**示例**：`preorder=[3,9,20,15,7], inorder=[9,3,15,20,7]` -> 重建出原树

**通俗理解**：前序的第一个元素一定是根。到中序里找到这个根，左边就是左子树，右边就是右子树。用哈希表存中序下标，避免每次查找。

- **记忆钩子**：前序第一个是根，中序定位左右区间。
- **做法**：用 HashMap 保存中序“值 -> 下标”；递归参数为前序区间和中序区间。
- **易错**：左右子树长度要一致；递归边界是 `preL > preR`。
- **复杂度**：O(n)，O(n)。

**完整代码**

```java
class Solution {
    private int[] preorder;
    private Map<Integer, Integer> index = new HashMap<>();

    public TreeNode buildTree(int[] preorder, int[] inorder) {
        this.preorder = preorder;
        for (int i = 0; i < inorder.length; i++) {
            index.put(inorder[i], i);
        }
        return build(0, preorder.length - 1, 0, inorder.length - 1);
    }

    private TreeNode build(int preLeft, int preRight, int inLeft, int inRight) {
        if (preLeft > preRight) {
            return null;
        }

        int rootValue = preorder[preLeft];
        int rootIndex = index.get(rootValue);
        int leftSize = rootIndex - inLeft;

        TreeNode root = new TreeNode(rootValue);
        root.left = build(preLeft + 1, preLeft + leftSize, inLeft, rootIndex - 1);
        root.right = build(preLeft + leftSize + 1, preRight, rootIndex + 1, inRight);
        return root;
    }
}
```

#### 437. 路径总和 III

**题目描述**：统计二叉树中路径和等于目标值的路径数量，路径必须向下。
**示例**：`[10,5,-3,3,2,null,11,3,-2,null,1], targetSum=8` -> `3`

**通俗理解**：树上的路径和可以转成前缀和之差。DFS 走到当前节点时，看以前有多少个前缀和等于“当前和减 target”，那些起点到当前节点就构成合法路径。

- **记忆钩子**：树上路径和，等价于前缀和之差。
- **做法**：DFS 维护当前路径前缀和；用哈希表记录前缀和出现次数；答案增加 `count[curSum-target]`。
- **易错**：进入节点时加入前缀和，离开节点时必须撤销；初始化 `count[0]=1`。
- **复杂度**：O(n)，O(n)。

**完整代码**

```java
class Solution {
    public int pathSum(TreeNode root, int targetSum) {
        Map<Long, Integer> prefix = new HashMap<>();
        prefix.put(0L, 1);
        return dfs(root, 0L, targetSum, prefix);
    }

    private int dfs(TreeNode node, long current, int target,
                    Map<Long, Integer> prefix) {
        if (node == null) {
            return 0;
        }

        current += node.val;
        int answer = prefix.getOrDefault(current - target, 0);

        prefix.merge(current, 1, Integer::sum);
        answer += dfs(node.left, current, target, prefix);
        answer += dfs(node.right, current, target, prefix);
        prefix.merge(current, -1, Integer::sum);

        return answer;
    }
}
```

#### 236. 二叉树的最近公共祖先

**题目描述**：求二叉树中两个节点的最近公共祖先。
**示例**：`[3,5,1,6,2,0,8,null,null,7,4], p=5, q=1` -> `3`

**通俗理解**：最近公共祖先就是 p 和 q 分开的地方。递归左右子树：两边都找到，当前节点就是分叉点；只有一边找到，就继续返回那一边的结果。

- **记忆钩子**：左右都找到，当前节点就是答案。
- **做法**：递归左右子树；若当前节点是 p 或 q 直接返回；左右都非空返回当前节点；否则返回非空的一边。
- **易错**：题目保证节点存在；返回值可能是 p 或 q 本身。
- **复杂度**：O(n)，O(h)。

**完整代码**

```java
class Solution {
    public TreeNode lowestCommonAncestor(TreeNode root, TreeNode p, TreeNode q) {
        if (root == null || root == p || root == q) {
            return root;
        }

        TreeNode left = lowestCommonAncestor(root.left, p, q);
        TreeNode right = lowestCommonAncestor(root.right, p, q);

        if (left != null && right != null) {
            return root;
        }
        return left != null ? left : right;
    }
}
```

#### 124. 二叉树中的最大路径和

**题目描述**：求二叉树中任意路径的最大路径和，路径至少包含一个节点。
**示例**：`[1,2,3]` -> `6`，路径 `2-1-3`

**通俗理解**：路径可以从任意节点开始、任意节点结束。递归时每个节点只能向父节点贡献一条边，所以在节点内部可以合并左右两条路径，但返回给父节点时只能选较大的一边。

- **记忆钩子**：递归返回单边最大贡献，全局答案取左右合并。
- **做法**：`gain=node.val+max(0,leftGain,rightGain)`；全局 `answer=max(answer,node.val+max(0,left)+max(0,right))`。
- **易错**：负贡献要舍弃，用 `max(0,gain)`；路径不能分叉后再次分叉，所以返回值只能选一边。
- **复杂度**：O(n)，O(h)。

**完整代码**

```java
class Solution {
    private int answer = Integer.MIN_VALUE;

    public int maxPathSum(TreeNode root) {
        gain(root);
        return answer;
    }

    private int gain(TreeNode node) {
        if (node == null) {
            return 0;
        }

        int left = Math.max(0, gain(node.left));
        int right = Math.max(0, gain(node.right));

        answer = Math.max(answer, node.val + left + right);
        return node.val + Math.max(left, right);
    }
}
```

### 2.8 回溯、DFS 与 BFS（11 题）

#### 17. 电话号码的字母组合

**题目描述**：根据数字字符串，返回电话号码按键能表示的所有字母组合。
**示例**：`digits="23"` -> `["ad","ae","af","bd","be","bf","cd","ce","cf"]`

**通俗理解**：电话号码每个数字对应几个字母，组合就是每层选一个数字，再枚举这个数字的所有字母。DFS 的层数等于数字个数。

- **记忆钩子**：每层处理一个数字，枚举它对应的字母。
- **做法**：建立数字到字母的映射；DFS 参数是数字下标 `index`；每层选择一个字母加入路径。
- **易错**：数字 7、9 对应四个字母；空字符串返回空列表。
- **复杂度**：O(4^n × n)，n 为数字个数。

**完整代码**

```java
class Solution {
    private final String[] mapping = {
            "", "", "abc", "def", "ghi", "jkl", "mno", "pqrs", "tuv", "wxyz"
    };

    public List<String> letterCombinations(String digits) {
        List<String> answer = new ArrayList<>();
        if (digits == null || digits.length() == 0) {
            return answer;
        }
        dfs(0, digits, new StringBuilder(), answer);
        return answer;
    }

    private void dfs(int index, String digits, StringBuilder path,
                     List<String> answer) {
        if (index == digits.length()) {
            answer.add(path.toString());
            return;
        }

        String letters = mapping[digits.charAt(index) - '0'];
        for (int i = 0; i < letters.length(); i++) {
            path.append(letters.charAt(i));
            dfs(index + 1, digits, path, answer);
            path.deleteCharAt(path.length() - 1);
        }
    }
}
```

#### 22. 括号生成

**题目描述**：生成 n 对括号组成的所有有效括号字符串。
**示例**：`n=3` -> `["((()))","(()())","(())()","()(())","()()()"]`

**通俗理解**：生成括号时，任意前缀中右括号不能多于左括号。左括号没用完可以继续放左；右括号数量少于左括号时才能放右。

- **记忆钩子**：左括号没用完可以放左，右括号少于左才能放右。
- **做法**：DFS 维护 `left`、`right` 已使用数量；`left<n` 放左；`right<left` 放右；两者都为 n 时收集。
- **易错**：不能只判断 `right<n`，否则可能生成非法前缀。
- **复杂度**：O(Catalan(n))。

**完整代码**

```java
class Solution {
    public List<String> generateParenthesis(int n) {
        List<String> answer = new ArrayList<>();
        dfs(n, 0, 0, new StringBuilder(), answer);
        return answer;
    }

    private void dfs(int n, int left, int right,
                     StringBuilder path, List<String> answer) {
        if (path.length() == 2 * n) {
            answer.add(path.toString());
            return;
        }

        if (left < n) {
            path.append('(');
            dfs(n, left + 1, right, path, answer);
            path.deleteCharAt(path.length() - 1);
        }

        if (right < left) {
            path.append(')');
            dfs(n, left, right + 1, path, answer);
            path.deleteCharAt(path.length() - 1);
        }
    }
}
```

#### 39. 组合总和

**题目描述**：从无重复元素的数组中选出和为 target 的组合，同一个数可以重复使用。
**示例**：`candidates=[2,3,6,7], target=7` -> `[[2,2,3],[7]]`

**通俗理解**：组合总和允许重复使用同一个数。每层从当前下标 i 开始选，递归时仍传 i，就能重复选当前数；如果传 i+1 就变成不可重复。

- **记忆钩子**：元素可以重复选，所以下一层还从 `i` 开始。
- **做法**：排序；DFS 参数 `start`、剩余目标 `remain`；每层从 `start` 开始，选择后递归仍传 `i`。
- **易错**：排序后 `nums[i] > remain` 可以剪枝；不能传 `i+1`，否则变成不可重复组合。
- **复杂度**：指数级，取决于答案数量。

**完整代码**

```java
class Solution {
    public List<List<Integer>> combinationSum(int[] candidates, int target) {
        Arrays.sort(candidates);
        List<List<Integer>> answer = new ArrayList<>();
        dfs(candidates, 0, target, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(int[] candidates, int start, int remain,
                     List<Integer> path, List<List<Integer>> answer) {
        if (remain == 0) {
            answer.add(new ArrayList<>(path));
            return;
        }

        for (int i = start; i < candidates.length; i++) {
            if (candidates[i] > remain) {
                break;
            }
            path.add(candidates[i]);
            dfs(candidates, i, remain - candidates[i], path, answer);
            path.remove(path.size() - 1);
        }
    }
}
```

#### 46. 全排列

**题目描述**：返回数组元素的所有全排列。
**示例**：`[1,2,3]` -> `[[1,2,3],[1,3,2],[2,1,3],[2,3,1],[3,1,2],[3,2,1]]`

**通俗理解**：全排列是每个位置都要尝试所有还没用过的数。用 used 数组标记谁已经被选，递归回来后撤销标记。

- **记忆钩子**：每一层都从 0 扫描，用 `used` 跳过已选。
- **做法**：DFS 维护路径和 `used` 数组；路径长度等于 n 时收集；每层尝试所有未使用元素。
- **易错**：递归返回后要撤销 `used[i]` 和路径；不要用 `start` 参数。
- **复杂度**：O(n × n!)。

**完整代码**

```java
class Solution {
    public List<List<Integer>> permute(int[] nums) {
        List<List<Integer>> answer = new ArrayList<>();
        boolean[] used = new boolean[nums.length];
        dfs(nums, used, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(int[] nums, boolean[] used,
                     List<Integer> path, List<List<Integer>> answer) {
        if (path.size() == nums.length) {
            answer.add(new ArrayList<>(path));
            return;
        }

        for (int i = 0; i < nums.length; i++) {
            if (used[i]) {
                continue;
            }
            used[i] = true;
            path.add(nums[i]);
            dfs(nums, used, path, answer);
            path.remove(path.size() - 1);
            used[i] = false;
        }
    }
}
```

#### 51. N 皇后

**题目描述**：在 n×n 棋盘上放置 n 个皇后，使任意两个皇后都不能互相攻击，返回所有方案。
**示例**：`n=1` -> `[["Q"]]`

**通俗理解**：一行只能放一个皇后。逐行放置，每次检查当前列、主对角线、副对角线是否已经被占用，冲突就剪枝，不能继续往下放。

- **记忆钩子**：一行放一个皇后，检查列和两条对角线。
- **做法**：逐行 DFS；用三个集合记录已占用列 `col`、主对角线 `row-col`、副对角线 `row+col`。
- **易错**：主对角线和副对角线的表达式不要写反；放置后要撤销三个集合。
- **复杂度**：O(n!)，实际远小于全排列。

**完整代码**

```java
class Solution {
    public List<List<String>> solveNQueens(int n) {
        List<List<String>> answer = new ArrayList<>();
        char[][] board = new char[n][n];
        for (char[] row : board) {
            Arrays.fill(row, '.');
        }

        Set<Integer> cols = new HashSet<>();
        Set<Integer> diagonals = new HashSet<>();
        Set<Integer> antiDiagonals = new HashSet<>();

        dfs(0, n, board, cols, diagonals, antiDiagonals, answer);
        return answer;
    }

    private void dfs(int row, int n, char[][] board,
                     Set<Integer> cols, Set<Integer> diagonals,
                     Set<Integer> antiDiagonals, List<List<String>> answer) {
        if (row == n) {
            List<String> solution = new ArrayList<>();
            for (char[] line : board) {
                solution.add(new String(line));
            }
            answer.add(solution);
            return;
        }

        for (int col = 0; col < n; col++) {
            int diag = row - col;
            int antiDiag = row + col;

            if (cols.contains(col)
                    || diagonals.contains(diag)
                    || antiDiagonals.contains(antiDiag)) {
                continue;
            }

            board[row][col] = 'Q';
            cols.add(col);
            diagonals.add(diag);
            antiDiagonals.add(antiDiag);

            dfs(row + 1, n, board, cols, diagonals, antiDiagonals, answer);

            board[row][col] = '.';
            cols.remove(col);
            diagonals.remove(diag);
            antiDiagonals.remove(antiDiag);
        }
    }
}
```

#### 78. 子集

**题目描述**：返回数组的所有子集，不能重复。
**示例**：`[1,2,3]` -> `[[],[1],[2],[1,2],[3],[1,3],[2,3],[1,2,3]]`

**通俗理解**：子集就是每个元素做一次选择：要它或不要它。用 start 控制只往后选，避免同一组元素因顺序不同而重复出现。

- **记忆钩子**：每个元素选或不选。
- **做法**：DFS 参数 `start`；每进入一层就把当前路径加入答案；从 `start` 开始尝试后续元素。
- **易错**：空集也要加入；不要在叶子节点才收集。
- **复杂度**：O(n × 2^n)。

**完整代码**

```java
class Solution {
    public List<List<Integer>> subsets(int[] nums) {
        List<List<Integer>> answer = new ArrayList<>();
        dfs(nums, 0, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(int[] nums, int start,
                     List<Integer> path, List<List<Integer>> answer) {
        answer.add(new ArrayList<>(path));

        for (int i = start; i < nums.length; i++) {
            path.add(nums[i]);
            dfs(nums, i + 1, path, answer);
            path.remove(path.size() - 1);
        }
    }
}
```

#### 79. 单词搜索

**题目描述**：在二维字符网格中判断是否能找到单词，路径只能上下左右移动且不能重复使用格子。
**示例**：`board=[["A","B","C","E"],["S","F","C","S"],["A","D","E","E"]], word="ABCCED"` -> `true`

**通俗理解**：在网格里沿着单词字符走，每个格子只能使用一次。进入前先判断字符是否匹配，进入后标记为已访问，四个方向递归，回来时恢复。

- **记忆钩子**：网格 DFS，走过就标记，回溯时复原。
- **做法**：枚举起点；DFS 按 `index` 匹配单词字符；越界、字符不匹配或已访问则返回 false；匹配成功四个方向继续。
- **易错**：访问标记必须在递归后恢复；起点字符也要匹配。
- **复杂度**：O(mn × 4^L)，L 为单词长度。

**完整代码**

```java
class Solution {
    private final int[][] directions = {{0, 1}, {0, -1}, {1, 0}, {-1, 0}};

    public boolean exist(char[][] board, String word) {
        for (int i = 0; i < board.length; i++) {
            for (int j = 0; j < board[0].length; j++) {
                if (dfs(board, word, 0, i, j)) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean dfs(char[][] board, String word, int index, int row, int col) {
        if (index == word.length()) {
            return true;
        }
        if (row < 0 || row >= board.length || col < 0 || col >= board[0].length
                || board[row][col] != word.charAt(index)) {
            return false;
        }

        char temp = board[row][col];
        board[row][col] = '#';

        for (int[] direction : directions) {
            int nextRow = row + direction[0];
            int nextCol = col + direction[1];
            if (dfs(board, word, index + 1, nextRow, nextCol)) {
                board[row][col] = temp;
                return true;
            }
        }

        board[row][col] = temp;
        return false;
    }
}
```

#### 131. 分割回文串

**题目描述**：把字符串分割成若干回文子串，返回所有分割方案。
**示例**：`s="aab"` -> `[["a","a","b"],["aa","b"]]`

**通俗理解**：把字符串切成若干段，要求每段都是回文。DFS 枚举当前段的结束位置，是回文才继续切下一段，切到末尾就得到一种方案。

- **记忆钩子**：枚举切点，只有回文才继续切。
- **做法**：DFS 参数是当前起点 `start`；枚举结束位置 `i`，若 `s[start..i]` 是回文则加入路径并递归 `i+1`。
- **易错**：切到字符串末尾才收集；回文判断可以用双指针或预计算 DP。
- **复杂度**：O(n × 2^n)。

**完整代码**

```java
class Solution {
    public List<List<String>> partition(String s) {
        List<List<String>> answer = new ArrayList<>();
        dfs(s, 0, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(String s, int start,
                     List<String> path, List<List<String>> answer) {
        if (start == s.length()) {
            answer.add(new ArrayList<>(path));
            return;
        }

        for (int end = start; end < s.length(); end++) {
            if (!isPalindrome(s, start, end)) {
                continue;
            }
            path.add(s.substring(start, end + 1));
            dfs(s, end + 1, path, answer);
            path.remove(path.size() - 1);
        }
    }

    private boolean isPalindrome(String s, int left, int right) {
        while (left < right) {
            if (s.charAt(left++) != s.charAt(right--)) {
                return false;
            }
        }
        return true;
    }
}
```

#### 200. 岛屿数量

**题目描述**：统计二维网格中岛屿的数量，1 表示陆地，0 表示水，上下左右相连算同一座岛。
**示例**：一个 4×5 的网格 -> `3` 座岛

**通俗理解**：遇到一块陆地，就用 DFS 把与它相连的所有陆地都变成水。这样同一座岛只会被计数一次，不会重复统计。

- **记忆钩子**：遇到 1 就计数，然后 DFS 把整座岛淹掉。
- **做法**：双层遍历网格；遇到 `'1'` 答案加一，DFS 将相连的 `'1'` 改为 `'0'`。
- **易错**：边界判断必须是 `i<0 || j<0 || i>=n || j>=m`。你的代码写成 `i<=0 || j<=0`，会把第 0 行和第 0 列误判为越界。
- **复杂度**：O(mn)，O(mn) 递归栈最坏。

**完整代码**

```java
class Solution {
    public int numIslands(char[][] grid) {
        int answer = 0;
        for (int i = 0; i < grid.length; i++) {
            for (int j = 0; j < grid[0].length; j++) {
                if (grid[i][j] == '1') {
                    answer++;
                    dfs(grid, i, j);
                }
            }
        }
        return answer;
    }

    private void dfs(char[][] grid, int row, int col) {
        if (row < 0 || row >= grid.length
                || col < 0 || col >= grid[0].length
                || grid[row][col] != '1') {
            return;
        }

        grid[row][col] = '0';
        dfs(grid, row + 1, col);
        dfs(grid, row - 1, col);
        dfs(grid, row, col + 1);
        dfs(grid, row, col - 1);
    }
}
```

#### 207. 课程表

**题目描述**：判断能否修完所有课程；先修关系用 `[a,b]` 表示修 a 前必须先修 b。
**示例**：`numCourses=2, prerequisites=[[1,0]]` -> `true`

**通俗理解**：课程依赖是一张有向图。先修课指向后续课，入度为 0 表示没有前置课程，可以开始学。不断删除已学课程的出边，最后能学完所有课就说明无环。

- **记忆钩子**：先修课指向后续课，入度为 0 的先学。
- **做法**：构建邻接表和入度数组；入度 0 入队；BFS 删边；完成课程数等于 n 则无环。
- **易错**：`[a,b]` 表示先修 b 再修 a，边是 `b -> a`；建议建邻接表，避免每轮扫描所有边。
- **复杂度**：O(V+E)，O(V+E)。
- **代码点评**：逻辑正确，但当前实现每轮扫描全部边，复杂度偏高。

**完整代码**

```java
class Solution {
    public boolean canFinish(int numCourses, int[][] prerequisites) {
        List<List<Integer>> graph = new ArrayList<>();
        for (int i = 0; i < numCourses; i++) {
            graph.add(new ArrayList<>());
        }

        int[] indegree = new int[numCourses];
        for (int[] p : prerequisites) {
            int course = p[0];
            int prerequisite = p[1];
            graph.get(prerequisite).add(course);
            indegree[course]++;
        }

        Queue<Integer> queue = new ArrayDeque<>();
        for (int i = 0; i < numCourses; i++) {
            if (indegree[i] == 0) {
                queue.offer(i);
            }
        }

        int finished = 0;
        while (!queue.isEmpty()) {
            int course = queue.poll();
            finished++;
            for (int next : graph.get(course)) {
                if (--indegree[next] == 0) {
                    queue.offer(next);
                }
            }
        }
        return finished == numCourses;
    }
}
```

#### 994. 腐烂的橘子

**题目描述**：所有腐烂橘子每分钟会感染上下左右的新鲜橘子，求全部腐烂需要几分钟。
**示例**：`[[2,1,1],[1,1,0],[0,1,1]]` -> `4`

**通俗理解**：腐烂橘子会同时向外扩散，所以用多源 BFS。所有腐烂橘子先入队，每一层代表一分钟，感染相邻的新鲜橘子。最后还有新鲜橘子就说明无法全部腐烂。

- **记忆钩子**：所有腐烂橘子同时开始扩散，多源 BFS。
- **做法**：所有腐烂橘子入队，统计新鲜橘子数；每层向四个方向感染新鲜橘子，时间加一；最后仍有新鲜橘子则返回 -1。
- **易错**：时间从 0 开始，每处理完一层才加一；没有新鲜橘子时返回 0。
- **复杂度**：O(mn)，O(mn)。

**完整代码**

```java
class Solution {
    public int orangesRotting(int[][] grid) {
        int rows = grid.length;
        int cols = grid[0].length;

        Queue<int[]> queue = new ArrayDeque<>();
        int fresh = 0;
        for (int i = 0; i < rows; i++) {
            for (int j = 0; j < cols; j++) {
                if (grid[i][j] == 2) {
                    queue.offer(new int[]{i, j});
                } else if (grid[i][j] == 1) {
                    fresh++;
                }
            }
        }

        int minutes = 0;
        int[][] directions = {{0, 1}, {0, -1}, {1, 0}, {-1, 0}};

        while (!queue.isEmpty() && fresh > 0) {
            int size = queue.size();
            for (int i = 0; i < size; i++) {
                int[] cur = queue.poll();
                for (int[] direction : directions) {
                    int row = cur[0] + direction[0];
                    int col = cur[1] + direction[1];
                    if (row < 0 || row >= rows || col < 0 || col >= cols
                            || grid[row][col] != 1) {
                        continue;
                    }
                    grid[row][col] = 2;
                    fresh--;
                    queue.offer(new int[]{row, col});
                }
            }
            minutes++;
        }
        return fresh == 0 ? minutes : -1;
    }
}
```

### 2.9 动态规划（15 题）

#### 5. 最长回文子串

**题目描述**：求字符串中最长的回文子串，回文串正着读和倒着读相同。
**示例**：`s="babad"` -> `"bab"` 或 `"aba"`

**通俗理解**：回文串从中心向两边读是一样的。枚举每个可能的中心，向左右扩展；中心可能是一个字符，代表奇数长度，也可能是两个字符之间，代表偶数长度。

- **记忆钩子**：从中心向两边扩，分别处理奇数和偶数中心。
- **做法**：枚举每个中心；奇数中心是一个字符，偶数中心是两个相邻字符；向两边扩展直到不相等。
- **易错**：偶数和奇数都要处理；记录起始位置和最大长度。
- **复杂度**：O(n²)，O(1)。
- **备选**：区间 DP 或 Manacher。

**完整代码**

```java
class Solution {
    public String longestPalindrome(String s) {
        if (s == null || s.length() < 1) {
            return "";
        }

        int start = 0;
        int end = 0;

        for (int i = 0; i < s.length(); i++) {
            int odd = expand(s, i, i);
            int even = expand(s, i, i + 1);
            int length = Math.max(odd, even);

            if (length > end - start + 1) {
                start = i - (length - 1) / 2;
                end = i + length / 2;
            }
        }
        return s.substring(start, end + 1);
    }

    private int expand(String s, int left, int right) {
        while (left >= 0 && right < s.length()
                && s.charAt(left) == s.charAt(right)) {
            left--;
            right++;
        }
        return right - left - 1;
    }
}
```

#### 53. 最大子数组和

**题目描述**：求连续子数组的最大和。
**示例**：`[-2,1,-3,4,-1,2,1,-5,4]` -> `6`，子数组为 `[4,-1,2,1]`

**通俗理解**：以当前元素结尾的最大子数组，要么把前面的最优结果接上，要么从当前元素重新开始。前面的和如果拖后腿，就果断丢掉重新开始。

- **记忆钩子**：以当前元素结尾的最大和，要么接着前面，要么从自己重新开始。
- **做法**：`cur = max(x, cur + x)`；`answer = max(answer, cur)`。
- **易错**：初始化用第一个元素，不能初始化为 0，否则全负数会错。
- **复杂度**：O(n)，O(1)。
- **代码点评**：DP 数组版本正确，可压缩为两个变量。

**完整代码**

```java
class Solution {
    public int maxSubArray(int[] nums) {
        int current = nums[0];
        int answer = nums[0];

        for (int i = 1; i < nums.length; i++) {
            current = Math.max(nums[i], current + nums[i]);
            answer = Math.max(answer, current);
        }
        return answer;
    }
}
```

#### 62. 不同路径

**题目描述**：机器人从左上角走到右下角，每次只能向右或向下，求不同路径数。
**示例**：`m=3, n=7` -> `28`

**通俗理解**：到达一个格子的路径，只能从上面或左边来。所以当前格子的路径数等于上面格子的路径数加左边格子的路径数。

- **记忆钩子**：到达当前格子的路径数等于上面加左边。
- **做法**：`dp[j] = dp[j] + dp[j-1]`；第一行和第一列初始化为 1。
- **易错**：一维压缩时 `dp[j]` 是旧值（上），`dp[j-1]` 是新值（左）。
- **复杂度**：O(mn)，O(n)。

**完整代码**

```java
class Solution {
    public int uniquePaths(int m, int n) {
        int[] dp = new int[n];
        Arrays.fill(dp, 1);

        for (int i = 1; i < m; i++) {
            for (int j = 1; j < n; j++) {
                dp[j] += dp[j - 1];
            }
        }
        return dp[n - 1];
    }
}
```

#### 64. 最小路径和

**题目描述**：从左上角走到右下角，每次只能向右或向下，求路径上的最小数字和。
**示例**：`[[1,3,1],[1,5,1],[4,2,1]]` -> `7`

**通俗理解**：每个格子只能从上方或左方进入，所以取两条路中代价更小的，再加上当前格子的值，就是到达这里的最小代价。

- **记忆钩子**：当前格子只能从上面或左边来。
- **做法**：原地修改 `grid[i][j] += min(grid[i-1][j], grid[i][j-1])`；第一行和第一列单独初始化。
- **易错**：边界不能直接取 `min`，需要判断 `i>0`、`j>0`。
- **复杂度**：O(mn)，O(1) 额外空间。

**完整代码**

```java
class Solution {
    public int minPathSum(int[][] grid) {
        int rows = grid.length;
        int cols = grid[0].length;

        for (int i = 0; i < rows; i++) {
            for (int j = 0; j < cols; j++) {
                if (i == 0 && j == 0) {
                    continue;
                } else if (i == 0) {
                    grid[i][j] += grid[i][j - 1];
                } else if (j == 0) {
                    grid[i][j] += grid[i - 1][j];
                } else {
                    grid[i][j] += Math.min(grid[i - 1][j], grid[i][j - 1]);
                }
            }
        }
        return grid[rows - 1][cols - 1];
    }
}
```

#### 70. 爬楼梯

**题目描述**：每次可以爬 1 阶或 2 阶，求爬到第 n 阶有多少种方法。
**示例**：`n=3` -> `3`，分别是 1+1+1、1+2、2+1

**通俗理解**：要到第 n 阶，最后一步只能从 n-1 跨 1 阶，或从 n-2 跨 2 阶。因此方案数是前两阶方案数之和，本质是斐波那契。

- **记忆钩子**：最后一步要么跨 1 阶，要么跨 2 阶。
- **做法**：`dp[i] = dp[i-1] + dp[i-2]`；可压缩为两个变量。
- **易错**：`n=1` 时不能访问 `dp[2]`。你的代码需要先处理 `n<=2`。
- **复杂度**：O(n)，O(1)。
- **代码点评**：`n=1` 会数组越界，必须修。

**完整代码**

```java
class Solution {
    public int climbStairs(int n) {
        if (n <= 2) {
            return n;
        }

        int first = 1;
        int second = 2;
        for (int i = 3; i <= n; i++) {
            int third = first + second;
            first = second;
            second = third;
        }
        return second;
    }
}
```

#### 72. 编辑距离

**题目描述**：求把 word1 变成 word2 的最少操作数，允许删除、插入、替换。
**示例**：`word1="horse", word2="ros"` -> `3`

**通俗理解**：把 word1 的前 i 个字符变成 word2 的前 j 个字符。如果最后一个字符相同，不用操作；否则可以删除、插入或替换，取三种操作中最小的再加一。

- **记忆钩子**：三种动作：删除、插入、替换。
- **做法**：`dp[i][j]` 表示 `word1` 前 i 个字符变成 `word2` 前 j 个字符的最少操作。相等取斜上；否则 `1+min(上,左,斜上)`。
- **易错**：初始化 `dp[i][0]=i`、`dp[0][j]=j`；下标从 1 开始。
- **复杂度**：O(mn)，O(n) 压缩。

**完整代码**

```java
class Solution {
    public int minDistance(String word1, String word2) {
        int m = word1.length();
        int n = word2.length();
        int[][] dp = new int[m + 1][n + 1];

        for (int i = 0; i <= m; i++) {
            dp[i][0] = i;
        }
        for (int j = 0; j <= n; j++) {
            dp[0][j] = j;
        }

        for (int i = 1; i <= m; i++) {
            for (int j = 1; j <= n; j++) {
                if (word1.charAt(i - 1) == word2.charAt(j - 1)) {
                    dp[i][j] = dp[i - 1][j - 1];
                } else {
                    dp[i][j] = 1 + Math.min(
                            dp[i - 1][j - 1],
                            Math.min(dp[i - 1][j], dp[i][j - 1]));
                }
            }
        }
        return dp[m][n];
    }
}
```

#### 118. 杨辉三角

**题目描述**：生成杨辉三角的前 numRows 行。
**示例**：`numRows=5` -> `[[1],[1,1],[1,2,1],[1,3,3,1],[1,4,6,4,1]]`

**通俗理解**：杨辉三角每一行两端都是 1，中间每个数等于上一行正上方和左上方的数之和。逐行构造即可。

- **记忆钩子**：每行头尾为 1，中间等于上一行相邻两数之和。
- **做法**：从第二行开始构造；`list.add(prev[j-1]+prev[j])`。
- **易错**：第一行只有一个 1；每行先加 1，再加中间，最后加 1。
- **复杂度**：O(n²)，O(n²) 输出空间。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public List<List<Integer>> generate(int numRows) {
        List<List<Integer>> answer = new ArrayList<>();

        for (int i = 0; i < numRows; i++) {
            List<Integer> row = new ArrayList<>();
            for (int j = 0; j <= i; j++) {
                if (j == 0 || j == i) {
                    row.add(1);
                } else {
                    List<Integer> previous = answer.get(i - 1);
                    row.add(previous.get(j - 1) + previous.get(j));
                }
            }
            answer.add(row);
        }
        return answer;
    }
}
```

#### 139. 单词拆分

**题目描述**：判断字符串是否能被拆分成字典中的一个或多个单词。
**示例**：`s="leetcode", wordDict=["leet","code"]` -> `true`

**通俗理解**：判断前 i 个字符能否被字典拼出。枚举最后一次切分点 j：如果前 j 个字符已经能拼出，且 j 到 i 的子串在字典里，那前 i 个也能拼出。

- **记忆钩子**：前 i 个字符能否由字典拼出。
- **做法**：`dp[0]=true`；枚举右边界 i 和切分点 j，若 `dp[j]` 为真且 `s[j..i)` 在字典中，则 `dp[i]=true`。
- **易错**：字典用 HashSet；空字符串处理；可以提前检查最大单词长度优化。
- **复杂度**：O(n² × L) 或 O(n²)，取决于子串操作。

**完整代码**

```java
class Solution {
    public boolean wordBreak(String s, List<String> wordDict) {
        Set<String> dictionary = new HashSet<>(wordDict);
        boolean[] dp = new boolean[s.length() + 1];
        dp[0] = true;

        for (int i = 1; i <= s.length(); i++) {
            for (int j = 0; j < i; j++) {
                if (dp[j] && dictionary.contains(s.substring(j, i))) {
                    dp[i] = true;
                    break;
                }
            }
        }
        return dp[s.length()];
    }
}
```

#### 152. 乘积最大子数组

**题目描述**：求连续子数组的最大乘积。
**示例**：`[2,3,-2,4]` -> `6`

**通俗理解**：乘积和加法不同，负数会让最大值变最小值、最小值变最大值。所以同时维护以当前元素结尾的最大乘积和最小乘积，遇到负数先交换。

- **记忆钩子**：负数会把最大值变最小值，所以最大值和最小值都要维护。
- **做法**：维护 `maxProd`、`minProd`；当前值可能来自 `x`、`maxProd*x`、`minProd*x`。
- **易错**：更新时要用旧的最大值和最小值，不能先用新值覆盖。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public int maxProduct(int[] nums) {
        int maxProduct = nums[0];
        int minProduct = nums[0];
        int answer = nums[0];

        for (int i = 1; i < nums.length; i++) {
            int x = nums[i];
            if (x < 0) {
                int temp = maxProduct;
                maxProduct = minProduct;
                minProduct = temp;
            }
            maxProduct = Math.max(x, maxProduct * x);
            minProduct = Math.min(x, minProduct * x);
            answer = Math.max(answer, maxProduct);
        }
        return answer;
    }
}
```

#### 198. 打家劫舍

**题目描述**：不能偷相邻房子，求一夜能偷到的最大金额。
**示例**：`[1,2,3,1]` -> `4`，偷第 1 和第 3 家

**通俗理解**：面对当前房子，有两种选择：不偷它，继承上一家的最优结果；或者偷它，加上上上家的最优结果。取两者较大值。

- **记忆钩子**：相邻不能偷，比较“上家”与“上上家 + 本家”。
- **做法**：`dp[i] = max(dp[i-1], dp[i-2] + nums[i])`；压缩为 `prev1`、`prev2`。
- **易错**：边界 `dp[0]=nums[0]`、`dp[1]=max(nums[0],nums[1])`。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public int rob(int[] nums) {
        int previousTwo = 0;
        int previousOne = 0;

        for (int x : nums) {
            int current = Math.max(previousOne, previousTwo + x);
            previousTwo = previousOne;
            previousOne = current;
        }
        return previousOne;
    }
}
```

#### 279. 完全平方数

**题目描述**：求用完全平方数之和表示 n 的最少个数。
**示例**：`n=12` -> `3`，因为 `12=4+4+4`

**通俗理解**：完全平方数就像面额是 1、4、9、16 等平方数的硬币，每种都能重复使用。要求凑出 n 的最少硬币数。

- **记忆钩子**：平方数当硬币，凑出 n 的最少数量。
- **做法**：`dp[i] = min(dp[i-j*j] + 1)`，j 从 1 到 `j*j<=i`。
- **易错**：`dp[0]=0`，其余初始化为较大值；不要用贪心，局部最优不成立。
- **复杂度**：O(n√n)，O(n)。

**完整代码**

```java
class Solution {
    public int numSquares(int n) {
        int[] dp = new int[n + 1];
        Arrays.fill(dp, Integer.MAX_VALUE);
        dp[0] = 0;

        for (int i = 1; i <= n; i++) {
            for (int j = 1; j * j <= i; j++) {
                dp[i] = Math.min(dp[i], dp[i - j * j] + 1);
            }
        }
        return dp[n];
    }
}
```

#### 300. 最长递增子序列

**题目描述**：求最长严格递增子序列的长度，子序列不要求连续。
**示例**：`[10,9,2,5,3,7,101,18]` -> `4`，例如 `2,3,7,101`

**通俗理解**：tails 数组表示每种长度的递增子序列中，结尾最小的那个数。结尾越小，后面越容易接上。用二分找到需要替换的位置。

- **记忆钩子**：tails 数组保存“长度为 i+1 的递增子序列的最小结尾”。
- **做法**：遍历每个数，用 `lowerBound(tails, x)` 找第一个 `>= x` 的位置并替换；若 x 更大则追加。
- **易错**：替换的是第一个 `>= x`，不是 `> x`；tails 长度就是答案。
- **复杂度**：O(n log n)，O(n)。

**完整代码**

```java
class Solution {
    public int lengthOfLIS(int[] nums) {
        int[] tails = new int[nums.length];
        int length = 0;

        for (int x : nums) {
            int left = -1;
            int right = length;
            while (left + 1 < right) {
                int mid = (left + right) >>> 1;
                if (tails[mid] < x) {
                    left = mid;
                } else {
                    right = mid;
                }
            }

            tails[right] = x;
            if (right == length) {
                length++;
            }
        }
        return length;
    }
}
```

#### 322. 零钱兑换

**题目描述**：用给定的硬币凑出金额 amount，求最少硬币数；凑不出返回 -1。
**示例**：`coins=[1,2,5], amount=11` -> `3`，即 `5+5+1`

**通俗理解**：凑出金额 a 的最少硬币数，可以枚举最后一枚硬币 c：如果先凑出 a-c，再加这一枚。所有选择取最小。

- **记忆钩子**：凑金额，硬币可以重复使用。
- **做法**：`dp[0]=0`，其余初始化 `amount+1`；对每个金额，尝试所有硬币：`dp[a]=min(dp[a],dp[a-coin]+1)`。
- **易错**：无法凑出时返回 -1；`INF=amount+1` 防止溢出。
- **复杂度**：O(amount × coins)，O(amount)。

**完整代码**

```java
class Solution {
    public int coinChange(int[] coins, int amount) {
        int[] dp = new int[amount + 1];
        Arrays.fill(dp, amount + 1);
        dp[0] = 0;

        for (int i = 1; i <= amount; i++) {
            for (int coin : coins) {
                if (coin <= i) {
                    dp[i] = Math.min(dp[i], dp[i - coin] + 1);
                }
            }
        }
        return dp[amount] == amount + 1 ? -1 : dp[amount];
    }
}
```

#### 416. 分割等和子集

**题目描述**：判断数组能否分成两个元素和相等的子集。
**示例**：`[1,5,11,5]` -> `true`，分成 `[1,5,5]` 和 `[11]`

**通俗理解**：把数组分成两个和相等的子集，等价于能否选出一些数，使它们的和刚好是总和的一半。这是每个数只能选一次的 0/1 背包可行性问题。

- **记忆钩子**：总和为奇数直接失败；目标是总和的一半。
- **做法**：0/1 背包可行性。`dp[0]=true`；每个数从 target 倒序更新 `dp[j] |= dp[j-x]`。
- **易错**：必须倒序，否则一个数会被重复使用；总和奇数直接返回 false。
- **复杂度**：O(n × target)，O(target)。

**完整代码**

```java
class Solution {
    public boolean canPartition(int[] nums) {
        int sum = 0;
        for (int x : nums) {
            sum += x;
        }
        if (sum % 2 != 0) {
            return false;
        }

        int target = sum / 2;
        boolean[] dp = new boolean[target + 1];
        dp[0] = true;

        for (int x : nums) {
            for (int j = target; j >= x; j--) {
                dp[j] = dp[j] || dp[j - x];
            }
        }
        return dp[target];
    }
}
```

#### 1143. 最长公共子序列

**题目描述**：求两个字符串的最长公共子序列长度，子序列不要求连续。
**示例**：`text1="abcde", text2="ace"` -> `3`，公共子序列是 `ace`

**通俗理解**：两个字符串的最长公共子序列，可以看两张表。当前字符相同，就接在各自去掉最后一个字符的答案后面；不同，就分别去掉一个字符，取较好的结果。

- **记忆钩子**：两个字符串画二维表；相等看左上，不等看左、上。
- **做法**：字符相等时 `dp[i][j]=dp[i-1][j-1]+1`；否则 `max(dp[i-1][j],dp[i][j-1])`。
- **易错**：下标从 1 开始；空串结果为 0。
- **复杂度**：O(mn)，O(n) 压缩。

**完整代码**

```java
class Solution {
    public int longestCommonSubsequence(String text1, String text2) {
        int m = text1.length();
        int n = text2.length();
        int[][] dp = new int[m + 1][n + 1];

        for (int i = 1; i <= m; i++) {
            for (int j = 1; j <= n; j++) {
                if (text1.charAt(i - 1) == text2.charAt(j - 1)) {
                    dp[i][j] = dp[i - 1][j - 1] + 1;
                } else {
                    dp[i][j] = Math.max(dp[i - 1][j], dp[i][j - 1]);
                }
            }
        }
        return dp[m][n];
    }
}
```

### 2.10 贪心、排序、堆与设计题（10 题）

#### 56. 合并区间

**题目描述**：合并所有重叠的区间。
**示例**：`[[1,3],[2,6],[8,10],[15,18]]` -> `[[1,6],[8,10],[15,18]]`

**通俗理解**：把区间按左端点排序，重叠的区间一定相邻。维护当前合并区间的右端点：能接上就扩展右端点，接不上就另起一段。

- **记忆钩子**：按左端点排序，能重叠就合并到最大右端点。
- **做法**：排序；遍历区间，若当前左端点 ≤ 上一个右端点，则合并右端点；否则加入新区间。
- **易错**：区间的“重叠”是 `start <= lastEnd`，不是严格小于；合并后右端取最大值。
- **复杂度**：O(n log n)，O(n)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int[][] merge(int[][] intervals) {
        if (intervals.length == 0) {
            return new int[0][];
        }

        Arrays.sort(intervals, (a, b) -> Integer.compare(a[0], b[0]));
        List<int[]> merged = new ArrayList<>();

        for (int[] interval : intervals) {
            if (merged.isEmpty() || merged.get(merged.size() - 1)[1] < interval[0]) {
                merged.add(interval);
            } else {
                int[] last = merged.get(merged.size() - 1);
                last[1] = Math.max(last[1], interval[1]);
            }
        }
        return merged.toArray(new int[merged.size()][]);
    }
}
```

#### 55. 跳跃游戏

**题目描述**：数组每个元素表示该位置能跳的最大步数，判断能否到达最后一个下标。
**示例**：`[2,3,1,1,4]` -> `true`

**通俗理解**：维护目前能到达的最远位置。遍历时如果当前位置已经超过最远可达，就永远到不了这里；否则用当前格子继续扩展最远距离。

- **记忆钩子**：维护当前能到达的最远位置。
- **做法**：遍历数组，若 `i > reach` 说明到不了；否则 `reach=max(reach, i+nums[i])`。
- **易错**：初始化 `reach=0`；遍历到 `n-1` 即可。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public boolean canJump(int[] nums) {
        int farthest = 0;
        for (int i = 0; i < nums.length; i++) {
            if (i > farthest) {
                return false;
            }
            farthest = Math.max(farthest, i + nums[i]);
        }
        return true;
    }
}
```

#### 45. 跳跃游戏 II

**题目描述**：每个位置能跳的最大步数已知，求到达最后一个下标的最少跳跃次数。
**示例**：`[2,3,1,1,4]` -> `2`

**通俗理解**：把一次跳跃能覆盖的范围看作一层。在当前层范围内，记录下一跳能到的最远位置；走到当前层边界时，就必须跳一次，进入下一层。

- **记忆钩子**：当前层能跳到的范围是一层，下一层在范围内找最远。
- **做法**：维护 `currentEnd` 和 `farthest`；遍历到 `currentEnd` 时，跳跃次数加一，并把 `currentEnd` 更新为 `farthest`。
- **易错**：不要在最后一个位置之后再加一次跳跃；循环到 `n-1`。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public int jump(int[] nums) {
        int jumps = 0;
        int currentEnd = 0;
        int farthest = 0;

        for (int i = 0; i < nums.length - 1; i++) {
            farthest = Math.max(farthest, i + nums[i]);
            if (i == currentEnd) {
                jumps++;
                currentEnd = farthest;
            }
        }
        return jumps;
    }
}
```

#### 121. 买卖股票的最佳时机

**题目描述**：只能先买一次再卖一次，求最大利润。
**示例**：`[7,1,5,3,6,4]` -> `5`，第 2 天买、第 5 天卖

**通俗理解**：只要记住至今见过的最低价格，就能算出如果在今天卖出能赚多少。历史最低价保证买入发生在卖出之前。

- **记忆钩子**：先记住历史最低价，再计算今天卖出的利润。
- **做法**：遍历价格，`minPrice=min(minPrice,price)`；`answer=max(answer, price-minPrice)`。
- **易错**：只能先买后卖；最低价必须在当前价格之前。
- **复杂度**：O(n)，O(1)。
- **代码点评**：正确。

**完整代码**

```java
class Solution {
    public int maxProfit(int[] prices) {
        int minPrice = Integer.MAX_VALUE;
        int answer = 0;

        for (int price : prices) {
            minPrice = Math.min(minPrice, price);
            answer = Math.max(answer, price - minPrice);
        }
        return answer;
    }
}
```

#### 763. 划分字母区间

**题目描述**：把字符串划分成尽量多的片段，使同一字母只出现在一个片段中。
**示例**：`s="ababcbacadefegdehijhklij"` -> `[9,7,8]`

**通俗理解**：一个片段一旦包含某个字母，就必须包含它最后一次出现的位置。扫描时不断扩展当前片段的最远边界，走到边界就切一刀。

- **记忆钩子**：先记录每个字母最后出现位置，走到最远边界就切。
- **做法**：第一遍记录 `last[26]`；第二遍维护 `end` 和 `start`；`end=max(end,last[c])`，当 `i==end` 时切分。
- **易错**：边界是当前片段内所有字符的最远位置，不是单个字符的最后位置。
- **复杂度**：O(n)，O(1)。

**完整代码**

```java
class Solution {
    public List<Integer> partitionLabels(String s) {
        int[] last = new int[26];
        Arrays.fill(last, -1);
        for (int i = 0; i < s.length(); i++) {
            last[s.charAt(i) - 'a'] = i;
        }

        List<Integer> answer = new ArrayList<>();
        int start = 0;
        int end = 0;

        for (int i = 0; i < s.length(); i++) {
            end = Math.max(end, last[s.charAt(i) - 'a']);
            if (i == end) {
                answer.add(end - start + 1);
                start = i + 1;
            }
        }
        return answer;
    }
}
```

#### 347. 前 K 个高频元素

**题目描述**：返回数组中出现频率最高的前 k 个元素。
**示例**：`nums=[1,1,1,2,2,3], k=2` -> `[1,2]`

**通俗理解**：先统计每个数字出现几次，再按出现次数分桶。出现次数越多，桶越靠后；从后往前取 K 个就是频率最高的。

- **记忆钩子**：先数票，再按票数入桶，从高频桶往低拿。
- **做法**：HashMap 统计频率；桶数组下标为频率；从后往前取 K 个。
- **易错**：桶大小是 `n+1`；取够 K 个可以提前结束。
- **复杂度**：O(n)，O(n)。
- **代码点评**：正确，建议增加提前结束。

**完整代码**

```java
class Solution {
    public int[] topKFrequent(int[] nums, int k) {
        Map<Integer, Integer> frequency = new HashMap<>();
        for (int x : nums) {
            frequency.merge(x, 1, Integer::sum);
        }

        List<Integer>[] buckets = new List[nums.length + 1];
        for (Map.Entry<Integer, Integer> entry : frequency.entrySet()) {
            int count = entry.getValue();
            if (buckets[count] == null) {
                buckets[count] = new ArrayList<>();
            }
            buckets[count].add(entry.getKey());
        }

        int[] answer = new int[k];
        int index = 0;
        for (int count = buckets.length - 1; count >= 0 && index < k; count--) {
            if (buckets[count] == null) {
                continue;
            }
            for (int value : buckets[count]) {
                answer[index++] = value;
                if (index == k) {
                    break;
                }
            }
        }
        return answer;
    }
}
```

#### 215. 数组中的第 K 个最大元素

**题目描述**：返回数组中第 k 大的元素。
**示例**：`nums=[3,2,1,5,6,4], k=2` -> `5`

**通俗理解**：维护一个大小为 K 的小顶堆。堆里始终是当前最大的 K 个数，堆顶是这 K 个里最小的，也就是第 K 大。

- **记忆钩子**：小顶堆只保留最大的 K 个，堆顶就是第 K 大。
- **做法**：遍历数组，入堆；堆大小超过 K 就弹出最小值；最后堆顶即答案。
- **易错**：求第 K 大用小顶堆，不是大顶堆；快速选择平均 O(n)，最坏 O(n²)。
- **复杂度**：堆 O(n log k)，快速选择平均 O(n)。

**完整代码**

```java
class Solution {
    public int findKthLargest(int[] nums, int k) {
        PriorityQueue<Integer> heap = new PriorityQueue<>();

        for (int x : nums) {
            heap.offer(x);
            if (heap.size() > k) {
                heap.poll();
            }
        }
        return heap.peek();
    }
}
```

#### 208. 实现 Trie（前缀树）

**题目描述**：实现 Trie，支持插入单词、搜索完整单词和搜索前缀。
**示例**：`insert("apple"), search("apple")` -> true；`search("app")` -> false；`startsWith("app")` -> true

**通俗理解**：Trie 就像一本按字母分层的字典。从根出发，每个字符走对应的一条边；单词末尾做标记。查前缀只要路径存在，查单词还要求终点有结束标记。

- **记忆钩子**：26 叉树 + 单词结束标记。
- **做法**：每个节点有 `Node[26]` 和 `end`；插入沿字符路径建节点；查找需路径存在且终点 `end=true`；前缀查找只需路径存在。
- **易错**：`search` 和 `startsWith` 的区别就在 `end`；空字符串按题意处理。
- **复杂度**：每次操作 O(L)，空间 O(总字符数 × 26)。
- **代码点评**：页面中的 `find` 方法不完整，需要补全。

**完整代码**

```java
class Trie {
    private static class Node {
        Node[] child = new Node[26];
        boolean end;
    }

    private final Node root = new Node();

    public Trie() {
    }

    public void insert(String word) {
        Node current = root;
        for (int i = 0; i < word.length(); i++) {
            int index = word.charAt(i) - 'a';
            if (current.child[index] == null) {
                current.child[index] = new Node();
            }
            current = current.child[index];
        }
        current.end = true;
    }

    public boolean search(String word) {
        Node node = find(word);
        return node != null && node.end;
    }

    public boolean startsWith(String prefix) {
        return find(prefix) != null;
    }

    private Node find(String word) {
        Node current = root;
        for (int i = 0; i < word.length(); i++) {
            int index = word.charAt(i) - 'a';
            current = current.child[index];
            if (current == null) {
                return null;
            }
        }
        return current;
    }
}
```

#### 295. 数据流的中位数

**题目描述**：设计数据结构，支持不断加入数字并随时返回当前中位数。
**示例**：依次 `addNum(1), addNum(2)` -> 中位数 `1.5`；再 `addNum(3)` -> `2.0`

**通俗理解**：把数据分成较小的一半和较大的一半。左边用大顶堆，右边用小顶堆，两个堆顶就是中间的两个数。保持两堆数量平衡，中位数就能 O(1) 得到。

- **记忆钩子**：左大顶堆、右小顶堆，两边数量差不超过 1。
- **做法**：新元素先放入左堆或右堆，再把堆顶移动到另一边保持大小关系；保持 `left.size() == right.size()` 或 `left.size() == right.size()+1`。
- **易错**：左堆存较小的一半，右堆存较大的一半；中位数看两个堆顶。
- **复杂度**：插入 O(log n)，查询 O(1)，空间 O(n)。

**完整代码**

```java
class MedianFinder {
    private final PriorityQueue<Integer> left =
            new PriorityQueue<>(Collections.reverseOrder());
    private final PriorityQueue<Integer> right = new PriorityQueue<>();

    public MedianFinder() {
    }

    public void addNum(int num) {
        if (left.isEmpty() || num <= left.peek()) {
            left.offer(num);
        } else {
            right.offer(num);
        }

        if (left.size() > right.size() + 1) {
            right.offer(left.poll());
        } else if (right.size() > left.size()) {
            left.offer(right.poll());
        }
    }

    public double findMedian() {
        if (left.size() == right.size()) {
            return (left.peek() + right.peek()) / 2.0;
        }
        return left.peek();
    }
}
```

#### 146. LRU 缓存

**题目描述**：设计容量为 capacity 的 LRU 缓存，get 和 put 都必须 O(1)。
**示例**：`capacity=2: put(1,1), put(2,2), get(1)=1, put(3,3)` -> 淘汰 key 2，`get(2)=-1`

**通俗理解**：LRU 要同时做到快速查找和快速调整顺序。哈希表负责 O(1) 找到节点，双向链表负责 O(1) 把节点移到头部或删除尾部。最近使用的在头部，最久未用的在尾部。

- **记忆钩子**：哈希表找节点，双向链表管顺序。
- **做法**：`get` 存在则移到链表头；`put` 已存在则更新并移到头部，不存在则插入头部；超过容量删除尾部，并同步删除哈希表。
- **易错**：访问也算“最近使用”；删除尾节点时要同时删除 map 中的 key。
- **复杂度**：`get`、`put` 均 O(1)，空间 O(capacity)。

---

**完整代码**

```java
class LRUCache {
    private static class Node {
        int key;
        int value;
        Node prev;
        Node next;

        Node(int key, int value) {
            this.key = key;
            this.value = value;
        }
    }

    private final Map<Integer, Node> map = new HashMap<>();
    private final int capacity;
    private final Node head = new Node(0, 0);
    private final Node tail = new Node(0, 0);

    public LRUCache(int capacity) {
        this.capacity = capacity;
        head.next = tail;
        tail.prev = head;
    }

    public int get(int key) {
        Node node = map.get(key);
        if (node == null) {
            return -1;
        }
        moveToHead(node);
        return node.value;
    }

    public void put(int key, int value) {
        Node node = map.get(key);
        if (node != null) {
            node.value = value;
            moveToHead(node);
            return;
        }

        if (map.size() == capacity) {
            Node last = tail.prev;
            remove(last);
            map.remove(last.key);
        }

        Node newNode = new Node(key, value);
        addFirst(newNode);
        map.put(key, newNode);
    }

    private void moveToHead(Node node) {
        remove(node);
        addFirst(node);
    }

    private void addFirst(Node node) {
        node.prev = head;
        node.next = head.next;
        head.next.prev = node;
        head.next = node;
    }

    private void remove(Node node) {
        node.prev.next = node.next;
        node.next.prev = node.prev;
    }
}
```

## 3. 代码体检与优先修复项

### 3.1 必须修复

| 题目 | 问题 | 修复 |
|---|---|---|
| 11 盛最多水的容器 | 宽度写成 `r - l + 1` | 改为 `r - l` |
| 70 爬楼梯 | `n=1` 时访问 `dp[2]` 越界 | 先处理 `n<=2` |
| 200 岛屿数量 | 边界用 `i<=0 || j<=0` | 改为 `i<0 || j<0 || i>=n || j>=m` |
| 234 回文链表 | 奇数长度可能把中心节点纳入比较 | 确认 `middleNode` 定义，必要时 `mid=mid.next` |

### 3.2 正确但建议优化

| 题目 | 当前情况 | 建议 |
|---|---|---|
| 1 两数之和 | 最后返回 `{0,0}` 不可达 | 返回空数组或抛异常 |
| 53 最大子数组和 | 使用 DP 数组和 Stream | 改成两个变量，O(1) 空间 |
| 189 轮转数组 | 使用 copy 数组，O(n) 空间 | 改成三次反转 |
| 238 除自身以外数组的乘积 | 使用前后缀两个数组 | 压缩为一个结果数组 |
| 347 前 K 个高频元素 | 取够 K 个后仍继续遍历 | 增加提前结束 |
| 394 字符串解码 | 使用 String 拼接 | 改用 StringBuilder |
| 560 和为 K 的子数组 | 双重循环 O(n²) | 改成前缀和 + 哈希 |
| 207 课程表 | 每轮扫描所有边 | 建邻接表，降到 O(V+E) |
| 208 Trie | `find` 方法不完整 | 补完整 `search` / `startsWith` |
| 54 螺旋矩阵 | 依赖四边界判断 | 每走完一条边立刻检查越界 |

### 3.3 已确认可直接复用

以下代码主体正确，复习时优先保持手感：

- 哈希：1、49、128
- 双指针：283、15
- 技巧：136、169、287
- 栈与队列：20、32、239、739
- 贪心：56、121
- 树：94、104、543
- 二分：34、35
- 链表：160、206

---

## 4. 10 天复习计划

每天约 60-90 分钟，只做三件事：

1. 看题目说出口诀和模型。
2. 手写核心模板或关键函数。
3. 标记绿色、黄色、红色。

| 天数 | 内容 | 重点 |
|---|---|---|
| 第 1 天 | 哈希 + 双指针 + 滑动窗口 | 560、15、76、42 |
| 第 2 天 | 数组与原地算法 | 31、41、75、287 |
| 第 3 天 | 链表 | 234、142、25、138、148 |
| 第 4 天 | 栈与单调栈 | 32、84、239、394 |
| 第 5 天 | 二分查找 | 4、33、34、153、240 |
| 第 6 天 | 二叉树 | 98、105、437、236、124 |
| 第 7 天 | 回溯与图搜索 | 51、131、79、200、207、994 |
| 第 8 天 | DP 第一部分 | 72、1143、300、322、416 |
| 第 9 天 | DP 第二部分 + 贪心 | 152、198、279、45、763 |
| 第 10 天 | 排序、堆、设计题 + 模拟 | 215、295、146、208 |

### 每日复盘模板

```text
今天最不熟的 3 题：
1.
2.
3.

每题的触发词：
1.
2.
3.

明天先复习：
1.
2.
3.
```

### 最终检查标准

看到题目后，能在 30 秒内回答：

1. 这是什么模型？
2. 核心不变量是什么？
3. 最容易写错的边界是什么？
4. 时间复杂度和空间复杂度是多少？

如果四问都能回答，这道题就进入“绿色”；否则继续标记为黄色或红色。

---

## 5. 相似题拓展清单

按模型练习，不要随机刷题。每组先做 3-5 道，再回到本手册对比触发词。

### 5.1 哈希与前缀和

- 167. 两数之和 II - 输入有序数组
- 454. 四数相加 II
- 523. 连续的子数组和
- 525. 连续数组
- 974. 和可被 K 整除的子数组
- 170. 两数之和 III - 数据结构设计（LeetCode Premium）

### 5.2 双指针与滑动窗口

- 16. 最接近的三数之和
- 18. 四数之和
- 209. 长度最小的子数组
- 567. 字符串的排列
- 1004. 最大连续 1 的个数 III
- 713. 乘积小于 K 的子数组
- 340. 至多包含 K 个不同字符的最长子串（LeetCode Premium）

### 5.3 数组与原地算法

- 26. 删除有序数组中的重复项
- 88. 合并两个有序数组
- 217. 存在重复元素
- 219. 存在重复元素 II
- 289. 生命游戏
- 442. 数组中重复的数据
- 448. 找到所有数组中消失的数字
- 59. 螺旋矩阵 II
- 885. 螺旋矩阵 III

### 5.4 链表

- 92. 反转链表 II
- 143. 重排链表
- 147. 对链表进行插入排序
- 328. 奇偶链表
- 86. 分隔链表
- 82. 删除排序链表中的重复元素 II
- 61. 旋转链表

### 5.5 栈与单调栈

- 71. 简化路径
- 150. 逆波兰表达式求值
- 224. 基本计算器
- 227. 基本计算器 II
- 496. 下一个更大元素 I
- 503. 下一个更大元素 II
- 901. 股票价格跨度
- 85. 最大矩形

### 5.6 二分查找

- 69. x 的平方根
- 278. 第一个错误的版本
- 162. 寻找峰值
- 154. 寻找旋转排序数组中的最小值 II
- 81. 搜索旋转排序数组 II
- 875. 爱吃香蕉的珂珂
- 1011. 在 D 天内送达包裹的能力

### 5.7 二叉树

- 144. 二叉树的前序遍历
- 145. 二叉树的后序遍历
- 257. 二叉树的所有路径
- 404. 左叶子之和
- 513. 找树左下角的值
- 515. 在每个树行中找最大值
- 617. 合并二叉树
- 700. 二叉搜索树中的搜索
- 701. 二叉搜索树中的插入操作
- 450. 删除二叉搜索树中的节点
- 235. 二叉搜索树的最近公共祖先

### 5.8 回溯、DFS 与 BFS

- 77. 组合
- 40. 组合总和 II
- 47. 全排列 II
- 90. 子集 II
- 93. 复原 IP 地址
- 216. 组合总和 III
- 37. 解数独
- 130. 被围绕的区域
- 695. 岛屿的最大面积
- 417. 太平洋大西洋水流问题
- 210. 课程表 II
- 310. 最小高度树

### 5.9 动态规划

- 509. 斐波那契数
- 746. 使用最小花费爬楼梯
- 63. 不同路径 II
- 91. 解码方法
- 120. 三角形最小路径和
- 221. 最大正方形
- 309. 买卖股票的最佳时机含冷冻期
- 337. 打家劫舍 III
- 213. 打家劫舍 II
- 377. 组合总和 IV
- 494. 目标和
- 518. 零钱兑换 II
- 674. 最长连续递增序列
- 673. 最长递增子序列的个数
- 1035. 不相交的线
- 583. 两个字符串的删除操作

### 5.10 贪心、堆与设计题

- 57. 插入区间
- 452. 用最少数量的箭引爆气球
- 435. 无重叠区间
- 134. 加油站
- 860. 柠檬水找零
- 253. 会议室 II（LeetCode Premium）
- 692. 前 K 个高频单词
- 451. 根据字符出现频率排序
- 703. 数据流中的第 K 大元素
- 460. LFU 缓存
- 380. O(1) 时间插入、删除和获取随机元素
- 432. 全 O(1) 的数据结构

---

## 6. 相似题详细解答

> 与第 5 章清单一一对应。每题包含简要题意、一个示例、核心思路和完整 Java 代码。

### 6.1 哈希与前缀和拓展

#### 167. 两数之和 II - 输入有序数组

**题意**：在升序数组中找到两个数，使它们的和等于 target，返回从 1 开始的下标。

**示例**：`numbers=[2,7,11,15], target=9` -> `[1,2]`。

**详解**：有序数组不需要哈希表，直接从两端夹逼。和太大就把右指针往左移，和太小就把左指针往右移，直到找到答案。

```java
class Solution {
    public int[] twoSum(int[] numbers, int target) {
        int left = 0;
        int right = numbers.length - 1;
        while (left < right) {
            int sum = numbers[left] + numbers[right];
            if (sum == target) {
                return new int[]{left + 1, right + 1};
            } else if (sum < target) {
                left++;
            } else {
                right--;
            }
        }
        return new int[0];
    }
}
```

#### 454. 四数相加 II

**题意**：四个数组中各选一个数，统计有多少种组合的和为 0。

**示例**：`A=[1,2], B=[-2,-1], C=[-1,2], D=[0,2]` -> `2`。

**详解**：把四数之和拆成两组。先统计 `A+B` 的所有和及出现次数；遍历 `C+D` 时，查找 `-(C+D)` 出现过几次。

```java
class Solution {
    public int fourSumCount(int[] nums1, int[] nums2, int[] nums3, int[] nums4) {
        Map<Integer, Integer> count = new HashMap<>();
        for (int a : nums1) {
            for (int b : nums2) {
                count.merge(a + b, 1, Integer::sum);
            }
        }

        int answer = 0;
        for (int c : nums3) {
            for (int d : nums4) {
                answer += count.getOrDefault(-c - d, 0);
            }
        }
        return answer;
    }
}
```

#### 523. 连续的子数组和

**题意**：判断是否存在长度至少为 2 的连续子数组，其元素和是 k 的倍数。

**示例**：`nums=[23,2,4,6,7], k=6` -> `true`，因为 `[2,4]` 的和是 6。

**详解**：两个前缀和对 k 取余相同，说明它们的差能被 k 整除。哈希表保存每个余数第一次出现的下标；若当前下标与最早下标差至少 2，就找到了。

```java
class Solution {
    public boolean checkSubarraySum(int[] nums, int k) {
        Map<Long, Integer> first = new HashMap<>();
        first.put(0L, -1);
        long prefix = 0;

        for (int i = 0; i < nums.length; i++) {
            prefix = (prefix + nums[i]) % k;
            if (prefix < 0) {
                prefix += k;
            }

            if (first.containsKey(prefix)) {
                if (i - first.get(prefix) >= 2) {
                    return true;
                }
            } else {
                first.put(prefix, i);
            }
        }
        return false;
    }
}
```

#### 525. 连续数组

**题意**：找到含有相同数量 0 和 1 的最长连续子数组。

**示例**：`nums=[0,1,0]` -> `2`，比如 `[0,1]` 或 `[1,0]`。

**详解**：把 0 看成 -1，把 1 看成 1。问题就变成找和为 0 的最长子数组。两个位置的前缀和相同，说明中间这段 0 和 1 数量相等。

```java
class Solution {
    public int findMaxLength(int[] nums) {
        Map<Integer, Integer> first = new HashMap<>();
        first.put(0, -1);
        int prefix = 0;
        int answer = 0;

        for (int i = 0; i < nums.length; i++) {
            prefix += (nums[i] == 1) ? 1 : -1;
            if (first.containsKey(prefix)) {
                answer = Math.max(answer, i - first.get(prefix));
            } else {
                first.put(prefix, i);
            }
        }
        return answer;
    }
}
```

#### 974. 和可被 K 整除的子数组

**题意**：统计和能被 k 整除的连续子数组个数。

**示例**：`nums=[4,5,0,-2,-3,1], k=5` -> `7`。

**详解**：两个前缀和对 k 的余数相同，它们的差就能被 k 整除。遍历时，当前余数之前出现过几次，就以当前位置结尾找到几个合法子数组。

```java
class Solution {
    public int subarraysDivByK(int[] nums, int k) {
        Map<Integer, Integer> count = new HashMap<>();
        count.put(0, 1);
        int remainder = 0;
        int answer = 0;

        for (int x : nums) {
            remainder = (remainder + x) % k;
            if (remainder < 0) {
                remainder += k;
            }
            answer += count.getOrDefault(remainder, 0);
            count.merge(remainder, 1, Integer::sum);
        }
        return answer;
    }
}
```

#### 170. 两数之和 III - 数据结构设计

**题意**：设计数据结构，支持不断添加数字，并查询是否存在两个数的和等于目标值。

**示例**：`add(1), add(3), add(5), find(4)` -> `true`；`find(7)` -> `false`。

**详解**：哈希表记录每个数字出现的次数。查询时遍历不同数字 x，找 `target-x` 是否存在；如果两个数相同，则要求出现次数至少为 2。

```java
class TwoSum {
    private final Map<Integer, Integer> count = new HashMap<>();

    public void add(int number) {
        count.merge(number, 1, Integer::sum);
    }

    public boolean find(int value) {
        for (Map.Entry<Integer, Integer> entry : count.entrySet()) {
            int x = entry.getKey();
            int need = value - x;
            if (need == x) {
                if (entry.getValue() >= 2) {
                    return true;
                }
            } else if (count.containsKey(need)) {
                return true;
            }
        }
        return false;
    }
}
```

### 6.2 双指针与滑动窗口拓展

#### 16. 最接近的三数之和

**题意**：找出三个数，使它们的和最接近 target，返回这个和。

**示例**：`nums=[-1,2,1,-4], target=1` -> `2`，因为 `-1+2+1=2`。

**详解**：排序后固定第一个数，另外两个数用左右指针。每次计算当前和并更新最接近答案；和小于 target 就左指针右移，否则右指针左移。

```java
class Solution {
    public int threeSumClosest(int[] nums, int target) {
        Arrays.sort(nums);
        int answer = nums[0] + nums[1] + nums[2];

        for (int i = 0; i < nums.length - 2; i++) {
            int left = i + 1;
            int right = nums.length - 1;
            while (left < right) {
                int sum = nums[i] + nums[left] + nums[right];
                if (Math.abs(sum - target) < Math.abs(answer - target)) {
                    answer = sum;
                }
                if (sum == target) {
                    return sum;
                } else if (sum < target) {
                    left++;
                } else {
                    right--;
                }
            }
        }
        return answer;
    }
}
```

#### 18. 四数之和

**题意**：找出所有和为 target 且不重复的四元组。

**示例**：`nums=[1,0,-1,0,-2,2], target=0` -> `[[-2,-1,1,2],[-2,0,0,2],[-1,0,0,1]]`。

**详解**：先排序，外层固定两个数，内层用左右指针找剩余两个数。四个位置都要去重，避免同一个四元组被重复收集。

```java
class Solution {
    public List<List<Integer>> fourSum(int[] nums, int target) {
        Arrays.sort(nums);
        List<List<Integer>> answer = new ArrayList<>();
        int n = nums.length;

        for (int i = 0; i < n - 3; i++) {
            if (i > 0 && nums[i] == nums[i - 1]) continue;
            for (int j = i + 1; j < n - 2; j++) {
                if (j > i + 1 && nums[j] == nums[j - 1]) continue;

                int left = j + 1;
                int right = n - 1;
                while (left < right) {
                    long sum = (long) nums[i] + nums[j] + nums[left] + nums[right];
                    if (sum == target) {
                        answer.add(Arrays.asList(nums[i], nums[j], nums[left], nums[right]));
                        while (left < right && nums[left] == nums[left + 1]) left++;
                        while (left < right && nums[right] == nums[right - 1]) right--;
                        left++;
                        right--;
                    } else if (sum < target) {
                        left++;
                    } else {
                        right--;
                    }
                }
            }
        }
        return answer;
    }
}
```

#### 209. 长度最小的子数组

**题意**：在正数数组中找到和大于等于 target 的最短连续子数组长度。

**示例**：`target=7, nums=[2,3,1,2,4,3]` -> `2`，子数组 `[4,3]`。

**详解**：右指针不断加入元素，当窗口和达到 target 时，记录长度并尝试从左收缩，直到窗口和小于 target。

```java
class Solution {
    public int minSubArrayLen(int target, int[] nums) {
        int left = 0;
        int sum = 0;
        int answer = Integer.MAX_VALUE;

        for (int right = 0; right < nums.length; right++) {
            sum += nums[right];
            while (sum >= target) {
                answer = Math.min(answer, right - left + 1);
                sum -= nums[left++];
            }
        }
        return answer == Integer.MAX_VALUE ? 0 : answer;
    }
}
```

#### 567. 字符串的排列

**题意**：判断 s2 是否包含 s1 的某个排列作为连续子串。

**示例**：`s1="ab", s2="eidbaooo"` -> `true`，因为 s2 包含 `ba`。

**详解**：排列只要求字符计数相同，所以窗口长度固定为 s1 的长度。滑动窗口维护字符计数，与 s1 计数相等就返回 true。

```java
class Solution {
    public boolean checkInclusion(String s1, String s2) {
        int m = s1.length();
        int n = s2.length();
        if (m > n) return false;

        int[] need = new int[26];
        int[] window = new int[26];
        for (char c : s1.toCharArray()) need[c - 'a']++;

        for (int i = 0; i < n; i++) {
            window[s2.charAt(i) - 'a']++;
            if (i >= m) window[s2.charAt(i - m) - 'a']--;
            if (Arrays.equals(need, window)) return true;
        }
        return false;
    }
}
```

#### 1004. 最大连续 1 的个数 III

**题意**：最多可以把 k 个 0 变成 1，求能得到的最长连续 1 的长度。

**示例**：`nums=[1,1,1,0,0,0,1,1,1,1,0], k=2` -> `6`。

**详解**：把问题转化为“窗口中最多允许 k 个 0”。右指针扩张，0 的数量超过 k 时移动左指针，直到重新合法。

```java
class Solution {
    public int longestOnes(int[] nums, int k) {
        int left = 0;
        int zeros = 0;
        int answer = 0;

        for (int right = 0; right < nums.length; right++) {
            if (nums[right] == 0) zeros++;
            while (zeros > k) {
                if (nums[left++] == 0) zeros--;
            }
            answer = Math.max(answer, right - left + 1);
        }
        return answer;
    }
}
```

#### 713. 乘积小于 K 的子数组

**题意**：统计乘积严格小于 k 的连续子数组个数。

**示例**：`nums=[10,5,2,6], k=100` -> `8`。

**详解**：数组元素都是正数，窗口乘积随右扩而增大、随左缩而减小。当窗口乘积小于 k 时，所有以 right 结尾、起点在 `[left,right]` 的子数组都合法，数量为 `right-left+1`。

```java
class Solution {
    public int numSubarrayProductLessThanK(int[] nums, int k) {
        if (k <= 1) return 0;

        long product = 1;
        int left = 0;
        int answer = 0;

        for (int right = 0; right < nums.length; right++) {
            product *= nums[right];
            while (product >= k) {
                product /= nums[left++];
            }
            answer += right - left + 1;
        }
        return answer;
    }
}
```

#### 340. 至多包含 K 个不同字符的最长子串

**题意**：求最多包含 k 个不同字符的最长子串长度。

**示例**：`s="eceba", k=2` -> `3`，最长子串是 `ece`。

**详解**：滑动窗口维护窗口内每个字符的出现次数。不同字符种类超过 k 时，不断移动左指针并减少计数，直到种类数重新不超过 k。

```java
class Solution {
    public int lengthOfLongestSubstringKDistinct(String s, int k) {
        if (k == 0) return 0;
        Map<Character, Integer> count = new HashMap<>();
        int left = 0;
        int answer = 0;

        for (int right = 0; right < s.length(); right++) {
            char c = s.charAt(right);
            count.merge(c, 1, Integer::sum);

            while (count.size() > k) {
                char d = s.charAt(left++);
                if (count.merge(d, -1, Integer::sum) == 0) {
                    count.remove(d);
                }
            }
            answer = Math.max(answer, right - left + 1);
        }
        return answer;
    }
}
```

### 6.3 数组与原地算法拓展

#### 26. 删除有序数组中的重复项

**题意**：原地删除升序数组中的重复项，使每个元素只出现一次，返回新长度。

**示例**：`nums=[1,1,2]` -> 新长度 `2`，数组前两项为 `[1,2]`。

**详解**：用慢指针记录下一个不重复元素应放的位置。快指针遍历数组，遇到与慢指针前一个位置不同的值，就写过去。

```java
class Solution {
    public int removeDuplicates(int[] nums) {
        if (nums.length == 0) return 0;
        int write = 1;
        for (int i = 1; i < nums.length; i++) {
            if (nums[i] != nums[write - 1]) {
                nums[write++] = nums[i];
            }
        }
        return write;
    }
}
```

#### 88. 合并两个有序数组

**题意**：把升序数组 nums2 合并进 nums1，nums1 的有效长度是 m，nums2 的长度是 n，结果仍升序。

**示例**：`nums1=[1,2,3,0,0,0], m=3, nums2=[2,5,6], n=3` -> `[1,2,2,3,5,6]`。

**详解**：如果从前向后合并会覆盖 nums1 还没用的元素，所以从后往前放最大的数。i、j 分别指向两个数组末尾，k 指向合并后的末尾。

```java
class Solution {
    public void merge(int[] nums1, int m, int[] nums2, int n) {
        int i = m - 1;
        int j = n - 1;
        int k = m + n - 1;

        while (j >= 0) {
            if (i >= 0 && nums1[i] > nums2[j]) {
                nums1[k--] = nums1[i--];
            } else {
                nums1[k--] = nums2[j--];
            }
        }
    }
}
```

#### 217. 存在重复元素

**题意**：判断数组中是否存在至少出现两次的元素。

**示例**：`nums=[1,2,3,1]` -> `true`。

**详解**：遍历数组，用 HashSet 记录已经见过的数。如果当前数已经存在，立刻返回 true。

```java
class Solution {
    public boolean containsDuplicate(int[] nums) {
        Set<Integer> seen = new HashSet<>();
        for (int x : nums) {
            if (!seen.add(x)) return true;
        }
        return false;
    }
}
```

#### 219. 存在重复元素 II

**题意**：判断是否存在两个相等的元素，且它们下标之差不超过 k。

**示例**：`nums=[1,2,3,1], k=3` -> `true`；`k=2` -> `false`。

**详解**：哈希表记录每个值最后一次出现的下标。再次遇到时，用当前下标减去上次下标，差不超过 k 就返回 true。

```java
class Solution {
    public boolean containsNearbyDuplicate(int[] nums, int k) {
        Map<Integer, Integer> last = new HashMap<>();
        for (int i = 0; i < nums.length; i++) {
            if (last.containsKey(nums[i]) && i - last.get(nums[i]) <= k) {
                return true;
            }
            last.put(nums[i], i);
        }
        return false;
    }
}
```

#### 289. 生命游戏

**题意**：按细胞自动机规则原地更新矩阵：活细胞周围活邻居少于 2 或多于 3 则死亡，正好 3 时复活。

**示例**：`[[0,1,0],[0,0,1],[1,1,1],[0,0,0]]` 更新一次后得到 `[[0,0,0],[1,0,1],[0,1,1],[0,1,0]]`。

**详解**：为了避免修改影响后续统计，先用一份副本记录原状态，再计算每个格子周围 8 个方向的活细胞数，最后写回原数组。

```java
class Solution {
    public void gameOfLife(int[][] board) {
        int m = board.length;
        int n = board[0].length;
        int[][] copy = new int[m][n];
        for (int i = 0; i < m; i++) {
            for (int j = 0; j < n; j++) {
                copy[i][j] = board[i][j];
            }
        }

        int[][] dirs = {{-1,-1},{-1,0},{-1,1},{0,-1},{0,1},{1,-1},{1,0},{1,1}};
        for (int i = 0; i < m; i++) {
            for (int j = 0; j < n; j++) {
                int live = 0;
                for (int[] d : dirs) {
                    int r = i + d[0];
                    int c = j + d[1];
                    if (r >= 0 && r < m && c >= 0 && c < n) {
                        live += copy[r][c];
                    }
                }
                if (copy[i][j] == 1) {
                    board[i][j] = (live == 2 || live == 3) ? 1 : 0;
                } else {
                    board[i][j] = (live == 3) ? 1 : 0;
                }
            }
        }
    }
}
```

#### 442. 数组中重复的数据

**题意**：数组中的数都在 1 到 n 之间，每个数出现一次或两次，找出所有出现两次的数。

**示例**：`nums=[4,3,2,7,8,2,3,1]` -> `[2,3]`。

**详解**：把值 x 当作下标 x-1。第一次遇到 x 时，把该下标位置取负做标记；再次遇到时该位置已经是负数，说明 x 重复。

```java
class Solution {
    public List<Integer> findDuplicates(int[] nums) {
        List<Integer> answer = new ArrayList<>();
        for (int x : nums) {
            int index = Math.abs(x) - 1;
            if (nums[index] < 0) {
                answer.add(Math.abs(x));
            } else {
                nums[index] = -nums[index];
            }
        }
        return answer;
    }
}
```

#### 448. 找到所有数组中消失的数字

**题意**：数组中的数都在 1 到 n 之间，找出 1 到 n 中没有出现在数组里的数字。

**示例**：`nums=[4,3,2,7,8,2,3,1]` -> `[5,6]`。

**详解**：把值 x 当作下标 x-1，将对应位置标成负数。最后仍然为正的位置说明这个下标对应的值没有出现过。

```java
class Solution {
    public List<Integer> findDisappearedNumbers(int[] nums) {
        List<Integer> answer = new ArrayList<>();
        for (int x : nums) {
            int index = Math.abs(x) - 1;
            nums[index] = -Math.abs(nums[index]);
        }
        for (int i = 0; i < nums.length; i++) {
            if (nums[i] > 0) {
                answer.add(i + 1);
            }
        }
        return answer;
    }
}
```

#### 59. 螺旋矩阵 II

**题意**：生成一个 n×n 矩阵，按顺时针螺旋顺序填入 1 到 n²。

**示例**：`n=3` -> `[[1,2,3],[8,9,4],[7,6,5]]`。

**详解**：维护上、下、左、右四个边界，每填完一条边就收缩对应边界，直到填完所有数字。

```java
class Solution {
    public int[][] generateMatrix(int n) {
        int[][] answer = new int[n][n];
        int top = 0, bottom = n - 1, left = 0, right = n - 1;
        int value = 1;

        while (top <= bottom && left <= right) {
            for (int j = left; j <= right; j++) answer[top][j] = value++;
            top++;
            if (top > bottom) break;

            for (int i = top; i <= bottom; i++) answer[i][right] = value++;
            right--;
            if (left > right) break;

            for (int j = right; j >= left; j--) answer[bottom][j] = value++;
            bottom--;
            if (top > bottom) break;

            for (int i = bottom; i >= top; i--) answer[i][left] = value++;
            left++;
        }
        return answer;
    }
}
```

#### 885. 螺旋矩阵 III

**题意**：从 `(rStart,cStart)` 出发，按顺时针螺旋顺序访问所有单元格，只记录落在矩阵范围内的坐标。

**示例**：`rows=1, cols=4, rStart=0, cStart=1` -> `[[0,1],[0,2],[0,0],[0,3]]`。

**详解**：按“东、南、西、北”四个方向走，步长依次为 1、1、2、2、3、3……每走两个方向，步长加一。只有坐标在矩阵内才记录。

```java
class Solution {
    public int[][] spiralMatrixIII(int rows, int cols, int rStart, int cStart) {
        int[][] answer = new int[rows * cols][2];
        int[][] dirs = {{0, 1}, {1, 0}, {0, -1}, {-1, 0}};
        int index = 0;
        int row = rStart;
        int col = cStart;
        int direction = 0;
        int step = 1;

        answer[index++] = new int[]{row, col};

        while (index < rows * cols) {
            for (int twice = 0; twice < 2; twice++) {
                for (int i = 0; i < step; i++) {
                    row += dirs[direction][0];
                    col += dirs[direction][1];
                    if (row >= 0 && row < rows && col >= 0 && col < cols) {
                        answer[index++] = new int[]{row, col};
                    }
                    if (index == rows * cols) {
                        return answer;
                    }
                }
                direction = (direction + 1) % 4;
            }
            step++;
        }
        return answer;
    }
}
```

### 6.4 链表拓展

#### 92. 反转链表 II

**题意**：反转链表中从位置 left 到 right 的一段，其他节点保持不变，位置从 1 开始。

**示例**：`1->2->3->4->5, left=2, right=4` -> `1->4->3->2->5`。

**详解**：先用 dummy 找到 left 前一个节点 pre，再对区间内的节点做普通反转，最后把 pre、反转后的头尾和剩余部分重新连接。

```java
class Solution {
    public ListNode reverseBetween(ListNode head, int left, int right) {
        ListNode dummy = new ListNode(0);
        dummy.next = head;
        ListNode pre = dummy;

        for (int i = 1; i < left; i++) {
            pre = pre.next;
        }

        ListNode start = pre.next;
        ListNode cur = start;
        ListNode prev = null;

        for (int i = 0; i <= right - left; i++) {
            ListNode next = cur.next;
            cur.next = prev;
            prev = cur;
            cur = next;
        }

        pre.next = prev;
        start.next = cur;
        return dummy.next;
    }
}
```

#### 143. 重排链表

**题意**：把链表重排为 `L0 -> Ln -> L1 -> Ln-1 -> ...` 的形式。

**示例**：`1->2->3->4` -> `1->4->2->3`。

**详解**：先用快慢指针找到中点，把后半段反转，再把前后两半交替合并。

```java
class Solution {
    public void reorderList(ListNode head) {
        if (head == null || head.next == null) return;

        ListNode slow = head;
        ListNode fast = head;
        while (fast.next != null && fast.next.next != null) {
            slow = slow.next;
            fast = fast.next.next;
        }

        ListNode second = slow.next;
        slow.next = null;
        second = reverse(second);

        ListNode first = head;
        while (second != null) {
            ListNode nextFirst = first.next;
            ListNode nextSecond = second.next;
            first.next = second;
            second.next = nextFirst;
            first = nextFirst;
            second = nextSecond;
        }
    }

    private ListNode reverse(ListNode head) {
        ListNode pre = null;
        while (head != null) {
            ListNode next = head.next;
            head.next = pre;
            pre = head;
            head = next;
        }
        return pre;
    }
}
```

#### 147. 对链表进行插入排序

**题意**：用插入排序把单链表按升序排列。

**示例**：`4->2->1->3` -> `1->2->3->4`。

**详解**：维护一个已经排序好的链表，初始只有 dummy。每次取出一个节点，在已排序链表中找到第一个比它大的节点，插入到它前面。

```java
class Solution {
    public ListNode insertionSortList(ListNode head) {
        if (head == null || head.next == null) return head;

        ListNode dummy = new ListNode(0);
        ListNode cur = head;

        while (cur != null) {
            ListNode next = cur.next;
            ListNode prev = dummy;
            while (prev.next != null && prev.next.val < cur.val) {
                prev = prev.next;
            }
            cur.next = prev.next;
            prev.next = cur;
            cur = next;
        }
        return dummy.next;
    }
}
```

#### 328. 奇偶链表

**题意**：把所有奇数位置节点放在前面，偶数位置节点放在后面，并保持各自相对顺序。

**示例**：`1->2->3->4->5` -> `1->3->5->2->4`。

**详解**：用 odd、even 两条链分别串起奇数位置和偶数位置的节点，最后把奇数链表尾接到偶数链表头。

```java
class Solution {
    public ListNode oddEvenList(ListNode head) {
        if (head == null) return null;

        ListNode odd = head;
        ListNode even = head.next;
        ListNode evenHead = even;

        while (even != null && even.next != null) {
            odd.next = even.next;
            odd = odd.next;
            even.next = odd.next;
            even = even.next;
        }
        odd.next = evenHead;
        return head;
    }
}
```

#### 86. 分隔链表

**题意**：把小于 x 的节点放在前面，大于等于 x 的节点放在后面，保持原有相对顺序。

**示例**：`head=1->4->3->2->5->2, x=3` -> `1->2->2->4->3->5`。

**详解**：创建两条临时链表：small 放小于 x 的节点，large 放其余节点。遍历完成后把 large 接到 small 末尾。

```java
class Solution {
    public ListNode partition(ListNode head, int x) {
        ListNode smallDummy = new ListNode(0);
        ListNode largeDummy = new ListNode(0);
        ListNode small = smallDummy;
        ListNode large = largeDummy;

        while (head != null) {
            if (head.val < x) {
                small.next = head;
                small = small.next;
            } else {
                large.next = head;
                large = large.next;
            }
            head = head.next;
        }

        small.next = largeDummy.next;
        large.next = null;
        return smallDummy.next;
    }
}
```

#### 82. 删除排序链表中的重复元素 II

**题意**：删除升序链表中所有重复出现的节点，只保留没有重复过的节点。

**示例**：`1->2->3->3->4->4->5` -> `1->2->5`。

**详解**：用 prev 指向已经确认保留的最后一个节点。如果 cur 和 cur.next 值相同，就把整段相同值全部跳过，再让 prev.next 指向下一个不同的节点。

```java
class Solution {
    public ListNode deleteDuplicates(ListNode head) {
        ListNode dummy = new ListNode(0);
        dummy.next = head;
        ListNode prev = dummy;
        ListNode cur = head;

        while (cur != null) {
            if (cur.next != null && cur.next.val == cur.val) {
                int value = cur.val;
                while (cur != null && cur.val == value) {
                    cur = cur.next;
                }
                prev.next = cur;
            } else {
                prev = cur;
                cur = cur.next;
            }
        }
        return dummy.next;
    }
}
```

#### 61. 旋转链表

**题意**：把链表每个节点向右移动 k 个位置，让尾部节点移动到头部。

**示例**：`1->2->3->4->5, k=2` -> `4->5->1->2->3`。

**详解**：先求链表长度并对 k 取模。找到倒数第 k 个节点的前一个节点断开，再把原尾节点接到原头节点。

```java
class Solution {
    public ListNode rotateRight(ListNode head, int k) {
        if (head == null || head.next == null || k == 0) return head;

        int length = 1;
        ListNode tail = head;
        while (tail.next != null) {
            tail = tail.next;
            length++;
        }

        k %= length;
        if (k == 0) return head;

        ListNode fast = head;
        for (int i = 0; i < k; i++) {
            fast = fast.next;
        }

        ListNode slow = head;
        while (fast.next != null) {
            fast = fast.next;
            slow = slow.next;
        }

        ListNode newHead = slow.next;
        slow.next = null;
        fast.next = head;
        return newHead;
    }
}
```

### 6.5 栈与单调栈拓展

#### 71. 简化路径

**题意**：把 Unix 风格的绝对路径简化，去掉多余的 `/`、`.` 和 `..`。

**示例**：`path="/a/./b/../../c/"` -> `"/c"`。

**详解**：按 `/` 分割路径。`.` 和空串忽略，普通目录入栈，`..` 弹出栈顶目录。最后用 `/` 把栈中目录重新拼起来。

```java
class Solution {
    public String simplifyPath(String path) {
        Deque<String> stack = new ArrayDeque<>();
        for (String part : path.split("/")) {
            if (part.isEmpty() || part.equals(".")) {
                continue;
            } else if (part.equals("..")) {
                if (!stack.isEmpty()) stack.removeLast();
            } else {
                stack.addLast(part);
            }
        }

        StringBuilder answer = new StringBuilder();
        for (String dir : stack) {
            answer.append("/").append(dir);
        }
        return answer.length() == 0 ? "/" : answer.toString();
    }
}
```

#### 150. 逆波兰表达式求值

**题意**：根据后缀表达式计算值，运算符包括加、减、乘、除。

**示例**：`tokens=["2","1","+","3","*"]` -> `9`，等价于 `(2+1)*3`。

**详解**：遇到数字就入栈；遇到运算符就弹出栈顶两个数，注意先弹出的是右操作数，后弹出的是左操作数，计算后把结果压回栈。

```java
class Solution {
    public int evalRPN(String[] tokens) {
        Deque<Integer> stack = new ArrayDeque<>();
        for (String token : tokens) {
            if (token.equals("+") || token.equals("-")
                    || token.equals("*") || token.equals("/")) {
                int right = stack.pop();
                int left = stack.pop();
                if (token.equals("+")) stack.push(left + right);
                else if (token.equals("-")) stack.push(left - right);
                else if (token.equals("*")) stack.push(left * right);
                else stack.push(left / right);
            } else {
                stack.push(Integer.parseInt(token));
            }
        }
        return stack.pop();
    }
}
```

#### 224. 基本计算器

**题意**：计算只包含加、减、括号和空格的表达式结果。

**示例**：`s="(1+(4+5+2)-3)+(6+8)"` -> `23`。

**详解**：遍历时维护当前数字、当前符号和当前结果。遇到左括号时，把外层结果和外层符号压栈，进入新一层；遇到右括号时，弹出外层状态并合并当前结果。

```java
class Solution {
    public int calculate(String s) {
        Deque<Integer> stack = new ArrayDeque<>();
        int result = 0;
        int number = 0;
        int sign = 1;

        for (char c : s.toCharArray()) {
            if (Character.isDigit(c)) {
                number = number * 10 + (c - '0');
            } else if (c == '+' || c == '-') {
                result += sign * number;
                sign = (c == '+') ? 1 : -1;
                number = 0;
            } else if (c == '(') {
                stack.push(result);
                stack.push(sign);
                result = 0;
                sign = 1;
                number = 0;
            } else if (c == ')') {
                result += sign * number;
                number = 0;
                int outerSign = stack.pop();
                int outerResult = stack.pop();
                result = outerResult + outerSign * result;
                sign = 1;
            }
        }
        return result + sign * number;
    }
}
```

#### 227. 基本计算器 II

**题意**：计算包含加、减、乘、除的表达式，乘除优先级高于加减。

**示例**：`s="3+2*2"` -> `7`。

**详解**：用一个栈暂存加减项。遇到数字时先算出完整数字；遇到运算符时，按前一个运算符处理当前数字：乘除直接作用于栈顶，加减则把带符号的数入栈。最后把栈中所有数相加。

```java
class Solution {
    public int calculate(String s) {
        Deque<Integer> stack = new ArrayDeque<>();
        int number = 0;
        char sign = '+';

        for (int i = 0; i <= s.length(); i++) {
            char c = (i < s.length()) ? s.charAt(i) : '#';
            if (Character.isDigit(c)) {
                number = number * 10 + (c - '0');
            } else if (c != ' ') {
                if (sign == '+') {
                    stack.push(number);
                } else if (sign == '-') {
                    stack.push(-number);
                } else if (sign == '*') {
                    stack.push(stack.pop() * number);
                } else if (sign == '/') {
                    stack.push(stack.pop() / number);
                }
                sign = c;
                number = 0;
            }
        }

        int answer = 0;
        while (!stack.isEmpty()) {
            answer += stack.pop();
        }
        return answer;
    }
}
```

#### 496. 下一个更大元素 I

**题意**：对 nums1 中的每个元素，在 nums2 中找到它右边第一个更大的元素。

**示例**：`nums1=[4,1,2], nums2=[1,3,4,2]` -> `[-1,3,-1]`。

**详解**：先用单调栈预处理 nums2，记录每个元素右边第一个更大值；然后用哈希表快速回答 nums1 的查询。

```java
class Solution {
    public int[] nextGreaterElement(int[] nums1, int[] nums2) {
        Map<Integer, Integer> next = new HashMap<>();
        Deque<Integer> stack = new ArrayDeque<>();

        for (int x : nums2) {
            while (!stack.isEmpty() && stack.peek() < x) {
                next.put(stack.pop(), x);
            }
            stack.push(x);
        }

        int[] answer = new int[nums1.length];
        for (int i = 0; i < nums1.length; i++) {
            answer[i] = next.getOrDefault(nums1[i], -1);
        }
        return answer;
    }
}
```

#### 503. 下一个更大元素 II

**题意**：在循环数组中，为每个元素找右边第一个更大的元素；找不到返回 -1。

**示例**：`nums=[1,2,1]` -> `[2,-1,2]`。

**详解**：把数组逻辑上看成两倍长度，从后往前遍历。单调栈保存右侧更大的候选，因为循环了两遍，栈顶就是当前元素在循环意义下的下一个更大值。

```java
class Solution {
    public int[] nextGreaterElements(int[] nums) {
        int n = nums.length;
        int[] answer = new int[n];
        Arrays.fill(answer, -1);
        Deque<Integer> stack = new ArrayDeque<>();

        for (int i = 2 * n - 1; i >= 0; i--) {
            int index = i % n;
            while (!stack.isEmpty() && nums[stack.peek()] <= nums[index]) {
                stack.pop();
            }
            if (i < n && !stack.isEmpty()) {
                answer[index] = nums[stack.peek()];
            }
            stack.push(index);
        }
        return answer;
    }
}
```

#### 901. 股票价格跨度

**题意**：每次输入当天股价，返回从今天开始往前连续有多少天价格小于等于今天的价格。

**示例**：连续输入 `[100,80,60,70,60,75,85]` -> 输出 `[1,1,1,2,1,4,6]`。

**详解**：栈中保存 `(价格, 该价格覆盖的跨度)`。新价格会把栈顶所有小于等于它的价格合并成一个更大的跨度，最后栈顶就是今天答案。

```java
class StockSpanner {
    private final Deque<int[]> stack = new ArrayDeque<>();

    public StockSpanner() {
    }

    public int next(int price) {
        int span = 1;
        while (!stack.isEmpty() && stack.peek()[0] <= price) {
            span += stack.pop()[1];
        }
        stack.push(new int[]{price, span});
        return span;
    }
}
```

#### 85. 最大矩形

**题意**：在只包含 `'0'` 和 `'1'` 的矩阵中，求全为 `'1'` 的最大矩形面积。

**示例**：`matrix=[["1","0","1","0","0"],["1","0","1","1","1"],["1","1","1","1","1"],["1","0","0","1","0"]]` -> `6`。

**详解**：逐行把矩阵看成柱状图：某列连续 1 的数量就是柱子高度。每一行都用第 84 题的单调栈求一次最大矩形面积，取全局最大值。

```java
class Solution {
    public int maximalRectangle(char[][] matrix) {
        if (matrix == null || matrix.length == 0) return 0;
        int rows = matrix.length;
        int cols = matrix[0].length;
        int[] heights = new int[cols];
        int answer = 0;

        for (int i = 0; i < rows; i++) {
            for (int j = 0; j < cols; j++) {
                heights[j] = (matrix[i][j] == '1') ? heights[j] + 1 : 0;
            }

            Deque<Integer> stack = new ArrayDeque<>();
            for (int j = 0; j <= cols; j++) {
                int current = (j == cols) ? 0 : heights[j];
                while (!stack.isEmpty() && heights[stack.peek()] > current) {
                    int height = heights[stack.pop()];
                    int width = stack.isEmpty() ? j : j - stack.peek() - 1;
                    answer = Math.max(answer, height * width);
                }
                stack.push(j);
            }
        }
        return answer;
    }
}
```

### 6.6 二分查找拓展

#### 69. x 的平方根

**题意**：求非负整数 x 的平方根，只保留整数部分。

**示例**：`x=8` -> `2`，因为 `2²=4≤8`，而 `3²=9>8`。

**详解**：在 0 到 x 之间二分答案。计算平方时用 `long` 防止溢出，找最大的 mid 满足 `mid*mid <= x`。

```java
class Solution {
    public int mySqrt(int x) {
        int left = 0;
        int right = x;
        int answer = 0;

        while (left <= right) {
            int mid = left + (right - left) / 2;
            long square = (long) mid * mid;
            if (square <= x) {
                answer = mid;
                left = mid + 1;
            } else {
                right = mid - 1;
            }
        }
        return answer;
    }
}
```

#### 278. 第一个错误的版本

**题意**：版本号从 1 到 n，某个版本开始之后全部错误，找出第一个错误版本。

**示例**：`n=5`，若版本 4 是第一个错误版本，返回 `4`。

**详解**：答案具有单调性：错误版本及其之后都为 true。二分时如果 mid 是错误版本，答案在左半或就是 mid；否则答案一定在右半。

```java
public class Solution extends VersionControl {
    public int firstBadVersion(int n) {
        int left = 1;
        int right = n;
        while (left < right) {
            int mid = left + (right - left) / 2;
            if (isBadVersion(mid)) {
                right = mid;
            } else {
                left = mid + 1;
            }
        }
        return left;
    }
}
```

#### 162. 寻找峰值

**题意**：返回数组中任意一个峰值下标，峰值大于左右相邻元素，边界外视为负无穷。

**示例**：`nums=[1,2,3,1]` -> `2`，因为 `3` 是峰值。

**详解**：如果 `nums[mid] < nums[mid+1]`，说明右边还在上升，峰值一定在右半；否则峰值在当前或左半。每次都可以排除一半。

```java
class Solution {
    public int findPeakElement(int[] nums) {
        int left = 0;
        int right = nums.length - 1;
        while (left < right) {
            int mid = left + (right - left) / 2;
            if (nums[mid] < nums[mid + 1]) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        return left;
    }
}
```

#### 154. 寻找旋转排序数组中的最小值 II

**题意**：旋转排序数组中可能包含重复元素，求最小值。

**示例**：`nums=[2,2,2,0,1]` -> `0`。

**详解**：和 153 类似，但当 `nums[mid] == nums[right]` 时无法判断最小值在哪边，只能让 right 减一来去重。

```java
class Solution {
    public int findMin(int[] nums) {
        int left = 0;
        int right = nums.length - 1;
        while (left < right) {
            int mid = left + (right - left) / 2;
            if (nums[mid] > nums[right]) {
                left = mid + 1;
            } else if (nums[mid] < nums[right]) {
                right = mid;
            } else {
                right--;
            }
        }
        return nums[left];
    }
}
```

#### 81. 搜索旋转排序数组 II

**题意**：旋转排序数组中可能有重复元素，判断 target 是否存在。

**示例**：`nums=[2,5,6,0,0,1,2], target=0` -> `true`。

**详解**：有重复元素时，`nums[left] == nums[mid] == nums[right]` 会让左右都看起来无序，此时同时收缩两端。其余情况和 33 一样，判断哪半有序再缩范围。

```java
class Solution {
    public boolean search(int[] nums, int target) {
        int left = 0;
        int right = nums.length - 1;

        while (left <= right) {
            int mid = left + (right - left) / 2;
            if (nums[mid] == target) return true;

            if (nums[left] == nums[mid] && nums[mid] == nums[right]) {
                left++;
                right--;
            } else if (nums[left] <= nums[mid]) {
                if (target >= nums[left] && target < nums[mid]) {
                    right = mid - 1;
                } else {
                    left = mid + 1;
                }
            } else {
                if (target > nums[mid] && target <= nums[right]) {
                    left = mid + 1;
                } else {
                    right = mid - 1;
                }
            }
        }
        return false;
    }
}
```

#### 875. 爱吃香蕉的珂珂

**题意**：每小时最多吃 speed 根香蕉，每个小时只能吃一堆，求在 h 小时内吃完所有香蕉的最小速度。

**示例**：`piles=[3,6,7,11], h=8` -> `4`。

**详解**：速度越大，总时间越短，具有单调性，可以二分速度。检查某个速度时，每堆需要 `ceil(pile/speed)` 小时，总时间不超过 h 就说明速度够。

```java
class Solution {
    public int minEatingSpeed(int[] piles, int h) {
        int low = 1;
        int high = 0;
        for (int pile : piles) {
            high = Math.max(high, pile);
        }

        while (low < high) {
            int mid = low + (high - low) / 2;
            long hours = 0;
            for (int pile : piles) {
                hours += (pile + mid - 1) / mid;
            }
            if (hours <= h) {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        return low;
    }
}
```

#### 1011. 在 D 天内送达包裹的能力

**题意**：包裹必须按顺序运输，每天运输的总重量不能超过船容量，求 D 天内运完的最小容量。

**示例**：`weights=[1,2,3,4,5,6,7,8,9,10], D=5` -> `15`。

**详解**：容量越大，需要的天数越少。二分容量，下界是最大单个包裹重量，上界是所有包裹总重量。对每个容量按顺序贪心装船，计算最少天数。

```java
class Solution {
    public int shipWithinDays(int[] weights, int days) {
        int low = 0;
        int high = 0;
        for (int w : weights) {
            low = Math.max(low, w);
            high += w;
        }

        while (low < high) {
            int mid = low + (high - low) / 2;
            int usedDays = 1;
            int current = 0;

            for (int w : weights) {
                if (current + w > mid) {
                    usedDays++;
                    current = 0;
                }
                current += w;
            }

            if (usedDays <= days) {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        return low;
    }
}
```

### 6.7 二叉树拓展

#### 144. 二叉树的前序遍历

**题意**：按“根、左、右”的顺序返回二叉树节点值。

**示例**：`[1,null,2,3]` -> `[1,2,3]`。

**详解**：递归访问当前节点，再访问左子树，最后访问右子树。递归终止条件是节点为空。

```java
class Solution {
    public List<Integer> preorderTraversal(TreeNode root) {
        List<Integer> answer = new ArrayList<>();
        dfs(root, answer);
        return answer;
    }

    private void dfs(TreeNode node, List<Integer> answer) {
        if (node == null) return;
        answer.add(node.val);
        dfs(node.left, answer);
        dfs(node.right, answer);
    }
}
```

#### 145. 二叉树的后序遍历

**题意**：按“左、右、根”的顺序返回二叉树节点值。

**示例**：`[1,null,2,3]` -> `[3,2,1]`。

**详解**：递归先访问左子树，再访问右子树，最后把当前节点加入结果。

```java
class Solution {
    public List<Integer> postorderTraversal(TreeNode root) {
        List<Integer> answer = new ArrayList<>();
        dfs(root, answer);
        return answer;
    }

    private void dfs(TreeNode node, List<Integer> answer) {
        if (node == null) return;
        dfs(node.left, answer);
        dfs(node.right, answer);
        answer.add(node.val);
    }
}
```

#### 257. 二叉树的所有路径

**题意**：返回从根节点到所有叶子节点的路径，路径用 `->` 连接。

**示例**：`[1,2,3,null,5]` -> `["1->2->5","1->3"]`。

**详解**：DFS 向下走时维护当前路径字符串。走到叶子节点（左右都为空）时，把完整路径加入答案。

```java
class Solution {
    public List<String> binaryTreePaths(TreeNode root) {
        List<String> answer = new ArrayList<>();
        dfs(root, "", answer);
        return answer;
    }

    private void dfs(TreeNode node, String path, List<String> answer) {
        if (node == null) return;

        String current = path.isEmpty()
                ? String.valueOf(node.val)
                : path + "->" + node.val;

        if (node.left == null && node.right == null) {
            answer.add(current);
            return;
        }
        dfs(node.left, current, answer);
        dfs(node.right, current, answer);
    }
}
```

#### 404. 左叶子之和

**题意**：求二叉树中所有左叶子节点的值之和。左叶子是父节点的左孩子且自身没有孩子。

**示例**：`[3,9,20,null,null,15,7]` -> `24`，左叶子是 9 和 15。

**详解**：递归时带上“当前节点是否是左孩子”的标记，只有节点为空、左孩子为空、右孩子为空且标记为 true 时才计入答案。

```java
class Solution {
    public int sumOfLeftLeaves(TreeNode root) {
        return dfs(root, false);
    }

    private int dfs(TreeNode node, boolean isLeft) {
        if (node == null) return 0;
        if (node.left == null && node.right == null && isLeft) {
            return node.val;
        }
        return dfs(node.left, true) + dfs(node.right, false);
    }
}
```

#### 513. 找树左下角的值

**题意**：返回二叉树最底层最左边节点的值。

**示例**：`[1,2,3,4,null,5,6,null,null,7]` -> `7`。

**详解**：用 BFS 逐层遍历，每层第一个节点就是该层最左边的节点。不断更新答案，最后一层留下的就是整棵树最底层最左边的值。

```java
class Solution {
    public int findBottomLeftValue(TreeNode root) {
        Queue<TreeNode> queue = new ArrayDeque<>();
        queue.offer(root);
        int answer = root.val;

        while (!queue.isEmpty()) {
            int size = queue.size();
            for (int i = 0; i < size; i++) {
                TreeNode node = queue.poll();
                if (i == 0) answer = node.val;
                if (node.left != null) queue.offer(node.left);
                if (node.right != null) queue.offer(node.right);
            }
        }
        return answer;
    }
}
```

#### 515. 在每个树行中找最大值

**题意**：返回二叉树每一层的最大值。

**示例**：`[1,3,2,5,3,null,9]` -> `[1,3,9]`。

**详解**：层序遍历每一层，在处理当前层节点时维护一个最大值，这一层结束后把最大值加入答案。

```java
class Solution {
    public List<Integer> largestValues(TreeNode root) {
        List<Integer> answer = new ArrayList<>();
        if (root == null) return answer;

        Queue<TreeNode> queue = new ArrayDeque<>();
        queue.offer(root);

        while (!queue.isEmpty()) {
            int size = queue.size();
            int max = Integer.MIN_VALUE;
            for (int i = 0; i < size; i++) {
                TreeNode node = queue.poll();
                max = Math.max(max, node.val);
                if (node.left != null) queue.offer(node.left);
                if (node.right != null) queue.offer(node.right);
            }
            answer.add(max);
        }
        return answer;
    }
}
```

#### 617. 合并二叉树

**题意**：合并两棵二叉树，相同位置节点值相加，不存在的节点用另一棵树补齐。

**示例**：`root1=[1,3,2,5], root2=[2,1,3,null,4,null,7]` -> `[3,4,5,5,4,null,7]`。

**详解**：如果其中一棵树当前节点为空，直接返回另一棵树；否则把 root2 的值加到 root1，再递归合并左右子树。

```java
class Solution {
    public TreeNode mergeTrees(TreeNode root1, TreeNode root2) {
        if (root1 == null) return root2;
        if (root2 == null) return root1;

        root1.val += root2.val;
        root1.left = mergeTrees(root1.left, root2.left);
        root1.right = mergeTrees(root1.right, root2.right);
        return root1;
    }
}
```

#### 700. 二叉搜索树中的搜索

**题意**：在二叉搜索树中查找值等于 val 的节点，返回该节点；不存在返回 null。

**示例**：`root=[4,2,7,1,3], val=2` -> 返回值为 2 的节点及其子树。

**详解**：利用 BST 左小右大的性质：val 小于当前值就往左走，大于就往右走，相等就返回。

```java
class Solution {
    public TreeNode searchBST(TreeNode root, int val) {
        while (root != null) {
            if (root.val == val) {
                return root;
            } else if (val < root.val) {
                root = root.left;
            } else {
                root = root.right;
            }
        }
        return null;
    }
}
```

#### 701. 二叉搜索树中的插入操作

**题意**：把 val 插入二叉搜索树，返回插入后的根节点。

**示例**：`root=[4,2,7,1,3], val=5` -> `[4,2,7,1,3,5]`。

**详解**：按 BST 规则走到空位置：val 小于当前值去左边，大于去右边。遇到空节点就创建新节点返回，由父节点接住。

```java
class Solution {
    public TreeNode insertIntoBST(TreeNode root, int val) {
        if (root == null) return new TreeNode(val);
        if (val < root.val) {
            root.left = insertIntoBST(root.left, val);
        } else {
            root.right = insertIntoBST(root.right, val);
        }
        return root;
    }
}
```

#### 450. 删除二叉搜索树中的节点

**题意**：删除 BST 中值为 key 的节点，并保持 BST 性质。

**示例**：`root=[5,3,6,2,4,null,7], key=3` -> `[5,4,6,2,null,null,7]`。

**详解**：先递归找到 key。如果只有一个孩子，直接返回另一个孩子；如果有两个孩子，用右子树的最小节点替代当前值，再删除右子树中的那个最小节点。

```java
class Solution {
    public TreeNode deleteNode(TreeNode root, int key) {
        if (root == null) return null;

        if (key < root.val) {
            root.left = deleteNode(root.left, key);
        } else if (key > root.val) {
            root.right = deleteNode(root.right, key);
        } else {
            if (root.left == null) return root.right;
            if (root.right == null) return root.left;

            TreeNode min = root.right;
            while (min.left != null) min = min.left;
            root.val = min.val;
            root.right = deleteNode(root.right, min.val);
        }
        return root;
    }
}
```

#### 235. 二叉搜索树的最近公共祖先

**题意**：在二叉搜索树中找两个节点的最近公共祖先。

**示例**：`root=[6,2,8,0,4,7,9,null,null,3,5], p=2, q=8` -> `6`。

**详解**：利用 BST 性质。如果 p、q 都小于当前节点，说明它们在左子树；都大于当前节点，说明在右子树；如果一个在左一个在右，当前节点就是最近公共祖先。

```java
class Solution {
    public TreeNode lowestCommonAncestor(TreeNode root, TreeNode p, TreeNode q) {
        while (root != null) {
            if (p.val < root.val && q.val < root.val) {
                root = root.left;
            } else if (p.val > root.val && q.val > root.val) {
                root = root.right;
            } else {
                return root;
            }
        }
        return null;
    }
}
```

### 6.8 回溯、DFS 与 BFS 拓展

#### 77. 组合

**题意**：返回 1 到 n 中所有长度为 k 的组合。

**示例**：`n=4, k=2` -> `[[1,2],[1,3],[1,4],[2,3],[2,4],[3,4]]`。

**详解**：组合不关心顺序，所以每层从 start 开始选，下一层传 i+1。路径长度达到 k 就收集，并可以用剩余元素数量提前剪枝。

```java
class Solution {
    public List<List<Integer>> combine(int n, int k) {
        List<List<Integer>> answer = new ArrayList<>();
        dfs(1, n, k, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(int start, int n, int k, List<Integer> path,
                     List<List<Integer>> answer) {
        if (path.size() == k) {
            answer.add(new ArrayList<>(path));
            return;
        }

        for (int i = start; i <= n - (k - path.size()) + 1; i++) {
            path.add(i);
            dfs(i + 1, n, k, path, answer);
            path.remove(path.size() - 1);
        }
    }
}
```

#### 40. 组合总和 II

**题意**：每个数最多使用一次，找出所有和为 target 的组合，结果不能重复。

**示例**：`candidates=[10,1,2,7,6,1,5], target=8` -> `[[1,1,6],[1,2,5],[1,7],[2,6]]`。

**详解**：先排序，让相同数字挨在一起。同一层递归中，如果当前数和前一个数相同就跳过，避免产生重复组合；下一层从 i+1 开始，保证每个数只用一次。

```java
class Solution {
    public List<List<Integer>> combinationSum2(int[] candidates, int target) {
        Arrays.sort(candidates);
        List<List<Integer>> answer = new ArrayList<>();
        dfs(candidates, 0, target, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(int[] candidates, int start, int remain,
                     List<Integer> path, List<List<Integer>> answer) {
        if (remain == 0) {
            answer.add(new ArrayList<>(path));
            return;
        }

        for (int i = start; i < candidates.length; i++) {
            if (i > start && candidates[i] == candidates[i - 1]) continue;
            if (candidates[i] > remain) break;

            path.add(candidates[i]);
            dfs(candidates, i + 1, remain - candidates[i], path, answer);
            path.remove(path.size() - 1);
        }
    }
}
```

#### 47. 全排列 II

**题意**：数组可能有重复元素，返回所有不重复的全排列。

**示例**：`nums=[1,1,2]` -> `[[1,1,2],[1,2,1],[2,1,1]]`。

**详解**：先排序，用 used 标记哪些位置已被使用。如果当前元素和前一个元素相同，并且前一个元素还没被使用，说明在同一层出现了重复分支，直接跳过。

```java
class Solution {
    public List<List<Integer>> permuteUnique(int[] nums) {
        Arrays.sort(nums);
        boolean[] used = new boolean[nums.length];
        List<List<Integer>> answer = new ArrayList<>();
        dfs(nums, used, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(int[] nums, boolean[] used, List<Integer> path,
                     List<List<Integer>> answer) {
        if (path.size() == nums.length) {
            answer.add(new ArrayList<>(path));
            return;
        }

        for (int i = 0; i < nums.length; i++) {
            if (used[i]) continue;
            if (i > 0 && nums[i] == nums[i - 1] && !used[i - 1]) continue;

            used[i] = true;
            path.add(nums[i]);
            dfs(nums, used, path, answer);
            path.remove(path.size() - 1);
            used[i] = false;
        }
    }
}
```

#### 90. 子集 II

**题意**：数组可能有重复元素，返回所有不重复的子集。

**示例**：`nums=[1,2,2]` -> `[[],[1],[1,2],[1,2,2],[2],[2,2]]`。

**详解**：排序后使用 start 保证只往后选。同一层如果当前数和前一个数相同就跳过，避免同样的子集重复出现。

```java
class Solution {
    public List<List<Integer>> subsetsWithDup(int[] nums) {
        Arrays.sort(nums);
        List<List<Integer>> answer = new ArrayList<>();
        dfs(nums, 0, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(int[] nums, int start, List<Integer> path,
                     List<List<Integer>> answer) {
        answer.add(new ArrayList<>(path));

        for (int i = start; i < nums.length; i++) {
            if (i > start && nums[i] == nums[i - 1]) continue;
            path.add(nums[i]);
            dfs(nums, i + 1, path, answer);
            path.remove(path.size() - 1);
        }
    }
}
```

#### 93. 复原 IP 地址

**题意**：把数字字符串切分成 4 个合法的 IP 段，每段在 0 到 255 之间且不能有前导 0。

**示例**：`s="25525511135"` -> `["255.255.11.135","255.255.111.35"]`。

**详解**：DFS 枚举当前段的长度 1 到 3，检查是否合法。共切出 4 段且正好用完所有字符时收集答案；每段长度超过 1 且以 0 开头时要剪枝。

```java
class Solution {
    public List<String> restoreIpAddresses(String s) {
        List<String> answer = new ArrayList<>();
        if (s.length() > 12) return answer;
        dfs(s, 0, 0, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(String s, int start, int parts,
                     List<String> path, List<String> answer) {
        if (parts == 4) {
            if (start == s.length()) {
                answer.add(String.join(".", path));
            }
            return;
        }

        for (int len = 1; len <= 3 && start + len <= s.length(); len++) {
            if (len > 1 && s.charAt(start) == '0') break;

            String part = s.substring(start, start + len);
            if (Integer.parseInt(part) > 255) break;

            path.add(part);
            dfs(s, start + len, parts + 1, path, answer);
            path.remove(path.size() - 1);
        }
    }
}
```

#### 216. 组合总和 III

**题意**：从 1 到 9 中选 k 个互不相同的数，使它们的和等于 n，返回所有组合。

**示例**：`k=3, n=7` -> `[[1,2,4]]`。

**详解**：每层从 start 开始，下一层传 i+1 保证不重复。已经选了 k 个数或剩余和小于等于 0 时停止；和的剩余值正好为 0 且数量为 k 时收集。

```java
class Solution {
    public List<List<Integer>> combinationSum3(int k, int n) {
        List<List<Integer>> answer = new ArrayList<>();
        dfs(1, k, n, new ArrayList<>(), answer);
        return answer;
    }

    private void dfs(int start, int k, int remain,
                     List<Integer> path, List<List<Integer>> answer) {
        if (path.size() == k) {
            if (remain == 0) answer.add(new ArrayList<>(path));
            return;
        }
        if (remain <= 0) return;

        for (int i = start; i <= 9; i++) {
            path.add(i);
            dfs(i + 1, k, remain - i, path, answer);
            path.remove(path.size() - 1);
        }
    }
}
```

#### 37. 解数独

**题意**：填写数独空格，使每一行、每一列、每个 3×3 宫格都包含 1 到 9 且不重复。

**示例**：输入一个含 `.` 空格的数独棋盘 -> 输出填满后的合法棋盘。

**详解**：找到第一个空格，尝试填入 1 到 9。每次填数前检查所在行、列、九宫格是否冲突；能继续递归填完就返回 true，否则撤销当前选择。

```java
class Solution {
    public void solveSudoku(char[][] board) {
        solve(board);
    }

    private boolean solve(char[][] board) {
        for (int row = 0; row < 9; row++) {
            for (int col = 0; col < 9; col++) {
                if (board[row][col] != '.') continue;

                for (char c = '1'; c <= '9'; c++) {
                    if (!valid(board, row, col, c)) continue;
                    board[row][col] = c;
                    if (solve(board)) return true;
                    board[row][col] = '.';
                }
                return false;
            }
        }
        return true;
    }

    private boolean valid(char[][] board, int row, int col, char c) {
        for (int i = 0; i < 9; i++) {
            if (board[row][i] == c || board[i][col] == c) return false;
        }
        int startRow = (row / 3) * 3;
        int startCol = (col / 3) * 3;
        for (int i = startRow; i < startRow + 3; i++) {
            for (int j = startCol; j < startCol + 3; j++) {
                if (board[i][j] == c) return false;
            }
        }
        return true;
    }
}
```

#### 130. 被围绕的区域

**题意**：把被 `'X'` 完全包围的 `'O'` 改成 `'X'`，边界上的 `'O'` 及其相连区域不能被包围。

**示例**：`[["X","X","X","X"],["X","O","O","X"],["X","X","O","X"],["X","O","X","X"]]` -> `[["X","X","X","X"],["X","X","X","X"],["X","X","X","X"],["X","O","X","X"]]`。

**详解**：从四条边界上的 `'O'` 出发 DFS，把所有能到达边界的 `'O'` 先标记成 `'#'`。遍历结束后，剩下的 `'O'` 都是被包围的，改为 `'X'`，再把 `'#'` 恢复成 `'O'`。

```java
class Solution {
    public void solve(char[][] board) {
        int rows = board.length;
        int cols = board[0].length;

        for (int i = 0; i < rows; i++) {
            dfs(board, i, 0);
            dfs(board, i, cols - 1);
        }
        for (int j = 0; j < cols; j++) {
            dfs(board, 0, j);
            dfs(board, rows - 1, j);
        }

        for (int i = 0; i < rows; i++) {
            for (int j = 0; j < cols; j++) {
                if (board[i][j] == 'O') board[i][j] = 'X';
                else if (board[i][j] == '#') board[i][j] = 'O';
            }
        }
    }

    private void dfs(char[][] board, int row, int col) {
        if (row < 0 || row >= board.length || col < 0 || col >= board[0].length
                || board[row][col] != 'O') {
            return;
        }
        board[row][col] = '#';
        dfs(board, row + 1, col);
        dfs(board, row - 1, col);
        dfs(board, row, col + 1);
        dfs(board, row, col - 1);
    }
}
```

#### 695. 岛屿的最大面积

**题意**：统计二维网格中面积最大的岛屿面积，1 是陆地，上下左右相连算同一座岛。

**示例**：`grid=[[0,0,1,0,0,0,0,1,0,0,0,0,0],[0,0,0,0,0,0,0,1,1,1,0,0,0],[0,1,1,0,1,0,0,0,0,0,0,0,0],[0,1,0,0,1,1,0,0,1,0,1,0,0],[0,1,0,0,1,1,0,0,1,1,1,0,0]]` -> `6`。更简单的示例：`[[1,1,0],[1,0,0],[0,0,1]]` -> `3`。

**详解**：遍历每个陆地格子，用 DFS 向四个方向扩展并标记为 0，同时统计经过的陆地数量，最后取最大值。

```java
class Solution {
    public int maxAreaOfIsland(int[][] grid) {
        int answer = 0;
        for (int i = 0; i < grid.length; i++) {
            for (int j = 0; j < grid[0].length; j++) {
                if (grid[i][j] == 1) {
                    answer = Math.max(answer, dfs(grid, i, j));
                }
            }
        }
        return answer;
    }

    private int dfs(int[][] grid, int row, int col) {
        if (row < 0 || row >= grid.length || col < 0 || col >= grid[0].length
                || grid[row][col] == 0) {
            return 0;
        }
        grid[row][col] = 0;
        return 1 + dfs(grid, row + 1, col)
                + dfs(grid, row - 1, col)
                + dfs(grid, row, col + 1)
                + dfs(grid, row, col - 1);
    }
}
```

#### 417. 太平洋大西洋水流问题

**题意**：网格表示高度，水只能流向高度不超过当前格子的相邻格子。找出哪些位置的水既能流到左上边界的太平洋，也能流到右下边界的大西洋。

**示例**：`heights=[[1,2,2,3,5],[3,2,3,4,4],[2,4,5,3,1],[6,7,1,4,5],[5,1,1,2,4]]` -> `[[0,4],[1,3],[1,4],[2,2],[3,0],[3,1],[4,0]]`。

**详解**：反过来想：从太平洋和大西洋边界向内做 DFS，能走到的地方就是水流能到达相应海洋的地方。相邻格子高度不低于当前格子才能逆流而上，分别记录两个布尔矩阵后取交集。

```java
class Solution {
    public List<List<Integer>> pacificAtlantic(int[][] heights) {
        int rows = heights.length;
        int cols = heights[0].length;
        boolean[][] pacific = new boolean[rows][cols];
        boolean[][] atlantic = new boolean[rows][cols];

        for (int i = 0; i < rows; i++) {
            dfs(heights, i, 0, pacific);
            dfs(heights, i, cols - 1, atlantic);
        }
        for (int j = 0; j < cols; j++) {
            dfs(heights, 0, j, pacific);
            dfs(heights, rows - 1, j, atlantic);
        }

        List<List<Integer>> answer = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            for (int j = 0; j < cols; j++) {
                if (pacific[i][j] && atlantic[i][j]) {
                    answer.add(Arrays.asList(i, j));
                }
            }
        }
        return answer;
    }

    private void dfs(int[][] heights, int row, int col, boolean[][] ocean) {
        if (row < 0 || row >= heights.length || col < 0 || col >= heights[0].length
                || ocean[row][col]) {
            return;
        }
        ocean[row][col] = true;
        if (row > 0 && heights[row - 1][col] >= heights[row][col]) {
            dfs(heights, row - 1, col, ocean);
        }
        if (row + 1 < heights.length && heights[row + 1][col] >= heights[row][col]) {
            dfs(heights, row + 1, col, ocean);
        }
        if (col > 0 && heights[row][col - 1] >= heights[row][col]) {
            dfs(heights, row, col - 1, ocean);
        }
        if (col + 1 < heights[0].length && heights[row][col + 1] >= heights[row][col]) {
            dfs(heights, row, col + 1, ocean);
        }
    }
}
```

#### 210. 课程表 II

**题意**：课程之间存在先修关系，返回一种能修完所有课程的顺序；有环则返回空数组。

**示例**：`numCourses=4, prerequisites=[[1,0],[2,0],[3,1],[3,2]]` -> `[0,1,2,3]`（或其他合法顺序）。

**详解**：用拓扑排序。把所有入度为 0 的课程入队，依次出队加入结果，并把它们的后续课程入度减一；入度变成 0 的继续入队。最后如果结果包含全部课程，就说明无环。

```java
class Solution {
    public int[] findOrder(int numCourses, int[][] prerequisites) {
        List<List<Integer>> graph = new ArrayList<>();
        for (int i = 0; i < numCourses; i++) graph.add(new ArrayList<>());

        int[] indegree = new int[numCourses];
        for (int[] p : prerequisites) {
            graph.get(p[1]).add(p[0]);
            indegree[p[0]]++;
        }

        Queue<Integer> queue = new ArrayDeque<>();
        for (int i = 0; i < numCourses; i++) {
            if (indegree[i] == 0) queue.offer(i);
        }

        int[] order = new int[numCourses];
        int index = 0;
        while (!queue.isEmpty()) {
            int course = queue.poll();
            order[index++] = course;
            for (int next : graph.get(course)) {
                if (--indegree[next] == 0) queue.offer(next);
            }
        }
        return index == numCourses ? order : new int[0];
    }
}
```

#### 310. 最小高度树

**题意**：给定一棵树，选择哪个节点作为根，能使树的高度最小，返回所有这样的根节点。

**示例**：`n=6, edges=[[3,0],[3,1],[3,2],[3,4],[5,4]]` -> `[3,4]`。

**详解**：最小高度树的根一定在树的中心。不断删除所有叶子节点，像剥洋葱一样向内收缩，最后剩下的 1 个或 2 个节点就是所有答案。

```java
class Solution {
    public List<Integer> findMinHeightTrees(int n, int[][] edges) {
        List<Integer> answer = new ArrayList<>();
        if (n <= 2) {
            for (int i = 0; i < n; i++) answer.add(i);
            return answer;
        }

        List<List<Integer>> graph = new ArrayList<>();
        int[] degree = new int[n];
        for (int i = 0; i < n; i++) graph.add(new ArrayList<>());
        for (int[] edge : edges) {
            graph.get(edge[0]).add(edge[1]);
            graph.get(edge[1]).add(edge[0]);
            degree[edge[0]]++;
            degree[edge[1]]++;
        }

        Queue<Integer> leaves = new ArrayDeque<>();
        for (int i = 0; i < n; i++) {
            if (degree[i] == 1) leaves.offer(i);
        }

        int remaining = n;
        while (remaining > 2) {
            int size = leaves.size();
            remaining -= size;
            for (int i = 0; i < size; i++) {
                int leaf = leaves.poll();
                for (int next : graph.get(leaf)) {
                    if (--degree[next] == 1) {
                        leaves.offer(next);
                    }
                }
            }
        }
        answer.addAll(leaves);
        return answer;
    }
}
```

### 6.9 动态规划拓展

#### 509. 斐波那契数

**题意**：计算第 n 个斐波那契数，`F(0)=0, F(1)=1, F(n)=F(n-1)+F(n-2)`。

**示例**：`n=4` -> `3`。

**详解**：只依赖前两项，所以用两个变量滚动更新，不需要 DP 数组。

```java
class Solution {
    public int fib(int n) {
        if (n < 2) return n;
        int first = 0;
        int second = 1;
        for (int i = 2; i <= n; i++) {
            int third = first + second;
            first = second;
            second = third;
        }
        return second;
    }
}
```

#### 746. 使用最小花费爬楼梯

**题意**：每个台阶有向上爬的费用，可以从第 0 或第 1 阶开始，每次走 1 或 2 阶，求到达楼顶的最小花费。

**示例**：`cost=[10,15,20]` -> `15`。

**详解**：到达第 i 阶的最小花费，等于前两阶的花费加上当前阶费用的较小值。用两个变量滚动保存前两阶结果。

```java
class Solution {
    public int minCostClimbingStairs(int[] cost) {
        int previousTwo = 0;
        int previousOne = 0;
        for (int i = 2; i <= cost.length; i++) {
            int current = Math.min(previousOne + cost[i - 1],
                    previousTwo + cost[i - 2]);
            previousTwo = previousOne;
            previousOne = current;
        }
        return previousOne;
    }
}
```

#### 63. 不同路径 II

**题意**：网格中有障碍物，求从左上角到右下角的不同路径数，不能经过障碍。

**示例**：`grid=[[0,0,0],[0,1,0],[0,0,0]]` -> `2`。

**详解**：仍用“上 + 左”，但遇到障碍格时路径数置为 0。起点被障碍挡住时直接返回 0。

```java
class Solution {
    public int uniquePathsWithObstacles(int[][] obstacleGrid) {
        int rows = obstacleGrid.length;
        int cols = obstacleGrid[0].length;
        if (obstacleGrid[0][0] == 1) return 0;

        int[][] dp = new int[rows][cols];
        dp[0][0] = 1;

        for (int i = 0; i < rows; i++) {
            for (int j = 0; j < cols; j++) {
                if (obstacleGrid[i][j] == 1) {
                    dp[i][j] = 0;
                    continue;
                }
                if (i > 0) dp[i][j] += dp[i - 1][j];
                if (j > 0) dp[i][j] += dp[i][j - 1];
            }
        }
        return dp[rows - 1][cols - 1];
    }
}
```

#### 91. 解码方法

**题意**：数字字符串按 A=1 到 Z=26 解码，求一共有多少种解码方式。

**示例**：`s="226"` -> `3`，分别是 `BBF`、`VF`、`BZ`。

**详解**：看最后一个字符或最后两个字符：最后一位不是 0 可以单独解码，贡献 `dp[i-1]`；最后两位在 10 到 26 之间可以合并解码，贡献 `dp[i-2]`。

```java
class Solution {
    public int numDecodings(String s) {
        if (s == null || s.isEmpty() || s.charAt(0) == '0') return 0;

        int n = s.length();
        int[] dp = new int[n + 1];
        dp[0] = 1;
        dp[1] = 1;

        for (int i = 2; i <= n; i++) {
            int one = s.charAt(i - 1) - '0';
            if (one != 0) {
                dp[i] += dp[i - 1];
            }
            int two = (s.charAt(i - 2) - '0') * 10 + one;
            if (two >= 10 && two <= 26) {
                dp[i] += dp[i - 2];
            }
        }
        return dp[n];
    }
}
```

#### 120. 三角形最小路径和

**题意**：从三角形顶部出发，每次只能移动到下一行相邻的两个位置，求到底部的最小路径和。

**示例**：`triangle=[[2],[3,4],[6,5,7],[4,1,8,3]]` -> `11`，路径为 `2->3->5->1`。

**详解**：从底部向上计算。每个位置的最小路径和等于自身值加上下方两个相邻位置中的较小值，最后顶部就是答案。

```java
class Solution {
    public int minimumTotal(List<List<Integer>> triangle) {
        for (int i = triangle.size() - 2; i >= 0; i--) {
            for (int j = 0; j <= i; j++) {
                int minBelow = Math.min(triangle.get(i + 1).get(j),
                        triangle.get(i + 1).get(j + 1));
                triangle.get(i).set(j, triangle.get(i).get(j) + minBelow);
            }
        }
        return triangle.get(0).get(0);
    }
}
```

#### 221. 最大正方形

**题意**：在只包含 `'0'` 和 `'1'` 的矩阵中，求全为 `'1'` 的最大正方形面积。

**示例**：`matrix=[["1","0","1","0","0"],["1","0","1","1","1"],["1","1","1","1","1"],["1","0","0","1","0"]]` -> `4`。

**详解**：如果当前格是 1，以它为右下角的最大正方形边长等于左上、上、左三个位置的最小值加一。记录最大边长，面积就是边长的平方。

```java
class Solution {
    public int maximalSquare(char[][] matrix) {
        int rows = matrix.length;
        int cols = matrix[0].length;
        int[][] dp = new int[rows + 1][cols + 1];
        int maxSide = 0;

        for (int i = 1; i <= rows; i++) {
            for (int j = 1; j <= cols; j++) {
                if (matrix[i - 1][j - 1] == '1') {
                    dp[i][j] = 1 + Math.min(dp[i - 1][j],
                            Math.min(dp[i - 1][j - 1], dp[i][j - 1]));
                    maxSide = Math.max(maxSide, dp[i][j]);
                }
            }
        }
        return maxSide * maxSide;
    }
}
```

#### 309. 买卖股票的最佳时机含冷冻期

**题意**：可以多次买卖股票，但卖出后第二天不能买入，求最大利润。

**示例**：`prices=[1,2,3,0,2]` -> `3`。

**详解**：维护三个状态：持有股票、今天刚卖出、空仓且不在冷冻期。更新时注意：今天持有只能来自昨天持有或昨天空仓买入；今天卖出来自昨天持有；今天空仓来自昨天空仓或昨天卖出后进入冷冻期。

```java
class Solution {
    public int maxProfit(int[] prices) {
        int sold = 0;
        int held = Integer.MIN_VALUE;
        int rest = 0;

        for (int price : prices) {
            int previousSold = sold;
            sold = held + price;
            held = Math.max(held, rest - price);
            rest = Math.max(rest, previousSold);
        }
        return Math.max(sold, rest);
    }
}
```

#### 337. 打家劫舍 III

**题意**：二叉树节点有价值，不能同时偷相邻的父子节点，求最大收益。

**示例**：`root=[3,2,3,null,3,null,1]` -> `7`。

**详解**：每个节点返回两个值：偷当前节点的最大值、不偷当前节点的最大值。偷当前节点时，左右孩子都不能偷；不偷当前节点时，左右孩子各自取偷或不偷的较大值。

```java
class Solution {
    public int rob(TreeNode root) {
        int[] result = dfs(root);
        return Math.max(result[0], result[1]);
    }

    private int[] dfs(TreeNode node) {
        if (node == null) return new int[]{0, 0};
        int[] left = dfs(node.left);
        int[] right = dfs(node.right);

        int rob = node.val + left[1] + right[1];
        int notRob = Math.max(left[0], left[1]) + Math.max(right[0], right[1]);
        return new int[]{rob, notRob};
    }
}
```

#### 213. 打家劫舍 II

**题意**：房子围成一圈，相邻房子不能同时偷，求最大收益。

**示例**：`nums=[2,3,2]` -> `3`。

**详解**：首尾房子相邻，不能同时偷。可以分成两种情况：不偷最后一间，做一次线性打家劫舍；或不偷第一间，再做一次。两者取最大值。

```java
class Solution {
    public int rob(int[] nums) {
        if (nums.length == 1) return nums[0];
        return Math.max(robRange(nums, 0, nums.length - 2),
                robRange(nums, 1, nums.length - 1));
    }

    private int robRange(int[] nums, int left, int right) {
        int previousTwo = 0;
        int previousOne = 0;
        for (int i = left; i <= right; i++) {
            int current = Math.max(previousOne, previousTwo + nums[i]);
            previousTwo = previousOne;
            previousOne = current;
        }
        return previousOne;
    }
}
```

#### 377. 组合总和 IV

**题意**：从数组中选数（顺序不同算不同方案），求和为 target 的组合数。

**示例**：`nums=[1,2,3], target=4` -> `7`。

**详解**：`dp[i]` 表示和为 i 的方案数。枚举最后一枚选的数 num，若 num 不超过 i，则方案数加上 `dp[i-num]`。外层遍历目标值，保证组合顺序不同会被分别计数。

```java
class Solution {
    public int combinationSum4(int[] nums, int target) {
        int[] dp = new int[target + 1];
        dp[0] = 1;

        for (int i = 1; i <= target; i++) {
            for (int num : nums) {
                if (num <= i) {
                    dp[i] += dp[i - num];
                }
            }
        }
        return dp[target];
    }
}
```

#### 494. 目标和

**题意**：给每个数前面加 `+` 或 `-`，使表达式结果等于 target，求方案数。

**示例**：`nums=[1,1,1,1,1], target=3` -> `5`。

**详解**：设加正号的数和为 P，加负号的数和为 N，则 `P+N=sum`，`P-N=target`，所以 `P=(sum+target)/2`。问题转化为选一些数使它们的和等于 P 的 0/1 背包方案数。

```java
class Solution {
    public int findTargetSumWays(int[] nums, int target) {
        int sum = 0;
        for (int x : nums) sum += x;
        if (Math.abs(target) > sum || ((sum + target) & 1) != 0) return 0;

        int bag = (sum + target) / 2;
        int[] dp = new int[bag + 1];
        dp[0] = 1;

        for (int x : nums) {
            for (int j = bag; j >= x; j--) {
                dp[j] += dp[j - x];
            }
        }
        return dp[bag];
    }
}
```

#### 518. 零钱兑换 II

**题意**：给定硬币面额和总金额，求凑出总金额的硬币组合数，硬币可以无限使用。

**示例**：`amount=5, coins=[1,2,5]` -> `4`。

**详解**：这是完全背包，外层遍历硬币、内层正序遍历金额，保证每种硬币可以被重复选，同时组合不因顺序不同而重复计数。

```java
class Solution {
    public int change(int amount, int[] coins) {
        int[] dp = new int[amount + 1];
        dp[0] = 1;

        for (int coin : coins) {
            for (int j = coin; j <= amount; j++) {
                dp[j] += dp[j - coin];
            }
        }
        return dp[amount];
    }
}
```

#### 674. 最长连续递增序列

**题意**：求数组中最长连续递增子序列的长度，要求元素在原数组中相邻。

**示例**：`nums=[1,3,5,4,7]` -> `3`，连续递增序列是 `1,3,5`。

**详解**：只要当前数大于前一个数，当前递增长度就加一；否则从 1 重新开始。遍历时维护全局最大值。

```java
class Solution {
    public int findLengthOfLCIS(int[] nums) {
        int current = 1;
        int answer = 1;

        for (int i = 1; i < nums.length; i++) {
            if (nums[i] > nums[i - 1]) {
                current++;
            } else {
                current = 1;
            }
            answer = Math.max(answer, current);
        }
        return answer;
    }
}
```

#### 673. 最长递增子序列的个数

**题意**：求最长递增子序列的个数。

**示例**：`nums=[1,3,5,4,7]` -> `2`。

**详解**：同时维护每个位置作为结尾的最长长度 len 和达到该长度的方案数 count。遍历前面的较小元素：如果能得到更长长度，就继承它的 count；如果长度相同，就把 count 累加。

```java
class Solution {
    public int findNumberOfLIS(int[] nums) {
        int n = nums.length;
        int[] len = new int[n];
        int[] count = new int[n];
        int maxLen = 0;

        for (int i = 0; i < n; i++) {
            len[i] = 1;
            count[i] = 1;
            for (int j = 0; j < i; j++) {
                if (nums[j] < nums[i]) {
                    if (len[j] + 1 > len[i]) {
                        len[i] = len[j] + 1;
                        count[i] = count[j];
                    } else if (len[j] + 1 == len[i]) {
                        count[i] += count[j];
                    }
                }
            }
            maxLen = Math.max(maxLen, len[i]);
        }

        int answer = 0;
        for (int i = 0; i < n; i++) {
            if (len[i] == maxLen) answer += count[i];
        }
        return answer;
    }
}
```

#### 1035. 不相交的线

**题意**：两个数组之间连线，相同的数才能连，且每条线不能交叉，求最多能连多少条线。

**示例**：`nums1=[1,4,2], nums2=[1,2,4]` -> `2`。

**详解**：不交叉的连线本质上就是两个数组的最长公共子序列，所以和 1143 完全同型：相等取左上 +1，不等取上、左最大值。

```java
class Solution {
    public int maxUncrossedLines(int[] nums1, int[] nums2) {
        int m = nums1.length;
        int n = nums2.length;
        int[][] dp = new int[m + 1][n + 1];

        for (int i = 1; i <= m; i++) {
            for (int j = 1; j <= n; j++) {
                if (nums1[i - 1] == nums2[j - 1]) {
                    dp[i][j] = dp[i - 1][j - 1] + 1;
                } else {
                    dp[i][j] = Math.max(dp[i - 1][j], dp[i][j - 1]);
                }
            }
        }
        return dp[m][n];
    }
}
```

#### 583. 两个字符串的删除操作

**题意**：每次可以删除 word1 或 word2 中的一个字符，求使两个字符串相等的最少删除次数。

**示例**：`word1="sea", word2="eat"` -> `2`。

**详解**：两个字符串最终保留下来的部分一定是最长公共子序列。设公共子序列长度为 L，则删除次数为 `word1.length + word2.length - 2*L`。

```java
class Solution {
    public int minDistance(String word1, String word2) {
        int m = word1.length();
        int n = word2.length();
        int[][] dp = new int[m + 1][n + 1];

        for (int i = 1; i <= m; i++) {
            for (int j = 1; j <= n; j++) {
                if (word1.charAt(i - 1) == word2.charAt(j - 1)) {
                    dp[i][j] = dp[i - 1][j - 1] + 1;
                } else {
                    dp[i][j] = Math.max(dp[i - 1][j], dp[i][j - 1]);
                }
            }
        }
        return m + n - 2 * dp[m][n];
    }
}
```

### 6.10 贪心、堆与设计题拓展

#### 57. 插入区间

**题意**：给定一组不重叠且有序的区间，插入一个新区间，保持有序且合并重叠部分。

**示例**：`intervals=[[1,3],[6,9]], newInterval=[2,5]` -> `[[1,5],[6,9]]`。

**详解**：先把完全在新区间左边的区间直接加入结果；然后把与新区间重叠的区间全部合并，更新新区间的左右端点；最后加入剩余区间。

```java
class Solution {
    public int[][] insert(int[][] intervals, int[] newInterval) {
        List<int[]> answer = new ArrayList<>();
        int i = 0;
        int n = intervals.length;

        while (i < n && intervals[i][1] < newInterval[0]) {
            answer.add(intervals[i++]);
        }

        int start = newInterval[0];
        int end = newInterval[1];
        while (i < n && intervals[i][0] <= end) {
            start = Math.min(start, intervals[i][0]);
            end = Math.max(end, intervals[i][1]);
            i++;
        }
        answer.add(new int[]{start, end});

        while (i < n) {
            answer.add(intervals[i++]);
        }
        return answer.toArray(new int[answer.size()][]);
    }
}
```

#### 452. 用最少数量的箭引爆气球

**题意**：气球的水平范围是区间，一支箭射在某个横坐标，可以引爆所有包含该点的气球，求最少箭数。

**示例**：`points=[[10,16],[2,8],[1,6],[7,12]]` -> `2`。

**详解**：贪心地按区间右端点排序。第一支箭放在第一个区间的右端点，能覆盖所有左端点不超过该点的气球；遇到覆盖不到的区间，再增加一支箭并放在它的右端点。

```java
class Solution {
    public int findMinArrowShots(int[][] points) {
        if (points.length == 0) return 0;
        Arrays.sort(points, (a, b) -> Integer.compare(a[1], b[1]));

        int arrows = 1;
        long end = points[0][1];
        for (int i = 1; i < points.length; i++) {
            if (points[i][0] > end) {
                arrows++;
                end = points[i][1];
            }
        }
        return arrows;
    }
}
```

#### 435. 无重叠区间

**题意**：删除最少的区间，使剩下的区间互不重叠。

**示例**：`intervals=[[1,2],[2,3],[3,4],[1,3]]` -> `1`，删除 `[1,3]`。

**详解**：为了让剩余区间尽可能多，优先选结束早的区间。按右端点排序，如果当前区间起点不小于上一个保留区间的终点，就保留它；否则删除它。

```java
class Solution {
    public int eraseOverlapIntervals(int[][] intervals) {
        if (intervals.length == 0) return 0;
        Arrays.sort(intervals, (a, b) -> Integer.compare(a[1], b[1]));

        int kept = 0;
        long end = Long.MIN_VALUE;
        for (int[] interval : intervals) {
            if (interval[0] >= end) {
                kept++;
                end = interval[1];
            }
        }
        return intervals.length - kept;
    }
}
```

#### 134. 加油站

**题意**：每个加油站提供 gas[i] 升油，到下一站消耗 cost[i] 升油，从哪个站出发能绕一圈回到起点。

**示例**：`gas=[1,2,3,4,5], cost=[3,4,5,1,2]` -> `3`。

**详解**：如果到某个站时油量变成负数，说明从当前起点到这里的任意一站出发都不可能走完这段，因此新起点至少是下一站。总油量小于总消耗时一定无解。

```java
class Solution {
    public int canCompleteCircuit(int[] gas, int[] cost) {
        int total = 0;
        int tank = 0;
        int start = 0;

        for (int i = 0; i < gas.length; i++) {
            int diff = gas[i] - cost[i];
            total += diff;
            tank += diff;

            if (tank < 0) {
                start = i + 1;
                tank = 0;
            }
        }
        return total >= 0 ? start : -1;
    }
}
```

#### 860. 柠檬水找零

**题意**：每杯柠檬水 5 美元，顾客依次付 5、10 或 20 美元，判断能否正确找零。

**示例**：`bills=[5,5,5,10,20]` -> `true`。

**详解**：收 5 美元直接留下；收 10 美元必须找 5 美元；收 20 美元优先找 10+5，因为 10 美元用途更少，没有再找 5+5+5。中途无法找零就失败。

```java
class Solution {
    public boolean lemonadeChange(int[] bills) {
        int five = 0;
        int ten = 0;

        for (int bill : bills) {
            if (bill == 5) {
                five++;
            } else if (bill == 10) {
                if (five == 0) return false;
                five--;
                ten++;
            } else {
                if (ten > 0 && five > 0) {
                    ten--;
                    five--;
                } else if (five >= 3) {
                    five -= 3;
                } else {
                    return false;
                }
            }
        }
        return true;
    }
}
```

#### 253. 会议室 II

**题意**：给定会议的开始和结束时间，求最少需要多少间会议室。

**示例**：`intervals=[[0,30],[5,10],[15,20]]` -> `2`。

**详解**：按开始时间排序，用小顶堆维护正在使用会议的结束时间。新会议开始前，如果最早结束的会议已经结束，就复用那间会议室；否则新开一间。

```java
class Solution {
    public int minMeetingRooms(int[][] intervals) {
        if (intervals == null || intervals.length == 0) return 0;
        Arrays.sort(intervals, (a, b) -> Integer.compare(a[0], b[0]));

        PriorityQueue<Integer> ends = new PriorityQueue<>();
        for (int[] interval : intervals) {
            if (!ends.isEmpty() && ends.peek() <= interval[0]) {
                ends.poll();
            }
            ends.offer(interval[1]);
        }
        return ends.size();
    }
}
```

#### 692. 前 K 个高频单词

**题意**：返回出现频率最高的前 k 个单词；频率相同按字典序排列。

**示例**：`words=["i","love","leetcode","i","love","coding"], k=2` -> `["i","love"]`。

**详解**：先用哈希表统计频率，再按“频率降序、字典序升序”排序所有单词，取前 k 个即可。

```java
class Solution {
    public List<String> topKFrequent(String[] words, int k) {
        Map<String, Integer> frequency = new HashMap<>();
        for (String word : words) {
            frequency.merge(word, 1, Integer::sum);
        }

        List<String> candidates = new ArrayList<>(frequency.keySet());
        candidates.sort((a, b) -> {
            int compare = frequency.get(b) - frequency.get(a);
            if (compare != 0) return compare;
            return a.compareTo(b);
        });
        return new ArrayList<>(candidates.subList(0, k));
    }
}
```

#### 451. 根据字符出现频率排序

**题意**：把字符串中的字符按出现频率从高到低重新排列。

**示例**：`s="tree"` -> `"eert"` 或 `"eetr"`。

**详解**：统计每个字符的频率，把字符按频率降序排序，然后按顺序重复追加对应次数。

```java
class Solution {
    public String frequencySort(String s) {
        Map<Character, Integer> frequency = new HashMap<>();
        for (char c : s.toCharArray()) {
            frequency.merge(c, 1, Integer::sum);
        }

        List<Character> characters = new ArrayList<>();
        for (char c : s.toCharArray()) {
            characters.add(c);
        }
        characters.sort((a, b) -> frequency.get(b) - frequency.get(a));

        StringBuilder answer = new StringBuilder();
        for (char c : characters) {
            answer.append(c);
        }
        return answer.toString();
    }
}
```

#### 703. 数据流中的第 K 大元素

**题意**：设计一个结构，支持不断加入数字，并返回当前数据流中第 k 大的元素。

**示例**：`KthLargest(3,[4,5,8,2]); add(3)=4; add(5)=5; add(10)=5; add(9)=8; add(4)=8`。

**详解**：维持一个大小为 k 的小顶堆，堆里保存最大的 k 个数，堆顶就是第 k 大。新元素入堆后如果超过 k 个，就删掉最小的。

```java
class KthLargest {
    private final PriorityQueue<Integer> heap = new PriorityQueue<>();
    private final int k;

    public KthLargest(int k, int[] nums) {
        this.k = k;
        for (int num : nums) {
            add(num);
        }
    }

    public int add(int val) {
        heap.offer(val);
        if (heap.size() > k) {
            heap.poll();
        }
        return heap.peek();
    }
}
```

#### 460. LFU 缓存

**题意**：设计最不经常使用缓存，淘汰访问频率最低的键；频率相同则淘汰最久未使用的键。

**示例**：`capacity=2: put(1,1), put(2,2), get(1)=1, put(3,3)` -> 淘汰 key 2，`get(2)=-1`。

**详解**：用哈希表保存 key 到节点，节点维护访问频率。再用另一个哈希表按频率维护有序集合：每个频率对应一个 LinkedHashSet，新访问的节点放到集合末尾；淘汰时取最小频率集合的第一个节点。

```java
class LFUCache {
    private static class Node {
        int key;
        int value;
        int freq;

        Node(int key, int value) {
            this.key = key;
            this.value = value;
            this.freq = 1;
        }
    }

    private final int capacity;
    private int minFreq;
    private final Map<Integer, Node> cache = new HashMap<>();
    private final Map<Integer, LinkedHashSet<Node>> buckets = new HashMap<>();

    public LFUCache(int capacity) {
        this.capacity = capacity;
    }

    public int get(int key) {
        Node node = cache.get(key);
        if (node == null) return -1;
        increaseFrequency(node);
        return node.value;
    }

    public void put(int key, int value) {
        if (capacity == 0) return;

        Node node = cache.get(key);
        if (node != null) {
            node.value = value;
            increaseFrequency(node);
            return;
        }

        if (cache.size() == capacity) {
            LinkedHashSet<Node> bucket = buckets.get(minFreq);
            Node evicted = bucket.iterator().next();
            bucket.remove(evicted);
            if (bucket.isEmpty()) buckets.remove(minFreq);
            cache.remove(evicted.key);
        }

        Node created = new Node(key, value);
        cache.put(key, created);
        buckets.computeIfAbsent(1, k -> new LinkedHashSet<>()).add(created);
        minFreq = 1;
    }

    private void increaseFrequency(Node node) {
        int oldFreq = node.freq;
        LinkedHashSet<Node> oldBucket = buckets.get(oldFreq);
        oldBucket.remove(node);

        if (oldBucket.isEmpty()) {
            buckets.remove(oldFreq);
            if (minFreq == oldFreq) {
                minFreq++;
            }
        }

        node.freq = oldFreq + 1;
        buckets.computeIfAbsent(node.freq, k -> new LinkedHashSet<>()).add(node);
    }
}
```

#### 380. O(1) 时间插入、删除和获取随机元素

**题意**：设计一个集合，支持在平均 O(1) 时间内插入、删除和随机返回一个元素。

**示例**：`insert(1)=true, remove(2)=false, insert(2)=true, getRandom()` -> 返回 1 或 2。

**详解**：数组支持 O(1) 随机访问，哈希表支持 O(1) 定位。保存 `值 -> 数组下标`。删除时把数组最后一个元素移到待删除位置，再删除末尾，避免中间删除造成移动。

```java
class RandomizedSet {
    private final Map<Integer, Integer> index = new HashMap<>();
    private final List<Integer> values = new ArrayList<>();
    private final Random random = new Random();

    public RandomizedSet() {
    }

    public boolean insert(int val) {
        if (index.containsKey(val)) return false;
        index.put(val, values.size());
        values.add(val);
        return true;
    }

    public boolean remove(int val) {
        if (!index.containsKey(val)) return false;
        int position = index.get(val);
        int last = values.get(values.size() - 1);
        values.set(position, last);
        index.put(last, position);
        values.remove(values.size() - 1);
        index.remove(val);
        return true;
    }

    public int getRandom() {
        return values.get(random.nextInt(values.size()));
    }
}
```

#### 432. 全 O(1) 的数据结构

**题意**：设计一个结构，支持增加/减少字符串计数，并以 O(1) 时间返回最大计数和最小计数的字符串。

**示例**：`inc("hello"), inc("hello")` -> max 和 min 都是 `"hello"`；再 `inc("leet")` -> max 是 `"hello"`，min 是 `"leet"`。

**详解**：按计数从小到大维护双向链表，每个链表节点对应一个计数，并用 LinkedHashSet 保存该计数的所有字符串。增加计数时把字符串移动到下一个计数桶，减少时移动到前一个计数桶，因此最大/最小计数就是链表尾/头的第一个字符串。

```java
class AllOne {
    private static class Node {
        int count;
        Set<String> keys = new LinkedHashSet<>();
        Node prev;
        Node next;

        Node(int count) {
            this.count = count;
        }
    }

    private final Node head = new Node(0);
    private final Node tail = new Node(0);
    private final Map<String, Node> map = new HashMap<>();

    public AllOne() {
        head.next = tail;
        tail.prev = head;
    }

    public void inc(String key) {
        Node node = map.get(key);
        if (node == null) {
            Node target = head.next;
            if (target == tail || target.count != 1) {
                target = new Node(1);
                insertAfter(head, target);
            }
            target.keys.add(key);
            map.put(key, target);
            return;
        }

        int oldCount = node.count;
        Node target = node.next;
        if (target == tail || target.count != oldCount + 1) {
            target = new Node(oldCount + 1);
            insertAfter(node, target);
        }
        node.keys.remove(key);
        target.keys.add(key);
        map.put(key, target);
        if (node.keys.isEmpty()) removeNode(node);
    }

    public void dec(String key) {
        Node node = map.get(key);
        int oldCount = node.count;
        node.keys.remove(key);

        if (oldCount == 1) {
            map.remove(key);
            if (node.keys.isEmpty()) removeNode(node);
            return;
        }

        Node target = node.prev;
        if (target == head || target.count != oldCount - 1) {
            target = new Node(oldCount - 1);
            insertBefore(node, target);
        }
        target.keys.add(key);
        map.put(key, target);
        if (node.keys.isEmpty()) removeNode(node);
    }

    public String getMaxKey() {
        return tail.prev == head ? "" : tail.prev.keys.iterator().next();
    }

    public String getMinKey() {
        return head.next == tail ? "" : head.next.keys.iterator().next();
    }

    private void insertAfter(Node node, Node newNode) {
        newNode.prev = node;
        newNode.next = node.next;
        node.next.prev = newNode;
        node.next = newNode;
    }

    private void insertBefore(Node node, Node newNode) {
        newNode.next = node;
        newNode.prev = node.prev;
        node.prev.next = newNode;
        node.prev = newNode;
    }

    private void removeNode(Node node) {
        node.prev.next = node.next;
        node.next.prev = node.prev;
    }
}
```
