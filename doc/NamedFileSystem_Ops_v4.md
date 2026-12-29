# NamedFileSystem 关键操作与实现流程（v4 / Ops）

> 版本：v4 草案。附录 C 的 15 项定案经 owner 确认后取代 [v3](NamedFileSystem_Ops_v3.md)，确认前 v3 仍是现行版本。
> 初稿 2026-12-27 · 2026-12-28 补充对象路径和按需求值的约束
> 定位：以**关键操作**为单位，用伪代码规定文件服务内部（fs_meta、NamedFileMgr、fs_buffer）每个操作的流程。正文全部是设计目标。
>
> 与其它文档的关系：
> - 与《NamedFileSystem_Arch_v2_Overlay_InodeDentry.md》冲突之处以本文为准；与《Reviews/ndm_v2核心设计与性能分析.md》互补。
> - [NFSP](NamedFileSystem_Protocol_v0.md) 是网络协议。它的操作落到服务内部时，语义由本文规定。
> - [ndm_gc.md](GC/ndm_gc.md) 是对象保活的权威设计。本文只规定命名空间一侧登记什么（§8）。
> - [E2E 设计稿](../src/cyfs/E2E-Design.md) 给出目标场景 G1–G8，[实现评审](Reviews/cyfs-e2e.md) 给出实测现状。
>
> 记法约定：
> - 伪代码是编号步骤。`plan:` 下的步骤在事务外执行；`commit 命令名{…}:` 下的步骤在同一个 fs_meta 写事务内执行；`post-commit:` 下的步骤在提交之后执行，必须幂等。
> - 正文不标注实现现状。已知差距统一列在附录 B，并引用实现评审的用例名。附录 B 没列的条目只表示没有发现差距，不表示已经验证。
> - **【Qn】** 标出需要 owner 确认的定案，汇总在附录 C。
> - NDM 专指 NamedDataMgr。NamedFileMgr 下文简称 Mgr。

---

## 0. 数据模型与系统不变式

### 0.1 三平面

- **路径平面（fs_meta）**：可变命名空间。`nodes`（inode）与 `dentries`（目录项），强一致。
- **对象平面（named_store）** 存放不可变内容。ObjId 包含类型，按 FileObject、DirObject、ChunkList、Chunk 各自的命名规则核验。
- **缓冲平面（fs_buffer）**：写入中文件的可变数据（基线块列表加差量），物化后回收。

路径解析的产物只有三种：**inode 引用**（可变，可进状态机）、**ObjId + inner_path**（已提交、只读，剩余路径在对象平面继续解析）、**符号链接目标**（一个路径字符串）。

按[《NamedObject 寻址与惰性求值模型》](NamedObject_Addressing_and_Lazy_Evaluation_v1.md)，`ObjId + inner_path` 是已固定起点的地址。拼接剩余段无需取对象。末端是否存在、末端 ID、属性和文件字节由不同的操作求出。该地址本身不登记持有，也不增加访问权限。

### 0.2 核心记录

```
nodes:    inode_id(PK), read_only(仅目录，只标在子树的根上), base_obj_id, state,
          rev / dirty(仅目录),
          lease_client_session / lease_seq / lease_expire_at(仅文件),
          fb_handle / closed_at, linked_* / finalized_*, ref_by, meta_json

dentries: dentry_id(PK), (parent_inode_id, name) UNIQUE,
          target_type ∈ { INODE, OBJ, TOMBSTONE, SYMLINK },
          target_inode_id / target_obj_id(OBJ 存 ObjId；SYMLINK 存目标路径), mtime

ref_log:  seq(PK), op ∈ { acquire, release }, obj_id, holder        （§8.3）

NodeState:
  目录: DirNormal（无 base）| DirOverlay（有 base；行为与 DirNormal 相同，仅作标记）
  文件: FileNormal | Working(fb_handle) | Cooling(fb_handle, closed_at) |
        Linked(obj_id, qcid, fb_handle) | Finalized(obj_id)
```

相对现有表结构的变化：新增 `nodes.dirty` 和 `ref_log` 表；`lease_seq` 的含义收紧（§1.3）；`obj_stat` 表废弃（§8）。

### 0.3 系统不变式（所有操作必须维护）

- **I1 严格树，无 hardlink**：一个 inode 至多被一个 INODE 型 dentry 引用。由部分唯一索引 `uniq_inode_target` 强制，并用 `nodes.ref_by`（指向持有它的 dentry_id）双向绑定。
  - 推论一：从任意 inode 沿 `ref_by` 向上走，路径唯一。只读检查（§7）、move 环检测（§3.5）、dirty 传播（I7）都靠这一次上溯。
  - 推论二：`ref_by` 为空的非根 inode 已经从树上摘除，不可达，等待回收（§3.7）。
  - 身份稳定：inode_id 在 move、publish_dir、文件物化下不变。只有删除、被替换和 finalize_dir 让它失效。
- **I2 Overlay 合并**：`视图 = merge(base DirObject children, upper dentries)`，同名取 upper。TOMBSTONE 只用于屏蔽 base 中的同名项，base 确定没有同名项时不写 TOMBSTONE（§3.0）。合并只在一处实现，查找、列举、移动、发布看到同一个结果。
- **I3 命令提交时复核**：每条命令在提交的事务里复核它规划时依赖的事实，不符则不产生任何变更（§1.2）。目录 `rev` 在该目录的视图或条目身份变化时加一，用于依赖整个目录的操作和调用方显式携带的前置条件。
- **I4 严格单写，按代次隔离**：文件写入必须持有绑定在 file inode 上的租约 `(session, seq)`。数据写入、checkpoint、close 和后台物化都带着取得租约时的 seq，fs_meta 与 fs_buffer 各自拒绝过期的 seq（§1.3）。
- **I5 已提交对象不可变**：ObjId 指向的内容永不改写。修改只能通过换绑定表达（新的 dentry 目标或新的 base_obj_id）。
- **I6 三态查找**：对 base 的查找区分 `Found / Missing / NeedPull`（base 对象不在本地），读取失败另报 `IO_ERROR`。禁止把后两者折叠成 Missing。
- **I7 目录的 dirty 位**【Q2】：`dirty == false` 当且仅当该目录的 `base_obj_id` 完整表示它当前的整棵子树。一个目录 dirty，它的所有祖先都 dirty。
- **I8 可达即保活**：从命名空间可达的每个对象，都在存储层登记了持有关系（§8）。

### 0.4 分层

- **提交层（fs_meta）**：命名空间的唯一权威。对外只有命令和查询：一条命令在一个写事务内完成，只执行 SQL。不暴露事务，也不暴露 inode、dentry 的低层原语【Q11】。进程内调用和跨进程调用走同一套命令，不变式只在这一处强制。
- **规划层（Mgr）**：编排 fs_meta、fs_buffer 和 NDM。负责 plan 阶段的对象读取和 buffer 操作、post-commit 任务、读写句柄，以及后台的物化、发布和回收。
- **fs_buffer**：写入中的数据。按代次保存 checkpoint，自己执行租约 seq 的隔离（§1.3、§5.2）。
- **NDM 与 NamedStore**：对象和块的存取、布局，以及保活登记（§8）。

首阶段的部署形态是“客户端 → 文件协议服务 → 进程内 Mgr、fs_meta、fs_buffer”（开发计划 M2）。fs_meta 单独部署不在本文范围（附录 A）。

---

## 1. 并发控制

### 1.1 命令：plan、commit、post-commit

每个改变状态的操作分三段：

```
plan（事务外）:
  解析路径，读 base 对象，分配或封存 buffer，计算对象。
  记下后面要复核的事实: 涉及的 inode、它们的 base_obj_id、目录项的当前目标、租约 seq。
commit（一个写事务）:
  复核 plan 记下的事实，执行行变更，写入后续任务记录（引用变更、待回收项）。
  只执行 SQL。不读对象，不访问网络，不操作 buffer，不读时钟（当前时间由命令参数带入）。
post-commit（提交之后）:
  应用引用变更，封存或回收 buffer，失效缓存。每一步幂等，可在重启后重放。
```

规则：

- 写事务使用 `BEGIN IMMEDIATE`，全库的写是串行的。所以事务内不允许出现慢操作，没有例外。
- 事务是 fs_meta 的内部实现。统一的事务守卫保证任何出口（错误、取消、panic）都回滚。等待写锁超时返回 `BUSY`。
- 复核失败返回 `CONFLICT`。服务端重新 plan 后重试，最多 8 次，仍失败才把 `CONFLICT` 交给调用方。
- 命令的结果只取决于数据库状态和命令参数。这是把 fs_meta 换成复制日志的前提（[E2E 设计稿 §2.1](../src/cyfs/E2E-Design.md)）。请求 ID、去重窗口和提交位置回执在开发计划 M1 定义。

### 1.2 结构写复核

每条改变目录项的命令，在事务内执行同一组步骤：

```
输入: parent、name，以及 plan 看到的事实 F = (parent.base_obj_id, 该名字的 upper 行: 不存在，或它的目标)。
1. walk_up(parent)。
2. parent.base_obj_id == F.base 且 dentries(parent, name) 的当前行 == F.row，否则 → CONFLICT。
3. 调用方带了 expected_rev: parent.rev == expected_rev，否则 → REV_MISMATCH。
   调用方带了 expected_target: 当前目标 == expected_target，否则 → TARGET_MISMATCH。
4. 执行行变更，维护 I1 的双向绑定:
   - 新目标是 inode → 它的 ref_by 须为空，置为本 dentry。
   - 旧目标是 inode 且被换掉 → 摘除（ref_by 置空，§3.7）。
5. parent.rev += 1。
6. 视图有变化 → mark_dirty(parent)。
7. 写入引用变更记录（§8.3），登记待失效的缓存边 (parent, name)。

walk_up(dir) —— 一次上溯，O(深度)，只读:
  cur = dir
  循环:
    cur.read_only → READ_ONLY                     （§7）
    cur 是根 → 结束
    cur.ref_by 为空 → NOT_FOUND                    （该目录已被删除或替换，等待回收）
    cur = dentries[cur.ref_by].parent

mark_dirty(dir):
  cur = dir
  当 cur.dirty == false: 置 cur.dirty = true；cur 是根则停，否则 cur = 它的父目录
```

**为什么单项操作不比较整个目录的 rev**【Q9】。base 查找的结论只取决于 `base_obj_id` 和名字，upper 的结论只取决于那一行，第 2 步已经覆盖。plan 在事务外执行，如果每条命令都比较整目录 rev，同一目录下互不相关的并发创建会互相打回，例如往同一个相册并发上传。整目录 rev 只用于确实依赖整个目录的地方：list 的游标（§4）、发布（§6.2）、目录判空（§3.4），以及调用方显式携带的 `expected_rev`。

`mark_dirty` 遇到已经 dirty 的祖先就停，所以只有“干净目录第一次被改”时才走完整条链。

### 1.3 文件写租约

```
租约记录在 file inode 上: (lease_client_session, lease_seq, lease_expire_at)。
session 由调用方提供，标识一个逻辑写者，重连后不变。
seq 在每次授予和每次过期回收时加一。写句柄 = (inode_id, session, seq, fb_handle)。

授予 grant(inode, session, flag, now)（只在 open_file_writer 的事务内）:
1. 无租约，或 lease_expire_at <= now → 授予。
2. 租约有效且属于同一 session: flag == ContinueWrite → 授予（同一写者换句柄）；其他 flag → LEASE_CONFLICT。
3. 租约有效且属于其他 session → LEASE_CONFLICT（附持有者与到期时间）。
授予 = 写入 session；lease_seq += 1；lease_expire_at = now + TTL（默认 5 分钟）；返回新 seq。

续租 renew(inode, session, seq, now): (session, seq) 与记录一致 → 延长到期时间；否则 → LEASE_LOST。

写句柄的职责:
- 存活期间每 TTL/3 续租一次，flush 时顺带续租。
- 续租返回 LEASE_LOST 后句柄作废，之后的 write、flush、close 都返回 LEASE_LOST。

buffer 一侧的隔离:
- buffer 记住它见过的最大 seq。带着更小 seq 的写入、checkpoint、seal 一律拒绝（LEASE_LOST）。
- 新 seq 授予之后、句柄交给写者之前，先执行 buffer.fence(fb_handle, seq)。
  旧写者从这一刻起写不进去，这是它失去写入能力的确切时点。

过期回收 ExpireLease{inode, session, seq, now}（后台任务每 30 秒扫描过期租约，逐个提交）:
1. 复核租约仍是 (session, seq) 且 lease_expire_at <= now，否则放弃。
2. lease_seq += 1；清空 session 和到期时间。
3. state == Working{fb} → Cooling{fb, closed_at = now}。与正常 close 走同一个转换函数，
   得到的记录必须能被 ContinueWrite 重新打开。
post-commit:
4. buffer.seal(fb, 新 seq)。
```

租约过期只说明写者失去资格。过期后文件的内容是 buffer 里**最后一次完整的 checkpoint**，之后写入但没有 checkpoint 的数据被丢弃。回到 Cooling 的文件照常进入物化（§5.4）【Q4】。

open_file_writer 遇到“状态是 Working 但租约已过期”的文件，按 Cooling 处理，不必等后台回收。

---

## 2. 路径解析

### 2.1 lookup_one(dir_inode, name) —— 单段查找

```
→ Inode(id) | Obj(obj_id) | SymLink(target) | Missing | NeedPull(obj_id) | IoError
1. 查 upper: dentries(dir_inode, name)
   - TOMBSTONE → Missing（显式删除，不再看 base）
   - INODE → Inode(id)；OBJ → Obj(obj_id)；SYMLINK → SymLink(target)
2. upper 无此行 → 查 base:
   - dir 无 base_obj_id → Missing
   - base DirObject 不在本地 → NeedPull(base_obj_id)
   - 读取或解析失败 → IoError
   - children 中无此名 → Missing
   - 命中 → Obj(child_obj_id)。
     内嵌子项按旧规则求 ID，可在本次求值中复用已核验的正文。
     如果要单独交出该 ID 供后续按 ID 读取，先幂等 put 并按 §8 保护，失败 → IoError。
```

查 base 要读对象，只能在事务外调用。若仅在内部复用内嵌正文，须保留从受保护父对象取回它的依据。当前接口只传递裸 ID 的地方仍须先存妥子对象。采用[分页方案](NamedObject_Container_Paging_v1.md)时，upper 命中或墓碑可直接结束。只有查 base 才需要对应的页，缺失返回 `NeedPull(page_id)`。

### 2.2 resolve_path(path, follow_last)

```
→ Inode{id, node} | Obj{obj_id, inner_path} | SymLink{target}
  | NOT_FOUND | NOT_DIR | NEED_PULL(obj_id) | TOO_MANY_LINKS | IO_ERROR
1. 归一化 path 为组件序列。空序列 → 根 inode。
2. 查解析缓存，记下此刻的全局失效序号 s0:
   - 终端缓存命中（某前缀已知解析为对象或链接）→ 进入第 3 步的对应分支。
   - 前缀缓存命中（最长的已知 inode 链）→ 从该深度继续。
3. 从当前 inode 起逐段 lookup_one:
   - Inode(id): 不是末段 → 必须是目录（否则 NOT_DIR），继续；是末段 → 返回 Inode。
   - Obj(obj_id): 返回 Obj{obj_id, inner_path = 剩余段}。fs_meta 不展开对象内部。
   - SymLink(target):
     · 是末段且 follow_last == false → 返回 SymLink{target}。
     · 否则展开次数加一，超过 40 → TOO_MANY_LINKS；
       target 以链接所在目录为基准归一化（支持相对路径、"."、".."），拼上剩余段，从第 1 步重新解析。
   - Missing → NOT_FOUND；NeedPull → NEED_PULL；IoError → IO_ERROR。
4. 回填缓存，条件是全局失效序号仍等于 s0。
```

符号链接的规则【Q6】：中间段的链接总是跟随。`follow_last` 只决定末段。层数用尽是独立的错误，不与“不跟随”共用返回值。

| 入口 | 末段是链接时 |
|---|---|
| stat、open_reader、list、create_dir、publish_dir、set_read_only、copy 的源 | 跟随 |
| open_file_writer | 跟随；CreateExclusive 不跟随，返回 EXISTS |
| stat(no_follow)、delete、move 的源和目标、symlink、set_file / set_dir 的目标名 | 不跟随，操作链接这一项本身 |

缓存规则：

- 命令提交后，全局失效序号加一，再按登记的边 `(parent, name)` 失效终端缓存和前缀缓存。
- 解析过程跨越了一次提交（序号变了）就不回填，避免提交前读到的旧结果在失效之后写回去。
- 缓存只加速 plan。提交时复核的是数据库里的事实（§1.2），过期缓存最多导致一次 `CONFLICT` 重试，不会导致错误提交。
- 可变路径的缓存与不可变对象的解析缓存分开。已核验对象按完整 ObjId 缓存，路径结果还要绑定选择规则和剩余段。拉取后继续回答当前路径时，若未保留同一读视图，须复核依赖的绑定和代次，变化则重新解析。已经固定的不可变引用仍在原根续读。

### 2.3 resolve_final 与 stat

这里的 `inner_path` 全部是目录名字。`photo` 是文件时，DFS 的 `photo/content` 返回 `NOT_DIR`。读取 FileObject 的 `content` 是对象操作。`0`、`01`、`body`、`name` 都按完整名字查询。

```
resolve_final(path, follow_last) —— stat、open_reader、get_object_by_path、list、complete_version 共用
1. r = resolve_path(path, follow_last)。
2. r 是 Obj{obj_id, inner_path} 且 inner_path 非空 → 在对象平面逐段下钻:
   中间对象不在本地 → NEED_PULL；中间不是目录 → NOT_DIR；名字不存在 → NOT_FOUND。
   到末端绑定即返回 Obj{obj_id} 和类型，不预读其正文和后代。
3. 其余原样返回。

stat(path, no_follow = false) → PathStat
1. t = resolve_final(path, follow_last = !no_follow)。
2. 按末端填写:
   - NOT_FOUND → kind = NotFound。
   - 链接（仅 no_follow）→ kind = SymLink，带目标字符串。
   - 对象 → kind 由对象类型决定；size 取自对象；obj_id = 末端对象。
   - 文件 inode:
     · Linked / Finalized → obj_id 和对象里的 size。
     · FileNormal 且有 base_obj_id → obj_id = base_obj_id。
     · Working / Cooling → obj_id 为空；size 取 buffer 最后一次 checkpoint 的元数据（不扫正文）。
   - 目录 inode: dirty == false → obj_id = base_obj_id；否则 obj_id 为空。
     另带 published_obj_id = base_obj_id 和 dirty，供调用方判断有没有待发布的变更。
3. NEED_PULL、IO_ERROR 原样返回，不折叠成 NotFound。
```

`obj_id` 字段只在它确切表示当前内容时才填。写入中的文件和有未发布变更的目录没有这样的 ID，返回旧的 base_obj_id 会让调用方把旧版本当成当前版本。

`stat` 按需读取末端头来确定属性。`get_object_by_path` 取同一末端对象。`list` 枚举该目录的直接成员。`open_reader` 再沿文件的内容引用取字节。若父目录已证明文件名对应 F 而 F 暂缺，末端 ID 已知，请求大小的 `stat` 仍须返回 `NEED_PULL(F)`。

---

## 3. 目录结构操作

### 3.0 公共规则

```
父目录解析 resolve_parent(path) → (parent_inode, name):
1. 拆出父路径和末段名字，解析父路径（跟随链接）。
2. 父路径落在对象目录里（Obj + inner_path，或 base 子项）→ 沿途逐层 materialize（§3.1），直到父目录是 inode。
3. 父路径不存在 → NOT_FOUND。
```

- **不隐式创建目录**【Q5】。只有 create_dir 创建目录。其余操作要求父目录已经存在，需要自动建父目录的调用方先调 create_dir。物化不算创建：它不改变视图，中途失败留下的 inode 无害。
- **名字查找**。各操作对末段名字用 `lookup_one`，得到 upper 行和 `base_has ∈ {有, 无, 未知}`。未知表示 base 对象不在本地。只有必须知道 base 的结论才能继续时才返回 `NEED_PULL`：upper 已有非 TOMBSTONE 行时名字确定存在，upper 是 TOMBSTONE 时名字确定不存在，都不需要 base。
- **TOMBSTONE 规则（I2）**。去掉一个名字时，`base_has == 无` 则删行，有或未知则写 TOMBSTONE。创建一个名字时覆盖已有的 TOMBSTONE 行。
- **覆盖规则**【Q7】。目标名字已存在时：
  - `move(overwrite)`：源和目标须同为目录或同为非目录，否则 `IS_DIR` / `NOT_DIR`。目标是目录时必须为空，否则 `NOT_EMPTY`。
  - `set_file`、`set_dir` 的 `Replace`：须同类型。等价于在同一事务里先按 §3.4 删除目标再绑定，§3.4 的规则照用。
  - 被替换的 inode 失效（摘除并回收）。已经打开的读句柄不受影响（§5.5）。

### 3.1 create_dir(path) 与目录物化

```
create_dir(path) —— mkdir -p
逐段处理，每一段是一条独立命令。对每一段 (parent, name)，cur = lookup_one(parent, name):
- Inode(目录) → 进入。
- Obj(DirObject)（来自 upper 或 base）→ materialize 后进入。
- 文件或非目录对象 → NOT_DIR。
- SymLink → 跟随（计入 40 层上限），目标须是目录。
- Missing → 新建目录后进入。
- NeedPull → NEED_PULL。

commit CreateDir{parent, name, F}:
1. 结构写复核（§1.2）。复核时发现名字已被别人建成目录 → 视为成功。
2. 新 inode{DirNormal, rev: 0, dirty: true}；upsert dentries(parent, name → INODE)。

commit MaterializeDir{parent, name, dir_obj_id, 来源: upper OBJ 或 base, F}:
1. 结构写复核。只读子树下不物化（walk_up 返回 READ_ONLY）。
2. 新 inode{DirOverlay, base_obj_id: dir_obj_id, rev: 0, dirty: false}。
3. 来源是 upper OBJ → 该行改指 INODE；来源是 base → 新建一行指向 INODE。
4. 视图没有变化，不调用 mark_dirty（rev 照常加一）。
5. 引用: 新 inode 持有 dir_obj_id（base 字段）；来源是 upper OBJ 时解除原 dentry 的持有。
```

物化不复制 children，只是给对象目录套一个可写的壳。海量目录的挂载因此与目录规模无关。

### 3.2 set_file(path, obj_id, mode) —— 把已提交的 FileObject 绑到路径

```
mode: Create（默认，已存在 → EXISTS）| Replace（已存在则原子替换，不存在则创建）
plan:
1. (parent, name) = resolve_parent(path)。
2. 查 (parent, name)。Create 且名字存在 → EXISTS；需要 base 的结论而未知 → NEED_PULL。
3. obj_id 须是 FileObject 类型（按 ID 的类型判断）。Replace 时按覆盖规则检查类型。
commit SetFile{parent, name, obj_id, mode, F}:
4. 结构写复核。
5. 名字已存在（Replace）→ 按 §3.4 第 5、6、8、9 步处理现有目标（判空复核、活跃写者、摘除 inode、解除持有）。
6. upsert dentries(parent, name → OBJ(obj_id))。
7. 引用: 该 dentry 持有 obj_id。
```

- 不要求对象体在本地。绑定一个尚未拉取的对象是合法的，读取时返回 `NEED_PULL`。
- 调用方保证 obj_id 在提交前不被回收（§8.3 第 1 条）。
- 以后要写这个文件时，open_file_writer 把 OBJ 目录项升级成 file inode（§5.1）。
- NFSP 的上传提交（`commit_file` 带 obj_id）就是这个操作（§5.6）。

### 3.3 set_dir(path, dir_obj_id, mode, read_only = false) —— Overlay 挂载

```
同 set_file，差异:
- obj_id 须是 DirObject。
- 默认不物化: 目录项直接指向 OBJ(dir_obj_id)。首次在它下面写入时，沿途由 §3.1 惰性物化。
- read_only = true（只读挂载）: 同一事务里建挂载根 inode{DirOverlay, base_obj_id: dir_obj_id,
  read_only: true, dirty: false}，目录项指向这个 inode。只物化根这一个节点。
- Replace 的现有目标是目录: plan 阶段判空（同 §3.4 第 3 步），非空须用 Replace(recursive)，否则 NOT_EMPTY。
- 引用: 持有 dir_obj_id 一项。它的 children 由存储层级联保护，不逐个登记（§8）。
```

### 3.4 delete(path, recursive = false)

```
末段不跟随链接: 删的是链接本身。
plan:
1. 确认目标存在: resolve_final(path, follow_last = false)。NOT_FOUND、NEED_PULL 直接返回，不物化任何东西。
2. (parent, name) = resolve_parent(path)；取 upper 行和 base_has。
3. 目标是目录且 recursive == false → 判空（合并视图里没有任何条目）:
   - 对象目录: 读 DirObject，children 为空才算空。
   - inode 目录: upper 有非 TOMBSTONE 行 → 非空；否则读 base，逐名对照 TOMBSTONE。
   非空 → NOT_EMPTY。记下判空时目标的 (rev, base_obj_id)。
commit Delete{parent, name, recursive, F, 判空依据}:
4. 结构写复核。
5. 判空过的 inode 目录: 它的 (rev, base_obj_id) 未变，否则 → CONFLICT。
6. 活跃写者:
   - 目标是文件 inode 且租约有效 → PATH_BUSY。
   - 目标是目录 inode: 遍历全部有效租约，逐个沿 ref_by 上溯，途经目标目录 → PATH_BUSY。
7. 去掉名字: 按 TOMBSTONE 规则删行或写 TOMBSTONE；目标只在 base → 新建 TOMBSTONE 行。
8. 目标是 inode → 摘除（ref_by 置空），交给 §3.7 回收。
9. 引用: 原 OBJ 目标解除持有。
```

删除不静默幂等，目标不存在返回 `NOT_FOUND`【Q8】。

- 递归删除是 O(1) 的：只去掉一条边，子树的 inode 由后台分批回收。
- 有效租约通常只有少数几个，第 6 步的成本是“活跃写者数 × 深度”。
- 已经打开的读句柄不阻止删除。读句柄在打开时固定了版本并持有它（§5.5）。

### 3.5 move_path(src, dst, overwrite = false)

```
源和目标的末段都不跟随链接。
plan:
1. src_parent = resolve_parent(src)；dst_parent = resolve_parent(dst)。
   目标父目录不存在 → NOT_FOUND，不创建。
2. 定源: 查 (src_parent, src_name)。
   - 不存在 → NOT_FOUND；需要 base 的结论而未知 → NEED_PULL。
   - upper 行（INODE / OBJ / SYMLINK）→ 源是这一行。
   - 只在 base → 源是 base 子项 child_obj_id。
   记下 src_base_has。
3. 定目标: 查 (dst_parent, dst_name)。
   - 需要 base 的结论而未知 → NEED_PULL。
   - 与源是同一项 → 直接成功。
   - 已存在且 overwrite == false → EXISTS。
   - 已存在且 overwrite → 按覆盖规则检查类型；目标是目录则判空（同 §3.4 第 3 步）。
commit Move{src_parent, src_name, dst_parent, dst_name, 源, F_src, F_dst, 判空依据}:
4. 对 src_parent 和 dst_parent 各做一次结构写复核（两侧的只读检查都在这里）。
5. 环检测（源是目录 inode）: dst_parent 的上溯途中遇到源 inode，或 dst_parent 就是源 → INVALID_MOVE。
6. 目标已存在 → 按 §3.4 第 5、6、8、9 步处理现有目标；(dst_parent, dst_name) 上已有的行（含 TOMBSTONE）删除。
7. 目标侧:
   - 源是 upper 行 → 把这一行改到 (dst_parent, dst_name)。dentry_id 不变，
     inode 源的 ref_by、OBJ 源的持有关系都不用动。
   - 源是 base 子项 → 新建 dentries(dst_parent, dst_name → OBJ(child_obj_id))，该 dentry 持有 child_obj_id。
8. 源侧: 按 TOMBSTONE 规则。src_base_has == 无 → 不留任何行；否则在原位置写 TOMBSTONE。
9. 两侧 rev 各加一（同一目录只加一次），两侧 mark_dirty。
```

- 更新量是两条边加必要的 TOMBSTONE，与子树规模无关。base 里的名字同样可以移动。
- inode 源的 inode_id 不变，移动对持有该引用的上层不可感知。目录里有活跃写者不妨碍移动。
- SQLite 的写事务本身串行。换成有行级锁的后端时，两个父目录按 inode_id 升序加锁。

### 3.6 symlink(link_path, target)

```
plan:
1. (parent, name) = resolve_parent(link_path)；名字存在 → EXISTS；需要 base 的结论而未知 → NEED_PULL。
commit Symlink{parent, name, target, F}:
2. 结构写复核。
3. upsert dentries(parent, name → SYMLINK(target 原样字符串))。
```

目标不存在不报错，悬挂链接合法。DirObject 目前不能表达链接，含链接的目录暂时不能发布、复制或做快照（§6.2，附录 A）。

### 3.7 inode 回收

```
摘除（在删除、替换、finalize_dir 的事务内）: 目标 inode 的 ref_by 置空。
摘除之后它和它下面的子树都不可达，walk_up 走到这里返回 NOT_FOUND。
inode 行被回收之后，仍按这个 inode 提交的命令（续租、close、物化）返回 STALE。

回收任务（后台，逐个 inode，可重入；每一步一个短事务）:
1. 取 ref_by 为空的非根 inode。
2. 文件 inode:
   a. lease_seq += 1，让还拿着旧句柄的写者失效。
   b. 等它上面的读句柄释放。
   c. 丢弃它的 buffer。还有 Linked 对象依赖这个 buffer 时不丢（§5.4）。
   d. 解除该 inode 的全部持有，删行。
3. 目录 inode:
   a. 把它的每个 INODE 子项摘除，子 inode 进入后续轮次。
   b. 解除 OBJ 子项和 base 的持有，删它的全部 dentries，删行。
   大目录分批处理。
```

不设单独的回收队列，“`ref_by` 为空的非根 inode”本身就是待回收集合。

---

## 4. 目录列举：list

```
list(dir, cursor, limit) → { entries, next_cursor, revision, revision_changed }
dir 是路径（跟随链接）或 inode 引用。cursor 为空表示从头开始。
1. 定位:
   - 对象目录（含 inner_path 走到的子目录）→ 读 DirObject，取 name > cursor.name 的前 limit 项。
     revision 就是它的 obj_id，不会变。
   - inode 目录 → 第 2 步。
   - 其他 → NOT_DIR / NOT_FOUND / NEED_PULL。
2. 在一个读事务里取 dir.rev、dir.base_obj_id，以及 dentries(dir) 中 name > cursor.name 的
   前 limit + 1 行（含 TOMBSTONE，按 name 字节序）。
3. 事务外读 base DirObject。不在本地 → NEED_PULL。
4. 归并（按 name 字节序）: upper 片段与 base 中 name > cursor.name 的项合并，同名取 upper；
   TOMBSTONE 只用来消掉 base 的同名项，自己不输出。
   归并只在已取到的 upper 名字范围内进行，凑不满一页就按最后一个 upper 名字续取下一批。
5. INODE 条目的记录一次批量读取，不逐条点查。
6. next_cursor = (第一页时的 rev, 本页最后一项的 name)。
   本页读到的 rev 与 cursor 里的不同 → revision_changed = true，继续按名字往后推进，不重置。
```

- **服务端不保存列举状态**【Q14】。游标自带位置，标签页关掉或客户端退出都不需要清理。`start_list / list_next / stop_list` 保留为客户端一侧的封装，session 只是句柄里存的游标。
- **合并只做一次**，在本操作里。Mgr 直接转发结果，不再拿 base 补名字。
- 按名字排序的游标在并发变更下稳定：列举期间没动过的条目不会重复也不会漏掉，期间新增或删除的条目可能出现也可能不出现，由 `revision_changed` 告知调用方。
- 不可变 DirObject 的解析结果按 obj_id 缓存，有容量上限。目录对象是单体 JSON，每页的成本仍与 base 的条目数有关（附录 A 第 1 项）。
- 分页扩展中，合并器只在下一候选区间可能影响结果时取页。只列名字与成员 ID 可以停在目录页。请求子项属性时按需批取，缺少必要页时不能声称列举已经结束。

---

## 5. 文件读写

### 5.0 状态机与内容来源

```
                ┌──────────────── 再次开写（新 buffer，基线取当前对象）───────────────┐
                ▼                                                                   │
新建 / 已有文件 ─ open ─▶ Working ─ close 或租约过期 ─▶ Cooling ─ 物化 ─┬─ 小文件 ──▶ Finalized
                            ▲                             │           └─ 大文件 ─▶ Linked ─ 迁移 ─▶ Finalized
                            └── 再次开写（复用 buffer）─────┘
```

再次开写的内容基线由**当前内容在哪里**决定，不由打开的 flag 决定：

| 状态 | 当前内容 | 稳定的对象 ID | 再次开写（不截断）时的基线 |
|---|---|---|---|
| FileNormal，有 base_obj_id | base 对象 | base_obj_id | base 对象的块列表，新 buffer |
| Working | buffer 的最后一次 checkpoint，加写者尚未 checkpoint 的数据 | 无 | 只有同一 session 可以 ContinueWrite，复用 buffer |
| Cooling | buffer 的最后一次 checkpoint | 无 | 复用同一个 buffer，接着写 |
| Linked{obj} | obj，块经外部链接由旧 buffer 提供 | obj | obj 的块列表，新 buffer；旧 buffer 只读 |
| Finalized{obj} | obj，块在 Store 里 | obj | obj 的块列表，新 buffer |

upper 的 OBJ 目录项和 base 子项没有 inode，开写时先建 inode，按“FileNormal，有 base_obj_id”处理。

### 5.1 open_file_writer(path, flag, session, expected_size) → 写句柄

```
flag: Append | ContinueWrite | CreateExclusive | CreateOrTruncate | CreateOrAppend
plan:
1. (parent, name) = resolve_parent(path)（末段链接的处理见 §2.2）。
2. 查 (parent, name)，按 flag 校验:
   - Append / ContinueWrite 要求存在，否则 NOT_FOUND。
   - CreateExclusive 要求不存在，否则 EXISTS。
   - 目标是目录 → IS_DIR。需要 base 的结论而未知 → NEED_PULL。
3. 定基线:
   - CreateOrTruncate，或文件不存在 → 空基线，新 buffer。
   - 其余按 §5.0 的表:
     · Working 且租约有效 → 只接受同一 session 的 ContinueWrite（复用 buffer），其余 LEASE_CONFLICT。
     · Cooling，或租约已过期的 Working → 复用现有 buffer。
     · 有稳定对象 → 读该 FileObject 得到块列表，新 buffer。
       对象或块列表读不到 → NEED_PULL 或 IO_ERROR。不允许降级成空基线。
   - ContinueWrite 要求有可复用的 buffer，否则 INVALID_STATE。
4. 需要新 buffer → buffer.alloc(基线块列表, expected_size)。
commit OpenWrite{parent, name, session, flag, fb_handle, now, F, 文件 inode 的事实}:
5. 结构写复核的第 1–3 步。文件已有 inode 时，再复核它的
   (状态类别, fb_handle, lease_seq, base_obj_id) 与 plan 时一致，否则 → CONFLICT。
6. 归一化出 file inode:
   - 名字不存在（含 TOMBSTONE）→ 新 inode{FileNormal}，目录项指向它。
   - 只在 base → 新 inode{FileNormal, base_obj_id: 该对象}，新建目录项指向它。
   - upper OBJ → 新 inode{FileNormal, base_obj_id: 该对象}，目录项改指它。
   - upper INODE → 用它。
7. grant(inode, session, flag, now) → seq（§1.3）。
8. 更新内容字段:
   - 空基线: base_obj_id 置空。
   - 从 Linked / Finalized 再次开写: base_obj_id 置为原来的 obj_id。
9. state = Working{fb_handle}；mark_dirty(parent)；目录项有变化时 parent.rev += 1。
10. 写入引用变更记录；被截断丢弃的旧 buffer 登记为待回收。
post-commit:
11. buffer.fence(fb_handle, seq)。
12. 返回写句柄 (inode_id, session, seq, fb_handle)。
提交失败 → 释放第 4 步分配的 buffer。
```

开写即 `mark_dirty`：文件进入 Working 后没有稳定的对象 ID，父目录的 base 不再能代表它。写者什么都没改就关闭时，物化出的对象 ID 与原来相同，再发布得到的目录 ID 也相同。

### 5.2 write、flush、set_len

```
write / seek: 写句柄把数据交给 buffer，每次调用带 seq。
              重写的部分进差量，未触碰的部分继续引用基线块，大文件小改动的存储成本约等于改动量。

flush = checkpoint:
1. 把脏数据和恢复索引写成一个新的 buffer 代次。
2. 整个代次写完整之后，原子地切换“最后一次完整 checkpoint”的指针。旧代次保留到没有人引用。
3. 顺带续租。

set_len(size): 截短，或延长（延长的部分读为 0）。下一次 checkpoint 生效。
truncate(path, size) = 开写（不截断）+ set_len + close。
```

checkpoint 的承诺：

- checkpoint 成功之后，服务进程退出可以从这一代恢复，新打开的 reader 读到这一代。
- checkpoint 之前写入的数据只属于这个写句柄，进程退出即丢失，其他 reader 看不到。
- 每一代不可变。reader 和物化任务固定在某一代上，写者后续的 checkpoint 不影响它们。
- 断电耐久性和副本确认是另外的等级，见 [E2E 设计稿 §3.1、§6.1](../src/cyfs/E2E-Design.md)。

### 5.3 close 与 cancel

```
writer.close()（句柄上的操作。没有“只凭 inode 关闭”的入口）:
plan:
1. 有脏数据 → 做最后一次 checkpoint。失败 → close 失败，文件保持 Working，
   调用方重试，或等租约过期后回到上一次 checkpoint。
2. buffer.seal(fb_handle, seq): 这个 seq 从此不能再写。幂等。
commit CloseWrite{inode, session, seq, fb_handle, now}:
3. 租约是 (session, seq) 且 state == Working{fb_handle}
   → state = Cooling{fb_handle, closed_at: now}；清空 session 和到期时间，seq 保留。
4. 否则，lease_seq == seq 且状态已不是 Working → 成功（同一次 close 的重放；seq 没变说明其间没有别的授予或回收）。
5. 其余 → LEASE_LOST，不改任何状态。
post-commit:
6. CommitPolicy::Immediate → 立即物化这个文件，到 Finalized 才返回（§5.4）。
   CommitPolicy::Staged → 直接返回。

writer.cancel(): 丢弃上一次 checkpoint 之后的数据，其余同 close。
```

第 4、5 步保证迟到的 close 不会关掉别人的写入：别人重新打开后 seq 已经变大。

### 5.4 物化与迁移（后台）

```
物化: Cooling → Finalized（小文件）或 Linked（大文件）
领取: 选 state == Cooling 且 closed_at 早于防抖窗口（默认 30 秒）的 inode。
      publish_dir、copy 可以对指定文件加急，跳过防抖。
      领取时记下 (inode, fb_handle, lease_seq)，作为本次任务的期望值。
plan:
1. buffer.seal(fb_handle, lease_seq)，固定要物化的那一代。
2. 读这一代，合并基线和差量，算出 ChunkList 和 FileObject。
3. 小文件（不超过两个默认块，64 MiB）→ 把块写进 Store，确认能独立读回，目标状态 Finalized。
   大文件 → 登记外部链接（Store 里这些块由 buffer 的这一代提供），目标状态 Linked；
            qcid 用于读外部链接前的快速校验。
4. put FileObject 和 ChunkList；对 obj_id 加临时保护（§8.3）。
commit Materialize{inode, 期望值, obj_id, 目标状态, qcid, now}:
5. state == Cooling{fb_handle} 且 lease_seq == 期望值，否则放弃本轮:
   撤销第 3 步登记的链接，解除临时保护，候选对象留给 GC。
6. state = Finalized{obj_id} 或 Linked{obj_id, qcid, fb_handle}；base_obj_id 置空。
7. 引用: inode 持有 obj_id；解除对原 base 的持有。
不调用 mark_dirty: 内容没有变，父目录在开写时已经标过。

迁移: Linked → Finalized
8. 逐块从 buffer 拷进 Store（幂等，可断点）。
   完成条件是每个块脱离外部链接之后仍能独立读回。判断“块已存在”时，外部链接不算已有。
commit Migrate{inode, obj_id, fb_handle, now}:
9. state == Linked{obj_id, fb_handle} → Finalized{obj_id}。状态已变则不改 inode。
post-commit:
10. 迁移完成，且这一代没有读句柄了，才解除链接、回收 buffer。
```

- **期望值来自领取时**。提交前重新读一遍当前状态再拿它当期望值，等于没有比较。
- **Linked 期间 buffer 只读**。文件在 Linked 期间被再次开写时，inode 换了新 buffer 并把 obj 记为 base（§5.1）。迁移任务照常把 obj 的块搬完再回收旧 buffer，只是不再更新 inode。旧 buffer 的寿命取决于是否还有对象依赖它，与 inode 的状态无关。
- 目标 Store 不可用时物化失败并保留源，不能标记完成。

### 5.5 open_reader(path) → 读句柄

```
1. t = resolve_final(path, follow_last = true)。目录 → IS_DIR。
2. 按内容来源固定版本:
   - 对象（对象末端、Linked、Finalized、FileNormal 的 base）→ 按 obj_id 读。
     句柄存活期间对该对象加会话保护（§8.1）。
   - Working / Cooling → 读 buffer 最后一次完整 checkpoint 的那一代，句柄持有这一代的引用。
     还没有任何 checkpoint 时: 有 base 读 base，否则长度为 0。
3. 支持按位置读（read_at、range）。按需读取定位和验证所需的索引与块。索引可用时只打开相交块，验证可能需要完整块。
4. 对象或块不在本地 → NEED_PULL(obj_id)。是否自动拉取由 ReadOptions.auto_pull 决定，拉取在事务外进行。
```

句柄打开之后，它的长度和内容不再变化。后续的 flush、截断、改名、删除、物化都不影响它，同一个句柄不会读出两个版本拼成的内容。

文件对象 F、它的 `content` 所指的 Chunk 或 ChunkList C、以及尚未物化的 checkpoint 代次分别记录。`stat.obj_id` 对已命名文件报告 F。即使底层 Reader 返回 C，也不能把它当作 F。未物化的代次只由句柄引用。

### 5.6 可见性

- **原生接口**。open_file_writer 一提交，名字就出现在命名空间里。其他 reader 读到的是最后一次 checkpoint。这与本地文件系统的习惯一致。
- **网络上传（NFSP）**【Q12】。数据经上传面进入 Store，算出 FileObject 之后用 `set_file(Create 或 Replace)` 一次绑定。绑定之前，名字不出现，或者保持旧版本。这条路径不经过 Working 和 Cooling。
- 需要服务端缓冲、提交时才绑定的暂存写（NFSP `commit_file` 带 fb_handle 的形态）本文不定义（附录 A）。

---

## 6. 目录对象化

| | publish_dir | copy / snapshot | finalize_dir |
|---|---|---|---|
| 目的 | 得到当前目录树的不可变 DirObjectId | 在别处建一个独立入口 | 把冷子树折叠成对象引用，回收可变记录 |
| 源的 inode | 全部保留，身份不变 | 不动 | 整棵子树删除 |
| 源的视图 | 不变 | 不变 | 不变 |
| 之后再写 | 照常 | 源和副本互不影响；快照只读 | 惰性物化出新的 inode |

### 6.1 complete_version —— 取得一个完整版本

发布、复制和快照共用这个入口。“有 base”不等于“版本完整”：只要本层或下层还有没并入 base 的变更，就不能把 base_obj_id 当成当前内容交出去。

```
complete_version(path) → obj_id | PUBLISH_PENDING{blockers}
t = resolve_final(path, follow_last = true)
- 对象末端 → 它的 obj_id。
- 文件 inode:
  · Finalized{obj} → obj。
  · FileNormal 且有 base_obj_id → base_obj_id。
  · Linked → PENDING，并提高它的迁移优先级。【Q3】
  · Cooling → PENDING，并提交加急物化。
  · Working → PENDING（附持有者）。
- 目录 inode: dirty == false → base_obj_id；否则 → publish_dir(该目录)。
返回 obj_id 的同时对它加临时保护，调用方用完后解除（§8.3）。
```

### 6.2 publish_dir(path) → DirObjectId

本节保留 v4 的完整发布流程。按需读取可以只求一条路径，发布则要确定全部可见绑定及统计。复用已核验子树、分批合并至内部基线 W 和有条件地切换完整根 P 见[分页稿 §6](NamedObject_Container_Paging_v1.md#6-接入-namedfilesystem)。该扩展涉及 I7 和回收条件，单独评审。

```
自底向上逐个目录执行，每个目录各走下面三个阶段，各用一个短事务。

阶段 1 读取（一个读事务）:
1. dir = 目标目录 inode。dirty == false → 直接返回 base_obj_id。
2. 记下 (rev0, base0)，读它的全部 upper 行；INODE 行连同子 inode 的记录一起读。

阶段 2 计算（事务外）:
3. 逐行求它在新目录对象里的值:
   - OBJ(obj) → obj。
   - TOMBSTONE → 从 base 中去掉这个名字。
   - SYMLINK → UNSUPPORTED{reason: symlink}。整次发布失败，命名空间不变。
   - INODE（文件）→ complete_version；PENDING 记入 blockers。记下读到的 (状态类别, obj_id, lease_seq)。
   - INODE（目录）→ dirty == false 取它的 base_obj_id，否则递归 publish_dir；PENDING 并入 blockers。
     记下取到的 child_root。
4. blockers 非空 → 返回 PUBLISH_PENDING{blockers}。已经发布成功的子目录保留成果。
5. merge(base0 的 children, 第 3 步的结果) 生成新 DirObject。
   children 一律写成 ObjId 引用；base0 里以内嵌形式存在的子对象先单独 put 进 Store。
6. put 新 DirObject，对 new_root 加临时保护。

阶段 3 提交 PublishDir{dir, rev0, base0, new_root, 子节点事实, 消费的行}:
7. 复核:
   a. dir.rev == rev0 且 dir.base_obj_id == base0。
   b. 每个 INODE（文件）子项: (状态类别, obj_id, lease_seq) 与读到的一致。
   c. 每个 INODE（目录）子项: dirty == false 且 base_obj_id == child_root。
   任一不符 → CONFLICT，回到阶段 1。
8. dir.base_obj_id = new_root；state = DirOverlay；dirty = false。
9. 删除本轮读到的 OBJ 行和 TOMBSTONE 行，它们的内容已经在 new_root 里。
   INODE 行保留，子节点的 inode 和身份都不变。【Q1】
10. dir.rev 不变: 视图没有变化。登记被删行的缓存边。
11. 引用: dir 持有 new_root，解除对 base0 的持有；被删的 OBJ 行解除持有（这些对象改由 new_root 级联保护）。
12. 返回 new_root。
```

**为什么逐目录提交就够了。** 7c 保证提交那一刻每个子目录都是干净的，按 I7 它的 base 就是它当时的完整子树。7b 保证读过的文件内容没变，包括“在原 inode 上重写、父目录项不变”的情况。7a 保证本层的名字没变。逐层归纳，new_root 是提交那一刻整棵子树的时间点快照。不需要把整棵子树放进一个大事务，跨目录移动也不会让一个文件在快照里出现两次。

**保留 INODE 行的后果。** 发布之后 fs_meta 的记录数不下降，upper 里的 INODE 行与 new_root 中的同名项并存，合并时取 upper，两者指向同一内容。减少可变记录是 finalize_dir 的职责（§6.4）。

**发布不成功时。** `PUBLISH_PENDING{blockers}` 列出每个阻塞项的路径和原因（写入中附持有者，物化中，迁移中）。发布过程已经为 Cooling 和 Linked 的阻塞项加急，调用方稍后重试；后台发布器（开发计划 M3）可以代为重试并在完成后通知。一直有人在写的文件会让它的所有祖先一直发布不了，首期如实返回，由调用方决定等待还是放弃【Q13】。

**发布版本查询。** `stat` 返回的 `published_obj_id` 和 `dirty`（§2.3）就是“最近一次完整发布的根”和“有没有待发布的变更”，读一行记录即可。目录没有变化时，重复发布直接返回同一个 ID。

### 6.3 copy_file、copy_dir、snapshot

```
copy_file(src, dst, mode = Create):
1. v = complete_version(src)。PENDING → 返回 PUBLISH_PENDING。
2. set_file(dst, v, mode)。
3. 解除第 1 步的临时保护。

copy_dir(src, dst, mode = Create): 同上，第 2 步是 set_dir(dst, v, mode)。
snapshot(src, dst):               同上，第 2 步是 set_dir(dst, v, Create, read_only = true)。
src 的末段是链接: 默认跟随；no_follow 时复制链接本身（在 dst 建一个目标相同的链接）。
```

- 副本与源共享不可变对象，不搬数据。两边各自独立写入，目标首次被写时惰性物化。
- 复制目录会顺带发布源目录：刷新源的 base，不改变源的视图。
- 副本是第 1 步那一刻的版本，之后源的变化不影响它。
- 含链接的目录在 DirObject 能表达链接之前不能复制或做快照，返回 `UNSUPPORTED`。
- 给不出完整版本就返回 `PUBLISH_PENDING` 或 `UNSUPPORTED`，不能成功绑定一个旧的根。

### 6.4 finalize_dir(path)（开发计划 M3 之前不启用）

```
1. root = publish_dir(path)。PENDING → 返回，稍后再试。
commit FinalizeDir{parent, name, dir, root, F}:
2. 复核:
   - dentries(parent, name) 仍指向 dir；dir.dirty == false 且 dir.base_obj_id == root。
   - 子树内没有有效的写租约（§3.4 第 6 步的检查）。
   - 子树内的 inode 没有打开的读句柄、订阅或外部持有的引用（判定方式见附录 A 第 6 项）。
3. dentries(parent, name) 改指 OBJ(root)；摘除 dir，整棵 inode 子树交给 §3.7 回收。
4. parent.rev += 1，不调用 mark_dirty（视图没有变化）。
5. 引用: 该 dentry 持有 root；子树 inode 的持有随回收解除。
```

- 只用于确认已经冷下来的子树。收缩之后原来的 inode_id 失效，持有它的一方得到 `STALE`。
- 只读子树下面的 inode 是天然的候选。只读位记在子树根的 inode 上，所以只读根自己不收缩。

---

## 7. read_only

```
1. read_only 是目录 inode 上的位，只标在子树的根上。含义: 这棵子树的视图不可变更。
2. 检查: 每条改变视图的命令在事务内从目标的父目录上溯到根（§1.2 的 walk_up），
   途中任何一个 inode 置位 → READ_ONLY。
   受限: create_dir、set_file、set_dir、delete、move（源和目标两侧）、symlink、
         open_file_writer，以及目录物化。
3. 不受限: 读和 list；publish_dir、finalize_dir、文件的物化与迁移（它们不改变视图）；
          置位之前已经取得租约的写句柄可以继续 flush 和 close。
4. 设置:
   - set_dir(…, read_only = true) 和 snapshot 在建立时置位（§3.3）。
   - set_read_only(path, on): 目标须是目录；未物化的对象目录先物化根再置位。
     这条命令检查的是目标的上层，不含目标自己，所以可以解除自己的只读位，
     不能在一个只读祖先之下改动任何位。
```

【Q10】只读子树下不物化，所以不会产生新的 inode，读取走 base 查找。只读位不继承也不传播：置位和解除都只改一行，对已经存在的子 inode 立即生效。检查的成本是 O(深度)，与 move 的环检测是同一次上溯。

---

## 8. 对象保活

保活的权威设计是 [ndm_gc.md](GC/ndm_gc.md)：文件系统对对象的持有登记在存储层（`fs_acquire / fs_release`），GC 只看存储层的登记，不回调 fs_meta。fs_meta 的 `obj_stat` 计数废弃【Q15】。本节规定命名空间一侧的三件事：谁算持有者，每条命令登记和解除什么，跨库时怎样不丢。

### 8.1 持有者

| 持有者 | 持有的对象 | 说明 |
|---|---|---|
| OBJ 型目录项（按 dentry_id） | 它的 target_obj_id | 文件对象或目录对象 |
| 目录 inode | base_obj_id | |
| 文件 inode | base_obj_id；Linked / Finalized 的 obj_id | 写入中的基线也在其内 |
| 进行中的任务 | 候选对象 | 物化、发布、复制两步之间的临时保护 |
| 读句柄 | 打开的对象 | 会话保护，句柄关闭或进程退出即失效 |

- TOMBSTONE 和 SYMLINK 不持有对象。
- 目录对象的 children 由存储层从根级联保护，不逐个登记。
- **目录项按 dentry_id 登记**，不按“父 inode 加字段”。同一目录下两个名字指向同一个对象时，删掉其中一个不能解除另一个的保护。ndm_gc.md §5 的键 `(obj_id, inode_id, field_tag)` 需要能表达这种持有者。

### 8.2 每条命令的登记

| 命令 | 新增持有 | 解除持有 |
|---|---|---|
| set_file、set_dir | 新对象（该目录项；只读挂载时是挂载根 inode 的 base） | 被替换的 OBJ 目标 |
| delete | 无 | 原 OBJ 目标 |
| move | 源是 base 子项时：子对象（新目录项） | 目标被覆盖时同 delete |
| 目录物化、开写时建 inode | 对象（新 inode 的 base） | 原 OBJ 目录项（如果有） |
| open_file_writer | 从 Linked / Finalized 再次开写：obj 由内容字段转为 base，持有不断 | 截断：原 base 或原 obj |
| 文件物化 | 新 obj（inode） | 原 base |
| publish_dir | new_root（目录 inode） | 旧 base；被并入的 OBJ 行 |
| finalize_dir | root（目录项） | 无（子树随回收解除） |
| inode 回收 | 无 | 该 inode 的全部持有 |

### 8.3 跨库顺序

fs_meta、buffer 的库和各个 Store 各自开库，不能假设它们在同一个事务里提交。

```
1. 新对象在绑定提交之前必须已经受保护: 处于 Store 的新写入保护期（ndm_gc.md §8），
   或者由任务加了临时保护。
2. 提交前把新增的持有登记到 Store，登记失败就回滚。
3. 提交后重新读取已提交的行，释放不再持有的对象。按持有者幂等，重复无害。
4. 启动时先登记全部已提交的行，再允许 GC 做破坏性回收；随后释放没有对应行的登记。
```

不需要另存 ref_log：元数据行已经说明该持有什么，任何一步中断都只会多出登记，与行对账即可清理。实现见 [ndm_gc.md §6](GC/ndm_gc.md)。

### 8.4 两个后果

- 删除 base 里的文件只写 TOMBSTONE，不立即释放空间。那个对象仍受目录 base 的级联保护，要等目录重新发布、旧 base 不再被任何持有者引用之后才能回收。
- 快照和副本持有它们绑定的根。源怎样变化、是否删除，都不影响它们。

---

## 9. 错误

所有对外操作返回下表中的**结构化**错误，跨进程序列化时保留类别和附带字段。禁止靠消息文本判断错误类别。

| 错误 | 含义 | 调用方动作 |
|---|---|---|
| NOT_FOUND | 名字确定不存在 | — |
| NEED_PULL(obj_id) | 对象不在本地，结论未知 | 拉取后重试，或显示为离线 |
| IO_ERROR | 读对象或 buffer 失败 | 重试或上报；不能当作不存在 |
| EXISTS | 创建的目标已存在 | — |
| NOT_DIR / IS_DIR | 类型不符 | — |
| NOT_EMPTY | 目录非空 | 改用 recursive，或先清空 |
| TOO_MANY_LINKS | 符号链接超过 40 层 | — |
| INVALID_MOVE | 移动会成环 | — |
| READ_ONLY | 目标在只读子树内 | — |
| LEASE_CONFLICT(holder, expire) | 开写时他人持有有效租约 | 等待，或提示正在被编辑 |
| LEASE_LOST | 写句柄的租约已失效或被接管 | 放弃该句柄，需要时重新打开 |
| PATH_BUSY | 删除、替换、收缩被活跃写者挡住 | 稍后重试 |
| INVALID_STATE | 操作与文件当前状态不符（如对已物化的文件 ContinueWrite） | 换用合适的 flag |
| REV_MISMATCH / TARGET_MISMATCH | 调用方携带的前置条件不成立 | 重新读取后决定 |
| CONFLICT | 服务端重试用尽仍与并发变更冲突 | 重试 |
| BUSY | 等待写锁超时 | 重试 |
| STALE | inode 引用已失效（被删除、替换或收缩） | 从路径重新解析 |
| PUBLISH_PENDING(blockers) | 有子项尚未就绪，已加急 | 稍后重试 |
| UNSUPPORTED(reason) | 当前无法表达或不支持 | — |

NFSP §8 的错误表在此之上增加会话、权限、策略和扩展类的错误。本表的条目在两份文档里含义相同。

---

## 附录 A：未决问题（超出单个操作）

1. **DirObject 是单体 JSON。** 一次 base 查找或一页列举都要加载并解析整个目录对象。§2.1、§4、§6.2 的成本因此与 base 的条目数有关。需要可按范围读取的目录编码，见[大容器需求](Reviews/对象大容器需求草案.md)和[NamedObject 容器分页设计 v1（评审稿）](NamedObject_Container_Paging_v1.md)。定案前建议给 base 目录规模写一个上限。
2. **符号链接在对象平面的表达。** 定案前，一个链接会让它所在的目录以及全部祖先都无法发布、复制和做快照。向用户开放链接之前必须解决。
3. **fs_meta 换成复制日志。** 本文的命令模型（§1.1）为此准备，对象读取和 buffer 操作都已移出提交路径。请求 ID 去重、提交位置回执和按操作选择读一致性见 E2E 设计稿 §2 与长期目标 L1。
4. **暂存写。** 网络上传需要服务端缓冲、提交时才绑定名字的形态。可能的做法是不挂目录项的 file inode 加过期回收，NFSP 需要时再定。
5. **持续写入的文件阻塞祖先发布**【Q13】。把“上一个稳定版本”放进快照可以解除阻塞，但各目录取到的时点不同，跨目录移动可能让同一个文件出现两次，快照不再是时间点一致的。
6. **收缩与活引用。** finalize_dir 之前要知道子树里有没有打开的句柄、订阅和 NFSP 的 LiveRef。读句柄的登记目前只在进程内成立，跨进程之后需要会话级的登记，或者改为失效通知加映射保留。
7. **fs_meta 单独部署。** 首阶段不做。要做时，规划层与提交层之间的接口就是本文的命令和查询。
8. **fs_buffer 的代次。** §5.2 只规定了契约（每次 checkpoint 一代，原子切换，按引用回收），具体的文件布局、写放大和空间计账在开发计划 M1 定。

## 附录 B：与实现的差距

基线是 `main` 的 `a31154b`（2026-12-27）。fs_meta、Mgr、fs_buffer 的逻辑自 v3 成文以来基本没有变化。带用例名的行引自[实现评审](Reviews/cyfs-e2e.md)当天的实跑结果，标“静态”的行来自读代码，没有做故障注入。

| # | 章节 | 差距 | 证据 |
|---|---|---|---|
| 1 | §1.1 | 开写在写事务内查 base、分配 buffer，关写在事务内关 buffer；publish_dir 手工开事务，失败出口不回滚 | `failed_publish_releases_transaction`；静态 |
| 2 | §0.4、§1.1 | 事务和 inode / dentry 低层原语对外可调，绕过只读等检查；kRPC 下多数路径级操作返回 Unsupported | 静态 |
| 3 | §1.2 | set_file、set_dir 等入口在事务内读 rev 再比较，复核恒成立（move 的双 rev 比较是真实的）；没有对规划事实的复核 | 静态 |
| 4 | I7 | 没有 dirty 位 | v4 新增，未实现 |
| 5 | §1.3 | close 不校验 (session, seq)；session 取“实例名:file_id”；buffer 忽略租约参数；没有续租的调用方 | `stale_close`；静态 |
| 6 | §1.3 | 过期回收之后的记录无法 ContinueWrite | `resume_expired_writer` |
| 7 | I6、§2.1 | NeedPull 被折叠成 Missing，未拉取的 base 上可以独占创建同名项 | `missing_base_is_not_absence` |
| 8 | §2.2 | 层数用尽与不跟随返回同一种结果；读路径不跟随、写路径跟随 | 静态 |
| 9 | §2.2 | 缓存回填没有失效序号保护 | 静态，未复现 |
| 10 | §2.3 | inner_path 非空时按外层对象报类型和大小；写入中的文件和有变更的目录返回 base_obj_id | `inner_stat`；静态 |
| 11 | §3.0 | 路径助手自动建父目录，包括 delete 和 move；失败的移动留下新目录 | `failed_move_no_mutation`；静态 |
| 12 | §3.2、§3.3 | 没有 Replace；set_dir 没有只读参数 | 静态 |
| 13 | §3.4 | 不查存在、只读和活跃写者；一律写 TOMBSTONE；不区分目录与递归 | 静态 |
| 14 | §3.5 | base 里的名字不能移动；环检测只挡直接自嵌 | `move_base`；静态 |
| 15 | §3.7 | 已实现（`detached.rs`）：没有名字的 inode 一小时后回收。读句柄尚未登记，不受保护 | `held_objects_tests` |
| 16 | §4 | fs_meta 和 Mgr 各合并一次，已删除的 base 项在列举里重新出现；列举会话无 TTL、无上限；INODE 条目逐条点查 | `deleted_entry_stays_hidden`；静态 |
| 17 | §5.1 | 按 flag 选基线：Cooling 上追加丢掉上一轮，绑定的对象上追加丢掉原内容；读不到块列表时降级为空 | `append_cooling`、`append_object` |
| 18 | §5.2、§5.3 | flush 原地截断重写，没有代次；可以只凭 inode 关闭，未 flush 的数据丢失而 close 成功 | `close_without_writer_flush`；静态 |
| 19 | §5.4 | 后台物化没有接线；手动物化在完成时重读状态当期望值；迁移把外部链接当成已有，删掉唯一来源 | `stale_finalize`、`linked_finalize`；静态 |
| 20 | §5.5 | 读句柄不固定版本；只有顺序读 | `reader_one_version`；静态 |
| 21 | §6.1、§6.2 | 发布直接取子目录的旧 base；跳过链接后清空全部 upper；全部计算在写事务内；INODE 行一并删除且不回收 | `publish_preserves_child_delta`、`publish_preserves_link_or_rejects`；静态 |
| 22 | §6.3 | copy_dir 和 snapshot 只看有没有 obj_id；未发布的目录走到 `unimplemented!()`；快照不只读 | `copy_includes_overlay`、`snapshot_is_read_only` |
| 23 | §6.4 | finalize_dir 的代码没有启用 | 静态 |
| 24 | §7 | 没有置位入口，多数写入口不检查 | `snapshot_is_read_only`；静态 |
| 25 | §8 | 已接入（`anchors.rs`）：每条持有对象的行都在存储层登记。`obj_stat` 尚未删除 | `held_objects_tests` |
| 26 | §9 | 错误是字符串，调用方按消息文本判断是否可重试 | 静态 |

已通过的对照：`reopen_cooling_control`（单次追加后重开服务可读回）、`move_upper_control`（upper 文件跨目录移动保持 inode 和内容）、`published_copy_control`（干净的已发布目录可复制）、`anchor_control`（手动登记持有后经 GC 仍可读）。

## 附录 C：相对 v3 的改动与待确认项

### C.1 需要 owner 确认的定案

有不同意见直接写在对应行下面。

| # | 定案 | 没有采纳的做法，或代价 | 来源 |
|---|---|---|---|
| Q1 | 发布保留子节点的 inode：只并入 OBJ 行和 TOMBSTONE 行，INODE 行不动（§6.2） | v3 清空全部 upper 并回收 inode，子节点身份每次发布都变，Linked 文件还会丢数据。代价是发布后 fs_meta 记录数不下降，收缩全靠 finalize_dir | v4 新定 |
| Q2 | 目录加 dirty 位，变更时向上传播到第一个已 dirty 的祖先（I7） | 不加这一位，每次发布都要遍历 inode 子树并逐个加载 base 比对，也答不出“有没有待发布的变更” | v4 新定 |
| Q3 | 首期可进入发布根的文件必须 Finalized，Linked 不放行（§6.1） | 放行 Linked 可以让大文件更早进快照，但快照依赖一个仍在 buffer 里的来源 | E2E 设计稿 §5.1 的建议 |
| Q4 | 租约过期后内容回到最后一次完整 checkpoint，并照常物化（§1.3） | v3 没有说明内容是什么；另一种做法是过期文件不自动物化，等写者回来或人工处理 | v4 新定，协调 v3 §1.3 与 E2E 设计稿 §3.2 |
| Q5 | 除 create_dir 外不隐式创建父目录（§3.0） | 现有路径助手会自动建，依赖它的调用方要先调 create_dir | v4 新定 |
| Q6 | 符号链接默认跟随，40 层，只有末段可以不跟随；delete、move、symlink、set_* 操作链接本身（§2.2） | v3 读路径不跟随、写路径跟随 | NFSP D2 的建议 |
| Q7 | 覆盖规则：move 按 POSIX（同类型，目录只能覆盖空目录）；Replace 等于原子的删除再绑定，被替换的 inode 失效（§3.0） | v3 的 set_file 只返回 EXISTS，move 允许覆盖任意目标 | v4 新定 |
| Q8 | 删除：目标不存在返回 NOT_FOUND；非空目录要 recursive；子树内有活跃写者返回 PATH_BUSY；打开的读句柄不阻止删除（§3.4） | v3 没有定义目录的删除 | v4 新定 |
| Q9 | 单项结构写只复核它依赖的事实，不比较整目录 rev（§1.2）。NFSP 的 `expected_revision` 相应变成可选的前置条件 | v3 的 I3 要求所有目录项写操作比较父目录 rev | v4 新定 |
| Q10 | read_only 只标在子树根上，检查时上溯；已取得租约的写句柄可以写完（§7） | v3 靠物化时继承，对已有子 inode 的目录置位或解除都不传播 | v4 新定 |
| Q11 | 事务不出 fs_meta，低层 inode / dentry 原语不对外（§0.4、§1.1） | v3 的事务对客户端可见 | NFSP D3、§7.2，E2E 设计稿 §2.1 |
| Q12 | 原生写入立即可见；网络上传用 set_file 一次绑定，绑定前不可见；暂存写不在 v4 定义（§5.6） | — | NFSP D4 的建议 |
| Q13 | 持续写入的文件阻塞祖先发布，首期如实返回阻塞项（§6.2） | 取上一个稳定版本入快照会破坏时间点一致性（附录 A 第 5 项） | v4 新定 |
| Q14 | list 改为无状态游标，三段式接口降为客户端封装（§4） | v3 把会话快照和流式合并列为二选一 | NFSP §5.2、§12.1 |
| Q15 | obj_stat 废弃，保活按 ndm_gc.md；OBJ 目录项按 dentry_id 登记持有者（§8） | v3 §8 的计数协议 | ndm_gc.md §3.1，实现评审 §5 |

### C.2 其余改动

| 章节 | 改动 | 原因 |
|---|---|---|
| 记法 | 正文不再标现状，差距集中到附录 B 并引用用例名 | v3 的“无标注即已实现”有多处不成立 |
| §1.1 | 所有命令统一为 plan、commit、post-commit | v3 规定事务内不做慢 IO，自己的伪代码却在事务里查 base、分配和关闭 buffer |
| §1.3 | seq 每次授予都加一；close、续租、物化都校验；buffer 自己隔离；规定续租点 | v3 的租约只在打开时起作用 |
| §2.3 | stat 只在 obj_id 确切代表当前内容时才返回它；走完对象内的尾部 | v3 对写入中的文件和有变更的目录返回 base_obj_id |
| §3.5 | 环检测、只读检查进事务；不再预先创建目标父目录 | v3 的引用步骤号有误，失败的移动会留下目录 |
| §3.7 | 新增 inode 回收 | v3 多处提到“登记回收”但没有定义 |
| §5.0、§5.1 | 再次开写按内容来源选基线；补上 Linked、Finalized 再次开写的转换；小文件直接到 Finalized | v3 按 flag 选基线，状态机缺这几条边 |
| §5.2、§5.5 | checkpoint 成代，读句柄固定版本 | v3 写“读到未 close 的最新数据”，一个句柄会读出两个版本 |
| §5.3 | close 是句柄上的操作，负责最后一次 checkpoint；租约在同一事务里释放 | v3 的 close 不校验持有者，租约在事务外释放 |
| §5.4 | 期望值取自领取时并包含 lease_seq；迁移的完成条件是脱离链接后可独立读回 | v3 只比较状态，重开一轮后旧任务仍能提交 |
| §6.1、§6.3 | 新增 complete_version，定义 copy_file、copy_dir、snapshot | v3 没有这三个公开操作 |
| §6.2 | 提交时校验读过的每个子节点 | v3 只比较父目录 rev，漏掉原 inode 上的重写和子目录的再次变更 |
| §6.4 | finalize_dir 定义为“发布后把父目录项换成对象引用” | v3 单独维护一套生成对象和删除子树的流程 |
| §9 | 新增 IO_ERROR、NOT_EMPTY、TOO_MANY_LINKS、LEASE_LOST、INVALID_STATE、CONFLICT、BUSY、STALE；去掉 IS_SYMLINK、NO_CONTENT | v3 正文用到的错误不在它的表里，也缺这几类 |
| 术语 | NDM 专指 NamedDataMgr | 与 E2E 设计稿一致 |

### C.3 确认后需要同步的文档

- [NFSP](NamedFileSystem_Protocol_v0.md)：对 Ops_v3 的章节引用；D2、D3、D4 改为已定；§8 错误表补上 EXISTS、READ_ONLY、NOT_DIR / IS_DIR、NOT_EMPTY、INVALID_MOVE、TOO_MANY_LINKS、LEASE_LOST、PUBLISH_PENDING；`expected_revision` 改为可选；`commit_file` 写明目标已存在时的 Create / Replace。
- [ndm_gc.md](GC/ndm_gc.md)：§5 的键能表达目录项持有者；六个调用点按 §8.2 对齐；§6 的共享事务前提改为 §8.3 的顺序。（已同步。）
- [E2E 设计稿](../src/cyfs/E2E-Design.md)与[开发计划](../src/cyfs/TODO.md)：依据由 Ops v3 改为 v4；§3.1 的可见性说明指向本文 §5.6。
- v3 文件头加一行“已被 v4 取代”。
