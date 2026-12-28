# CYFS 恢复开发前的实现评审

**2026-12-27 · `cyfs-ndn/main` · `f2fb81e`**　[端到端设计与 G1–G8](../../src/cyfs/E2E-Design.md) · [文件系统用例](cyfs_e2e_review.rs) · [远端存储用例](cyfs_store_review.rs) · [开发计划](../../src/cyfs/TODO.md)

**建议优先修复原生文件版本和目录视图，再打开自动物化、回收和迁移。** 现有 inode、稀疏 Overlay、差量写和不可变对象可继续使用。主要问题集中在组件交接时，各自判断成功的条件不同。

- 用户日常操作就能触发数据错误。连续两次追加只剩后一次，一次打开的读流可拼出两个版本，删除后的列表与路径查找不一致。
- 发布、复制所用的旧 Base 可能漏掉已确认的子树变更。把它作为同步基线，会让相册或备份系统漏收文件，甚至将缺项传播为删除。
- 显式物化、GC 和连续扩容分别暴露了三类不同故障。源字节被删、对象被回收、字节仍在却找不到，修复和恢复手段各不相同。
- 新增回环测试表明，切换到 HTTP 后端后，文件对象和块仍以不同方式依赖原节点的本地索引。元数据复制、独立存储节点和客户端缓存要分别设故障验收，见 §5.1 和 §6.1。

## 1. 范围与证据

从 [NamedFileMgr](../../src/cyfs/src/named_file_mgr.rs) 的公开入口进入，经过 [FsMetaClient](../../src/cyfs-lib/src/fsmeta_client.rs)、[FSMetaService](../../src/fs_meta/src/fs_meta_service.rs)、[LocalFileBufferService](../../src/fs_buffer/src/local_filebuffer.rs)，最终到 [NamedDataMgr](../../src/named_store/src/ndm.rs) 和 [NamedStore](../../src/named_store/src/named_store.rs)。复现环境使用真实本地 SQLite、临时磁盘目录和进程内调用，默认一个 Store，扩容用例增加到四个。通过文件正文、名字、句柄状态和独立访问原 Store 交叉验证。

**文件系统定向验证共 24 个用例，串行与 4 线程两次结果一致，4 个通过，20 个未满足目标。** 另有 3 个独立的 NamedStore 回环用例，1 个通过、2 个未满足分布式目标。这些用例专门挑选了风险路径，不能据此估计日常失败率。下文带用例名的结果均实跑过。读句柄固定版本、未 flush 时 close 的处理属于[设计建议](../../src/cyfs/E2E-Design.md)，用例记录现状与建议的差距。标为静态分析的内容未做相应故障注入。行号对应上述提交。

| 通过的对照 | 确认的能力 | 仍不能推出 |
| --- | --- | --- |
| `reopen_cooling_control` | 单次 append 返回后释放服务对象，在同一目录重新构造服务能读回 `first` | 断电、强杀或二次 flush 中断后仍安全 |
| `move_upper_control` | 已在 Upper 的文件跨目录移动保持 inode 和内容，旧路径消失 | Base 中的名字同样能改名 |
| `published_copy_control` | 干净已发布目录可复制，向目标新增文件不影响源 | 有未发布更新的源也能完整复制 |
| `anchor_control` | 手动调用 `fs_acquire` 后，小文件经一轮 GC 仍可读 | 所有命名空间路径已自动登记引用，整棵树都已保全 |

下文 **P0** 表示有数据丢失、错误成功、错误可见性或对应能力上线阻断。**P1** 表示功能、恢复或规模约束。手动调用的风险按启用该能力前的阻断项处理。文末给出[重跑方法](#reproduce)。

## 2. G1 · 热写和读句柄

### P0　重新打开没有继承正确的内容基线

| 用例 | 操作 | 实际结果 |
| --- | --- | --- |
| `append_cooling` | 同一路径 append `A`，回读验证后 append `B` | 两次均成功，最终只有 `B` |
| `append_object` | 把已物化、可读的 `prefix-` 按 ID 绑定到新路径，再 append `tail` | 最终只有 `tail` |

[Mgr 的 append](../../src/cyfs/src/named_file_mgr.rs#L1484) 确实 seek 到 EOF。问题在更早的 [handle_open_file_writer](../../src/fs_meta/src/fs_meta_service.rs#L4319)。仅 ContinueWrite 复用 Working/Cooling 的 handle。CreateOrAppend 另分配 buffer，未合并上一轮 Cooling 的差量。即使有 Base，[实际调用的 load_file_chunklist](../../src/fs_meta/src/fs_meta_service.rs#L1649) 仍返回空列表，调用方还用 `unwrap_or_default` 吞掉失败。[Mgr 同名方法](../../src/cyfs/src/named_file_mgr.rs#L1325) 没有被调用，且多处把错误降为空。

**修复与验收。** 按当前内容来源选择基线。Cooling 取最新已提交差量，Linked/Finalized 取状态中的对象，直接对象和 Base 子项解析 FileObject。缺块、解析失败必须中止且保留旧版。覆盖零长度、单块、跨块、重复打开及非截断局部覆盖。仅补全一个 loader 仍会丢失热文件前缀。

### P0　close 和 reader 未绑定一个可恢复版本

| 用例 | 操作 | 实际结果 |
| --- | --- | --- |
| `close_without_writer_flush` | 新 writer 写 `A`，直接 `close_file(inode)`，丢弃 writer | close 成功，回读为空 |
| `reader_one_version` | 分两次写 `AAAA`、`BBBB` 并 flush。reader 读前 4 字节，再覆盖为 `CCCCDDDD` 并 flush | 新 reader 读到新版，原 reader 拼出 `AAAADDDD` |

[writer.flush](../../src/cyfs/src/named_file_mgr.rs#L96) 才把内存脏块交给 diff 文件并更新状态。[close_file](../../src/cyfs/src/named_file_mgr.rs#L1546) 只提交 inode，[buffer.close](../../src/fs_buffer/src/local_filebuffer.rs#L1219) 只能同步已写入的文件。[reader](../../src/cyfs/src/named_file_mgr.rs#L968) 克隆了索引，后续却[按块重新打开同一路径](../../src/named_store/src/diff_chunk_list.rs#L389)，而 [flush 原地截断并重写](../../src/named_store/src/diff_chunk_list.rs#L1140)。

**静态风险。** 重写中途退出，前一轮已确认的索引可能指向截断文件。diff、[状态文件](../../src/named_store/src/diff_chunk_list.rs#L904)、[buffer DB](../../src/fs_buffer/src/local_filebuffer.rs#L1172) 和 fs_meta 分开提交。diff 文件缺失时 buffer.flush 甚至可以跳过同步。CommitPolicy 存在于 [Mgr 配置](../../src/cyfs/src/named_file_mgr.rs#L224)，关闭链路没有按 Immediate 和 Staged 分流。

**修复与验收。** 让写句柄负责 flush、提交、取消，避免调用者必须恰好按顺序操作两个对象。按代次写新文件或使用可恢复日志，校验后原子切换权威索引，旧 reader 释放后再回收。在数据同步、写索引、提交元数据之间分别终止测试进程，重启后只允许完整旧版或完整新版。

### P0　租约清理成功，后续状态转换仍会失败

| 用例 | 操作 | 实际结果 |
| --- | --- | --- |
| `resume_expired_writer` | 写入并 flush 后释放服务。只把测试库该行租约到期值改成过去，重开，等真实清理任务转为 Cooling，再 ContinueWrite | 报 `inode state conflict` |
| `stale_close` | A 正常关写，B 在同一 inode 重开，重放 A 的 close | 返回成功，B 从 Working 变为 Cooling |
| `stale_finalize` | 保存 A 的 Cooling handle，B 重开截断、写入并 flush，确认可读 B，再手动对 A 执行 `cacl_name` | 旧任务成功，路径变为 Finalized，回读从 B 倒退到 A |

1. [过期 SQL](../../src/fs_meta/src/fs_meta_service.rs#L462) 改成 Cooling 时未清空 `last_write_at`。[状态编解码](../../src/fs_meta/src/fs_meta_service.rs#L731) 对 Cooling 仅保留 handle 和 closed_at。[更新条件](../../src/fs_meta/src/fs_meta_service.rs#L2620) 要求旧 last_write_at 为 NULL，实际行非空。应统一转换逻辑并修复存量行。[原测试](../../src/fs_meta/src/fs_meta_service_tests.rs#L1534) 验证了状态或重新取租约，未走到重新开写。
2. [实例和 inode 组成 session](../../src/fs_meta/src/fs_meta_service.rs#L4359)，ContinueWrite 可进入 Working，返回的租约序号未传给 writer。[分配接口](../../src/fs_buffer/src/local_filebuffer.rs#L1034) 忽略 `_lease`，[close](../../src/fs_meta/src/fs_meta_service.rs#L4494) 读取当前 handle 和租约。生产 TTL 为 300 秒，清理周期 30 秒，常规写路径未见主动续租。应将调用者、handle、租约序号贯穿数据面和提交，重放返回原结果或冲突。
3. [物化回调](../../src/fs_buffer/src/local_filebuffer.rs#L925) 在完成时重新读取当前状态作为比较值，用 B 的状态去提交 A 的结果。应从领取任务时保存预期代次。同时修复[先标本地完成](../../src/fs_buffer/src/local_filebuffer.rs#L981)、后更新 fs_meta 失败而[重试短路](../../src/fs_buffer/src/local_filebuffer.rs#L1489)的窗口。对 Linked 分支同样检查。实测用例手动构造了旧任务晚到的次序。

## 3. G2 · 查找、列举与移动

| 优先级与用例 | 可复现的差异 | 代码证据和修复方向 |
| --- | --- | --- |
| P0　`deleted_entry_stays_hidden` | 发布 `/d` 后删除 `a`，stat 返回 NotFound，按每页 1 项列举却看到 `a` | [fs_meta 已移除墓碑及对应名字](../../src/fs_meta/src/fs_meta_service.rs#L1594)，[Mgr 又把结果当作原始 Upper](../../src/cyfs/src/named_file_mgr.rs#L587)，[从 Base 补回缺名](../../src/cyfs/src/named_file_mgr.rs#L746)。让一层独占合并职责 |
| P0　`missing_base_is_not_absence` | 绑定一个尚未拉取、实际含子目录 `a` 的目录 ID，独占创建同名文件却成功 | [NDM](../../src/named_store/src/ndm.rs#L595) 对缺目录体和目录内缺名均可返回 NotFound，[fs_meta](../../src/fs_meta/src/fs_meta_service.rs#L1459) 统一判为 Missing，并据此[允许创建](../../src/fs_meta/src/fs_meta_service.rs#L4106)。区分未知和确定不存在 |
| P1　`inner_stat` | 把已发布目录再绑定到 `/other`。能读 `/other/a` 的文件正文，stat 却报告 Dir | [stat](../../src/cyfs/src/named_file_mgr.rs#L321) 按外层 ID 取属性，尾部只透传。[open_reader](../../src/cyfs/src/named_file_mgr.rs#L1006) 则继续下钻。统一解析末端对象，用同一结果实现 stat、get_object_by_path、复制和读取 |
| P1　`move_base` | 发布前 Upper 跨目录移动成功，发布后能读的 Base 文件改名却报 not found | [移动源规划](../../src/fs_meta/src/fs_meta_service.rs#L1925) 只查 Upper。Base 命中时把原对象 ID 绑定到新名，旧名写墓碑，在同一事务验证双亲和目标 |
| P1　`failed_move_no_mutation` | 将 `/d` 移到 `/d/sub/d` 被拒，仍留下新目录 `sub` | [客户端](../../src/cyfs-lib/src/fsmeta_client.rs#L2071) 先确保两侧父目录存在，再检查后代路径。源查找与目标创建要拆开，目标准备与移动须能共同回滚 |

**静态分析。** [delete](../../src/fs_meta/src/fs_meta_service.rs#L3821) 直接写墓碑，未核对存在性、活跃写者或只读状态。[路径助手](../../src/cyfs-lib/src/fsmeta_client.rs#L847) 还会自动建父目录。移动有[双亲 rev 复核](../../src/fs_meta/src/fs_meta_service.rs#L1863)，但[服务端环检查](../../src/fs_meta/src/fs_meta_service.rs#L3885)仅挡直接自嵌。应把只读、目标覆盖规则、忙状态和祖先链检查下沉到权威事务。客户端基于字符串的检查无法覆盖并发改名。

[ReadOptions::auto_pull](../../src/cyfs/src/named_file_mgr.rs#L933) 未消费，[pull 方法](../../src/cyfs/src/named_file_mgr.rs#L1569)仍被注释。[Mgr 的 get_dir_child](../../src/cyfs/src/named_file_mgr.rs#L1037) 虽有 NotReady 映射，关键创建路径调用的是另一份实现。先把 `Missing / NeedPull / I/O failure` 分清并保证失败无副作用，再实现可选的自动拉取。

## 4. G3、G4 · 发布、同步与复制

| 优先级与用例 | 输入与操作 | 实际结果 |
| --- | --- | --- |
| P0　`publish_preserves_child_delta` | 先发布空的 `/p/sub`，再新增并物化 `new`，确认可见后发布 `/p`，把返回的根另挂到 `/published` | 发布成功，原路径 `/p/sub` 与独立挂载的 `/published/sub` 都为空 |
| P0　`publish_preserves_link_or_rejects` | 给目录加入一个符号链接，随后发布 | 返回对象 ID，链接从目录消失 |
| P0　`failed_publish_releases_transaction` | 发布包含未物化子文件的目录，收到失败后立即创建无关目录 | 下一次创建失败，SQLite 报 `database is locked` |
| P0　`copy_includes_overlay` | 发布空相册，再加入并物化照片，直接复制目录 | 返回成功，源有 `new`，目标为空 |
| P0　`snapshot_is_read_only` | 对已发布目录创建 snapshot，再向快照下建子目录 | 写入成功，未执行只读语义 |

**根因一，存在 Base 不能证明版本完整。** [node_obj_id](../../src/cyfs/src/named_file_mgr.rs#L1232) 对 Linked、Finalized 之外的状态回退到 base_obj_id。[发布循环](../../src/cyfs/src/named_file_mgr.rs#L1829) 直接取这个值，遇到 SymLink 则跳过，随后[逐条删除全部 Upper](../../src/cyfs/src/named_file_mgr.rs#L1933)。子目录旧 Base 被错误收进新根，通向真实增量的边又被移除。实验观察到的是路径不可达，未认定被脱离的所有底层字节都已物理删除。同步方一旦接受这样的根，后续按 ID 跳过子树就会持续漏项。

[copy_dir 与 snapshot](../../src/cyfs/src/named_file_mgr.rs#L494) 也只检查 obj_id 是否存在，忽略 `is_target_readonly`。缺少 Base 时 copy_dir 及其调用者 snapshot 可能进入 `unimplemented!()`，[set_file_with_body](../../src/cyfs/src/named_file_mgr.rs#L385) 同样如此。应共享一个“取得完整源版本”的入口，无法给出本次版本就返回待处理或不支持，不能成功绑定旧根。只读检查必须覆盖首次惰性展开和后续变更。

**根因二，事务既过长又缺统一退出处理。** [publish_dir](../../src/cyfs/src/named_file_mgr.rs#L1745) 手动开启 [BEGIN IMMEDIATE](../../src/fs_meta/src/fs_meta_service.rs#L712)，在写锁内加载 Base、逐项读取对象并写入新根。若[子项未发布](../../src/cyfs/src/named_file_mgr.rs#L1863)等路径经 `?` 返回，部分分支没有回滚。普通写入的 busy timeout 为 5 秒，悬挂事务的[默认超时](../../src/fs_meta/src/fs_meta_service.rs#L66)为 300 秒。先用统一事务守卫兜住异常和取消，再将对象 I/O 移出去。

**对 Ops v3 §6.1 的修订建议。** 移动 begin_txn 还不够。[原 inode 重开](../../src/fs_meta/src/fs_meta_service.rs#L4242)与[状态更新](../../src/fs_meta/src/fs_meta_service.rs#L2608)可以不改父目录项。若只在末尾检查父 rev，计算期间发生的子文件重写仍会被当作旧版清掉。这是缩短事务时的设计风险，当前串行复现已独立证明旧 Base 选择错误。按[设计稿 §5](../../src/cyfs/E2E-Design.md) 校验子版本或分离冻结代次，并增加“计算中重写同一 inode”的受控交错测试。

## 5. G4、G5 · 物化、回收和扩容

### P0　手动 finalize 删除唯一可读来源

`linked_finalize` 写入 **64 MiB + 1 字节**，通过 `cacl_name` 进入 Linked，逐字节回读一致。显式 `finalize` 成功后 inode 为 Finalized，diff 已不存在，再读正文得到 `No such file or directory`。

[阈值](../../src/fs_buffer/src/local_filebuffer.rs#L30) 是两个 [32 MiB 块](../../src/ndn-lib/src/chunk/chunk.rs#L19)。大文件先[注册 LocalLink](../../src/fs_buffer/src/local_filebuffer.rs#L1402)，[have_chunk](../../src/named_store/src/ndm.rs#L864) 将[可读 LocalLink 视为已有](../../src/named_store/src/ndm.rs#L701)。于是[物化复制](../../src/fs_buffer/src/local_filebuffer.rs#L725)跳过真实写入，[完成逻辑](../../src/fs_buffer/src/local_filebuffer.rs#L1003)更新状态后删除源文件。后端本已有独立块时[回退读取](../../src/named_store/src/named_store.rs#L287)可能掩盖问题。

应以**目标在脱离源链接后仍可独立回读**作为完成条件。普通文件与 [Overlay 脏块](../../src/fs_buffer/src/local_filebuffer.rs#L765)均要检查，后者仅做了静态分析。无目标 Store 时须失败并保留源。当前 [NamedStore 的实际 PUT](../../src/named_store/src/named_store.rs#L473) 在 AlreadyExists 时已有检查尺寸并补登 Completed 的逻辑，本例中上层直接跳过了 PUT。

### P0　路径引用没有保护对象免于 GC

`gc_retains_live_file` 将一个小文件直接物化并确认可读，再显式执行 `maintenance_round(true)`，报告驱逐 1 个对象，原路径回读 NotFound。对照 `anchor_control` 只增加一次 `fs_acquire`，相同流程可读。此处确认的是文件对象丢失，未证明其所有块在同一轮中也被删除。

[fs_meta 的 set_file](../../src/fs_meta/src/fs_meta_service.rs#L3746) 更新本库 obj_stat，[set_dir](../../src/fs_meta/src/fs_meta_service.rs#L3816) 计数仍待补齐。Store 的[保护表](../../src/named_store/src/store_db.rs#L464)和 [NDM 引用 API](../../src/named_store/src/ndm.rs#L1483) 独立存在。当前文件系统生产路径未接入这组 API。[GC 设计 §5](../GC/ndm_gc.md) 希望共享事务，实际 fs_meta、buffer DB 和各 Store 各自开库，不能依赖一个 txid 同时提交。

先禁止对没有完整保护关系的文件系统数据执行驱逐。按绑定持有新引用，持久化变更意图，重启可重放。直接 OBJ 目录项不一定有独立 inode。例如同一目录下的 `a` 和 `b` 引用同一对象，若仅用父 inode 和相同字段标记去重，删除 `a` 就可能提前解除 `b` 的保护。可按目录项分别登记，或在最后一条绑定消失时再释放。验收要覆盖双路径、旧快照仍在、释放最后一个引用、跨 Store 子引用传播和中断恢复。

### P0　连续扩容后旧对象仍在，布局已找不到它

`expansion_preserves_roots` 在单 Store 绑定 32 个不同目录对象，逐次增加三个本地 Store，每轮经原路径取对象。到 epoch 4 时 `/d0` 报 NotFound，直接访问原 Store 仍能读到同一 ID。该现象是路由遗漏，不能按文件已删除处理。

[expand_store](../../src/cyfs/src/named_file_mgr.rs#L1647) 注册 Store 并添加内存布局。[NDM 默认只保留三版](../../src/named_store/src/ndm.rs#L390)，[超限即淘汰](../../src/named_store/src/ndm.rs#L450)，[读取](../../src/named_store/src/ndm.rs#L500)只尝试这些布局选出的主目标。还需约束 [compact](../../src/named_store/src/ndm.rs#L641) 和[从配置重建单版布局](../../src/named_store/src/ndm.rs#L375)。建议按迁移完成证据淘汰旧版，未完成时保留查询路径或明确拒绝下一次变更。测试应加入迁移中重启、目标满盘和旧节点离线。

### 5.1 G5 · P0　原节点丢失后，远端存储能否独立服务

[原 HTTP 对象测试](../../src/named_store/src/test_http_backend_mgr.rs#L649)选择了路由到远端的对象，但写入与读回使用同一个 Mgr。新增[三个回环用例](cyfs_store_review.rs)复用其 HTTP 网关，源端、写入端和替代端各有独立的临时目录。只测 NamedStore 层，不经过 fs_meta 或 FUSE。

| 用例 | 已确认的事实 | 对分布式化的影响 |
| --- | --- | --- |
| `direct_http_object_control` 通过 | 直接调用 HTTP backend PUT、GET 取回相同对象体 | 网关路径在该测试中可用 |
| `object_visible_at_origin` 失败 | 配置 HTTP backend 的 NamedStore 写对象后自己能读，直接向同一源端 GET 返回 `NotFound` | [对象写入和读取](../../src/named_store/src/named_store.rs#L201)只操作前端 DB。原机丢失可能连文件描述和块列表都无法找回 |
| `chunk_read_from_fresh_index` 失败 | 写块后直接从 HTTP 源端读到完整字节。换成同 Store ID、同地址、空索引的 NamedStore，按同一 ChunkId 打开返回 `NotFound` | [块读取](../../src/named_store/src/named_store.rs#L281)先要求前端存在记录，再调用 backend。远端有数据也可能无法发现 |

建议先定义独立节点的写入、查询与恢复语义。对象和块都要能由新节点按 ID 读回，前端索引可以丢弃重建。重复上传同一块可以帮助登记索引，但恢复时未必还有原始字节可供重传。验收应在原机离线、替代端仅持有布局和已发布根的条件下，逐级读取目录、文件描述、块列表和正文。

## 6. 尚未走通的链路与规模成本

本节为静态分析。前述本地和回环用例均不能替代跨进程、真实挂载或故障域验收。

### 6.1 四项架构目标各自的实现缺口

**G6 · fs_meta 需要可重放的文件系统命令。** [SQLite 事务](../../src/fs_meta/src/fs_meta_service.rs#L4087)打开后还会[读取 Base 对象](../../src/fs_meta/src/fs_meta_service.rs#L4108)、[分配本地 buffer](../../src/fs_meta/src/fs_meta_service.rs#L4412)，关写会[关闭 buffer](../../src/fs_meta/src/fs_meta_service.rs#L4513)。[租约清理](../../src/fs_meta/src/fs_meta_service.rs#L430)依赖本机时钟。让每个副本独立执行这些步骤，会把本地故障、不同时间和分配结果带入状态机。应先分离外部准备、带版本条件的原子提交和可重试的提交后任务，随后在 SQLite 和候选存储上重放同一组命令，比较两侧目录、inode、租约、引用和去重结果。

同工作区 `buckyos@a814f0b77` 的 `src/kernel/klog_daemon/src/main.rs` 第 107–172 行已装配 RocksDB、OpenRaft 与快照。`src/kernel/klog/src/lib.rs` 第 43–80 行和 `network/request.rs` 第 149–186 行提供追加、单键条件写和单键删除。`service/mod.rs` 第 1176、1236–1255 行可选择线性化读，默认不要求。`state_store/rocksdb.rs` 第 2014–2017、2050–2055 行删除后重建键可从 revision 1 开始。**单键 revision 不能直接用作跨重建的写租约代次。** 用多次独立 Put/Delete 实现移动也会暴露中间状态。建议先验证候选方案能否在一条日志中决定整个 Move 的成败，并将去重结果和已应用位置纳入快照。故障测试要覆盖多数持久化后回包前切主、旧主恢复、少数分区只读、快照恢复后旧请求重放。

**G5 · 还缺跨设备确认和修复。** [daemon 要求至少三个 Store](../../src/fs_daemon/src/fs_daemon.rs#L1250)，[布局](../../src/named_store/src/store_layout.rs#L231)也能选择多个目标。但[写对象](../../src/named_store/src/ndm.rs#L821)和[写块](../../src/named_store/src/ndm.rs#L1303)均只选[当前主目标](../../src/named_store/src/ndm.rs#L616)。[设备没有配置 HTTP 映射](../../src/named_store/src/ndm.rs#L104)时[走本地后端](../../src/named_store/src/ndm.rs#L322)。需要对照期望拓扑核实实际故障域。[have_chunk](../../src/named_store/src/ndm.rs#L864)可把[有效 LocalLink](../../src/named_store/src/ndm.rs#L705)算作已有，HTTP [HEAD](../../src/named_store/src/store_http_gateway.rs#L212)会报告 completed，[PUT](../../src/named_store/src/store_http_gateway.rs#L290)可提前返回已存在。这样的响应不足以证明远端有独立副本。应移除链接源再冷读，分别测存储节点下线、热节点丢失、扩容中断和旧布局退役。

**G7 · Linux 需要独立的内核客户端。** [现有挂载入口](../../src/fs_daemon/src/fs_daemon.rs#L1367)走 FUSE，用户态 Mgr [打开文件](../../src/cyfs/src/named_file_mgr.rs#L933)只返回 AsyncRead 且忽略 ReadOptions。底层已有按块和块列表[位置读](../../src/named_store/src/ndm.rs#L259)，还需向上暴露固定版本、长度、范围、取消和错误。先让两个客户端共用这些行为测试。内核版要另测冷缓存访问、同长度覆盖后新旧句柄并读、fsync 后故障、断网卸载和内存压力。现阶段尚无两条挂载路径的对比实测。

**G8 · 还缺从授权根到按需取块的挂载客户端。** 同版本 BuckyOS 的 `src/frame/nfs_server/README.md` 第 1–25 行介绍基于宿主文件系统和 filedb 的 NFSP 服务，`src/frame/nfs_server/src/mount/target.rs` 第 40–41 行只接受 `file://` 和 `smb://`。本仓库已有 [Range](../../src/ndn-toolkit/src/cyfs_ndn_client.rs#L653)、[拉入 NamedStore](../../src/ndn-toolkit/src/cyfs_ndn_client.rs#L817)和[对象校验](../../src/ndn-toolkit/src/cyfs_ndn_client.rs#L1381)。[整目录断点拉取](../../src/ndn-toolkit/src/cyfs_ndn_dir_pull.rs#L107)不携带会话令牌，适合作为离线导入参考。私有挂载仍需绑定会话、导出范围、版本和缓存权限，补齐重连、淘汰及版本失效。跨 Zone 首测只读冻结目录，分别量化首屏往返数、热读正文回源字节和撤权生效窗口。

### 6.2 其他依赖

| 设计目标 | 现状与代码入口 | 下一项可证伪的验收 |
| --- | --- | --- |
| G1、G4　自动冷却与元数据收缩 | [启动代码](../../src/fs_meta/src/fs_meta_service.rs#L304) 接入了超时事务与写租约清理。[后台队列](../../src/fs_meta/src/background.rs#L10) 只有 FinalizeDir、LazyMigration，未见生产执行器将关写一路推进到文件物化和[冷目录收缩](../../src/fs_meta/src/fs_meta_service.rs#L988)。手动调用的成功或失败不代表自动执行 | 写一批数据后只等待服务推进，期间改名、重开、重启。核对可读字节、积压、最老任务年龄、孤立 inode、活动 dentry 与 buffer 占用 |
| G1、G2　跨进程访问 | [fs_daemon](../../src/fs_daemon/src/fs_daemon.rs#L1296) 组装进程内服务。[kRPC 分支](../../src/cyfs-lib/src/fsmeta_client.rs#L1930) 能请求开写，读、关写及多项路径操作返回 Unsupported。writer 还要[获取本地 buffer](../../src/cyfs/src/named_file_mgr.rs#L1390) | 先用一个独立文件服务托管完整 Mgr，两个真实客户端共享一个权威，覆盖同名创建、互斥写、响应丢失、断线续租和读版本切换 |
| G3　目录同步 | [NFSP §5.6](../NamedFileSystem_Protocol_v0.md) 约定 Watch 可选。单次 publish 还不能提供按 LiveRef 持续查询完整根、错过消息后比较版本的保证 | 客户端从 D1 离线至 D4，只修改一个月份，重连后跳过未变年份。缺对象或权限变化时不推进错误基线 |
| G5　远端与恢复 | [NamedStore](../../src/named_store/src/named_store.rs#L143) 在可替换 backend 前仍使用本地 DB 存[对象体](../../src/named_store/src/named_store.rs#L201)与[块状态](../../src/named_store/src/named_store.rs#L277)。文件系统链路未见覆盖热写、布局、根和对象依赖的定期备份与恢复流程 | 新目录或替代节点从备份重建，检查路径、属性、链接、保留版本和所有字节。分别测进程退出、热节点丢失、冷节点掉线的恢复时间及丢失窗口 |

**产品接入边界。** 另核对同工作区 `buckyos@a814f0b77` 的 `product/bucky_file/nfs_server.md` §1、§6，`design/nfs_server/nfs-bucket-design.md` §8.3 和 `src/frame/nfs_server/src/mutate.rs` 第 187、341、415–427 行。当前实体目录的创建、改名和删除仍经过宿主文件系统。Luz 通过已发布根增量建库是目标场景。建议保留现有 NFSP 客户端边界，先在本仓库独立验证完整文件服务，再替换实体树后端。虚拟集合、搜索与分享策略继续归上层处理。

### 6.3 会先遇到的三个成本

1. **持续写入。** [脏块](../../src/named_store/src/diff_chunk_list.rs#L852)驻留内存，[重开](../../src/named_store/src/diff_chunk_list.rs#L752)全读 diff，[每次 flush](../../src/named_store/src/diff_chunk_list.rs#L1149)重新写入并计算全部脏块。一个持续打开的 writer 每次追加 b 字节并 flush，N 轮可累计写约 `b × N(N+1)/2` 字节。首次局部修改基线块还会[读完整块](../../src/named_store/src/diff_chunk_list.rs#L1284)。[容量预算](../../src/fs_buffer/src/local_filebuffer.rs#L1051)依赖 expected_size，[重启计数从零开始](../../src/fs_buffer/src/local_filebuffer.rs#L235)。应测超过内存和磁盘预算时的背压、RSS 峰值、每次提交实际写入量。
2. **大目录与事务。** [fs_meta](../../src/fs_meta/src/fs_meta_service.rs#L2834) 全量合并后逐 inode 查属性，[列表缓存](../../src/fs_meta/src/list_cache.rs#L12)没有总量或 TTL，Mgr 还可能保留第二份。开写、关写会在写事务内[分配](../../src/fs_meta/src/fs_meta_service.rs#L4412)或[同步 buffer](../../src/fs_meta/src/fs_meta_service.rs#L4513)。在 1 万和 10 万项上测首页延迟、SQL/对象读取次数、内存和无关目录写入 p99。优先解决重复合并、批量查询、过期回收及锁内慢 I/O。
3. **范围读。** [原生 reader](../../src/cyfs/src/named_file_mgr.rs#L933) 对外只暴露 AsyncRead。[FUSE read_path](../../src/fs_daemon/src/fs_daemon.rs#L623) 持 Mgr 锁，每次从头丢弃 offset 字节。以 128 KiB 一次顺序读 1 GiB，8192 个请求累计处理约 4 TiB 的逻辑数据。应保存 reader 句柄并暴露位置读，让开销与请求区间相关。这里和上一项写放大均为代码模型，未实测磁盘流量或吞吐。

### 6.4 FUSE 单独验收

- **P0 挂载生命周期。** [spawn_mount2 后立即 join](../../src/fs_daemon/src/fs_daemon.rs#L1367)。本次解析的 fuser 0.14.0 在 `src/session.rs:252–261` 的 `BackgroundSession::join` 中先 drop 挂载对象再等线程。需验证挂载持续存在、跨请求可用和主动退出清理。
- **P0 持久化。** [flush](../../src/fs_daemon/src/fs_daemon.rs#L822)、[fsyncdir 和 fsync](../../src/fs_daemon/src/fs_daemon.rs#L931) 直接成功。[release_handle](../../src/fs_daemon/src/fs_daemon.rs#L678) 才移除句柄并 flush。须在 fsync 返回后、close 前终止测试 daemon，重挂载验证完整内容，另测空间不足时错误传回。
- **P0/P1 操作语义。** [rmdir](../../src/fs_daemon/src/fs_daemon.rs#L876) 转给 unlink，缺非空保护。rename 忽略 flags，[非零 truncate](../../src/fs_daemon/src/fs_daemon.rs#L1122) 在有 fh 时可能未改长度就继续。[普通可写打开](../../src/fs_daemon/src/fs_daemon.rs#L525) 也走 CreateOrAppend，受 §2 影响。按支持清单验证，未实现的请求应显式拒绝。

## 7. 恢复开发顺序

沿用 [M0–M5 计划](../../src/cyfs/TODO.md)。本次建议把下列问题提前到对应能力开放之前。每一阶段应把相关复现用例迁入常规测试，修复后用正向断言持续保护。

| 阶段 | 优先交付 | 通过条件 |
| --- | --- | --- |
| M0 先阻止错误成功 | 保留 4 个对照，修复热/冷追加、删除回显、缺 Base 时误创建和发布漏项、漏回滚。暂不开放未经保护的自动物化与回收 | 已成功的操作都能回读对应名字和字节，失败后不改变原树、不阻塞无关写 |
| M1 固定版本与提交 | 定义可重放的命令、提交位置、writer 续租与取消、reader 版本。修复过期状态、旧 close、旧任务和不可恢复的原地重写 | 双写者交错、租约超时、每个提交边界故障后可重试，旧代次无法提交。另测同一文件反复打开及冷热切换 |
| M2 进程外验证 | 最小 NFSP 服务接真实 Mgr，至少支持 resolve/list、读范围、开写/提交、移动及结构化错误。独立验证带缓存客户端的跨 Zone 只读路径 | 两个独立客户端重连后看到相同已提交版本，响应丢失不重复执行。已缓存的冻结范围再次读无正文回源，过期授权不能继续读 |
| M3 元数据复制 | 挑选复制日志与定制状态机，先做 SQLite 对照和快照追赶，再切换权威 | 回包丢失后切主或切换服务入口均不重复执行，旧主写入被拒，副本读达到声明的新鲜度 |
| M3 内容冗余与后台任务 | 并行验证独立 NamedStore、热写副本、物化保活，再启用发布、收缩、修复、迁移和备份 | 失去原机或索引后按回执读回，旧快照经 GC 可读，连续扩容中重启仍可达，最后完成空机恢复 |
| M4 Linux 挂载 | FUSE 作为对照。纯内核客户端从 Frozen 只读推进到 Live 读和 Zone 内写 | 无本机代理时仍能冷读、重连和提交。两条路径分别验收语义与性能 |
| M5 集成 | 按交付范围接入 BuckyOS 和相册，单列未启用的能力 | 相册按最新完整根核对，无变化不重扫，漏通知后能追平，撤权不被解释为删除 |

<a id="reproduce"></a>
## 8. 重跑方法和测试边界

在 `cyfs-ndn` 根目录执行。用例放在文档目录，默认 Cargo 测试不会加载这些尚未满足的契约。临时副本选择 fs_meta 作为集成测试宿主，因为它已依赖 cyfs、fs-buffer、named_store 和 tempfile，无需改工作区依赖。远端存储用例插入临时副本的既有测试模块，需允许绑定 `127.0.0.1` 的临时端口。各条测试独立执行，基线中部分命令预期失败。

```bash
review_dir=$(mktemp -d)
git archive HEAD src LICENSE | tar -x -C "$review_dir"
mkdir -p "$review_dir/src/fs_meta/tests"
cp doc/Reviews/cyfs_e2e_review.rs "$review_dir/src/fs_meta/tests/"
cp doc/Reviews/cyfs_store_review.rs "$review_dir/src/named_store/src/"
sed -i '/^mod tests {/a\    include!("cyfs_store_review.rs");' "$review_dir/src/named_store/src/test_http_backend_mgr.rs"
cp src/Cargo.lock "$review_dir/src/"
cd "$review_dir/src"
cargo test --locked --offline -p cyfs -p fs_meta -p fs-buffer --lib
cargo test --locked --offline -p named_store --lib cyfs_store_review -- --test-threads=1
cargo test --locked --offline -p fs_meta --test cyfs_e2e_review -- --test-threads=1
cargo test --locked --offline -p fs_meta --test cyfs_e2e_review -- --test-threads=4
```

以上命令复现本机有缓存和本地锁文件的环境。仓库忽略 `src/Cargo.lock`。新检出没有锁文件时，跳过复制锁文件，进入临时副本后由 Cargo 生成锁文件并获取依赖，记录实际解析版本。基线为 Linux、Cargo 1.99.1、debug、本地锁解析 buckyos-base 的 main 分支到 `e245429e`。评审基线的定向测试会以非零状态结束，可将 `-- --test-threads=1` 换成 `-- append_cooling --exact` 单独定位。

- **原有单测。** cyfs 自身 0 项，fs-buffer 13 项通过。fs_meta 首轮 135 通过、1 失败，完整重跑 136 项通过。失败的 [test_node_with_lease_info](../../src/fs_meta/src/fs_meta_service_tests.rs#L1898) 单跑 5 次均通过。它写入固定且已过期的时间戳 `9999999`，与清理任务存在时序竞争的可能。此处与稳定复现的过期后无法续写分开处理。
- **实测边界。** `cacl_name`、`finalize`、GC、扩容均由用例显式调用。重开服务在同一进程完成。未运行跨机网络、断电、备份还原、线上数据迁移或性能基准。未使用用户目录。
- **FUSE 环境。** 默认 `cargo test --locked --offline -p fs_daemon` 因缺少 fuse3/fuse 的 pkg-config 系统库失败，也无 `/dev/fuse`。在另一临时副本中仅关闭 fuser 0.14 的默认 libfuse 特性后，Linux 下 [7 个辅助测试](../../src/fs_daemon/src/fs_daemon_tests.rs) 全部通过。没有验证真实挂载或内核回调。
