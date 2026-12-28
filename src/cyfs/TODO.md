# CYFS 独立开发与验证 TODO

原计划 2026-10-20。2026-12-27 补充架构目标，并按实现评审补齐 M0、M1，把四个架构目标拆成长期目标 L1–L4。

> 设计与验证依据见[端到端设计](E2E-Design.md)和[实现评审](../../doc/Reviews/cyfs-e2e.md)。[定向复现用例](../../doc/Reviews/cyfs_e2e_review.rs)共 24 个，[远端存储用例](../../doc/Reviews/cyfs_store_review.rs)共 3 个，两组尚未接入常规测试。下文验收条件里的反引号名称是这两组中的用例名。所有条目均待验收。

目标来自 [readme.md](readme.md)：面向家用分布式环境，通过分布式存储扩容，通过读写缓存改善可用性，通过定期备份提高可靠性；持续将冷数据对象化，减少 fs_meta 的可变记录，逐步支持更大的文件系统。

## 开发边界与推进顺序

- **正式接入 BuckyOS 是 0.8 版本的规划。当前在 cyfs-ndn 内独立开发和验证，不依赖运行中的 BuckyOS Zone、nfs-server、Desktop 或用户数据。**
- 当前 nfs-server 的活文件读写以宿主文件系统为后端，尚不能代表 CYFS 的端到端性能；当前 fs_daemon 使用进程内 fs_meta/fs_buffer，也不是 NFSP 客户端。
- 先验证自有 client、协议和服务的完整链路，再分别验证 FUSE 和 Linux 纯内核挂载。复用现有协议和组件，独立测试入口不复制 nfs-server 的完整产品功能。
- 原生 API 的一致性、单写、提交和缓存契约应先明确。FUSE 的 POSIX 兼容能力单独列出，不能用接口存在或返回成功代替语义实现。
- **0.8 关键路径：M0 正确性回归 → M1 单机原生链路 → M2 独立网络链路 → M3 生命周期、扩容与备份 → M5 集成准入。** 交付范围包含 FUSE 时，M4 也在这条路径上。性能和故障测试随各阶段持续执行。
- **长期目标单独排期：L1 元数据复制、L2 跨设备冗余、L3 跨 Zone 只读挂载、L4 Linux 内核挂载。** 按能力独立验收，版本范围另定，默认不是 M5 的前置条件。某项要纳入 0.8 时，在该节标明并把它的验收并入 M5。每项先做闸门条目，通过后再展开其余条目。L1 与 L2 可并行推进，L4 可在协议稳定后提前做只读原型。
- 实现评审 §7 沿用旧的阶段名：其中「M3 元数据复制」对应 L1，「M3 内容冗余」里的副本确认对应 L2，M2 里的跨 Zone 只读路径对应 L3，「M4 Linux 挂载」的纯内核部分对应 L4。
- FUSE 按系统接口的交付范围独立验收；未启用 FUSE 时，不把完整 POSIX 兼容作为原生服务接入的前置条件。

优先级：P0 为数据正确性或相应阶段的验收阻断；P1 为设计目标、关键性能或恢复能力。长期目标不标优先级，以各自的闸门条目为先。下列未勾选项均未验收完成。

参考设计：[CYFS v2](../../doc/cyfs_v2.md)、[NFSP](../../doc/NamedFileSystem_Protocol_v0.md)、[FUSE 行为](../fs_daemon/fuse_behavior.md)、[FUSE 用例](../fs_daemon/testcase.md)。文档描述与实现不一致时，先明确契约并同步修正文档。

## M0：把已复现的数据问题纳入仓库回归

2026-12-27 在 `f2fb81e` 上重跑：原有单测 fs_meta 136 项、fs-buffer 13 项通过，cyfs 自身没有测试。定向用例 24 个中 4 个对照通过、20 个未满足；远端存储用例 3 个中 1 个对照通过、2 个未满足。以下验收必须重新执行，不能用历史结果代替。

| 优先级 | TODO | 验收条件 | 代码入口 |
| --- | --- | --- | --- |
| P0 | [ ] 修复 Linked → Finalized 将 LocalLink 当成已完成物化，随后删除其 backing buffer | `linked_finalize`。写入 64 MiB + 1 字节，Linked 前后、finalize 后和服务重启后逐字节一致；先确认目标内容持久化，再删除源 buffer；覆盖普通文件及 overlay dirty chunks | [local_filebuffer.rs](../fs_buffer/src/local_filebuffer.rs)、[ndm.rs](../named_store/src/ndm.rs) |
| P0 | [ ] 追加和非截断写打开时，按当前内容来源取基线：Cooling 取最新已提交差量，Linked/Finalized 取状态中的对象，ObjId dentry 和 Base 子项解析 FileObject。只实现 fs_meta 的 `load_file_chunklist` 不够，Cooling 状态没有 base 对象，CreateOrAppend 会拿空列表另开 buffer | `append_cooling`、`append_object`。已有 `existing-prefix-`，append `tail` 后必须为 `existing-prefix-tail`；缺块或解析失败时中止并保留旧版，不能降为空；覆盖零长度、跨 chunk 追加、重复打开及非截断局部覆盖 | [fs_meta_service.rs](../fs_meta/src/fs_meta_service.rs)、[named_file_mgr.rs](src/named_file_mgr.rs) |
| P0 | [ ] 发布、复制和快照共用一个「取得完整源版本」的入口。有 Base 不代表版本完整，本层或下层还有未发布变更时，不能把旧 Base 当成当前内容 | `publish_preserves_child_delta`、`copy_includes_overlay`。子目录有未发布变更时，发布得到的根和复制得到的目标都包含它；给不出本次版本就返回待处理或不支持，不能成功绑定旧根 | [named_file_mgr.rs](src/named_file_mgr.rs) |
| P0 | [ ] 修复 `publish_dir` 跳过 SymLink 后清空全部 upper dentries | `publish_preserves_link_or_rejects`。含符号链接的目录发布后 namespace 保持一致；若对象格式暂不支持，必须在修改 namespace 前明确拒绝，不能静默删除 | [named_file_mgr.rs](src/named_file_mgr.rs) |
| P0 | [ ] 修复 `publish_dir` 失败路径遗留事务 | `failed_publish_releases_transaction`。未发布 child、对象读取/写入失败、提交冲突等出口均释放事务；失败后无关目录写入成功，不等待事务超时清理 | [named_file_mgr.rs](src/named_file_mgr.rs)、[fs_meta_service.rs](../fs_meta/src/fs_meta_service.rs) |
| P0 | [ ] 修复删除后列举回显。fs_meta 已移除墓碑和对应名字，NamedFileMgr 又从 Base 把缺名补回；让一层独占合并职责 | `deleted_entry_stays_hidden`。发布后删除的名字在 stat、分页列举和路径查找中都不再出现 | [named_file_mgr.rs](src/named_file_mgr.rs)、[fs_meta_service.rs](../fs_meta/src/fs_meta_service.rs) |
| P0 | [ ] 区分 Base「尚未拉取」和「确定不存在」。读不到目录体时不能判为缺名，更不能据此允许独占创建 | `missing_base_is_not_absence`。Base 读不到时返回 `NEED_PULL` 或具体 I/O 错误，创建失败且不留副作用 | [ndm.rs](../named_store/src/ndm.rs)、[fs_meta_service.rs](../fs_meta/src/fs_meta_service.rs) |
| P0 | [ ] 快照执行只读语义，覆盖首次惰性展开和后续变更 | `snapshot_is_read_only`。向快照下创建、写入、移动和删除均被拒绝 | [named_file_mgr.rs](src/named_file_mgr.rs) |

- [ ] 把上表涉及的用例和 4 + 1 个对照迁入常规测试；同时覆盖正常路径和故障重试，修复后改为正向断言并保持通过。其余用例随所属阶段迁入。
- [ ] 确定跨组件回归的宿主 crate 和运行入口。cyfs 自身没有测试，评审借 `fs_meta/tests` 运行，因为 fs_meta 已依赖 cyfs、fs-buffer 和 named_store。仓库没有 CI，要写明谁在何时运行、失败如何阻断合并。
- [ ] 查清 `test_node_with_lease_info` 的偶发失败。评审首轮遇到一次，单跑 5 次均通过；它写入固定的过期时间戳，可能与租约清理任务竞争。与稳定复现的 `resume_expired_writer` 分开处理。
- [ ] 核对并补齐 `set_file_with_body`、`copy_dir`、snapshot 等公开 API 中的占位实现；未支持能力返回明确错误，不能触发 `unimplemented!()` panic。
- [ ] 单独记录自动生命周期尚未接通的现状：Linked/finalize 问题已能显式调用复现，不能误写成当前后台已经自动执行该流程。
- [x] 在 M3 的引用保活接通前，不对承载 CYFS 文件系统数据的 Store 启用 GC 驱逐。（引用保活已接通。）`gc_retains_live_file` 在 CYFS 独立测试中复现了活文件对象被驱逐。当前 nfs-server 的普通文件仍由宿主机本地文件系统存储。NamedStore 的后台和手动清理另见 [GC 的 P0 修复清单](../../doc/GC/TODO.md)。

## M1：单机原生链路的语义、持久化与成本

### P0：统一提交及恢复契约

- [ ] 将创建、移动、租约、提交和发布收敛为有前置条件和请求 ID 的命令，固定原子更新范围、去重结果和提交位置。外部 I/O 与可重放操作分离：buffer 分配与同步、远端 I/O 和目录对象构建移出全库写锁，提交时在短事务里复核条件。用 SQLite 做行为对照，同一操作序列重放得到相同结果。
- [ ] 提交时的条件复核要覆盖读过的子节点。子文件在原 inode 上重写不改父目录 rev，只校验父 rev 会把新写入的入口当旧版清掉。校验读过的子节点版本及其绑定，或冻结一代 Upper 并把并发变更写到下一代。增加「计算期间重写同一 inode」的受控交错测试。
- [ ] 明确 `write`、`flush`、`close`、`CommitPolicy::Immediate/Staged`、对象化完成分别承诺什么；区分用户态已接收、本地持久化、远端持久化、副本确认和备份完成。
- [ ] 消费并验证 commit policy，避免配置存在但不改变行为。单机验证可先实现本地持久化，其他等级在实现前不得宣称支持。
- [ ] 让写句柄负责 flush、提交和取消。未 flush 就 close 时，要么完成最后一次 flush，要么明确拒绝未提交数据，不能成功返回空内容。验收：`close_without_writer_flush`。
- [ ] 修复 diff 文件原地 truncate/rewrite 的崩溃窗口。采用可恢复的日志、追加写或版本切换方案，后续失败不能破坏上一次已确认持久化的内容。
- [ ] 逐一验证数据文件、diff state、buffer DB、fs_meta 之间的提交顺序；在各边界注入失败并重启，保证不会发布不可读对象或删除唯一有效副本。
- [ ] 明确读己之写、另一个 reader 的可见时点、读句柄绑定的版本，以及失败/取消后的资源所有权。验收含 `reader_one_version`：已打开的 reader 在后续覆盖并 flush 后不能拼出两个版本。
- [ ] 将调用者、buffer handle 和租约序号贯穿数据写入、flush、close 和物化回调，过期代次一律拒绝。物化任务用领取时保存的预期代次提交，不能在完成时重读当前状态作为比较值。验收：`stale_close`、`stale_finalize`。
- [ ] 修复租约过期后无法续写。过期清理把状态改成 Cooling 时没有清 `last_write_at`，再次 ContinueWrite 报 `inode state conflict`。统一状态转换逻辑并修复存量行。验收：`resume_expired_writer`。

### P1：使写缓存真正有界，并消除累计放大

- [ ] 将 `DiffChunkListWriter` 从全量 dirty bytes 常驻内存改为有界缓存；超过预算后持续落盘，不能等文件 close 才写出全部内容。
- [ ] 实现增量 flush，避免每次截断、重写和 hash 全部历史 dirty chunks；持久化后正确推进 dirty 状态。
- [ ] 避免重开 writer 时完整读入 diff 再逐块复制；恢复成本应由必要元数据和工作集决定。
- [ ] 降低小范围覆盖已有大 chunk 的读取和重写放大；分别设计可变写入粒度与最终对象 chunk 粒度。
- [ ] 统一追加分块策略，避免 chunk 大小随单次 write 调用大小变化；消除按 chunk 数线性扫描定位的热点。
- [ ] 完善空间计账：启动恢复实际占用、未知文件长度、追加增长、失败清理、共享引用和磁盘满；达到容量上限时提供可预期的背压或错误。

当前实现观察：顺序写入的内存可能随文件大小增长；每次追加 b 字节并 flush，N 次累计重写量可能为 `b × N(N+1)/2`；首次修改一个冷的 32 MiB chunk 中的 4 KiB，会读取整个 chunk。这些是需要消除或约束的算法成本，不是吞吐实测值。

入口：[diff_chunk_list.rs](../named_store/src/diff_chunk_list.rs)、[local_filebuffer.rs](../fs_buffer/src/local_filebuffer.rs)、[named_file_mgr.rs](src/named_file_mgr.rs)。

### P1：原生读写和元数据接口

- [ ] 提供 `read_at/range` 或可 seek 的 reader，并维护稳定 reader handle；读取尾部范围不能从文件头扫描。
- [ ] 在 Working/Cooling 等状态维护 logical size；`stat/lookup` 只能读元数据，不能扫描正文求长度。
- [ ] 路径解析到 `ObjId + inner_path` 后走完尾部，再返回末端的类型、长度和正文；stat、`get_object_by_path`、复制和读取共用同一结果。验收：`inner_stat`。
- [ ] 移动的源查找覆盖 Base：Base 命中时把原对象 ID 绑定到新名，并在旧名写墓碑。源查找与目标父目录创建分开，失败的移动不留下中间目录。只读、目标覆盖、忙状态和祖先链检查下沉到权威事务。验收：`move_base`、`failed_move_no_mutation`。
- [ ] 明确 `ReadOptions::auto_pull` 和 `NEED_PULL` 的行为，接通需要的获取逻辑；无效选项不能被静默忽略。
- [ ] 大目录采用稳定 cursor/快照和按需分页，批量取 inode/属性；限制 list session 的 TTL、数量和内存，客户端退出后可回收。
- [ ] 冷目录对象也应支持合理的按需查找与列举；测量完整 DirObject 加载、解析和 overlay 合并成本，再确定是否需要分片/索引。
- [ ] 用并发测试验证 path cache 的填充与失效：旧 resolver 不能在 rename/delete 后重新填入过期路径；缓存命中不应绕过版本验证。
- [ ] 减少深路径操作逐层 `get_dentry/get_inode` 的串行调用，优先在服务端完成解析或复用带版本的父目录 handle。

入口：[fsmeta_client.rs](../cyfs-lib/src/fsmeta_client.rs)、[fs_meta_service.rs](../fs_meta/src/fs_meta_service.rs)、[list_cache.rs](../fs_meta/src/list_cache.rs)、[path_resolve_cache.rs](../fs_meta/src/path_resolve_cache.rs)。

## M2：独立 client + 协议 + 服务 E2E

### P0：独立运行与并发正确性

- [ ] 在本仓库提供最小独立启动和测试入口，使用临时数据目录、显式配置和可控端口；支持自动启动、停止、重启、日志采集和清理，不需要 BuckyOS runtime。
- [ ] 保留进程内原生 API 基线，并增加实际跨进程的 client/service 路径；不能以 in-process mock 代替网络链路验收。
- [ ] 明确首阶段部署拓扑。可先采用 `自有 client → 文件协议 service → 进程内 NamedFileMgr/fs_meta/fs_buffer`，完成外部网络 E2E，无需先把内部组件拆成独立服务。
- [ ] 写明文件协议 service 实现的 NFSP 子集。本仓库目前没有 `/nfs/v1` 的实现，现有服务在 BuckyOS 的 nfs_server，后端是宿主文件系统。首阶段至少包含 `resolve`、`list`、范围读、开写与提交、移动和结构化错误，并接真实的 NamedFileMgr。
- [ ] 本计划超出 NFSP §12 分期的部分，动工前同步修订协议文档：`publish_dir` 在 v0.5，跨 Zone 不在 v0 MVP，QUIC/kRPC 绑定在 v1。
- [ ] 若选择 fs_meta 分离部署，再补齐该拓扑的远程 client/service 操作覆盖。当前 `open_file_writer` 已有 KRPC 分支，但 `open_file_reader/close_file_writer` 及多项 namespace 高层操作仍未贯通；这是分离部署的验收门槛。
- [ ] 明确权威元数据、客户端缓存和数据后端的部署边界。多个客户端必须共享一致的 namespace；多个独立 SQLite 实例指向同一 HTTP bucket，不等于共享文件系统。
- [ ] 在 M1 的租约代次之上，将 writer session 与实际调用者绑定；实现长写入续租、过期和取消，buffer/commit 端拒绝旧 token。覆盖超过当前 300 秒租约的上传及断线重连。
- [ ] 验证同文件单写、不同文件并发、rename/delete 与打开句柄交错、请求重试和响应丢失；明确幂等键及服务重启后的保证范围。

### P1：数据面与缓存

- [ ] 覆盖“chunk 已落盘但元数据尚未登记”的崩溃窗口；重复 PUT 必须能够完成恢复，不能成功返回却仍不可读。
- [ ] 支持流式上传、断点续传及有界并发；验证大于客户端/服务端内存预算的文件，避免完整文件预加载或强制预哈希阻塞首字节传输。
- [ ] 依据 RTT、带宽和内存预算设置分片/窗口；协议保证串行的步骤不得直接并行化，应先定义 offset、幂等和提交顺序。
- [ ] 为顺序读增加有界预取，合并相邻 range；同 store 的锁不得覆盖整个慢网络请求而阻塞无关操作。
- [ ] 区分 immutable ObjId 缓存与可变路径缓存，明确版本、TTL、失效、重连 resync 和离线可读范围。
- [ ] 明确离线写是否纳入首阶段。若支持，必须有本地持久队列和恢复冲突策略；若不支持，应明确拒绝，不能以 buffer 存在宣称支持。

### P1：发布版本查询与目录同步

这是设计稿 G3 相册增量同步的落点，依赖 M0 的发布修复。

- [ ] 提供发布版本查询：从活目录引用（LiveRef）取最新完整的已发布根、发布进度和适用的授权范围。旧根仍可用时，说明有无待发布变更；订阅中的活目录保留身份。
- [ ] 验证增量同步。客户端从 D1 离线到 D4，期间只改一个月份，重连后按对象 ID 跳过未变子树；通知丢失、乱序或合并时仍能追平。缺对象或授权变化时不推进基线，不把读取失败当作删除。

协议复用 [NFSP](../../doc/NamedFileSystem_Protocol_v0.md) 与现有接口设计；当前 BuckyOS WebUI 的整文件预哈希、nfs-server 的 native list/复制实现等问题保留为 0.8 集成检查项，不作为本仓库独立开发的外部前置条件。

## M3：兑现对象化、扩容、可用性与备份目标

### 可恢复的后台生命周期

- [ ] **P1** 为 `BackgroundTaskExecutor` 提供生产实现并接通 worker；串联 Cooling → Linked → Finalized、目录发布和冷目录收敛。
- [ ] **P0** 在 M0 数据问题修复后才启用自动执行。后台任务需具备可恢复状态、幂等、重试、取消及失败观测能力。
- [ ] **P0** 修复 linked/finalized 标记先落本地、fs_meta 更新随后失败时的恢复路径；不能因标记已存在就提前返回成功。
- [ ] **P0** 发布目录按 M1 的命令和子节点版本复核提交。并发修改时重试或明确冲突，不能丢目录项，只移除本轮确实消费过的 Upper。
- [ ] **P1** 清理被对象化替代的可变 inode/dentry，尊重活跃 writer、读句柄、快照和引用；区分可回收的元数据/临时数据与需要显式管理的业务对象 GC。
- [ ] **P1** 为后台 hash、物化、迁移和清理设置 CPU、I/O、网络及并发预算，保证前台读写优先；暴露 backlog、最老任务年龄和失败数。

验收：写入一批文件并关闭后，后台能完成对象化，fs_meta 记录数及 buffer 占用实际下降；各阶段重启后均可继续，namespace 与内容保持一致。单纯 state 字段变化不能视为完成。

入口：[background.rs](../fs_meta/src/background.rs)、[fs_meta_service.rs](../fs_meta/src/fs_meta_service.rs)、[local_filebuffer.rs](../fs_buffer/src/local_filebuffer.rs)。

### 引用保活与回收

NamedStore 一侧的保护（投递期间、同一布局内的消息乱序、`SameAs` 级联）已按 [GC 的 P0 修复清单](../../doc/GC/TODO.md) 完成。

- [x] **P0** 文件系统的路径绑定在存储层登记保护引用（`fs_acquire / fs_release`）。活文件、Base、直接对象目录项、保留快照和在途任务都是引用根。fs_meta、buffer DB 和各 Store 各自开库，不能依赖一个事务同时提交：先临时保护新根，再提交绑定和可重放的引用变更记录，确认新引用生效后才解除旧保护。验收：`gc_retains_live_file`。
  - 结果：先登记新对象，再提交绑定，最后释放旧对象。没有另存引用变更记录，因为元数据行本身就说明该持有什么，中断后与行对账即可。在途任务靠 24 小时保护期。做法见 [ndm_gc.md §5～§6](../../doc/GC/ndm_gc.md)，用例见 `src/fs_meta/src/held_objects_tests.rs`。
- [x] **P0** 按目录项登记直接对象引用，或在最后一条绑定消失时才释放。同一对象被两条路径引用时，删除其一不能解除另一条的保护。覆盖双路径、旧快照仍在、释放最后一个引用、跨 Store 子引用传播和中断恢复；启动对账未完成时暂停破坏性回收。
  - 结果：以 `dentry_id` 为键登记。名字删除后留下的 inode 由后台回收，它持有的对象随之释放。
- [ ] **P1** 打开的读句柄登记会话保护（[Ops v4 §8.1](../../doc/NamedFileSystem_Ops_v4.md)）。现在文件删除一小时后，仍在读它的句柄可能读取失败。
- [ ] **P1，GC 由其他进程执行时** 暂停回收只在本进程内有效。旧数据首次接入时，其他进程要等 `fs_meta` 登记完成才能回收。

入口：[GC 设计](../../doc/GC/ndm_gc.md)、[store_db.rs](../named_store/src/store_db.rs)、[ndm.rs](../named_store/src/ndm.rs)、[fs_meta_service.rs](../fs_meta/src/fs_meta_service.rs)。

### 扩容和节点故障

- [ ] **P0** 持久化 store/layout/epoch 变更，并验证重启恢复；不要只更新进程内布局。
- [ ] **P0** 引入迁移完成屏障；旧布局仍承担数据定位时不得因超过三版或调用 `compact()` 被直接淘汰。验收：`expansion_preserves_roots`。
- [ ] **P1** 实现并验证读时修复或后台迁移，覆盖连续多次扩容、迁移中重启、目标磁盘满以及节点离线；迁移后再验证旧位置清理。
- [ ] **P0，启用远端 Store 前** 远端 Store 上的对象体、块列表、块和保护关系，可由只持有布局和根 ID 的新节点按 ID 读回，前端索引可以丢弃重建。当前配置了 HTTP backend 的 NamedStore 仍把对象体和块状态记在本地 SQLite。通过独立 HTTP 观察、替换前端 DB、停原机后的整树回读验证。验收：`object_visible_at_origin`、`chunk_read_from_fresh_index`。
- [ ] **P1** 分别定义元数据服务、热 buffer 和冷对象节点不可用时的行为；缓存命中可用范围、失败返回时间及恢复时间必须可测。
- [ ] **P0** 明确首阶段使用单副本、备份还是在线冗余；如提供多副本，定义确认条件和故障域。不能把多 store 的容量分布等同于冗余副本。选择在线冗余时展开 L2。

入口：[ndm.rs](../named_store/src/ndm.rs)、[named_store.rs](../named_store/src/named_store.rs)、[store_layout.rs](../named_store/src/store_layout.rs)、[named_file_mgr.rs](src/named_file_mgr.rs)。

### P1：备份与恢复

- [ ] 定义一致备份边界，覆盖 namespace 元数据、对象引用、数据内容和必要布局配置，明确是否包含未 finalized 的写入。
- [ ] 实现独立调度或可调度命令，支持增量备份、保留策略、失败重试和结果校验。
- [ ] 在全新数据目录/替代节点恢复，逐项核对路径、属性、链接和内容；不能只验证备份文件生成成功。
- [ ] 给出实测恢复时间和可接受的数据丢失窗口，区分本地进程故障、节点丢失和备份目标不可用。

## M4：FUSE 作为同一核心能力的系统适配层

FUSE 可与前述开发并行修复，但只有原生路径语义通过后，才比较它的额外开销。

- [ ] **P0：修复挂载生命周期。** 当前 `spawn_mount2` 后立刻 `session.join()`，锁定的 fuser 0.14 中 join 会先卸载。验收必须通过真实 mount、持续操作、正常退出和清理。
- [ ] **P0：实现真实 fsync 和错误传播。** 当前 flush/fsync 直接成功，真正持久化延迟到 release；fsync 后不 close，立即 kill daemon，重挂载验证已确认内容。进程崩溃测试与断电持久性验证应分别标注。
- [ ] **P0：不能假成功。** 当前 rmdir 直接转给 unlink，没有非空保护；rename 忽略 flags；带 fh 的非零 truncate 不改长度也不报错。未支持的操作明确返回错误。
- [ ] **P1：使用 range/seek 和 reader handle。** 每次 read 不得重新从零扫描到 offset；覆盖大文件首、中、尾读取及跨 chunk 请求。
- [ ] **P1：解除全局串行瓶颈。** 合理派发请求，避免 callback `block_on`、全局 NamedFileMgr 锁、整个 handle map 锁覆盖数据 I/O；一个慢文件不得阻塞所有文件。
- [ ] **P1：目录句柄保存稳定分页状态。** 避免每次 readdir 都 `list_next(0)` 全量枚举；验证并发增删时不重复/遗漏无关项，按需支持 readdirplus。
- [ ] **P1：属性读取不触发正文 I/O。** 修复缺 size 时扫描文件的 fallback；补 inode forget 和缓存回收，遍历大目录树不能永久保留全部路径。
- [ ] **P1：按支持范围补齐系统语义。** 包括非零 truncate、稀疏写、append、open-unlink、rename 覆盖/flags、非空 rmdir、mode/umask、属性与 xattr 持久化。
- [ ] **P1：明确 FUSE 与原生客户端并存时的缓存一致性。** 建立版本/失效通知机制后再决定 page cache、direct I/O、writeback cache 策略，验证另一客户端的同尺寸覆盖与 rename。
- [ ] 将 [testcase.md](../fs_daemon/testcase.md) 的用例转为可重复执行的真实挂载测试；不能只测 helper，也不能用 fsync 后再 close 的用例掩盖空 fsync。

算法回归：当前 1 GiB 文件按 128 KiB/request 读取，前缀扫描模型会处理约 4 TiB 数据；优化后，处理量应与请求范围及有界预取相关，而非与累计 offset 相关。该数字是代码模型，不是挂载实测。

入口：[fs_daemon.rs](../fs_daemon/src/fs_daemon.rs)、[现有测试](../fs_daemon/src/fs_daemon_tests.rs)、[挂载测试入口](../fs_daemon/tests/fuse_cli_e2e.sh)。

## 持续 E2E 验证矩阵

对照组使用同一数据集和后端：宿主文件系统基线、进程内 NamedFileMgr、独立 client/service、FUSE。L4 另加内核自带 NFS 客户端 + NFSv4.1 导出和 Linux 纯内核挂载。尚未实现的链路标为未测试；每组保持相同提交等级和缓存条件。

| 场景 | 至少覆盖 | 重点指标/断言 |
| --- | --- | --- |
| 顺序大文件 | 64 MiB 阈值两侧、1 GiB、超过内存预算；读与写；不同 chunk 边界 | 吞吐、首字节、RSS、close/持久化延迟、实际后端字节数 |
| 随机范围 I/O | 4 KiB/128 KiB，首/中/尾，跨 chunk，局部覆盖 | p50/p95/p99、读写放大；成本不能随文件 offset 线性增长 |
| 持续追加与频繁提交 | 长期开 fd、重复打开、每次/每批 flush，写入时长超过 lease TTL | 原内容保留、租约有效、脏数据预算、增量落盘和崩溃恢复 |
| 小文件与目录 | 万级/十万级文件，深路径，大目录首页/完整翻页/树遍历 | RPC/SQL 数、首屏延迟、session/inode 缓存占用、目录变更一致性 |
| 多客户端 | 并发 1/8/32，不同文件及同一文件，原生/FUSE 混合访问 | 聚合吞吐、公平性、尾延迟、严格单写、版本失效 |
| 网络条件 | loopback、LAN、模拟 WAN；明确 RTT/带宽/丢包参数 | 分片/预取窗口、重试量、断点恢复、连接数和内存上限 |
| 缓存状态 | 客户端冷/热、服务端冷/热、内核 page cache、对象缺失 | 命中率、真实回源流量；避免把缓存读当作远端吞吐 |
| 目录同步 | 无变化重开、只改一个分支、离线跨多次发布、缺对象、授权收窄 | 重扫的目录和文件数、跳过的子树数、基线只在成功后推进 |
| 生命周期与扩容 | 前台写入同时冷却/备份/迁移；超过三次布局变更 | 前台 p99、后台积压、元数据收敛、旧数据可读性 |
| 故障注入 | kill/restart、响应丢失、磁盘满、节点掉线、提交阶段失败 | 已确认数据不丢、无悬挂引用/写锁、重试幂等、恢复时间 |
| 元数据复制（L1） | 单机 SQLite 与复制组对比，正常、落后、分区与切主 | 写 p99、读滞后、已确认操作丢失数、停止写入时长、恢复后视图一致性 |
| 跨 Zone 挂载（L3） | 首次访问、热读、改名后重连、权限到期和撤销 | 目录往返数、正文回源量、预取浪费、撤权生效时间 |

- [ ] 提供一键执行的独立 fixture，故障仅作用于测试进程和临时目录；普通单测不要求真实 mount，多进程和 FUSE 用例明确环境要求。
- [ ] 保存硬件、文件系统、网络参数、构建模式、配置、数据集、缓存状态和提交等级；性能测试使用 release 构建并记录原始结果。
- [ ] 在正式基线测量后设定吞吐/延迟预算；先检查内存是否有界、增量 flush 是否仍累计放大、范围读是否重复扫描等结构性门槛，不预填未经测量的 MiB/s。
- [ ] 同时统计 CPU、RSS、RPC/SQL 数、后端读写字节、锁等待、持久化延迟、后台积压和恢复时间，避免只看 API 返回速度。
- [ ] 写明构建可重复指什么。`Cargo.lock` 被 `.gitignore` 忽略，GitHub Git 依赖继续显式使用 `main` 分支，两次构建可能解析到不同提交。每次验收至少记录锁文件实际解析到的提交，锁文件由 Cargo 生成。明确 FUSE 系统库与平台要求。

## M5：BuckyOS 0.8 集成准入与后续工作

以下为独立验证完成后的交付边界，不要求当前在 BuckyOS 中实施。准入只要求 M0–M3 和交付范围内的 M4；L1–L4 中标明纳入 0.8 的项另行并入。

- [ ] 原生 API、跨进程协议、持久化等级、错误码、幂等和缓存语义已有文档与自动回归；已复现的数据丢失/锁泄漏问题全部关闭。
- [ ] 单机、多客户端、节点故障、扩容、冷数据收敛与备份恢复具备可重复结果；明确尚不支持的能力和适用工作负载。
- [ ] 若交付包含 FUSE，则通过所声明的系统语义验收，并提供与原生链路可比较的性能结果；数据库、VM 磁盘等负载没有专项验证前不宣称支持。
- [ ] 给出独立 client/service 的配置、启动、升级、恢复和观测接口，作为 nfs-server 接入 NamedFileMgr 的稳定边界。
- [ ] 相册类应用按最新完整的已发布根核对：无变化不重扫，漏通知后能追平，撤权不被解释为删除。
- [ ] 在 BuckyOS 0.8 阶段另行检查 nfs-server 后端替换、鉴权/身份、服务部署、既有本地文件导入、客户端上传/分页/复制、跨接口缓存失效，以及 nfs_server 的 GC 驱逐与文件系统引用保活；这些工作不混入本轮 CYFS 核心修复。

## 长期目标

对应 [readme.md](readme.md) 的四个目标架构方向。每项的第一条是闸门，通过前不展开其余条目。

### L1：元数据复制和故障切换

前提：M1 的命令条目完成。

- [ ] **闸门。** 以跨目录移动为样例评估 klog 或其他复制日志，验证条件检查、结构化索引、操作结果、后续任务与应用位置能否在一条日志里原子决定。klog 在 BuckyOS 仓库，而 BuckyOS 依赖 cyfs-ndn；评估要给出它放在哪个仓库，不能形成仓库间循环依赖，也不能让同一 crate 有两个来源。
- [ ] 实现快照、增量追赶、单写权威切换和回退演练。
- [ ] 区分线性化读、会话写后读、有界滞后浏览与最终一致的派生索引。记录不同策略下的吞吐、延迟、复制滞后、失效窗口和追平时间。
- [ ] 在多数持久化后、返回前切主，重试只生效一次。单独停掉文件服务入口，换入口恢复会话和检查点，统计恢复到首次正确读写的时间。少数分区拒绝新提交与租约接管，旧主恢复及删除后重建同名文件均不得复用旧写入资格。

### L2：跨设备冗余

前提：M3 的远端 Store 独立回读通过，且首阶段冗余方式选定为在线冗余。

- [ ] **闸门。** 定义确认条件和故障域：返回成功前要几个独立节点持久保存并验证哪些依赖。同一台机器上的多个目录不算独立故障域，LocalLink 不计作独立副本。
- [ ] 记录每个故障域的持久确认。按回执验证热写与恢复索引、冷对象全部依赖可读。
- [ ] 节点下线后从存活副本回读，限速修复并核对副本数。

### L3：跨 Zone 只读挂载

前提：M2 的协议 service 和发布版本查询。

- [ ] **闸门。** 写明独立环境里用什么充当 Zone 和授权方。可用两个不共享数据目录的服务实例分别作为源 Zone 和挂载端，加一个仅供测试的凭证签发与撤销；正式的身份和鉴权接入仍在 M5。
- [ ] 在源 Zone 导出授权目录，定制 CYFS Client 通过 NFSP 协商和解析路径。先按冻结根只读挂载，再支持跟随发布。覆盖高 RTT、丢包、断线和漏通知。
- [ ] 限制并发和缓存预算，按版本取范围并校验。验证授权有效且块驻留时重复读正文回源为零，不同主体隔离，撤权与过期后停止提供受限内容。
- [ ] 单列标准 NFSv4.1 互通范围和能力协商。跨 Zone 写须另测源端租约和幂等提交，断线期间不确认未提交写入。

### L4：Linux 内核挂载

前提：M4 的 range 读和并发修复完成，否则测到的是从头扫描的算法成本。

- [ ] **闸门：先确定要不要自研内核模块。** 在同一后端、缓存条件和提交等级下，比较 FUSE、内核自带 NFS 客户端 + NFSv4.1 导出和原生 client 的冷读、热读、小文件遍历和频繁提交，记录上下文切换、CPU、请求数和 p99。标准 NFS 客户端同样不经过本机用户态代理，能满足目标时不写内核代码；不能满足时写明差在哪一项。单列回调本机用户态服务的混合部署。
- [ ] 确定内核侧的协议绑定。NFSP v0 只有 HTTP + JSON 控制面、tus 上传和 SSE 通知，QUIC/kRPC 绑定留到 v1。写明是把这套搬进内核、另定受限编码还是走 NFSv4.1，并与用户态逐操作对照，避免出现第二套文件语义。
- [ ] 确定连接建立和凭证的边界。重连要做 TLS 握手，主线内核里用 TLS 的 NFS 和 NVMe-TCP 都把握手交给用户态 `tlshd`。写明握手和凭证续期是否允许依赖用户态助手，并据此修订下一条的重连验收。
- [ ] 确定发行方式：树外模块支持的内核版本范围、构建与分发、Secure Boot 签名。
- [ ] 从 VFS 接入只读 Frozen 挂载，支持 lookup、目录分页、位置读和预读。停掉本机挂载工具后仍可冷读和重连，文件操作不经过用户态代理。
- [ ] 补齐 Live 版本复核、授权失效、页缓存隔离和句柄回收。覆盖并发等长覆盖、改名、旧句柄读和凭证到期。
- [ ] Zone 内写入接入租约、脏页限额、带代次回写与 fsync 回执。验证服务重启、网络阻塞、满盘、内存压力、取消和卸载。
