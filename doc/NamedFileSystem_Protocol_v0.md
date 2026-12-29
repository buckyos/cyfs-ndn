# NFSP：Named File System Protocol v0（草案）

> 文档状态：Draft / 非 normative（尚未实现）
> 版本：v0
> 日期：2026-09-01
> 定位：定义 **NamedFileSystem 对外的网络协议**。此前 `NamedFileMgr(NDM)` 是一个进程内编排层，
> FUSE 与 WebUI 各自以不同方式接入；本文把这层"协议化"，使 FUSE / 浏览器 / SDK / 跨 Zone 客户端
> 成为同一份协议的不同客户端。
>
> 上游依赖文档：
> - [NamedFileSystem_Ops_v3.md](./NamedFileSystem_Ops_v3.md)（操作语义，本文的 §3 数据模型全部继承自它）
> - [NamedFileSystem_Arch_v2_Overlay_InodeDentry.md](./NamedFileSystem_Arch_v2_Overlay_InodeDentry.md)
> - [NDM Protocol/overview.md](./NDM%20Protocol/overview.md)（本文是第二层"Zone 内访问"的**文件系统面**，与 `NamedDataMgr Zone Protocol` 并列）
> - [CYFS Protocol](./CYFS%20Protocol/CYFS%20Protocol.md)（对象与验证语义）
>
> 首个消费者：[buckyos/product/bucky_file/filebrowser_PRD.md](../../buckyos/product/bucky_file/filebrowser_PRD.md)
>
> 记法：**【待决策】** = 需要 owner 拍板；**【现状】** = 当前实现与本草案的差距。

---

## 0. 为什么不是 WebDAV，也不是 NFSv4

BuckyOS File Browser 是一个浏览器产品，最省事的做法是"实现一遍 WebDAV，前端接 WebDAV 客户端"。
本节先说明为什么这条路走不通，因为它同时也解释了 NFSP 的每一条设计取舍。

WebDAV（RFC 4918 + ACL 3744 + DASL 5323 + BIND 5842）的核心假设是：

1. **资源的身份就是 URL**，属性挂在 URL 上；
2. **服务器是唯一的数据源**，内容不可寻址、不可离线验证；
3. **一致性靠独占锁**（LOCK/UNLOCK），没有失效通知，客户端靠轮询；
4. **复制面向路径资源**（COPY），不暴露内容寻址对象与 COW overlay 语义；
5. **元数据是无类型的 XML property bag**，没有来源、没有置信度、没有可寻址的关联项。

而 BuckyOS 的现实是：内容寻址（ObjId）、Base/Upper overlay、单写租约、跨 Zone Pull、
AI 派生元数据、多维权限（含"能否进 AI 管线"）。这五条假设**每一条都不成立**。

| 维度 | WebDAV | NFSP v0 |
|---|---|---|
| 资源身份 | URL | `Ref = LiveRef(node_id,gen) \| ObjRef(obj_id[,inner_path])`；路径/URI 只用于首次 resolve |
| 容器列举 | `PROPFIND Depth:1`，一次吐全量 XML，无分页无排序保证 | `list` 统一列举 Dir / View / Collection，带 attr 掩码、游标分页、稳定排序、返回 opaque `revision` |
| 冻结子树 | 无此概念 | `Frozen{obj_id}`：整棵子树不可变，可从任意不可信源拉取并本地验证 |
| 元数据 | dead property 绑 URL，rename 即失联 | meta 绑 **ObjId**（内容），带 `ns/source/confidence/provenance` |
| 上传 | `PUT`，无查重、断点靠非标准 Range PUT | `probe(hash)` 秒传 → tus 续传 → `commit`；天然去重 |
| 下载 | `GET`，只能信 TLS + 服务器 | Range GET + mtree path proof，可多源并发、可走 CDN |
| 复制 / 快照 | 路径资源的 `COPY`，是否复用底层数据由实现决定 | COPY 创建独立副本：native FS 复制或 CYFS 对象复用 + COW（§5.3）；`bind_ref` 建引用，`publish_dir` 生成快照 |
| 并发 | `LOCK` 独占写锁（实现普遍形同虚设） | file lease（fencing seq）+ Container `revision` CAS，可选主动 recall |
| 变更通知 | 无（轮询） | 可选 `watch.sse`，用于提示客户端提前核对状态（§5.6） |
| 聚合视图 | 无；用 `BIND` 会造成"文件被复制"的错觉 | `View` / `Collection` 是一等 Container，可被 DFS Entry 引用；成员仍携带真实 `canonical_path` |
| 搜索 | DASL（RFC 5323），几乎无人实现，无法表达语义召回 | `search` 一等 op，返回 `match_source` + `explain` + 统一游标 |
| 权限 | ACL(RFC 3744)，只有 CRUD 维度 | 多维 policy（含 `index` / `ai_process` / `publish`）+ 可离线验证的 cap token |
| 错误 | HTTP 状态码，语义有损 | 结构化状态：`NEED_PULL` / `REV_MISMATCH` / `LEASE_CONFLICT` / `REFERRAL` |
| 扩展 | 自定义 XML 命名空间（无 must-understand 语义） | 会话级 feature 协商 + 请求级 `ext[{id, critical}]` + **对象 schema 扩展** |

NFSv4.1/SMB3 在一致性与扩展机制上远比 WebDAV 成熟（COMPOUND、session slot、delegation/lease、
pNFS layout、attribute bitmap），NFSP 在这些点上直接借鉴；但它们同样假设"服务器是唯一数据源"、
"元数据是定长属性集"，无法表达冻结子树、内容寻址去重、AI 派生元数据和管线权限。
**NFSP = NFSv4 的状态机严谨性 + git/CAS 的数据面 + 面向浏览器的传输绑定。**

---

## 1. 设计目标与非目标

### 1.1 目标

- **G1 单一协议、多种客户端**：FUSE daemon、浏览器 File Browser、Rust SDK、跨 Zone 客户端说同一份协议。
  FUSE 从"实现方"降级为"有损适配器"。
- **G2 把不可变/可变的分界暴露给客户端**：`Frozen` 子树可被无限缓存、任意源分发、离线验证。
  这是 NFSP 相对一切传统 FS 协议的结构性优势，是整个设计的支点。
- **G3 浏览器一等公民**：控制面纯 JSON，可被 `fetch` 直接调用；数据面必须能塞进 `<img src>` / `<video src>`
  并支持 Range，否则缩略图与视频预览无法实现。
- **G4 高信息密度的统一列举**：一次 `list` 就能填满 Dir / View / Collection 的列表视图 + 图标视图，
  不需要按 kind 切换读取协议或产生 N+1 次往返。
- **G5 元数据是一等公民且可解释**：AI meta、Topic、Story、搜索命中都必须携带来源与理由。
- **G6 不变式在协议边界强制**：`I1..I6`（见 Ops_v3 §0.3）的检查点必须在协议 handler 内，
  不存在"绕过高层 API 的低层入口"。
- **G7 演进不破坏**：新增能力通过 feature 协商 + `ext` 记录 + 对象 schema 扩展，不改变已有报文语义。

### 1.2 非目标

- **不追求 POSIX 兼容**。语义以本文与 Ops_v3 为准（继承 Arch_v2 §0.2）。
- **不定义身份系统与支付**（沿用 CYFS Protocol 的边界）。
- **不定义 AI 管线本身**。协议只定义 meta 的载体、来源标注和管线权限的表达。
- **不做多写者冲突合并**。严格单写（I4）是前提；协作编辑是上层组件的事。
- **不在 v0 定义跨 Zone 写**。v0 跨 Zone 只读（Pull），写留给后续版本。
- **不把引用导航图伪装成 POSIX 目录树**。实体 DFS 父子关系继续满足严格树；View、Collection、
  软链接等通过显式 Binding 形成可成环的导航图，递归操作默认不跟随引用边。

---

## 2. 术语（在 Ops_v3 基础上新增）

| 术语 | 含义 |
|---|---|
| **Ref** | 客户端持有的资源引用。`LiveRef{node_id, gen}` 或 `ObjRef{obj_id, inner_path?}`。除首次 locator 解析外，所有 op 只认 Ref。 |
| **LiveRef** | 可变 Node 的稳定身份，覆盖 file / dir / view / collection / group；`node_id` 不承诺等同 POSIX inode。fs_meta 实现可让文件节点直接复用 inode_id。 |
| **Frozen / Live** | `resolve` 的两种成功结果。Frozen = 落在不可变对象平面；Live = 落在可变 Node 平面。 |
| **Node** | 可被 `stat`、鉴权或作为 Entry 目标引用的实体。`kind ∈ {file, dir, symlink, referral, view, collection, group}`。 |
| **Container** | `capabilities.list=true` 的 Node；Dir、View、Collection、Group 都是 Container，统一通过 `list(ref)` 读取。 |
| **Entry** | Container 中的一项，拥有独立 `entry_ref`；Entry 身份与其 `target.ref` 分离，同一目标可在同一 Collection 出现多次。 |
| **Binding** | Entry 到目标 Node 的边。`native` 是实体 DFS 父子边；`member` 是 Collection 自有 Group 边；`reference` 是显式引用；`derived` 是 View 查询产生的只读边。 |
| **Realm** | 一个独立的挂载命名空间。v0 定义两个内建 realm：`dfs`（DFS 逻辑视图）与 `dev:<device_id>`（设备/裸盘视图）。 |
| **Referral** | list/resolve 结果中的"此处通向另一个 realm/zone"的条目，客户端需换端点继续。 |
| **View** | 查询派生的只读 Container（Topic / 搜索结果 / 标签筛选）；成员强制携带 `canonical_path` 与 provenance。 |
| **Collection** | 用户管理的有序引用 Container；可包含 Ref Entry 与虚拟 Group，但不是内容存储目的地。 |
| **MetaRecord** | 一条带命名空间与来源的元数据。锚定在 ObjId（内容）或 LiveRef（可变节点）上。 |
| **Cap** | 能力凭证。签名的、可离线验证的、限定 `(subtree, ops, expiry)` 的令牌。分享链接与 AI 管线授权都用它。 |
| **AccessUrl** | 同一份内容的一个可访问入口。一个文件可以同时有多个（fs path / cyfs ObjId / public URL / signed URL）。 |
| **Context** | 数据面请求的鉴权上下文（`?context=` 参数）：客户端声明的"我从哪个逻辑路径得到这个 ObjId"，通常是 DFS 原始路径。服务端沿它做正向解析后裁决访问，见 §7.3.1。`/ndn/` 不用它，改用 `hint`。 |

---

## 3. 数据模型

### 3.1 三平面（继承 Ops_v3 §0.1）+ 第四平面

| 平面 | 性质 | NFSP 中的位置 |
|---|---|---|
| 命名空间（fs_meta） | 可变、强一致、小消息、延迟敏感 | 控制面 `POST /nfs/v1/*` |
| 对象（named_store） | 不可变、内容寻址、带宽敏感、无限可缓存 | 数据面裸 URL，复用 NDM/CYFS 既有入口 |
| 写缓冲（file_buffer） | 可变、易失、单写者 | 上传面，复用 tus |
| **通知 / 撤销**（可选） | 服务端 → 客户端 push | `GET /nfs/v1/watch`（SSE） |

客户端通过授权回读核对缓存。第四平面可以缩短多标签页、多设备之间看到变化的时间。
服务端始终在操作时检查权限和租约，即使客户端漏收通知也要生效。

### 3.1.1 Node / Entry / Binding：严格存储树 + 可成环导航图

NFSP 对客户端暴露的是统一的可导航 Node 模型，而不是三套互不相干的 Folder / View / Collection API。
一个 Live Node 至少返回：

```jsonc
{
  "ref": {"type":"live", "node_id":"node-1234", "gen":3},
  "kind": "dir" | "view" | "collection" | "group" | "file" | "symlink" | "referral",
  "capabilities": {
    "list": true,
    "read": true,
    "accepts_content": false,
    "accepts_references": true,
    "remove_semantics": "destroy" | "unlink" | "none",
    "ordered": true
  },
  "locations": [
    {"url":"collection://reading-list", "via":"direct"},
    {"url":"cyfs:///home/Lists/Reading%20List", "via":"reference"}
  ]
}
```

`capabilities` 是服务端在当前主体、当前入口下计算的有效能力；客户端据此裁剪交互，不能仅凭 `kind`
硬编码权限。`locations[]` 是定位入口而非资源身份：同一个 View / Collection 可以没有 DFS 绑定、
也可以被多个实体目录引用，但其 `LiveRef` 始终不变。
`LiveRef.gen` 只在 node_id 被回收复用或身份被替换时变化；Container 内容变更只改变 opaque
`revision`，不得通过修改 gen 让所有持有者无谓变成 STALE。

每个 Container 的可见内容都是 Entry：

```jsonc
{
  "entry_ref": "e_01J...",
  "name": "北海道之行",
  "binding": "native" | "member" | "reference" | "derived",
  "target": {
    "ref": {"type":"live", "node_id":"view-20", "gen":1},
    "kind": "view",
    "attrs": { /* want 掩码请求到的属性 */ }
  },
  "context": { /* View provenance / Collection order 等容器侧上下文 */ }
}
```

必须分离 `entry_ref` 与 `target.ref`：前者表示"这个容器里的这一项"，用于 unlink、重命名、
Collection 排序；后者表示实际 Node，用于打开、读取、分享。同一目标可由多条 Entry 引用，
删除 `binding:reference` 的 Entry 只解除引用，绝不删除目标。

I1 的严格树约束作用于 `binding:native` 的实体 DFS 父子边；`member` 在单个 Collection 内也必须
保持严格树。`reference` / `derived` 边组成导航图，
允许多父引用，也可能成环。因此：

- 递归搜索、复制、打包下载、授权和删除默认**不跟随** reference；显式跟随时必须携带
  `follow_references:true`、`max_hops`，服务端按 Ref 去重检测环；
- 从 DFS path 解析到一个 View / Collection 后，后续遍历使用 Ref / `entry_ref`，不把动态成员强行
  拼成新的 canonical DFS path；
- reference 不能提权：主体必须同时有权看到 Binding，并有权访问目标；无目标权限时不得泄漏
  目标名称、路径、属性或成员数量。

### 3.2 Resolve 的四种结果（核心）

```
Resolve(locator, opts) →
  Live     { ref: LiveRef, kind, revision, attrs, capabilities, policy_digest, locations[] }
  Frozen   { obj_ref, inner_path, kind, attrs, proof? }
  Referral { target_realm, target_endpoint, rest_path }
  NeedPull { obj_id, hints[] }          // 不是错误，是状态
  NotFound
```

`locator` 可以是 `{"realm":"dfs","path":"/home/photos"}`、
`{"uri":"view://topic/2026-hokkaido"}` 或 `{"uri":"collection://reading-list"}`。
URI 只是首次定位入口；若 DFS 中存在指向同一 View / Collection 的 reference Entry，
从 DFS path resolve 必须返回同一个 LiveRef。

**`Frozen` 固定对象寻址的起点。** 参见[NamedObject 寻址与惰性求值模型](NamedObject_Addressing_and_Lazy_Evaluation_v1.md)。`obj_ref` 的根与可选的 `inner_path` 合起来表示一个地址，同一后缀只消费一次。仅有地址时不能推断末端存在。响应中如声明末端的 `kind`、`attrs` 或 `obj_id`，服务端必须已求到相应的结果，不能拿外层目录的属性填充。

- 固定根所承诺的内容永不改变，可按内容 ID 复用已验证的缓存。授权有效期、保活期限和可用性分别判断。
- 可以从**任何来源**（CDN、邻居设备、另一个 Zone、本地缓存）拉取，用 mtree path proof
  与容器 key proof 本地验证（见 [基于mtree的chunkid.md](./Reviews/基于mtree的chunkid.md)、
  [对象大容器需求草案.md](./Reviews/对象大容器需求草案.md)）；
- 在授权范围内，子树内部的后续解析可以在对象平面完成。若主体只有部分成员的访问权，不得直接下发整个未过滤目录、暴露其他成员的原始页或内部工作根。

只读引用允许客户端把后续路径交给对象服务按需求值。若只获得对特定成员的授权，由服务端在授权范围内继续解析。
File Browser 浏览完整获授权的冻结目录时，首次 resolve 以后无需反复请求元数据服务。

**`NeedPull` 必须与 `NotFound` 区分**（Ops_v3 I6）。返回给客户端而非在服务端阻塞拉取，使得：
客户端自己可以成为数据源；File Browser 可以显示"离线/需拉取"的第三态而不是假装文件不存在；
FUSE 适配器可自行选择"同步拉完再返回"或"返回 EAGAIN + 后台预取"。

**【现状】** `named_store::get_dir_child` 把"对象不在本地"与"目录中无此名"都返回 `NotFound`，
违反 I6。这是 NFSP 落地前必须先修的前置项。

### 3.3 属性集与掩码

所有返回属性的 op 都带 `want: [attr...]` 掩码。属性分组（新增属性 = 新名字，老客户端不请求即不返回）：

```
base    : name, kind, size, mtime, ctime, flags
ident   : obj_id, node_id, gen, etag
frozen  : frozen(bool), base_obj_id, need_pull
access  : access_urls[]              // §3.6
meta    : meta_digest, meta_summary  // 轻量摘要，完整 meta 走 get_meta
thumb   : thumb{obj_id|url, w, h}    // §3.7
policy  : policy_digest, effective_ops[]
stats   : subtree_size, subtree_count   // 仅目录，可能是估算
```

`kind ∈ { file, dir, symlink, referral, view, collection, group }`。

`flags` 是位集合：`frozen | need_pull | read_only | writing | shared | public | pipeline_excluded`。
File Browser 的列表视图靠这一个字段就能画出全部角标。

### 3.4 MetaRecord（相对 WebDAV property 的关键升级）

```jsonc
{
  "ns": "exif" | "fs" | "user" | "ai.vision.v1" | "ai.kb.v1" | "story.im",
  "key": "gps",
  "value": { /* 任意 JSON */ },
  "source": {
    "kind": "system" | "user" | "pipeline" | "peer",
    "app_id": "photo-indexer",
    "pipeline_ver": "2026.07",
    "at": 1756600000
  },
  "confidence": 0.86,              // 可选，AI 产出必填
  "anchor": "obj:sha256:...",      // 锚在内容上；可变 Node 则为 "live:node-1234"
  "links": [                        // 可点击关联项（PRD 9.6 硬需求）
    { "rel": "topic", "ref": "view:topic/2026-hokkaido", "label": "北海道之行" },
    { "rel": "place", "ref": "view:place/sapporo",       "label": "札幌" },
    { "rel": "person","ref": "view:person/alice",        "label": "Alice" }
  ],
  "visibility": "private" | "zone" | "public"
}
```

三个设计要点：

1. **锚定在 ObjId 上，不锚定在路径上。** 文件移动、重命名、被多处引用、跨 Zone 复制之后，
   AI 分析结果不丢失也不需要重算。WebDAV 的 dead property 绑 URL，`MOVE` 之后属性能否跟随
   由服务器实现自由决定——这在需要昂贵 AI 推理的场景下是不可接受的。
2. **`links` 里的每一项都是可寻址的 `Ref`。** PRD 9.6 要求 tag / topic / 地点 / 人物"点了能跳"，
   协议直接返回可跳转目标，前端不需要猜。
3. **`source` + `confidence` 是强制的可解释性载体**，对应 PRD 7.5 与 12.6：
   哪条 meta 由哪个管线在什么版本生成、可信度多少、可见性如何，全部结构化。

### 3.5 View（Topic / 搜索结果 / 筛选）

PRD 9.4 有一条强约束：**Topic 不能让用户觉得文件被复制了**，且明确否决了"为 Topic 造符号路径"。
协议侧的答案是：View 是一个 `kind:view` 的只读 Container。它不是实体 DFS 目录，
但可以成为 DFS `binding:reference` Entry 的目标；无论从 `view://` URI、侧边栏还是 DFS 引用进入，
最终都得到同一个 LiveRef，并统一用 `list(ref)` 读取。每个文件成员仍强制带 `canonical_path`，
明确指出真实存储位置。

```jsonc
{
  "ref": {"type":"live", "node_id":"view-20", "gen":1},
  "kind": "view",
  "view_id": "topic/2026-hokkaido",
  "origin": "auto" | "manual" | "merged",
  "title": "北海道之行",
  "revision": "view-17",             // opaque 相等性令牌，可配合 container_changed 提示刷新
  "stale": false,
  "groups": [                        // 最多 3 层（PRD 硬约束），由服务端决定分组维度
    { "entry_ref":"ve_group_1", "by": "source", "label": "来自 Alice", "count": 34,
      "target": {"ref":{"type":"live", "node_id":"view-group-1", "gen":17}, "kind":"group"},
      "members": [
        { "entry_ref":"ve_member_1", "binding":"derived",
          "target":{"ref":{"type":"live", "node_id":"file-99", "gen":2}, "kind":"file"},
          "canonical_path": "cyfs:///home/photos/2026/07/IMG_0912.HEIC",
          "provenance": { "why": "同一 IM 会话内接收", "matched_by": "story.im", "score": 0.91 } }
      ] }
  ]
}
```

- `canonical_path` 与 `provenance.why` 是**协议强制字段**，直接对应 PRD 7.3 / 9.4"必须能回到真实路径"
  与"用户要理解为什么"。
- View Group 也是可列举 Node；其 LiveRef 与 View revision 绑定，View 更新后旧 Group Ref 可返回 `STALE`。
- View **只读**。手工调整通过 `view.patch` 表达为一层 overlay（`add / remove / pin`），
  与文件系统的 Base/Upper overlay 同构：自动发现结果 = Base Layer，用户手工调整 = Upper Layer。
  这样 PRD §14.2"手动 Topic 与自动 Topic 冲突如何处理"就不再是产品问题，而是既有的 overlay 合并规则。

### 3.5.1 Collection（有序引用集合）

Collection 是 `kind:collection` 的可变 Container，由用户或 AI 显式管理 Entry；它不是上传、粘贴实体内容的
存储目的地。Collection 可以包含引用 Entry 与虚拟 Group，并允许同一目标出现多次：

```jsonc
{
  "ref": {"type":"live", "node_id":"collection-30", "gen":1},
  "kind": "collection",
  "collection_id": "reading-list",
  "title": "Reading List",
  "revision": "collection-42",
  "capabilities": {
    "list": true, "accepts_content": false, "accepts_references": true,
    "remove_semantics": "unlink", "ordered": true
  },
  "entries": [
    {
      "entry_ref":"ce_17", "name":"report.pdf", "binding":"reference",
      "target": {"ref":{"type":"live", "node_id":"file-10", "gen":2}, "kind":"file"},
      "canonical_path":"cyfs:///home/Documents/report.pdf",
      "context":{"type":"collection", "order_index":0}
    },
    {
      "entry_ref":"ce_18", "name":"papers", "binding":"member",
      "target": {"ref":{"type":"live", "node_id":"collection-group-8", "gen":1}, "kind":"group"},
      "context":{"type":"collection", "order_index":1}
    }
  ]
}
```

Collection 持久化成员时必须保存目标 Ref，不得把 path / URI 当目标身份。`canonical_path` 在返回页面时
由服务端批量解析目标 Ref 后补全；目标失联返回 `target_state:"stale"`，目标无权限返回
`target_state:"permission_denied"` 且裁掉目标元信息，均不得静默删除 Collection Entry。

View 与 Collection 可以被 DFS 目录引用，但引用位置不是其唯一 canonical path。一个 Collection Entry 的
虚拟 `ref_path` 只用于面包屑和 UI 上下文；打开目标、读 Meta、分享时始终使用 `target.ref`。

### 3.6 AccessUrl（一个文件的多重身份）

PRD 9.2 明确要求：`public` 目录下的文件要同时显示存储路径和公网 URL，且"用户必须能明确理解
文件真实存放在哪、从互联网访问该用哪个 URL"。协议直接把这件事结构化：

```jsonc
"access_urls": [
  { "kind": "fs",     "url": "cyfs:///home/public/report.pdf", "primary": true },
  { "kind": "cyfs",   "url": "cyfs://o/$zoneid/sha256:abcd...", "immutable": true },
  { "kind": "public", "url": "https://alice.buckyos.io/public/report.pdf" },
  { "kind": "pinned", "url": "https://alice.buckyos.io/ndn/sha256:abcd...", "immutable": true },
  { "kind": "signed", "url": "https://share.alice.buckyos.io/s/eyJhb...", "expires_at": 1756699999,
    "cap_id": "cap_7f3a", "revocable": true }
]
```

这一条同时回答了 PRD §14.7 的三个子问题：
多域名 = 服务端返回多个 `public` 条目；版本化链接 = `kind: pinned`（指向 ObjId，天然不可变）；
临时链接 = `kind: signed`（cap token，带 `expires_at` 且可撤销）。

注意 `pinned` 条目只在内容已公开提供时才是这样的裸 URL。指向裸 ObjId 的 URL 自身不携带任何命名空间信息，
服务端又**不做 ObjId → 路径反查**，所以非公开内容的 `pinned` 条目要由服务端在生成时带上 `hint` 令牌
（见 §7.3.1），这时它和 `signed` 一样有期限。`signed` 条目的 context 则封在 cap token 内部。

**BuckyOS 实现（nfs-server，2026-10）**：`signed` 只返回给该文件 owner，列出其仍有效的分享链接，
主机为 `share.<zone>`（与控制台不同源，访客页不加载 SDK、不读控制台 cookie）；
`public` 只对 `srv/publish` 下的文件返回 `https://public.<zone>/<相对路径>`，表示路径可访问，
不表示对象已就绪；`cyfs`、`pinned` 尚未实现。

### 3.7 派生表示（缩略图 / 预览）

图标视图和预览面板是 MVP 需求，但 PRD 未定义缩略图从哪来。协议侧定义：
**派生表示本身也是一个 ObjId**，作为原对象的 `derived` 关系存在。

```
GET /nfs/v1/repr/{obj_id}/{profile}?context={原对象逻辑路径}
                                         // profile: thumb256 | thumb1024 | preview | text
  → 302 到该 profile 的 ObjId 数据面 URL（可缓存、可 CDN、可秒传）
  → 202 + {state:"generating", retry_after} 若尚未生成
```

`context` 填**原对象**的逻辑路径（不是派生对象自己的——派生对象没有路径）；
派生表示继承原对象的访问裁决，规则见 §7.3.1。302 返回的数据面 URL 由服务端带好
放行凭据（`hint` 令牌），客户端原样使用。

好处：缩略图与原文件走同一套去重、分发、验证机制；同一张图在多个 Topic 里出现只生成一次；
浏览器可以直接 `<img src="/nfs/v1/repr/sha256:.../thumb256">`。

---

## 4. 传输绑定与消息骨架

### 4.1 端点

沿用既有风格（对齐 `/ndm/v1/store/{method}`）：

| 面 | 端点 | 说明 |
|---|---|---|
| 控制面 | `POST /nfs/v1/{method}`，JSON in/out | 所有元数据操作 |
| 批量 | `POST /nfs/v1/batch` | COMPOUND-lite，见 §4.3 |
| 通知面（可选） | `GET /nfs/v1/watch` | 仅协商到 `watch.sse` 时使用 SSE（`text/event-stream`） |
| 数据面（读） | `GET /ndn/{obj_id}[?hint={hint}]`、`GET /nfs/v1/repr/{obj_id}/{profile}?context={path}` | 裸 URL，支持 Range，可直接用于 `<img>/<video>` 和 ffmpeg；`hint` 带授权根路径和令牌，`context` 是 repr 的鉴权上下文（通常是 DFS 原始路径，§7.3.1） |
| 上传查缺 | `POST /nfs/v1/probe` | 批量 `FindMissingBlobs`，秒传的前提 |
| 数据面（写） | 复用 `POST /ndm/v1/uploads`（tus 1.0.0） | 见 §5.3 |

**【待决策】** 是否在 v0 就定义 QUIC/kRPC 绑定。建议 v0 只定义 HTTP 绑定（浏览器与 FUSE 都够用），
把消息结构设计成传输无关，QUIC 绑定留到 v1（届时 `watch` 走 server stream 而非 SSE）。

### 4.2 请求 / 响应信封

```jsonc
// 请求
{
  "session": "sess_...",         // hello 返回；携带 cap 与协商结果
  "seq": 1042,                   // 单调递增，用于 exactly-once（§6.3）
  "at": { "realm": "dfs", "path": "/home/photos" },   // 或 {"uri":"view://..."} / {"ref": {...}}
  "want": ["base","ident","frozen","thumb"],
  "args": { /* 方法参数 */ },
  "ext": [ { "id": "x.buckyos.trace", "critical": false, "payload": {...} } ]
}

// 响应
{
  "ok": true,
  "result": { /* 方法结果 */ },
  "server_rev": 88213,           // 全局逻辑时钟，用于客户端排序/去重
  "ext": [...]
}
```

### 4.3 batch（COMPOUND-lite）

```jsonc
POST /nfs/v1/batch
{
  "session": "...",
  "start": { "realm": "dfs", "path": "/home" },
  "ops": [
    { "m": "walk",  "args": { "names": ["photos","2026"] } },   // 移动游标
    { "m": "list",  "args": { "limit": 200 }, "want": ["base","ident","thumb"] },
    { "m": "stat",  "args": { "name": "cover.jpg" }, "want": ["meta","access"] }
  ],
  "on_error": "abort" | "continue"
}
```

规则（借鉴 NFSv4 COMPOUND）：
- 顺序执行，共享一个 **解析游标**（current ref），`walk` 移动游标；
- `walk{name}` 只用于同名唯一的 Dir / Group；Collection 允许同名成员，客户端必须用
  `walk{entry_ref}` 消除歧义；
- 默认 `abort`：首个失败即停止并返回已完成结果 + 失败位置；
- batch **不是事务**。需要原子性的多步操作必须用专门的 op（如 `move`），不能靠 batch 拼。
  这一点必须在文档里写死，否则会被误用。

收益：`open("/a/b/c.txt", O_CREAT|O_WRONLY)` 从 4 个 RTT 变成 1 个；
File Browser 打开一个目录 = 1 次请求拿到列表 + 首屏缩略图引用 + 面包屑属性。

### 4.4 扩展机制（三层）

1. **会话级 feature 协商**：`hello` 一次性协商，不在每个 op 上协商。
   ```jsonc
   POST /nfs/v1/hello
   { "versions": ["nfsp/0"], "features": ["frozen-subtree","view","collection","reference-binding","search.semantic","watch.sse","repr"] }
   →
   { "version": "nfsp/0", "features": [...交集...], "limits": { "max_batch": 64, "max_list": 1000 },
     "realms": [ {"id":"dfs","writable":true}, {"id":"dev:node-a","writable":false} ] }
   ```
   `watch.sse` 是可选能力。若本次 `hello` 响应的 `features` 中没有它，服务端不返回
   `watch_token`，客户端不连接 `/nfs/v1/watch`，也不重试。重建会话后按新的协商结果处理。
2. **请求级扩展记录**：`ext: [{id, critical, payload}]`。未知且 `critical` → 拒绝并返回
   `UNSUPPORTED_EXT`；未知且非 critical → 忽略。语义同 X.509 critical extension / QUIC transport parameter。
   比 NFSv4 的全局 attribute bit 注册表更易演进，也比 WebDAV 自定义 XML 命名空间（无 must-understand 语义）安全。
3. **对象 schema 扩展（免费午餐）**：ACL、xattr、业务字段、AI meta 全部作为 FileObject/DirObject/MetaObject
   的新字段，canonical JSON 编码，老客户端读到不认识的字段直接忽略。

**结论：协议本体刻意做小，扩展性预算全部花在对象 schema 与 meta namespace 上。**
新增一类 AI meta 不需要改协议；新增一种 View 分组维度不需要改协议。

---

## 5. 操作集

分六组：会话、解析与统一列举、写入与绑定、View/Collection 与搜索、元数据与策略、通知。
MVP 子集见 §12.2。

### 5.1 会话

| method | 说明 |
|---|---|
| `hello` | 版本/feature/limits/realms 协商，建立 session |
| `bye` | 主动释放 session（连带释放租约与 watch） |

### 5.2 解析与列举

#### `resolve` / `stat`

```jsonc
{ "at": {"realm":"dfs","path":"/home/photos/2026/cover.jpg"},
  "want": ["base","ident","frozen","access","thumb","meta"],
  "args": { "follow_symlink": true, "sym_limit": 40 } }
→
{ "kind":"file", "state":"frozen",
  "ref":{"type":"object", "obj_id":"sha256:...", "inner_path":null},
  "obj_id":"sha256:...", "inner_path": null,
  "size": 4194304, "mtime": 1756500000,
  "flags": ["frozen","public"],
  "access_urls":[...], "thumb": {"obj_id":"sha256:...","w":256,"h":171},
  "meta_summary": { "ai.vision.v1": 3, "exif": 12, "user": 1 } }
```

Live 结果统一返回 `LiveRef`，无论 locator 来自 DFS、View URI 还是 Collection URI：

```jsonc
{ "at":{"uri":"collection://reading-list"}, "want":["base","ident","policy"] }
→
{ "kind":"collection", "state":"live",
  "ref":{"type":"live", "node_id":"collection-30", "gen":1},
  "revision":"collection-42",
  "capabilities":{"list":true, "accepts_content":false,
                  "accepts_references":true, "remove_semantics":"unlink", "ordered":true},
  "locations":[{"url":"collection://reading-list","via":"direct"}] }
```

路径/URI 只负责首次得到 Ref。后续 `stat`、`list`、Meta、绑定等操作必须传 Ref。
按容器订阅时使用该 Ref 的 `list` 返回的 `watch_token`。客户端不得把 path 持久化为资源身份。

#### 压缩包成员的地址（实现扩展，buckyos nfs_server）

ZIP 文件的成员是只读的 Node 树，两种地址共用 `archive` 分支（其他分支名如 `content` 保留给 FileObject 语义）：

| 来源 | 地址 | 引用性质 |
|---|---|---|
| 对象（聊天附件等） | `ObjRef{ obj_id: <FileObject>, inner_path: "/archive" \| "/archive/<成员路径>" }` | 固定：对象不变 |
| 路径（Zone 中的文件） | `cyfs:///<外层文件路径>/@/archive/<成员路径>`；只有紧跟一个普通文件的 `@` 段才进入压缩包 | live：外层变化后成员的 LiveRef 返回 `STALE` |

`inner_path` 规范形式不带尾斜线，每段都是合法名字。对象 Ref 的其他 `inner_path` 与非 FileObject 返回 `UNSUPPORTED`；
`<文件>/@`、`<文件>/@/<其他分支>` 返回 `NOT_FOUND`；进入包内的 zip 返回 `UNSUPPORTED{reason:"nested_archive"}`。
cyfs-ndn 自身的 `/ndn/<obj_id>/@/archive/...` 直读尚未实现，成员只经 NFSP 读取。压缩包根的 `stat` 在 `attrs.archive`
里报告条目数、不可寻址条目数、加密条目数和文件名编码；加密成员要先用 `archive.unlock {at, args.password}` 解锁。

**【待决策】** Ops_v3 §2.2 记录了一处不对称：读路径（open_reader）不跟随 symlink，写路径跟随。
NFSP 必须定死：**默认跟随（`sym_limit=40`），`follow_symlink:false` 为显式变体**，各入口统一。

#### `list`（统一 Container 列举）

```jsonc
{ "at": {"ref":{"type":"live", "node_id":"node-1234", "gen":3}}, "want": [...],
  "args": { "cursor": null, "limit": 200,
            "order": "name" | "mtime" | "size" | "manual",
            "filter": { "kind": ["dir","file","view","collection","group"],
                        "name_glob": "*.jpg" } } }
→
{ "container": {
    "ref":{"type":"live", "node_id":"node-1234", "gen":3},
    "kind":"dir", "revision":"dir-4417",
    "capabilities":{"list":true, "accepts_content":true,
                    "accepts_references":true, "remove_semantics":"destroy", "ordered":false}
  },
  "entries": [
    { "entry_ref":"de_01", "name":"IMG_0912.HEIC", "binding":"native",
      "target":{"ref":{...}, "kind":"file",
                "attrs":{"size":..., "mtime":..., "flags":["frozen"], "thumb":{...}}} },
    { "entry_ref":"de_02", "name":"北海道之行", "binding":"reference",
      "target":{"ref":{"type":"live", "node_id":"view-20", "gen":1}, "kind":"view"} }
  ],
  "next_cursor": "c_8f21...", "base_obj_id": "sha256:...",
  "mount_mode": "overlay", "truncated": false, "conflicts": [],
  "watch_token": "w_92ab" }  // 仅协商到 watch.sse 时可返回
```

关键约束：

- `list` 接受任何 `capabilities.list=true` 的 Ref。Dir、View、Collection、Group 的分页信封一致，
  差异只体现在 Node kind、capabilities、binding 与 Entry context；客户端不得为它们维护三套分页协议。
- **只有 Depth:1**。不提供 WebDAV `Depth: infinity` 那种递归列举——它在大目录上是 DoS。
  需要整棵子树时用 `get_tree`。该操作仅对 Frozen 子树可用，可能需要显式遍历多个目录和存储页。
- **revision 是 opaque 相等性令牌**。Dir 可以内部映射到 `dir.rev`，View / Collection 可以映射到
  generation；客户端只能比较相等，不得跨 kind 或跨进程生命周期比较大小。
- **游标必须在并发变更下稳定**。`cursor` 编码 `(revision_at_start, sort_key, entry_ref)`；
  若期间 revision 变化，服务端返回 `revision_changed: true` 但**继续按既定排序推进**（不重置），
  客户端可选择接受轻微不一致或重新拉取。这条必须写死，否则超大目录 + 上传并发下前端会重复/漏项。
- **排序在服务端做且必须稳定**（按 name 的字节序，规范化规则见 Arch_v2 §3.3.2）。
  Collection 的 `manual` 按显式 order + `entry_ref` 排序；同名成员合法，不能用 name 作为唯一游标键。
- DFS 目录只列名字与目标 ID 时允许停在成员绑定。`want` 要求的属性再按需批取。若启用[容器分页方案](NamedObject_Container_Paging_v1.md)，`base_obj_id` 只在获准披露时表示已发布版本。它不能表示带未发布变更的 Live 视图。内部工作 Map 不得出现在该字段、Frozen 引用、提示或证明中。
- Overlay 合并、View 查询展开、Collection target 批量补全都在服务端完成，客户端不得对每个 Entry
  再发一次 `stat`。DFS native entry 与 virtual binding 同名冲突时不得静默覆盖，必须在
  `conflicts[]` 中返回。启用通知时可另发 `container_changed` / `resync`。
- `watch_token` 用于筛选单个 Container 的提示，不承诺递归监听子目录，也不授予读权。

**【现状】** 当前 FUSE 侧用 `start_list / list_next / stop_list` 三段式有状态列举
（见 [fuse_behavior.md](../src/fs_daemon/fuse_behavior.md)），服务端要维护会话状态。
NFSP 改为**无状态游标**：服务端不记忆列举会话，标签页关掉不需要清理，也更适合浏览器。

#### `get_tree`

```jsonc
{ "args": { "obj_id": "sha256:...", "depth": 3, "want": [...] } }
```
仅对 Frozen 实体目录子树可用，一次返回整棵不可变子树；默认不展开其中的 reference Binding。
这是 File Browser 展开已发布目录树（侧边栏）和"打包下载"的基础。对应 Bazel RE 的 `GetTree`。

#### `referral`

`list`/`resolve` 返回 `kind: "referral"` 的条目时携带：
```jsonc
{ "kind":"referral", "name":"node-a",
  "target": { "realm":"dev:node-a", "endpoint":"https://node-a.zone.local/nfs/v1", "path":"/" },
  "state": "online" | "offline" | "unauthorized" }
```
这是 PRD 9.3"设备/裸盘视图"的协议表达：设备树的每个节点是一个 referral，
客户端换端点继续 `list`。`state` 让 UI 能区分"设备离线"与"无权限"——PRD 没提，但这是必须的
（否则用户只会看到一个诡异的空目录）。

### 5.3 写入与 Binding

| method | 说明 |
|---|---|
| `mkdir` | 幂等，mkdir -p 语义 |
| `open_write` | 取文件写租约 + 返回上传目标（layout） |
| `commit_file` | 把 `obj_id` 或 `fb_handle` 绑到路径，释放租约 |
| `bind_ref` | 在 Container 中创建 `binding:reference` Entry，目标可以是 LiveRef 或 ObjRef；用于 DFS 引用 View / Collection / 文件，O(1) |
| `unlink` | 按 `entry_ref` 删除 Entry；对 reference 只解除引用，不删除目标 |
| `move` | 换 native Binding，O(1)，跨目录双 revision CAS |
| `delete` | 销毁 native 目标；不得用于 reference Entry，必须显式区分于 `unlink` |
| `publish_dir` | 目录快照 → 新 `DirObjId`（分享 / 备份 / 冻结） |
| `set_read_only` | 切换挂载模式 |

所有 Container 结构写操作携带 opaque `expected_revision`，文件内容写携带 `(session, lease_seq)`，
失败返回 `REV_MISMATCH` / `LEASE_CONFLICT`，客户端可重试。这替代了 WebDAV 的 `LOCK`——
WebDAV 锁是悲观的、有超时的、且实现质量普遍很差；NFSP 对 Container 用乐观并发（revision CAS），
对文件用带 fencing 的租约（Ops_v3 §1.3）。

```jsonc
bind_ref {
  "parent_ref":{"type":"live", "node_id":"dir-100", "gen":4},
  "name":"北海道之行",
  "target_ref":{"type":"live", "node_id":"view-20", "gen":1},
  "expected_revision":"dir-981"
}
→ {"entry_ref":"de_02", "revision":"dir-982"}
```

`bind_ref` 只增加导航入口，不能降低目标 policy。若目标已被删除，Entry 以 stale reference 返回；
若服务器本机旁路创建了同名 native 项，服务端不得把 reference 静默改绑到该项，按 §5.2 返回 conflict。
递归操作默认不跟随 reference，见 §3.1.1。

#### COPY：独立副本与两种执行路径

**COPY 的语义是保留源，在目标位置创建独立副本。** 两份副本的后续写入与删除彼此独立，
但可以共享不可变内容对象或底层数据块，无须在复制时立即复制全部字节。
`bind_ref` 创建的是指向目标的导航引用；指向 LiveRef 的引用仍会看到目标后续的变化。
`publish_dir` 生成的是不可变目录版本，可作为复制的基础；普通 COPY 的目标支持后续独立写入。

复制按后端能力采用以下两种执行路径：

1. **系统 native FS 复制接口（含 FUSE 挂载路径）。** 应用或服务通过操作系统提供的文件系统接口完成复制，
   目录按需递归处理。底层支持 reflink / COW 等优化时可以复用数据，否则复制文件字节。
   FUSE 是文件系统访问入口，实际能否加速取决于挂载实现及底层能力。
2. **未来直接接入 `cyfs-ndn/src/cyfs/src` 的对象级复制。** 对已提交的文件，目标创建独立的 native
   Binding，复用同一个不可变 FileObjId；对已发布的目录，目标复用同一个 DirObjId，
   后续写入时惰性创建自己的 inode / overlay。两边共享不可变 base，各自维护写入状态，
   因而 COPY 在通常的已发布对象场景下主要是一次快速的 **COW（写时复制）操作**，
   不需要复制全部文件内容，也不需要立即展开目录的所有 children。

这两条路径可以衔接：通过 FUSE 发起的系统复制，也可以由底层 CYFS 实现对象复用与 COW。
客户端使用相同的独立副本语义，具体数据是否需要搬运由后端决定。

**COW 快速路径的前提**是复用的对象完整代表本次要复制的源版本。源文件仍在写入、目录存在未发布的
upper 或下层变更时，需要先提交 / 发布一致版本，或明确返回等待 / 失败状态；不得把旧 base_obj_id
当作包含最新变更的副本。准备版本可能需要遍历、计算或 I/O，所以整个 COPY 并非无条件 O(1)。
两种路径都需处理权限、目标名称冲突与并发变更；递归复制默认不跟随 reference（§3.1.1）。

对象复用与惰性写入的设计见 [Ops_v3 §3.1–§3.3、§6.1](./NamedFileSystem_Ops_v3.md)。
当前 [NamedFileMgr::copy_file / copy_dir](../src/cyfs/src/named_file_mgr.rs) 已有通过 `set_file` /
`set_dir` 复用 obj_id 的基础路径；未发布目录的复制分支仍未实现，完整 COW 接入以上述版本一致性要求为准。
本节约定复制语义与执行路径，具体 RPC 由复制扩展提供；当前 BuckyOS 的 native FS 复制扩展见
[nfs_server.md §10](../../buckyos/product/bucky_file/nfs_server.md)，包括 `copy_capabilities`、`copy_submit`、
`copy_list`、`copy_get`、`copy_decide`、`copy_cancel`。

#### 上传流程（去重 + 断点，对应 PRD 9.7）

```
1. 客户端本地计算 hash（大文件用 mtree，边读边算）
2. probe:  POST /nfs/v1/probe { "digests": [ {hash,size}, ... ] }
           → { "missing": [...] }                      // 命中即"秒传"
3. 对 missing 的每个 chunk：走既有 tus 流程 POST /ndm/v1/uploads + PATCH（断点续传）
4. commit_file { at: parent_ref, name, obj_id, expected_revision } // 一次原子绑定
```

- 步骤 2 直接复用 `GET /ndm/v1/objects/lookup` 的能力，但改为**批量**（`FindMissingBlobs` 语义），
  否则一个 1000 张照片的文件夹上传要 1000 次往返。
- 步骤 4 之前文件在命名空间中**不可见**——避免 File Browser 显示"上传中的半个文件"。
  【待决策】是否需要"可见的上传占位项"（用户体验上通常需要进度条条目）。
  建议：占位项由**客户端本地渲染**，不进命名空间；这样多标签页之间不会互相看到对方的半成品。

**【待决策】** 当前 zone gateway 的 upload session 是 **per-chunk** 的
（见 [named-data-mgr-zone-protocol.md](./NDM%20Protocol/named-data-mgr-zone-protocol.md) §1），
文件级上传只是客户端编排。对 File Browser 的"拖入一个 5GB 视频"场景，
需要一个**文件级上传会话**（服务端记住已完成 chunk 集合），否则刷新页面就得客户端自己重建进度。
建议 NFSP v0 增加 `upload_session` 作为 per-chunk session 之上的一层编排对象。

### 5.4 View、Collection 与搜索

#### `open_view` / `view_patch`

```jsonc
open_view { "view_id":"topic/2026-hokkaido", "group_by": null }
→ { "ref":{"type":"live", "node_id":"view-20", "gen":1},
    "kind":"view", "revision":"view-17", "capabilities":{...} }

view_patch { "ref":{...}, "expected_revision":"view-17",
             "ops":[ {"add": ref}, {"remove_entry":"ve_1"}, {"pin":"ve_2"} ] }
→ { "revision":"view-18" }   // 生成 upper overlay，不改动自动发现结果
```

`open_view` 负责按业务 id / 查询参数得到 View LiveRef；分页一律使用通用 `list(view_ref)`，
不再定义独立 `view_page` 信封。

`group_by: null` 表示由服务端（AI）决定分组维度——PRD 9.4 要求分组结构"由底层 AI 提示词根据
文件量与聚合特征动态构造"，所以协议不能把分组维度写死成枚举，而是服务端返回 `groups[].by` 的**字符串**，
前端按通用规则渲染。**层级由服务端保证 ≤ 3**（PRD 硬约束），协议在响应里显式带 `depth` 供前端断言。

#### `create_collection` / `open_collection` / `collection_patch`

```jsonc
create_collection { "title":"Reading List" }
→ { "ref":{"type":"live", "node_id":"collection-30", "gen":1},
    "kind":"collection", "revision":"collection-1" }

open_collection { "collection_id":"reading-list" }
→ { "ref":{"type":"live", "node_id":"collection-30", "gen":1},
    "kind":"collection", "revision":"collection-42", "capabilities":{...} }

collection_patch {
  "ref":{"type":"live", "node_id":"collection-30", "gen":1},
  "expected_revision":"collection-42",
  "ops":[
    {"add_ref":{"target_ref":{...}, "position":0}},
    {"remove_entry":{"entry_ref":"ce_17"}},
    {"move_entries":{"entry_refs":["ce_20","ce_21"], "to_index":3}},
    {"create_group":{"name":"papers", "position":4}},
    {"rename_group":{"entry_ref":"ce_18", "name":"archive"}}
  ]
}
→ { "revision":"collection-43" }
```

`open_collection` 只负责 locator → LiveRef；页面读取统一走 `list(collection_ref)`。
`collection_patch` 只修改 Collection Entry / Group，不移动、复制或删除目标文件。
需要把 Collection 显示在实体目录中时，再用 `bind_ref(parent_dir_ref, collection_ref)` 建立入口。

#### `search`

```jsonc
{ "args": {
    "q": "北海道 滑雪",
    "scope": { "realm":"dfs", "path":"/home", "recursive": true },   // null = 全部有权限范围
    "modes": ["name","fulltext","semantic"],
    "cursor": null, "limit": 50 },
  "want": ["base","ident","thumb","access"] }
→
{ "hits": [
    { "ref": {...}, "canonical_path": "cyfs:///home/photos/2026/IMG_0912.HEIC",
      "match_source": "semantic",              // name | dirname | fulltext | semantic | meta
      "score": 0.83,
      "explain": { "matcher": "ai.vision.v1",
                   "evidence": "图像描述包含『雪山』『滑雪板』",
                   "evidence_ref": {"ns":"ai.vision.v1","key":"caption"} },
      "snippet": "...在<em>北海道</em>的第三天..." } ],
  "next_cursor": "...", "partial": true,
  "sources": [ { "mode":"fulltext", "state":"ok", "took_ms": 12 },
               { "mode":"semantic", "state":"degraded", "reason":"kb_index_lagging" } ] }
```

三个为 PRD 专门设计的字段：

- **`match_source`** 直接对应 PRD 9.5"结果需标识来源类型：文件名命中 / 文件夹名命中 / 全文命中 / AI 语义命中"。
- **`explain`** 对应"用户应能大致理解为什么它会出现在结果里"。结构化返回，展示到什么程度由前端决定
  ——这正好回答 PRD §14.3。
- **`sources[]`** 对应"多路召回融合"的现实：知识库索引可能滞后或不可用。
  没有这个字段，前端只能在语义召回失效时假装一切正常，用户的"掌控感"就没了。

`partial: true` 表示还有其他 mode 的结果在路上。**【待决策】** 是否支持流式返回
（SSE 分批推送先到的 name 命中，语义命中后到）。File Browser 的体验上强烈建议支持，
建议 v0 定义为可选 feature `search.stream`。

**权限过滤必须在服务端做**（PRD 12.3），且过滤后的 `total` 不应泄露被过滤掉的数量。

### 5.5 元数据与策略

| method | 说明 |
|---|---|
| `get_meta` | `{ ref, ns: ["exif","ai.*"] }` → `MetaRecord[]` |
| `set_meta` | 只允许写 `user` ns；`ai.*` 需要携带 pipeline cap |
| `get_policy` | 返回**有效策略**及其继承来源 |
| `set_policy` | 目录级设置，文件级可覆盖 |
| `grant` / `revoke` | 生成 / 撤销 cap token（分享链接） |

#### policy 的多维结构（PRD 9.8 / 12.6 的协议表达）

传统 FS 协议（含 WebDAV ACL）只有 CRUD 维度。BuckyOS 需要"这个目录能不能进知识库"这类维度：

```jsonc
get_policy { "at": {"realm":"dfs","path":"/home/private/medical"} }
→
{ "effective": {
    "read": "allow", "write": "allow", "list": "allow",
    "share": "deny",
    "index.fulltext": "allow",
    "index.semantic": "deny",       // 不进知识库
    "ai.process":     "deny",        // 不触发 AI 后处理管线
    "ai.external":    "deny"         // 即使允许 ai.process，也禁止出网模型
  },
  "inherited_from": {
    "index.semantic": "cyfs:///home/private",
    "ai.external":    "cyfs:///"        // zone 默认策略
  },
  "triggers": [                        // PRD 9.8：让用户看到这里挂了什么
    { "app_id":"kb-indexer", "on":"on_new_file_upload", "state":"suppressed",
      "reason":"policy index.semantic = deny" }
  ] }
```

`inherited_from` 与 `triggers[].reason` 是**可解释性的协议载体**，直接支撑 PRD 10.5
"用户理解 AI 为什么处理了某个目录"这个关键场景。没有它，前端只能显示一个开关，
用户永远不知道为什么某个目录的开关看起来是开的但实际没生效。

**【待决策】**（对应 PRD §14.6）管线权限的最小粒度。建议：**目录级为主 + 文件级覆盖**，
不做策略模板。理由：文件级为主会导致 policy 表与文件数同阶且难以解释；
纯目录级则无法处理"这个目录整体可索引，但这一份合同不行"。

#### cap token（分享 / 协作）

```jsonc
grant { "args": { "subtree": {"realm":"dfs","path":"/home/public/trip"},
                  "ops": ["read","list"], "ttl": 604800,
                  "audience": "did:bns:bob" | null,   // null = bearer（任何人凭链接）
                  "max_uses": null } }
→ { "cap_id":"cap_7f3a", "token":"eyJhb...", "url":"https://alice.buckyos.io/s/eyJhb..." }
```

相对 WebDAV ACL 的差别：cap 是**可离线验证**的签名凭证，不需要接收方在本 Zone 有账号，
也不需要每次访问回源查 ACL；跨 Zone 分享天然可用。撤销通过 `cap_id` 黑名单 + 短 TTL。

**BuckyOS 实现（nfs-server，2026-10）**：分享链接由扩展方法 `share.create` 签发，目标是**快照对象**
而不是活路径：源文件或目录先写成不可变的 named object 并被该分享保留，cap 的 subtree 记为
`obj:<root_obj_id>`。token = `HMAC(secret, cap_id)`，服务端只存哈希，owner 可再次取回链接；
数据面 `https://share.<zone>/s/{token}` 每请求核对撤销、到期与分享状态（不做离线验证），
停止、到期与不存在一律 404。`grant` 签发的活子树 cap 在 `/s/*` 不放行。

### 5.6 通知（watch）

**Watch 是 NFSP 的可选能力。以本机文件系统（OS FS）为后端的过渡实现不开启 `watch.sse`。** 其他进程可以直接改文件，两次扫描之间的操作可能完全不可见。
客户端在打开、刷新或恢复前台时按需重新列目录，写入成功后主动刷新受影响的列表。需要持续跟踪时定期核对，
不能靠父目录的 `revision` 相等推断整棵树未变。

**【现状】** BuckyOS 的 [nfs_server](../../buckyos/src/frame/nfs_server/src/types.rs)
以普通文件系统为后端，不声明 `watch.sse`，也没有 `/nfs/v1/watch`，见[服务端设计 §6](../../buckyos/product/bucky_file/nfs_server.md#6-watch-通知面)。

以下示例仅适用于已协商该能力的会话。按目录订阅时，若目标容器未返回 `watch_token`，客户端不能改为无过滤订阅。

```
GET /nfs/v1/watch?session=...&tokens=w_92ab,w_31cd
Accept: text/event-stream

event: container_changed
data: {"ref":{"type":"live","node_id":"node-1234","gen":3},
       "kind":"dir","revision":"dir-4418","reason":"entries_changed",
       "hint":{"added":["de_03"],"removed":[]}}

event: meta_changed
data: {"anchor":"obj:sha256:...","ns":["ai.vision.v1"]}

event: lease_recall
data: {"ref":{"type":"live","node_id":"file-5678","gen":2},
       "reason":"conflicting_writer","grace_ms":3000}

event: policy_changed
data: {"path":"cyfs:///home/private","dims":["index.semantic"]}
```

通知可以合并、重复、丢失或乱序。服务端按当前权限过滤投递。客户端收到 `container_changed` 或
`meta_changed` 后按需回读，FUSE 也可提前使对应缓存失效。`hint` 只帮助决定刷新范围，不能用来重放增删改名。
断线重连后或收到 `resync` 时，客户端重新核对订阅范围。服务端无需持久化或补发事件，客户端也不能等下一条事件再核对。

#### CYFS 目录同步（设计目标）

1. **跟踪目录身份。** 同步方跟踪可变目录的稳定 `LiveRef`，启用通知时订阅该目录。首次同步、收到提示、
   重连后和定期核对时，均按当前授权回读该目录最新成功发布的完整版本。旧通知不能使同步回退。
2. **只同步已发布的树。** 按 [Ops_v3](./NamedFileSystem_Ops_v3.md) §6.1 自底向上合并 base 和 upper。
   只有完整发布新根 `DirObjId` 后，服务端才能提示订阅方同步该版本。有未发布的 overlay 时，
   旧 `base_obj_id` 只代表上次发布的内容。`revision` 也不能当作根对象 ID。
3. **比较两个完整版本。** 从上次已同步的根与新根开始，按名称比较子项。相同 `ObjId` 的子树可以跳过，
   不同的子目录递归比较。只有在同一授权范围内确认新版本缺少旧条目时，才判为删除。权限变化、`NeedPull`、
   读取失败或发布未完成都不能当作删除。同步成功后再更新本地基线。这样得到的是两版之间的净变化，无法还原中间操作。

---

## 6. 一致性、缓存与幂等

### 6.1 三档缓存

| 对象 | 缓存策略 | 失效方式 |
|---|---|---|
| Frozen 子树（含其中所有文件、目录、缩略图） | `Cache-Control: public, max-age=31536000, immutable` | 永不失效 |
| Live Container（Dir / View / Collection / Group） | 客户端按 opaque `revision` 缓存 | 刷新或 `attr_ttl` 到期时回读，`container_changed` 可提前触发 |
| Live 文件属性 | 按文件版本缓存 | 刷新或 `attr_ttl` 到期时回读 |
| Meta | 按 `meta_digest` 缓存 | 刷新时回读，`meta_changed` 可提前触发 |

第一档是 NFSP 的价值所在：一旦 File Browser 浏览到一个已 `publish_dir` 的目录，
整棵子树（包括所有缩略图）都可以被浏览器 HTTP 缓存、Service Worker、乃至 CDN 无条件缓存。
WebDAV 里做不到这件事，因为 URL 背后的内容随时可能变。

注意第一档的共享缓存（CDN）只适用于公开提供的内容；
凭 `hint` 令牌或 `context` 放行的响应是 `Cache-Control: private`，内容依旧不可变、
浏览器本地依旧可无限缓存，但不进共享缓存。见 §7.3.1。

### 6.2 ETag = ObjId

`GET` 数据面的 `ETag` 直接用 `obj_id`。这使得：
- `If-None-Match` 天然正确；
- 两个不同路径指向同一内容时浏览器只下一次；
- 断点续传与多源并发下载的一致性由内容哈希保证，而不是由服务器承诺保证。

### 6.3 exactly-once（借鉴 NFSv4.1 session slot）

写操作在网络重试下必须幂等。协议做法：
- `session` + 单调 `seq` 构成重放检测键，服务端保留最近 N（`hello` 返回 `replay_window`）条结果；
- 重复 `seq` 直接返回缓存的响应，不重新执行；
- `seq` 超出窗口 → `SEQ_OUT_OF_WINDOW`，客户端必须重新 `resolve` 后再决定。

没有这一层，`mkdir` / `bind_ref` / `unlink` / `collection_patch` / `commit_file` 在超时重试下会产生
重复项、重复引用或错误的 `AlreadyExists`。
这是 WebDAV 长期存在但从未解决的问题（`PUT` 幂等，但 `MKCOL` / `MOVE` 不是）。

### 6.4 batch 不是事务（重申）

见 §4.3。需要原子性时用专门 op。**【待决策】** 是否暴露显式事务
（fs_meta 已有 `begin_txn/commit/rollback`，Ops_v3 §1.1）。
建议**不暴露给网络客户端**：Ops_v3 已经指出 `BEGIN IMMEDIATE` 会全局串行化结构写，
且事务 TTL 5 分钟意味着一个失联的浏览器标签页可以阻塞整个 Zone 的写入 5 分钟。
网络协议只暴露 CAS 原语，事务留给服务端内部编排。

---

## 7. 安全模型

### 7.1 三种主体，一套凭证

| 主体 | 获取 cap 的方式 |
|---|---|
| 本 Zone 已登录用户（浏览器） | SSO 换取 session cap，作用域 = 该用户的可见子树 |
| Zone 内受信进程 / FUSE daemon | 设备身份签发的长期 cap |
| 外部访问者（分享链接） | `grant` 签发的 bearer / 定向 cap |

`uid/gid` **不进协议**。FUSE 适配层负责把本地 uid 翻译成一张 cap（这同时回答了
fuse_behavior.md 里"TODO: 定义 UID/GID/permissions 映射规则"）。跨 Zone 场景下 uid 本就无意义。

### 7.2 不变式必须在协议边界强制

**【现状】** Ops_v3 §0.4 记录："低层原语（create_dentry / set_inode / …）经 RPC 可直接调用，
会绕过 read_only 等高层检查"。NFSP 的对策是结构性的：**协议不暴露低层原语**。
`I1`（native/member 边严格树）、`I3`（revision 相等性）、`I4`（单写租约）、
`read_only` 挂载链检查，
全部在 NFSP handler 与 fs_meta 的 dentry/inode 原语层双重强制。
不存在"高层 API"与"低层 RPC"两条路径。

reference / derived 边不属于 I1 的实体树，但协议边界必须强制以下图约束：递归操作默认不跟随引用；
显式跟随必须执行 Ref 去重与 `max_hops`；`unlink` 与销毁目标是两个不同操作；通过引用访问目标时，
有效权限是"可见 Binding"与"可访问 target"的交集，任何 reference 都不能成为提权通道。

### 7.3 数据面的鉴权

数据面必须是裸 URL（G3），但裸 URL 不能裸奔。三种模式：

| 模式 | 用途 | 形式 |
|---|---|---|
| session cookie | 同源的 File Browser | 常规 |
| cap in path | 分享链接、`<img src>` | `https://share.<zone>/s/{token}/...` |
| 公开 | `public` 目录下的内容 | 无凭证 |

对 Frozen 内容有一个重要简化：**知道 ObjId 本身就接近一种能力**（256 bit 不可猜）。
但这不足以作为访问控制——它只保证不可枚举。`public` 之外的内容仍需凭证。
**【已定】** 不提供"知道 ObjId 即可读"的开关（D8）。

NFSP 的路径授权只管 NFSP 命名空间与它签发的分享链接，不等于原始对象的全库读取权。Zone 的 NDM
网关（`/ndm/v1/*`、`/ndm/proxy/v1/*`，BuckyOS 由 nfs-server 承接）另按会话主体授权：只有上传或登记
该对象的会话、或经 RBAC 明确授予对象读取权的主体可以经 NDM 读取；持有某个 NFSP 路径的读权，
不会让该路径对应的对象经 NDM 对任何人可读。规则见 cyfs-ndn `NDM Protocol/named-data-mgr-zone-protocol.md`
的鉴权一节。

#### 7.3.1 ObjId 访问的鉴权上下文：`hint` 与 `context`

**`GET /ndn/{obj_id}` 的判定【已定】**（BuckyOS 仓库 `doc/arch/应用对象桶 Bucket 设计.md` §4.6.5，D22）：
授权根在 Zone 的公开提供集里就放行；否则看 `hint` 里的令牌；其余一律 404。它不读会话，也不消费 `context`。
`hint` 的语法见 `CYFS Protocol.md` 的"标准 HTTP 读取与 `hint`"。

上表回答"主体是谁"（凭证），但对带会话的 `GET /nfs/v1/repr/{obj_id}/{profile}` 还差半步：ObjId 是纯内容寻址，
URL 本身不携带"这份内容在命名空间里位于何处、受哪条 policy 管辖"的信息。
为此，这类请求要带 `context` 参数——通常就是该对象在 DFS 里的原始路径：

```
GET /nfs/v1/repr/{obj_id}/thumb256?context=cyfs:///home/photos/2026/cover.jpg
```

- `context` 是客户端对"我从哪个逻辑路径得到这个 ObjId"的**声明**。
  客户端天然持有它：`resolve` / `list` / View 成员的 `canonical_path`、search 命中，
  全都在返回 ObjId 的同时给出了路径。
- 从 View / Collection 成员读取内容时，`context` 必须使用成员目标的 `canonical_path` 或服务端签发的
  短时 token；`view://...`、`collection://...`、Collection `ref_path` 只是导航上下文，不能替代
  目标文件的鉴权路径。DFS 中直接 `bind_ref` 到文件时，该 binding path 能正向解析到目标，可作为 context。
- 服务端处理规则（鉴权启用后）：沿 `context` 做**正向解析**（与 `resolve` 同一条代码路径），验证
  (a) 该路径当前解析到此 `obj_id`，或此 `obj_id` 是解析结果的**内部对象 / 派生表示**
  （Frozen 子树的 inner 对象、文件的 chunk、缩略图等——沿对象平面正向展开即可判定包含
  或 `derived` 关系）；
  (b) 当前主体（session / cap）对该路径具有 `read` 权限。
  两者都通过才放行，并以**该路径的有效 policy** 作为本次访问的裁决依据。
- 验证失败（路径不存在、解析结果不含此 obj_id、主体无权限）**等同于未携带 `context`**：
  回退到"裸 ObjId 请求"的默认裁决，即下方选定的档位。
  服务端刻意不区分"context 声明不实"与"无权限"，避免把命名空间结构泄露给探测者。

**【现状】** Zone 里还没有服务提供 `GET /ndn/{obj_id}`：网关没有这条路由，cyfs-ndn 的 `NdnDirServer`
不判权，也没有部署在 Zone 里。不能把不判权的处理器直接接到网关。

**【已定】鉴权的宽窄（D12）。** "裸 ObjId 请求（无 cap）给不给读"是一个谱系，选定 L2：

| 档位 | 语义 | 结论 |
|---|---|---|
| L0 | 不鉴权，知道 ObjId 即可读 | 不采用：与"私密目录的文件外人读不到"的直觉冲突 |
| L1 | 裸请求按 public 裁决；带 context 且验证通过则按该路径 policy 放行 | 不采用：`/ndn/` 不读会话，`context` 证明不了请求者是谁 |
| L2 | 非 public 一律要凭证，否则拒绝 | **采用**，凭证是 `hint` 里的令牌。G2 的多源分发由公开内容保留：公开对象和公开缓存仍可裸取，非公开内容的跨 Zone Pull 带令牌 |

张力的根源在内容寻址本身：同一内容可能同时被公开路径与私密路径引用（去重），
"这份文件是私密的"在对象平面并不是一个良定义的属性；而 Frozen 的全部缓存 / 分发价值
（§6.1）又恰恰建立在"ObjId 可从任何地方裸取"之上。收得太紧杀死 G2，
放得太宽用户会认为私密目录"泄露"了。一个可用的心智模型锚点：
**policy 保护的是路径（命名空间入口），不是内容字节本身**——这与
"已分发内容无法真正撤回"（§11.8）一脉相承，但无论最终收在哪一档，
都必须把这个模型显式告知用户，而不是让用户从行为中猜。

**结构性约束（本协议的硬性要求）：`named_store` 等底层组件绝不实现
ObjectId → 逻辑路径的反查。** 对象平面的任何组件都不得维护"这个 ObjId 被哪些路径引用"
的反向索引，鉴权所需的路径信息只能由客户端经 `context` 正向提供。理由：

1. **反查鉴权语义不可判定。** 内容寻址 + 去重意味着一个 ObjId 可被任意多条路径引用，
   各路径 policy 各不相同。若靠反查裁决，必然面临"取最宽还是最窄权限"的选择：
   取最宽是提权漏洞（把私密文件 link 进自己可读的目录即可读它），
   取最窄则会让合法访问随他人的引用而莫名失效。
   让客户端声明 context 后，鉴权退化为**单条路径上的正向检查**，语义唯一。
2. **分层与成本。** 反向索引与引用数同阶，且要求 named_store 理解命名空间——
   这打破"对象平面不可变、无策略、可任意镜像"的分层前提
   （[named-store-http-protocol.md](./NDM%20Protocol/named-store-http-protocol.md) §0
   明确把权限机制列为非目标）。
3. **反查本身就是隐私泄露面。** 若存在这样的接口，拿到一个 ObjId 就能枚举出
   Zone 内所有引用它的路径——这比读到内容本身泄露得更多。

推论：服务端**无法**替客户端补全 context。一个不带 context、不带 cap 的裸
`GET /ndn/{obj_id}`，服务端没有任何合法途径查出"它属于哪个目录、该用哪条 policy"，
只能看它是否在公开提供集里。公开提供集位于入口层，只回答"是否公开"，不返回路径，
也只含本来就公开的内容，不算反查。这不是实现上的偷懒，而是刻意的结构保证——
不变式检查点在协议 handler 内（G6），而"查不到"比"承诺不查"更强。

与缓存的交互（§6.1）：`hint` 和 `context` 都位于 query string，会进入 HTTP 缓存键。
公开根对象不需要 `hint`，保住 `immutable` 缓存与 CDN 命中；公开根下的子对象要带 `hint.path`，
缓存键因此带上根对象，换来不用维护物化的闭包表。凭令牌或 `context` 放行的响应标
`Cache-Control: private`——内容本身仍不可变，但"这个主体可以读它"这一裁决
不可被共享缓存复用。

### 7.4 隐私维度（PRD 12.6）

`ai.external: deny` 这类维度是**协议必须强制而不是应用自觉**的：
策略检查点在 NFSP 的 `get_meta`/`set_meta`/`search` handler 上——
一个被标记 `index.semantic: deny` 的目录，其内容不会出现在 `search` 的 semantic 召回里，
也不接受 `ai.*` ns 的 `set_meta`。这样即使某个插件写得不好，也无法把隐私目录喂给外部模型。

---

## 8. 错误模型

结构化错误码，HTTP 状态码只作为粗粒度提示。

| code | HTTP | 语义 | 客户端应做 |
|---|---:|---|---|
| `NOT_FOUND` | 404 | 确实不存在 | 显示不存在 |
| `NEED_PULL` | 409 | 对象未在本地，附 `obj_id` + `hints[]` | **显示"离线/拉取中"第三态**，或自行从 hints 拉取 |
| `REV_MISMATCH` | 409 | Container revision CAS 失败 | 重新 `list` 后重试 |
| `TARGET_MISMATCH` | 409 | dentry target CAS 失败 | 同上 |
| `LEASE_CONFLICT` | 423 | 他人持有写租约 | 显示"文件正被编辑" + 持有者信息 |
| `SEQ_OUT_OF_WINDOW` | 409 | 重放窗口外 | 重新 resolve |
| `STALE` | 410 | LiveRef / EntryRef / 动态 Group Ref 已失效 | 从仍可信的 locator 或父 Container 重新 resolve/list |
| `NAMESPACE_CONFLICT` | 409 | native entry 与 virtual binding 同名，或绑定目标 CAS 失败 | 展示冲突并重新 list；不得猜测目标 |
| `AMBIGUOUS_ENTRY` | 409 | 以 name walk 命中多个 Entry（Collection 可同名） | 改用 `entry_ref` |
| `NOT_A_CONTAINER` | 400 | 对 `capabilities.list=false` 的 Node 调用 list | 按 kind 打开内容或返回上级 |
| `REFERRAL` | 307 | 目标在另一 realm/zone，附 endpoint | 换端点重试 |
| `PERMISSION_DENIED` | 403 | 权限不足 | 附 `required_op`，用于精确提示 |
| `POLICY_DENIED` | 403 | 被策略维度拒绝（如 `ai.process`） | 附 `dim` + `inherited_from`，用于可解释提示 |
| `UNSUPPORTED_EXT` | 400 | 未知 critical 扩展 | 降级 |
| `QUOTA_EXCEEDED` | 507 | 配额不足 | 提示 |
| `PASSWORD_REQUIRED` | 403 | 压缩包成员已加密，调用者尚无验证过的密码（实现扩展） | 弹出密码输入，`archive.unlock` 后重试 |
| `PASSWORD_INVALID` | 403 | 提交的压缩包密码未通过校验（实现扩展） | 提示密码错误 |
| `ARCHIVE_CORRUPT` | 422 | 压缩包结构或成员数据损坏；分不清密码错还是数据坏时附 `reason:"decrypt_or_integrity"`（实现扩展） | 显示损坏，保留下载原文件 |

区分 `PERMISSION_DENIED` 与 `POLICY_DENIED` 是产品要求：前者是"你不能看"，
后者是"你能看，但这个目录被设置为不进 AI 管线"。UI 表达完全不同。

**【现状】** zone gateway 当前把"配额不足"落到 `500 internal_error`，尚未映射为 `507`。

---

## 9. 与 File Browser PRD 的逐项映射

| PRD 需求 | NFSP 支撑 | 缺口 |
|---|---|---|
| 9.1 基础浏览（列表/图标/多标签） | 通用 `list(ContainerRef)` + `want:[base,ident,thumb]` + 无状态游标 | — |
| 9.2 路径展示（含 public URL） | `want:["access"]` → `access_urls[]`（§3.6） | public URL 的生成规则需 Zone 侧配置 |
| 9.3 DFS 视图 + 设备视图 | `realm` + `referral`（§5.2） | 设备侧 `fs_export` 配置格式未定义 |
| 9.4 AI Topic | View Container + `canonical_path` + `provenance`（§3.5） | Topic 生成器与协议的接口未定义 |
| Collection / Shares | Collection Container + 独立 EntryRef / target Ref + manual order（§3.5.1） | 服务端持久化实现 |
| 实体目录引用 View / Collection | `bind_ref` + `binding:reference`；打开后继续通用 `list`（§3.1.1/§5.3） | native/virtual 同名冲突的产品 UI |
| 9.5 搜索（多路召回 + 可解释） | `search` + `match_source` + `explain` + `sources[]`（§5.4） | 流式返回是否 MVP |
| 9.6 Preview / Meta / Story | `get_meta` + `MetaRecord.links` + `repr`（§3.4/§3.7） | Story 的 ns 白名单未定义 |
| 9.7 上传/下载/分享 | `probe` + tus + `commit_file` + `grant`（§5.3/§5.5） | 文件级 upload session 缺失 |
| 9.8 插件/触发器/管线权限 | `get_policy` + `triggers[]` + 多维 policy（§5.5） | 触发器注册表的读接口未定义 |
| 11.5 路径始终可信 | View / search 结果强制带 `canonical_path` | — |
| 12.x 权限与隐私 | cap + 多维 policy + 服务端过滤（§7） | — |

### 9.1 一次 Container 打开的完整请求（MVP 参考实现）

```jsonc
POST /nfs/v1/batch
{ "start": {"realm":"dfs","path":"/home/photos/2026"},
  "ops": [
    { "m":"stat", "want":["base","ident","access","policy"] },       // 面包屑 + 顶部路径栏 + 触发器角标
    { "m":"list", "want":["base","ident","frozen","thumb"],
      "args": {"limit":200, "order":"name"} }                        // 主内容区
  ] }
```
对 DFS path，batch 一次往返即可渲染完整界面；对已经拿到 Ref 的 View / Collection，直接以该 Ref
执行同样的 `stat + list`。缩略图随后由浏览器按 `thumb.obj_id` 并发拉取，
`context` 填对应文件的路径（列表条目里现成的，§7.3.1）；public 内容可走 CDN、可被 SW 缓存。
右侧 Preview 面板在用户选中时才发 `get_meta`（懒加载，避免列表阶段拉全量 meta）。

---

## 10. PRD §14 待确认问题的协议侧答案

| # | PRD 问题 | 协议侧结论 |
|---|---|---|
| 1 | Topic 自动发现的触发机制与更新频率 | 生成由 trigger 平面驱动。前端回读 View 的 `revision` 和 `stale` 标志，可选订阅 `container_changed` 提前刷新。 |
| 2 | 手动 Topic 与自动 Topic 冲突如何合并 | **用与文件系统同构的 overlay 解决**：自动结果 = Base Layer，`view_patch` 的 add/remove/pin = Upper Layer，`origin` 标为 `merged`。不需要新的冲突处理规则。 |
| 3 | AI 命中解释展示到什么程度 | 协议返回结构化 `explain{matcher, evidence, evidence_ref}`，展示程度是纯前端决策，可随时调整而不动协议。 |
| 4 | Story 的数据来源边界 | 由 **meta ns 白名单** 定义（`story.im` / `story.share` / `story.kb` …），每条 record 带 `source.app_id` 与 `visibility`。边界是配置项，不是硬编码。协议保证：`visibility` 低于当前主体权限的 record 在服务端就被过滤掉（PRD 12.4）。 |
| 5 | 设备视图暴露策略由谁配置 | 由**设备自己**通过 `fs_export` 声明导出哪些子树 + 需要何种 cap；Zone 侧只做聚合与鉴权，不能替设备决定。协议表达为 realm 注册 + referral。 |
| 6 | 管线权限最小粒度 | **目录级为主 + 文件级覆盖**，不做策略模板。`get_policy` 必须返回 `inherited_from` 使其可解释。 |
| 7 | public URL 是否支持多域名/版本化/临时链接 | 全部支持，且统一为 `access_urls[]` 的四种 `kind`：`public`（多条 = 多域名）、`pinned`（指向 ObjId，天然版本化不可变）、`signed`（cap token，带 `expires_at` 且可撤销）、`cyfs`（协议原生）。 |

---

## 11. PRD 未覆盖、但协议必须定义的细节

这一节是从协议视角反推出的产品缺口，建议回填进 PRD。

1. **离线/未拉取状态的 UI 表达。** `NEED_PULL` 是分布式 + 跨 Zone 场景的常态（尤其设备视图与
   跨 Zone 引用）。PRD 通篇假设文件"要么在要么不在"。需要定义第三态的图标、是否自动触发拉取、
   拉取进度如何展示。**这是 MVP 必须回答的问题。**

2. **超大目录。** PRD 未给出目录规模上限。协议已定义游标分页与稳定排序，但前端需要定义：
   虚拟滚动、排序切换时是否重新拉取（服务端排序意味着换 `order` 就是新游标）、
   "全选"在未加载完时的语义。

3. **缩略图的生命周期。** 谁生成、生成失败怎么显示、视频/PDF/文档是否有缩略图、
   加密或隐私目录是否生成缩略图（缩略图本身也是内容，会被 CDN 缓存——`ai.external: deny` 的目录
   是否允许生成缩略图？）。**这条有隐私影响，建议 PRD 明确。**

4. **上传中的可见性。** 见 §5.3。半成品是否进命名空间、多标签页之间是否互相可见、
   刷新页面后进度能否恢复。

5. **写冲突的用户表达。** `LEASE_CONFLICT` 意味着"别人正在写这个文件"。
   PRD 的协作章节只有一句"支持协作相关入口"。至少需要定义：显示谁在写、能否只读打开、能否抢占。

6. **设备离线 / 无权限的区分。** referral 的 `state` 三态，PRD 未提。

7. **搜索的权限与分页交互。** 服务端过滤后，`total` 与 `next_cursor` 的语义；
   语义召回降级时（`sources[].state = degraded`）是否提示用户。PRD 强调"掌控感"，
   建议提示。

8. **`public` 目录的语义边界。** 放进 `public` 是否等于立即公网可达？是否需要二次确认？
   移出 `public` 后已被 CDN 缓存的 `pinned` URL 如何处理（内容寻址意味着**无法真正撤回**）。
   **这是内容寻址系统的固有属性，产品必须显式告知用户。**

9. **Frozen 子树在 UI 上的表达。** 一个已发布的快照目录在 File Browser 里应该长什么样？
   是否显示为只读？是否显示"已发布 / 快照于某时间"？这是 NFSP 相对传统网盘的独特能力，
   PRD 完全没有涉及，但它恰恰是"掌控感"的重要来源。

10. **引用图与实体树的 UI 区分。** DFS 目录可以引用 View / Collection 后，界面必须通过角标、
    删除文案和路径区分 native 与 reference：删除 reference 只解除入口；递归复制、下载、授权默认不跟随；
    View / Collection 内文件继续显示真实 `canonical_path`。否则统一导航会反过来制造"文件被复制"的错觉。

---

## 12. 分期

### 12.1 前置修复（NFSP 落地前必须做）

- P0：修 `I6`，`NeedPull` 从 `named_store::get_dir_child` 一路透传（Ops_v3 已列为【现状】违反）。
- P0：不变式下沉到 fs_meta 的 dentry/inode 原语层（Ops_v3 §0.4【现状】）。
- P1：`objects/lookup` 批量化（`probe`），否则批量上传体验不可用。
- P1：`list` 从三段式有状态列举改为无状态游标。
- P1：将网络资源身份从 fs_meta 专用的 InodeRef 泛化为 LiveRef，并让 `list` 接受任意 ContainerRef。

### 12.2 NFSP v0 MVP 子集（对应 PRD 13.1）

`hello` / `bye` / `resolve` / `stat` / `list` / `batch` /
`probe` / `open_write` / `commit_file` / `mkdir` / `move` / `delete` /
`get_meta` / `search` / `open_view` / `create_collection` / `open_collection` /
`collection_patch` / `grant` / `repr`

`watch` 由 `watch.sse` 单独协商，MVP 不要求提供（§4.4、§5.6）。

不含：`get_tree`、`bind_ref`、`unlink`、`publish_dir`、`view_patch`、`set_meta`、`set_policy`、
`referral`（设备视图可先只读硬编码）、跨 Zone。

### 12.3 v0.5

- `referral` + 设备视图 realm
- `get_policy` + `triggers[]`（PRD 9.8）
- `view_patch`（PRD 13.2.1 手动 Topic）
- `bind_ref` + `unlink` + `reference-binding` feature（实体 DFS 目录引用 View / Collection / 文件）
- `publish_dir` + Frozen 子树的完整 UI 表达
- 文件级 `upload_session`

### 12.4 v1

- QUIC / kRPC 绑定，`watch` 走 server stream
- 跨 Zone 写
- FUSE daemon 切换为 NFSP 客户端（当前是 in-process 直连）
- `search.stream`

---

## 13. 待决策清单（汇总）

| # | 决策点 | 建议 |
|---|---|---|
| D1 | v0 是否定义 QUIC 绑定 | 否，只做 HTTP；消息结构保持传输无关 |
| D2 | symlink 跟随语义统一 | 默认跟随（40 层），`follow_symlink:false` 为显式变体 |
| D3 | 是否向网络客户端暴露事务 | 否（会全局串行化写入 + 失联客户端可阻塞 5 分钟） |
| D4 | 上传中的文件是否进命名空间 | 否，占位项由客户端本地渲染 |
| D5 | 是否增加文件级 upload session | 是，v0.5 |
| D6 | `search` 是否流式 | 可选 feature `search.stream`，v1 |
| D7 | 管线权限粒度 | 目录级 + 文件级覆盖 |
| D8 | "知道 ObjId 即可读"是否开 Zone 级开关 | 已定：不提供（§7.3） |
| D9 | 隐私目录是否生成缩略图 | 待定，倾向于跟随 `ai.process` 维度 |
| D10 | `list` 游标在并发变更下的语义 | 不重置，返回 `revision_changed` 由客户端决策 |
| D11 | watch 是否必需、断线后如何恢复 | 已定。按会话协商，OS FS 后端不开启。通知有损，重连或收到 `resync` 后按当前权限回读，无补发保证（§5.6）。 |
| D12 | 数据面鉴权的宽窄（裸 ObjId 请求的默认裁决档位） | 已定：L2，凭证是 `hint` 里的令牌；公开内容仍可裸取，保留 G2 的多源分发（§7.3.1） |
| D13 | DFS native entry 与 filedb virtual binding 被旁路写成同名时如何呈现 | 协议返回 `conflicts[]` + `NAMESPACE_CONFLICT`，不得静默覆盖或改绑；具体修复 UI 待产品定案 |

---

## 附录 A：与 WebDAV 的三个深入对比

### A.1 "移动一个 10GB 的目录"

- **WebDAV**：`MOVE` 在同一 collection 内通常是元数据操作，但跨 collection、跨存储后端时
  规范允许服务器复制字节。客户端无法预知代价，也无法取消。属性（dead property）是否跟随由实现决定。
- **NFSP**：实体 DFS 内 `move` 永远是 O(1) 的换 native Binding（Ops_v3 §3.5，
  fs_meta 内按 inode_id 升序锁行 + 双 revision CAS）。
  meta 锚定在 ObjId 上，不存在"属性跟不跟随"的问题。AI 分析结果一次都不需要重算。

### A.2 "把一个目录分享给外部"

- **WebDAV**：需要在服务端建账号或开匿名访问，ACL 粒度到 collection，撤销靠改 ACL。
  接收方每次访问都要回源鉴权。无法表达"只读一个快照"。
- **NFSP**：`publish_dir` 生成不可变 `DirObjId`，`grant` 签发限定该子树的 cap。
  已发布对象可直接复用；存在未发布变更时，需要先生成完整版本（见 §5.3 的 COPY 前提与 Ops_v3 §6.1）。
  接收方拿到的是一个**冻结的、可验证的、可从任意 CDN 加速的**子树；即使原目录后续被修改，
  分享出去的快照也不受影响——这是"分享一个版本"而不是"分享一个可变位置"，
  而后者正是网盘分享链接最常见的事故来源。
  代价：内容寻址意味着已分发的内容**无法真正撤回**（见 §11.8）。

### A.3 "一个 1000 张照片的相册首屏"

- **WebDAV**：`PROPFIND Depth:1` 返回 1000 个 `<D:response>` 的 XML（数百 KB～数 MB），
  无分页、无排序保证、无缩略图概念。缩略图需要 1000 次额外 GET，且无法去重。
- **NFSP**：一次 `batch`（stat + list limit=200）返回首屏，`want` 掩码控制负载；
  缩略图作为 ObjId 由浏览器并发拉取，同一张图在任何位置只下载一次，
  `immutable` 缓存头意味着第二次打开相册零网络请求。
  若该目录已 `publish_dir`，整个相册连元数据请求都不需要。

---

## 附录 B：设计来源

| 设计点 | 来源 |
|---|---|
| `batch` / 共享解析游标 | NFSv4.1 COMPOUND (RFC 5661) |
| session + seq exactly-once | NFSv4.1 session slot table |
| 属性 `want` 掩码 | NFSv4 attribute bitmap |
| `referral` / realm | NFSv4 `fs_locations` |
| 文件租约 + fencing seq | SMB3 lease / Ceph MDS caps |
| `lease_recall` / `container_changed` push | SMB3 lease break / AFS callback |
| `probe` 批量查缺 | Bazel RE `FindMissingBlobs` |
| `get_tree` | Bazel RE `GetTree` / git protocol v2 |
| Base/Upper overlay、`publish_dir` | git tree + index / Plan 9 union mount |
| View 的 overlay 式手工修正 | 同上，复用同一心智模型 |
| ETag = ObjId、immutable 缓存 | 内容寻址通用实践（IPFS / Nix / ostree） |
| cap token | Tahoe-LAFS read-cap / macaroon / UCAN |
| mtree path proof、容器 key proof | 本仓库 [基于mtree的chunkid.md](./Reviews/基于mtree的chunkid.md)、[对象大容器需求草案.md](./Reviews/对象大容器需求草案.md) |
| `ext[{id, critical}]` | X.509 critical extension / QUIC transport parameter |
