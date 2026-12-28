# Named Data HTTP Store 协议设计

## 0. 背景与目标

`NamedLocalStore`（`src/named_store/src/local_store.rs`）目前直接调用本地文件系统与 SQLite 数据库实现对象（Object）和数据块（Chunk）的存取。为了让 `NamedLocalStore` 内部的"读写后端"成为可替换组件，并以此为基础实现 `NamedRemoteStore`，需要先抽象出一套**与传输无关**、但**与 HTTP 语义对齐**的存储协议：`named-data-http-store`。

设计目标：
1. 为 `NamedLocalStore` 内部的文件读写行为提供可替换的抽象层（本地实现 = `loopback` HTTP；远程实现 = 真实 HTTP/HTTPS）。
2. 协议表达力覆盖 `local_store.rs` 中所有"对象 + Chunk 读写 + 状态查询"语义。
3. **简化 chunk 写入**：不引入断点续传，一次写入只有两种最终状态——`成功`（Completed）或 `失败`（Aborted/NotExist）。
4. 与已有的 `cyfs_ndn_client` URL/对象寻址习惯保持一致（`{base}/{obj_id}`，或将 `obj_id` 嵌入 host）。
5. 协议自身可被未来的 `NamedRemoteStore` 直接复用，避免出现"本地一套、远程一套"的双轨。

非目标：
- **不**设计任何对象级权限/签名校验机制（这一层由调用方在更高层添加，例如 CYFS Head/JWT）。
- **不**提供、也**永不**提供 ObjectId → 逻辑路径的反查接口或反向索引。store 层不理解命名空间；
  上层鉴权所需的路径上下文由客户端在请求中正向携带（NFSP 数据面的 `context` 参数，
  见 [NamedFileSystem_Protocol_v0.md](../NamedFileSystem_Protocol_v0.md) §7.3.1）。
  这是 NFSP 安全模型的结构性依赖：反查能力一旦存在，"一个 ObjId 被多条路径引用、
  各路径策略不同"时的鉴权语义即不可判定，且反查本身构成隐私泄露面。
- **不**设计断点续传、分片并发上传、CDN 协商等复杂上传策略。
- **不**保留 `local_store.rs` 中 `LocalLink`（`add_chunk_by_link_to_local_file`）相关的本机文件别名功能 —— 这是文件系统专属的优化手段，不进入网络协议层；本地实现仍可在 store 内部走 fast path。

---

## 1. 抽象接口（Rust trait）

协议的语义实体先用一个 trait 描述，HTTP 是它的一种绑定。后续 `NamedLocalStore` 改造为：内部持有一个 `dyn NamedDataStoreBackend`，本地后端走文件系统，远程后端走 HTTP。

```rust
#[async_trait::async_trait]
pub trait NamedDataStoreBackend: Send + Sync {
    // ---- Object ----
    async fn get_object(&self, obj_id: &ObjId) -> NdnResult<String>;
    async fn put_object(&self, obj_id: &ObjId, obj_str: &str) -> NdnResult<()>;

    // ---- Chunk ----
    async fn get_chunk_state(&self, chunk_id: &ChunkId) -> NdnResult<ChunkStateInfo>;

    /// 从 `offset` 起读取 chunk。返回的 reader 在 EOF 处自然结束。
    async fn open_chunk_reader(
        &self,
        chunk_id: &ChunkId,
        offset: u64,
    ) -> NdnResult<(ChunkReader, u64 /* total chunk size */)>;

    /// 一次性写入 chunk：调用方提供完整数据来源（reader），
    /// 后端要么把它整体落盘并标记 Completed，要么整体丢弃并视作 NotExist。
    /// 没有"半写状态"对外暴露。
    async fn open_chunk_writer(
        &self,
        chunk_id: &ChunkId,
        chunk_size: u64,
        source: ChunkReader,
    ) -> NdnResult<()>;
}

#[derive(Debug, Clone)]
pub struct ChunkStateInfo {
    pub state: ChunkStoreState, // NotExist | Completed
    pub chunk_size: u64,        // Completed 时有效；NotExist 为 0
}
```

注：原 `local_store.rs` 中 `Incompleted / progress` 字段在协议层被移除。`open_chunk_writer` 在协议视角下是原子的。本地实现内部仍可使用 `xxx.tmp` 临时文件 + `rename` 实现原子提交，但这是实现细节，不暴露给调用方。

---

## 2. URL 与资源命名

沿用 `cyfs_ndn_client` 的两种寻址模式：

| 模式 | 形态 | 示例 |
| --- | --- | --- |
| 路径模式 | `{base}/{obj_id}` | `https://store.example/ndn/sha256:abcd...` |
| Host 模式 | `{obj_id_base32}.{base_host}{path}` | `https://abcd...base32.store.example/ndn` |

`obj_id` 字符串遵循 `ObjId::to_string()` / `ObjId::to_base32()` 的现有约定，**Chunk** 同样以 `ObjId` 形式参与寻址（`chunk_id.to_obj_id()`），即 chunk 与普通 object 共用一个命名空间。

资源类型由 `obj_id.is_chunk()` 决定：
- 非 chunk → object 资源（小数据，文本或 JSON/JWT 字符串）
- chunk → **标准 chunk** 资源（单 blob 二进制流，大小上限 32MB）

大于 32MB 的"逻辑大 chunk"不通过 §3-§6 的二进制 PUT 直接写入；它必须由上层先产出 `ChunkList`，再通过 §10 的 GC/控制面把该逻辑 chunk 物化为 `SameAs(big_chunk -> chunk_list)`。原因不是上传策略，而是 GC 元数据语义不同：`SameAs` 需要把 big chunk 记为 `owned_bytes=0`，并让 `parse_obj_refs(big_chunk)` 返回 `[chunk_list_id]`。

如有"集合"操作（HEAD 状态查询、列表、删除等），统一使用同一个 URL，由 HTTP method / Header 区分语义，不在路径里加 `?op=...` 或 `/state` 之类的子路径。这与 RESTful 风格一致，也方便部署在 CDN/反代后。

---

## 3. HTTP 操作映射总表

| 抽象方法 | HTTP 方法 | 关键 Header / Body | 说明 |
| --- | --- | --- | --- |
| `get_object` | `GET {url}` | Resp: `Content-Type: application/cyfs-object`，body 为 `obj_str` | 仅用于非 chunk |
| `put_object` | `PUT {url}` | Req: `Content-Type: application/cyfs-object`，body 为 `obj_str`；`X-CYFS-Obj-Id: {obj_id}` | 幂等 |
| `get_chunk_state` | `HEAD {url}` | Resp: `X-CYFS-Chunk-State`, `Content-Length`（chunk 大小） | 不返回 body |
| `open_chunk_reader` | `GET {url}` | Req: `Range: bytes={offset}-`；Resp: `206`/`200`，`Content-Length` 为剩余字节 | 与 RFC7233 一致，流式传输 |
| `open_chunk_writer` | `PUT {url}` | Req: `Content-Type: application/octet-stream`，`Content-Length: {chunk_size}`，`X-CYFS-Chunk-Size: {chunk_size}` | 一次性，无续传 |
| 删除 chunk/object（可选，本地实现使用） | `DELETE {url}` | — | 不在最小集合中，但保留 |

资源类型由 `obj_id` 自身决定（`obj_id.is_chunk()`），**不需要额外 header**。服务端解析 URL 中的 `obj_id` 后即可判定是 chunk 还是 object，无歧义。

---

## 4. 详细方法定义

### 4.1 `get_object`

```
GET /{obj_id}
Accept: application/cyfs-object
```

**响应**

```
200 OK
Content-Type: application/cyfs-object
Content-Length: {N}
X-CYFS-Obj-Id: {obj_id}

<obj_str N bytes>
```

错误：
- `404 Not Found` → `NdnError::NotFound`
- `403 Forbidden` → `NdnError::PermissionDenied`

**body 形态**：对应 `local_store.get_object` 返回的 `String`，对 JWT 友好，因此这里不强求 JSON 解析，仅保证字节级一致。

### 4.2 `put_object`

```
PUT /{obj_id}
X-CYFS-Obj-Id: {obj_id}
Content-Type: application/cyfs-object
Content-Length: {N}

<obj_str N bytes>
```

**响应**

```
204 No Content
```

或 `200 OK` 携带空 body。`put_object` **必须**幂等：同一 `obj_id` 重复 PUT 完全相同的内容应返回成功。若 `obj_id` 与 body 内容不自洽（例如服务端能验证 hash 时），返回 `409 Conflict` → `NdnError::VerifyError`。

错误：
- `403 Forbidden` → 后端只读
- `409 Conflict` → 内容与 obj_id 校验失败

### 4.3 `get_chunk_state`

```
HEAD /{obj_id}
```

**响应（存在）**

```
200 OK
Content-Length: {chunk_size}
X-CYFS-Chunk-State: completed
X-CYFS-Chunk-Size: {chunk_size}
Accept-Ranges: bytes
```

**响应（不存在）**

```
404 Not Found
X-CYFS-Chunk-State: not_exist
```

不再暴露 `incompleted` / `progress` —— 协议视角只有 `completed` 与 `not_exist`。`X-CYFS-Chunk-State` 仅作为冗余/调试信息，权威依据是 HTTP status code + `Content-Length`。

### 4.4 `open_chunk_reader`

```
GET /{obj_id}
Range: bytes={offset}-
```

**响应（offset = 0）**

```
200 OK
Content-Type: application/octet-stream
Content-Length: {chunk_size}
X-CYFS-Chunk-Size: {chunk_size}
Accept-Ranges: bytes

<bytes ...>
```

**响应（offset > 0）**

```
206 Partial Content
Content-Type: application/octet-stream
Content-Range: bytes {offset}-{chunk_size-1}/{chunk_size}
Content-Length: {chunk_size - offset}
X-CYFS-Chunk-Size: {chunk_size}

<bytes ...>
```

错误：
- `404 Not Found` → chunk 不存在
- `416 Range Not Satisfiable` → `offset > chunk_size`，对应 `NdnError::OffsetTooLarge`
- 服务端如需做完整性校验失败上报：在传输尾部用 `Trailer: X-CYFS-Verify` + `X-CYFS-Verify: failed` 表达；客户端遇到该 trailer 应丢弃数据并返回 `NdnError::VerifyError`。

注意：客户端拿到 `(reader, total_size)` 与 trait 签名一致 —— `total_size` 即 `X-CYFS-Chunk-Size`（不是 `Content-Length`，因为带 offset 时 `Content-Length` 是剩余长度）。

**流式传输**：服务端 **必须** 以流式方式发送 chunk body（边读边发），不得将整个 chunk 缓冲到内存后再发送。客户端同样应以流式方式消费响应 body。这对大 chunk（最大 32MB）的内存占用至关重要。

### 4.5 `open_chunk_writer`（一次性写入，无续传）

```
PUT /{obj_id}
X-CYFS-Chunk-Size: {chunk_size}
Content-Type: application/octet-stream
Content-Length: {chunk_size}
Expect: 100-continue   ; 可选，但推荐

<bytes chunk_size 字节>
```

**关键语义（务必遵守）**

1. **不接受 `Range` / `Content-Range` 头**。任何带 `Range` 的 PUT 都返回 `400 Bad Request`，避免与"无续传"语义冲突。
2. **不接受 chunked transfer**。`Content-Length` 必须出现，并必须等于 `X-CYFS-Chunk-Size`。否则 `411 Length Required` 或 `400`。这样服务端在写入前就能拒绝大小不符的请求，避免半写。
3. 服务端在收到完整 body 之前，**对外**始终视该 chunk 为 `not_exist`。`get_chunk_state` 在写入过程中必须返回 404，不暴露任何中间态。
4. 服务端 **必须** 做端到端校验：根据 `chunk_id` 的 hash 类型重算 hash 并与 `obj_id` 对比。校验失败的处理：
   - 不创建/不替换最终对象。
   - 返回 `409 Conflict`，body 可携带 `{"error":"verify_failed", ...}`，对应 `NdnError::VerifyError`。
5. **原子可见性**：成功写入的最后一步必须是原子操作（本地实现：`rename(tmp, final)`；对象存储后端：multipart commit 或 server-side copy）。在该步骤完成之前，并发的 `open_chunk_reader`/`get_chunk_state` 必须看到 `not_exist`；之后必须看到 `completed`。
6. **失败即清理**：传输中断、客户端断开、校验失败、磁盘错误等任何分支，服务端都必须保证 chunk 最终状态为 `not_exist`（清理临时文件、不更新元数据）。
7. **`Expect: 100-continue` 推荐**：客户端先发头，服务端检查 `chunk_id` 是否已存在或 `chunk_size` 是否合法，再用 `100 Continue` 放行 body。已存在的 chunk 服务端可直接回 `200 OK` + `X-CYFS-Chunk-Already: 1` 跳过 body（`PUT` 幂等）。
8. **标准 chunk 大小上限为 32MB**。超过上限时返回 `413 Payload Too Large`；调用方应改走 `ChunkList + SameAs`，见 §10.6。

**响应**

```
201 Created
X-CYFS-Chunk-Size: {chunk_size}
X-CYFS-Obj-Id: {obj_id}
```

或当 chunk 已存在时：

```
200 OK
X-CYFS-Chunk-Already: 1
X-CYFS-Chunk-Size: {chunk_size}
```

错误码映射：

| HTTP | 含义 | NdnError |
| --- | --- | --- |
| 400 | 请求中带 Range / 缺少 X-CYFS-Chunk-Size | `InvalidParam` |
| 403 | store 只读 | `PermissionDenied` |
| 409 | hash 校验失败 | `VerifyError` |
| 411 | 缺 Content-Length | `InvalidParam` |
| 413 | chunk 超过服务器限制 | `LimitExceeded` |
| 5xx | 服务端 IO/网络 | `IoError` |

> 注：`local_store.rs` 中 `open_chunk_writer` 旧签名返回 `(ChunkWriter, progress)` 暴露了"半写"概念。新协议有意把它收回到调用方内部，调用方需要把"准备一个 reader 一次写完"作为唯一模式。如果调用方手里只有一个增量 writer（例如边接收边写盘），可以在客户端用 pipe（`tokio::io::duplex`）把 writer 端转成 reader 端再调用 `open_chunk_writer`。

### 4.6 删除（可选 / 内部用）

```
DELETE /{obj_id}
```

`200 OK` 或 `204 No Content`，幂等；不存在也返回 `204`。`NamedLocalStore::remove_chunk` / `remove_object` 走这个接口。

---

## 5. 错误响应通用格式

所有 4xx/5xx 在条件允许时返回 JSON：

```json
{
  "error": "verify_failed",
  "message": "chunk hash mismatch",
  "obj_id": "sha256:abcd..."
}
```

`error` 字段为枚举字符串（见各方法），客户端按字段映射 `NdnError`。无 body 时退化为根据 status code 映射。

---

## 6. 并发与一致性约定

1. `put_object`、`open_chunk_writer` 均为幂等。客户端重试是允许的。
2. 同一 chunk 的两个并发 `open_chunk_writer`：服务端必须串行化最终提交，并保证最后一个成功的写入版本与 `chunk_id` 自洽（因为有 hash 校验，所有合法版本字节相同）。
3. 写入未完成期间禁止任何外部可见的"半态"（见 4.5#3 / #5）。
4. `open_chunk_reader` 在 chunk 进入 `completed` 后才可成功；`completed` 后字节流不可变。

---

## 7. `NamedLocalStore` 改造说明（实现路线，不改协议）

1. 抽出 `NamedDataStoreBackend` trait（见 §1）。
2. 新建 `LocalFsBackend`：把现有 `local_store.rs` 中所有直接 `tokio::fs::*` / `OpenOptions::*` 的代码搬进来，作为 trait 的本地实现。`open_chunk_writer` 的实现仍然走 `tmp + rename`，但**对外暴露 reader-入参 接口**而非 writer-返回 接口；旧 `open_chunk_writer(chunk_id, size, offset)` 在 store 内部仍可保留为 private helper，不再出现在 trait 上。
3. 新建 `HttpBackend`：实现同一个 trait，按 §3-§5 发起 HTTP 请求。`NamedRemoteStore` 即是 `NamedLocalStore { backend: HttpBackend, db: 远端无 }`，或者干脆直接用 `HttpBackend`。
4. `NamedLocalStore` 的现有 public API 保持兼容；`Incompleted` 状态在元数据 DB 中变成实现细节（写入过程中临时存在，对外查询时一律折叠为 `NotExist`）。
5. `LocalLink`/`add_chunk_by_link_to_local_file` 不进入 trait，仅 `LocalFsBackend` 自带的扩展方法，由 `NamedLocalStore` 在调用方判断后端类型后调用。

---

## 8. 与现有 `cyfs_ndn_client` 的关系

- `cyfs_ndn_client` 当前是面向"语义对象/文件/chunk-list"的高层客户端，会一次性 pull 一个 FileObject 及其所有 chunk。
- 本协议是面向**单个对象/单个 chunk**的低层 store 协议，是 `cyfs_ndn_client` 的一种可能后端。
- 二者并不冲突：未来 `cyfs_ndn_client` 在 pull 完成后调用 `NamedStoreMgr.put_object / put_chunk_by_reader`，后者在 `HttpBackend` 模式下，就会把数据按本协议 PUT 到一个远程 `named-data-http-store` 服务上 —— 这就直接构成了 `NamedRemoteStore`。

---

## 9. 待定 / 可扩展

- **批量 HEAD**（一次查询多个 chunk 状态）：可加 `POST /_state` + JSON 数组。本期不做。
- **签名 / 鉴权**：留空。生产部署应在前面套 reverse proxy 或在 Header 加 `Authorization`。
- **压缩**：协议层不强制；如果客户端/服务端协商 `Content-Encoding`，必须在校验 hash **之前**做解码。

---

## 10. GC / Cascade 控制面协议（`/_gc/` 端点）

数据面（§3-§6）只覆盖 object/标准 chunk 的 CRUD。凡是会影响 `named_store_gc.md` 中 reachability、anchor、`children_expanded`、`owned_bytes`、`SameAs` 等 GC 本地事实的操作，统一归入 `/_gc/` 控制面。

把这些端点集中在一起有两个目的：

1. 在大型部署里，GC 常常整体关闭；此时只需要关闭 `/_gc/` 前缀，数据面仍可独立提供 CRUD。
2. 在声称"支持 `named_store_gc.md` P0"的部署里，必须成组实现这些端点，避免出现"pin 有了，但 `fs_anchor_state` / `SameAs` / inode 级 release 缺失"的半套协议。

所有 GC 端点的请求和响应 body 均为 `application/json`。

### 10.1 部署模式与边界

GC 控制面是一个**可选能力集**，不是数据面的强依赖。部署可分成两档：

| 模式 | 是否暴露 `/_gc/*` | 适用场景 | 能力边界 |
|---|---|---|---|
| **Data-only** | 否，或统一返回 `404/501` | 大型系统关闭 GC，只把 store 当对象/chunk 缓存或只读副本 | **不**承诺支持 `named_store_gc.md` / `ndm_gc.md` 的 pin、fs_anchor、reachability 语义 |
| **GC-enabled P0** | 是 | 需要 `named_store_gc.md` P0 能力的部署 | 必须实现 §10.3 中标记为 `P0 必选` 的全部端点 |

推荐当 GC 被关闭时返回统一错误：

```json
{
  "error": "gc_disabled",
  "message": "gc control-plane is disabled on this deployment"
}
```

### 10.2 URL 命名空间

```
{base}/_gc/{operation}
```

例如 `https://store.example/ndn/_gc/edge`。

### 10.3 GC 操作映射总表

| 类别 | 操作 | HTTP 方法 | URL | 请求 Body | 响应 | P0 |
|---|---|---|---|---|---|---|
| Reachability | `apply_edge` | `POST` | `/_gc/edge` | `EdgeMsg` JSON | `204 No Content` | 必选 |
| Anchor | `pin` | `POST` | `/_gc/pin` | `PinRequest` JSON | `204 No Content` | 必选 |
| Anchor | `unpin` | `POST` | `/_gc/unpin` | `{"obj_id":"...","owner":"..."}` | `204 No Content` | 必选 |
| Anchor | `unpin_owner` | `POST` | `/_gc/unpin_owner` | `{"owner":"..."}` | `{"count": N}` | 必选 |
| FS anchor | `fs_acquire` | `POST` | `/_gc/fs_acquire` | `{"obj_id":"...","inode_id":N,"field_tag":N}` | `204 No Content` | 必选 |
| FS anchor | `fs_release` | `POST` | `/_gc/fs_release` | `{"obj_id":"...","inode_id":N,"field_tag":N}` | `204 No Content` | 必选 |
| FS anchor | `fs_release_inode` | `POST` | `/_gc/fs_release_inode` | `{"inode_id":N}` | `{"count": N}` | 必选 |
| GC-significant materialization | `same_as` | `POST` | `/_gc/same_as` | `{"big_chunk_id":"...","chunk_list_id":"..."}` | `204 No Content` | 必选 |
| Observation | `outbox_count` | `GET` | `/_gc/outbox_count` | 无 | `{"count": N}` | 必选 |
| Observation | `expand_state` | `GET` | `/_gc/expand_state/{obj_id}` | 无 | `ExpandDebug` JSON | 必选 |
| Observation | `anchor_state` | `GET` | `/_gc/anchor_state/{obj_id}?owner=...` | 无 | `{"state":"..."}` | 必选 |
| Observation | `fs_anchor_state` | `GET` | `/_gc/fs_anchor_state/{obj_id}?inode_id=N&field_tag=N` | 无 | `{"state":"..."}` | 必选 |
| Admin | `forced_gc` | `POST` | `/_gc/forced_gc` | `{"target_bytes": N}` | `{"freed_bytes": N}` | 可选 |

说明：

- `forced_gc` 属于运维/管理接口，不是 reachability 正确性的前提；大型系统可不暴露。
- `await_cascade_idle()` 的远程等价形式在 P0 不单独定义阻塞端点；客户端通过轮询 `GET /_gc/outbox_count` 直到 `count == 0` 即可实现。
- `same_as` 被放在 GC 控制面，不是因为它是"GC 算法"，而是因为它写入的是 **GC 依赖的 store 元数据语义**：`owned_bytes=0`、`logical_size=big_chunk_size`、以及 `big_chunk -> chunk_list` 的引用边。

### 10.4 `apply_edge` — 跨 bucket 边消息投递

```
POST /_gc/edge
Content-Type: application/json

{
  "op": "add",              // "add" | "remove"
  "referee": "sha256:...",  // 被引用的 child obj_id
  "referrer": "cydir:...",  // 发起引用的 parent obj_id
  "target_epoch": 1         // 声明 bucket 的 epoch
}
```

**响应**：`204 No Content`。

这是 outbox sender 的投递目标。bucket A 的 outbox sender 把本地 `edge_outbox` 中到期的条目通过此端点发到 bucket B（referee 的 home bucket）。服务端收到后执行 `apply_edge` 事务（见 `named_store_gc.md` §5.4）：

1. `upsert_shadow_if_absent(referee)`;
2. 插入/删除 `incoming_refs`;
3. `recompute_eviction_class` + `reconcile_expand_state`。

**幂等**：重复投递同一条边消息是安全的。

`target_epoch` 在 P0 只作为透传/审计字段保存；P0 不承诺跨 epoch 乱序过滤。迁移边界仍以 `named_store_gc.md` §5.8 为准。

### 10.5 `pin` / `unpin` / `unpin_owner`

**`POST /_gc/pin`**

```json
{
  "obj_id": "sha256:...",
  "owner": "my-app",
  "scope": "recursive",
  "ttl_secs": 3600
}
```

`scope` 取值：`recursive` | `skeleton` | `lease`。

**响应**：`204 No Content`。

服务端根据 `obj_id` 路由到对应 bucket 并调用 `pin(obj_id, owner, scope, ttl)`。

**`POST /_gc/unpin`**

```json
{
  "obj_id": "sha256:...",
  "owner": "my-app"
}
```

**响应**：`204 No Content`。

**`POST /_gc/unpin_owner`**

```json
{
  "owner": "my-app"
}
```

**响应**

```json
{"count": 5}
```

服务端遍历所有 bucket，删除该 owner 的全部 pin。返回被删除的总数。

### 10.6 `same_as` — 物化大 chunk 的 GC 语义

```
POST /_gc/same_as
Content-Type: application/json

{
  "big_chunk_id": "sha256:...",
  "chunk_list_id": "chunklist:..."
}
```

**响应**：`204 No Content`。

这对应 `NamedLocalStore::add_chunk_by_same_as(big_chunk_id, chunk_list_id)`。虽然"何时把大 chunk 转成 `ChunkList + SameAs`"可以由上层决定，但**一旦做出这个决策，最终必须由 store 自己写入对应元数据**，否则远端 GC 看不到正确的本地事实。

服务端行为：

1. 校验 `chunk_list_id` 已存在；
2. 校验 sub-chunks 完整；
3. 流式 hash 校验拼接内容的 ChunkId 等于 `big_chunk_id`；
4. 写入一行 `state='present'`、`logical_size=big_chunk_size`、`owned_bytes=0`、`ChunkStoreState::SameAs(chunk_list_id)`；
5. 令 `parse_obj_refs(big_chunk)` 在后续 GC 解析中返回 `[chunk_list_id]`。

错误：

- `404 Not Found`：`chunk_list_id` 或其 sub-chunks 不存在；
- `409 Conflict`：拼接 hash 与 `big_chunk_id` 不一致；
- `413 Payload Too Large`：如果调用方错误地试图用 §4.5 的二进制 PUT 写入同一个大 chunk，应被拒绝并改走此端点。

### 10.7 `fs_acquire` / `fs_release` / `fs_release_inode`

**`POST /_gc/fs_acquire`**

```json
{
  "obj_id": "sha256:...",
  "inode_id": 12345,
  "field_tag": 0
}
```

**`POST /_gc/fs_release`**

```json
{
  "obj_id": "sha256:...",
  "inode_id": 12345,
  "field_tag": 0
}
```

**响应**：均为 `204 No Content`。

**`POST /_gc/fs_release_inode`**

```json
{
  "inode_id": 12345
}
```

**响应**

```json
{"count": 3}
```

返回该 inode 下被释放的 anchor 总数。这对应 `named_store_gc.md` / `ndm_gc.md` 中 inode 销毁或 orphan 清理的标准入口。

> 重要边界：HTTP 控制面只表达 `named_store` 侧的 anchor 变化；它**不**自动提供 `fs_meta` 与 `named_store` 的跨进程同事务能力。上层要按 `ndm_gc.md` §6 的顺序使用它：先 `fs_acquire` 新对象，再提交字段改动，最后 `fs_release` 旧对象。

### 10.8 观测端点

**`GET /_gc/outbox_count`**

返回所有 bucket 的 outbox 条目总数。

```json
{"count": 42}
```

客户端对远端 `await_cascade_idle()` 的 P0 实现就是轮询这个接口直到 `count == 0`。

**`GET /_gc/expand_state/{obj_id}`**

返回对象在 GC 模型中的完整状态（调试用）。

```json
{
  "obj_id": "sha256:...",
  "state": "present",
  "eviction_class": 2,
  "children_expanded": true,
  "fs_anchor_count": 1,
  "incoming_refs_count": 0,
  "has_recursive_pin": true,
  "has_skeleton_pin": false,
  "has_lease_pin": false,
  "owned_bytes": 1024,
  "logical_size": 1024,
  "last_access_time": 1712700000
}
```

**`GET /_gc/anchor_state/{obj_id}?owner=my-app`**

返回特定 `(obj_id, owner)` 对的 `cascade_state`：

```json
{"state": "Materializing"}
```

**`GET /_gc/fs_anchor_state/{obj_id}?inode_id=12345&field_tag=0`**

返回特定 `(obj_id, inode_id, field_tag)` 对的 `cascade_state`：

```json
{"state": "Pending"}
```

这两个接口都只回答 P0 的 root 级状态：`Pending` / `Materializing`。

### 10.9 `forced_gc`（可选管理端点）

```
POST /_gc/forced_gc
Content-Type: application/json

{
  "target_bytes": 104857600
}
```

**响应**

```json
{"freed_bytes": 104857600}
```

语义等价于本地 `forced_gc_until(target_bytes)`。若 class 0 清空后仍然不够，应返回容量不足错误而不是继续动 class 1 / class 2。

这是运维接口，不要求所有 GC-enabled 部署暴露；大型系统可以关闭它。

### 10.10 错误格式

GC 端点复用 §5 的通用错误格式：

```json
{
  "error": "not_found",
  "message": "no store for referee sha256:..."
}
```

错误码与数据面一致（`not_found`, `invalid_param`, `invalid_data`, `permission_denied` 等）。额外约定两个 GC 控制面的错误码：

- `gc_disabled`：部署未启用 GC 控制面；
- `out_of_space`：`forced_gc` 清空 class 0 后仍无法满足目标字节数。
- `not_ready`：还有新增的引用没有送达，或上层暂停了回收，`forced_gc` 推迟执行，稍后重试。

### 10.11 客户端实现

- **`HttpGcClient`**（`http_gc_client.rs`）：封装所有 `/_gc/` 端点的 reqwest 客户端。
- **同机多 bucket 的投递**（`gc_host.rs`）：不经过 HTTP。`NamedDataMgr` 按父对象当前的状态更新入边，不看消息的先后（见 `named_store_gc.md` §5.8.1）。
- **跨节点的投递**还没有实现。`/_gc/edge` 按消息内容直接应用，迟到的消息会覆盖更新的状态；启用跨节点投递之前要先补上版本过滤（见 `named_store_multi_node.md` §6.2）。
- `await_cascade_idle()` 的远端 helper 直接循环调用 `HttpGcClient::outbox_count()` 直到为 0。
