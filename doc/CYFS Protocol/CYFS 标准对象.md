# CYFS 标准对象

本文档描述当前 `cyfs-ndn` 仓库已经实现的 **CYFS 标准对象**、`ObjId`/`ChunkId` 表示、对象 ID 计算规则，以及各对象的 JSON 形态。



## 1. 术语与约定

- **NamedObject**：可序列化为 JSON 或 JWT claims 的结构化对象，其标识为 `ObjId`。
- **NamedData / Chunk**：二进制数据块，其标识为 `ChunkId`，也是 `ObjId` 的一种。
- **ObjType**：`ObjId` 的类型前缀，例如 `cyfile`、`cydir`、`clist`。
- **Canonical JSON**：当前实现使用 `serde_jcs::to_string`，也就是 RFC 8785 JSON Canonicalization Scheme（JCS）风格的稳定 JSON 编码。

## 2. 当前实现的 ObjType

当前启用的 ObjType 常量定义在 `src/ndn-lib/src/lib.rs`：

| ObjType | Rust 类型/用途 | 状态 |
| --- | --- | --- |
| `cyfile` | `FileObject` | 已实现 |
| `cydir` | `DirObject` | 已实现 |
| `cypath` | `PathObject` | 已实现 |
| `cyinc` | `InclusionProof` | 已实现 |
| `cyact` | `ActionObject` | 已实现 |
| `cyrel` | `RelationObject` | 已实现 |
| `cymsg` | `MsgObject` | 已实现 |
| `cyrece` | `ReceiptObj` | 已实现 |
| `cyfeed` | `FeedObject` | 已实现，v1 冻结（§18） |
| `cyprod` | `ProductObject` | 已实现（§20） |
| `cyorder` | `OrderObject` | 已实现（§21） |
| `cyevent` | `EventObject` | 已实现（§22） |
| `cymail` | `MailObject` | 已实现（§23） |
| `cyfoot` | `FootprintObject` | 已实现（§27） |
| `pkg` | `PackageMeta` | 已实现，位于 `package-lib` |
| `cymap` | `SimpleObjectMap` | 已实现，主要作为容器组件使用 |
| `cylist` | simple object list | 仅保留类型常量，当前没有独立结构实现 |
| `clist` | `ChunkList` | 已实现，简单 ChunkId 数组 |
| `cypack` | object set | 仅保留类型常量，当前没有独立结构实现 |

历史草案中出现过 `cymap-mtp`、`cytrie`、`cytrie-s`、`cylist-mtree`、`cl`、`clist-fix`、`cl-sf` 等类型名。当前仓库没有启用这些 ObjType 常量，也没有对应稳定实现，本文不把它们列为已实现标准对象。

## 3. ObjId 表示与解析

`ObjId` 的结构为：

```rust
pub struct ObjId {
    pub obj_type: String,
    pub obj_hash: Vec<u8>,
}
```

当前实现支持两种文本表示。

### 3.1 Hex 形式

```text
{obj_type}:{hex(obj_hash)}
```

示例：

```text
sha256:0203040506
cyfile:7d28f1f3c4f9405ea9812bd6db6d7d25986c8c678fc12f1de4cd6222852700ed
```

规范：

- JSON 中表达 `ObjId`、`ChunkId` 字段时必须使用字符串。
- 字符串形态应优先使用 hex 形式，便于人工检查与日志排查。
- `ObjId::to_string()` 当前返回 hex 形式。

### 3.2 Base32 形式

Base32 形式把字节串：

```text
obj_type UTF-8 bytes || ":" || obj_hash bytes
```

按 RFC 4648 base32 lower/no-padding 编码。

示例：

```text
sha256:0203040506  <->  onugcmrvgy5aeayeauda
```

规范与实现注意：

- `ObjId::to_base32()` 使用 RFC 4648 小写字母表，不带 padding。
- `ObjId::new()` 在没有 `:` 的情况下按 base32 解析。
- 当前实现的 base32 解码使用 lower/no-padding 字母表；协议实现应输出小写 base32。接收方如果要支持 hostname 场景，建议在调用解析前自行转小写。
- `Display` 实现输出 base32；而 `ObjId::to_string()` 这个固有方法输出 hex 形式。协议文本和 JSON 字段应明确使用 hex 字符串。

### 3.3 字节表示

`ObjId::to_bytes()` 与 `ObjId::from_bytes()` 使用同一字节格式：

```text
obj_type UTF-8 bytes || ":" || obj_hash bytes
```

`ChunkId` 的字节格式与 `ObjId` 相同，只是 `obj_type` 必须是已知 chunk type。

## 4. ObjId JSON 编码

`ObjId` 和 `ChunkId` 的 serde 实现已经固定为字符串：

```json
{
  "target": "cyfile:1234567890abcdef",
  "chunk": "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5"
}
```

结构体形态不再被当前 `ObjId` 反序列化接受：

```json
{
  "obj_type": "cyfile",
  "obj_hash": [1, 2, 3, 4]
}
```

规范：

- 标准对象字段中的 ObjId/ChunkId 必须是字符串。
- 使用结构体形态会导致当前实现反序列化失败，或者在其他 JSON 场景中产生不同的 canonical JSON 与 ObjId。

## 5. NamedObject 的 ObjId 计算

### 5.1 JSON 对象

`NamedObject::gen_obj_id()` 的默认规则是：

1. 将对象序列化为 `serde_json::Value`。
2. 用 `serde_jcs::to_string` 生成 canonical JSON 字符串 `S`。
3. 计算 `sha256(S.as_bytes())` 得到 32 字节 `obj_hash`。
4. 构造 `ObjId { obj_type, obj_hash }`。
5. 对外文本通常表示为 `{obj_type}:{hex(obj_hash)}`。

实现函数：

- `build_named_object_by_json(obj_type, json_value)`
- `try_build_named_object_by_json(obj_type, json_value)`：返回 `NdnResult<(ObjId, String)>`，用于需要处理错误的调用方。
- `build_obj_id(obj_type, obj_json_str)`
- `verify_named_object(obj_id, json_value)`
- `verify_named_object_from_str(obj_id, obj_str)`

注意：

- 对象字段缺失、字段值为 `null`、字段值为默认值但被序列化出来，都会产生不同的 ObjId。
- 当前很多结构通过 `skip_serializing_if` 省略空值或默认值；协议实现必须按实际 serde 形态对齐。
- JCS 序列化失败必须拒绝对象，不能退化为 `"{}"` 或生成空对象的 ObjId。`try_build_named_object_by_json` 返回 `NdnError::InvalidData`；保留旧签名的 `build_named_object_by_json` 在失败时 panic，仅适用于已知可 canonicalize 的输入。
- `verify_named_object` 在 JCS 序列化失败时返回 `false`；返回 `NdnResult` 的 JSON/JWT 构建、加载校验接口传播错误。

### 5.2 JWT 对象

对象数据可以用 JWT 传输。ObjId 计算基于 JWT claims，而不是 JWT header 或 signature：

1. `decode_jwt_claim_without_verify(jwt_str)` 得到 claims JSON。
2. 按 5.1 的 JSON 规则计算 ObjId。

实现函数：

- `build_named_object_by_jwt(obj_type, jwt_str)`
- `verify_named_object_from_jwt(obj_id, jwt_str)`
- `load_named_object_from_obj_str(obj_str)`

规范：

- 接收方验证 ObjId 前必须先取得 JWT claims。
- ObjId 验证不等价于签名验证。签名验证属于上层信任、授权或投递协议。

## 6. ChunkId

`ChunkId` 是 `ObjId` 的一种。其 `obj_type` 是 chunk type，`obj_hash` 是 hash 结果，mix 类型在 hash 结果前编码数据长度。

当前 `ChunkType::is_chunk_type()` 接受：

| Chunk type | 基础算法 | 长度前缀 | Hash 状态 |
| --- | --- | --- | --- |
| `sha256` | SHA-256 | 否 | 已实现 |
| `mix256` | SHA-256 | 是 | 已实现 |
| `sha512` | SHA-512 | 否 | 已实现 |
| `mix512` | SHA-512 | 是 | 已实现 |
| `blake2s256` | BLAKE2s-256 | 否 | 已实现 |
| `mixblake2s256` | BLAKE2s-256 | 是 | 已实现 |
| `keccak256` | Keccak-256 | 否 | 已实现 |
| `mixkeccak256` | Keccak-256 | 是 | 已实现 |
| `qcid` | SHA-256（全文或三片采样） | 是 | 已实现 |

### 6.1 mix 长度编码

对 `mix*` 和 `qcid` 类型：

```text
obj_hash = unsigned_varint(u64(data_length)) || raw_hash_bytes
```

其中：

- `unsigned_varint` 使用 `unsigned-varint` crate 的 u64 编码，即无符号 LEB128 风格编码。
- `data_length` 是 chunk 原始字节长度。
- `raw_hash_bytes` 是基础算法对 chunk 原始字节计算出的完整摘要。

`ChunkId::get_length()` 只对 mix 类型返回长度；非 mix 类型返回 `None`。

### 6.2 QCID 计算

设文件长度为 `L`，固定片长 `P = 4096`：

- `L < 3P`：`raw_hash_bytes = SHA256(file[0..L])`。
- `L >= 3P`：`raw_hash_bytes = SHA256(head || center || tail)`，其中：
  - `head = file[0..P]`
  - `center_start = floor((L-P)/2)`
  - `center = file[center_start..center_start+P]`
  - `tail = file[L-P..L]`

最终按 mix 长度编码生成：

```text
QCID.obj_hash = unsigned_varint(L) || raw_hash_bytes
```

所有大小的文件都可以计算 QCID。恰好 `L = 3P` 时，三片按顺序完整覆盖文件，结果等价于全文 SHA-256。

QCID 对大文件只采样部分内容，因此只能用于快速候选匹配或修改检测，不能代替完整内容 Hash 做严格完整性证明。

### 6.3 ChunkId JSON 示例

```json
{
  "chunk": "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5"
}
```

## 7. ChunkList（ObjType: `clist`）

实现：`src/ndn-lib/src/chunk/chunk_list.rs`

当前 `ChunkList` 是简单 ChunkId 数组：

```rust
pub struct ChunkList {
    pub total_size: u64,
    pub body: Vec<ChunkId>,
}
```

对象数据本体是 JSON 数组，而不是带 `body` 字段的 JSON 对象：

```json
[
  "mix256:...",
  "mix256:..."
]
```

### 7.1 构造约束

`ChunkList::from_chunk_list()` 和 `append_chunk()` 要求每个 `ChunkId` 都能通过 `get_length()` 取得长度。因此当前 `clist` 的成员实际必须是 mix 类型 chunk id。普通 `sha256` chunk id 无法用于自动计算 `total_size`。

### 7.2 ObjId 计算

`ChunkList::gen_obj_id()` 的算法不同于普通 JSON NamedObject：

```text
S        = JCS canonical JSON of Vec<ChunkId>
H        = sha256(S)
obj_hash = unsigned_varint(u64(total_size)) || H
ObjId    = clist:hex(obj_hash)
```

其中 `total_size` 是所有 chunk 长度之和。

因此：

- `clist` 的 `obj_hash` 不是单纯 hash，而是长度前缀加 hash。
- 客户端可以仅凭 `clist` ObjId 解码出文件总大小。

## 8. SimpleObjectMap（ObjType: `cymap`）

实现：`src/ndn-lib/src/simple_object_map.rs`

`SimpleObjectMap` 是小规模 `key -> object` 容器，通常嵌入 `DirObject`。结构为：

```rust
pub struct SimpleObjectMap {
    pub body: HashMap<String, SimpleMapItem>,
}
```

`SimpleMapItem` 有三种 JSON 形态：

1. ObjId 字符串：

```json
"cyfile:7d28f1f3c4f9405ea9812bd6db6d7d25986c8c678fc12f1de4cd6222852700ed"
```

2. 内嵌 JSON 对象：

```json
{
  "obj_type": "cyfile",
  "body": {
    "name": "readme.txt",
    "create_time": 1700000000,
    "last_update_time": 1700000000,
    "size": 12,
    "content": "mix256:..."
  }
}
```

3. 内嵌 JWT：

```json
{
  "obj_type": "cyfile",
  "jwt": "<jwt-string>"
}
```

### 8.1 ObjId 归一化规则

`SimpleObjectMap::gen_obj_id_with_real_obj(result_obj_type, real_obj)` 计算上层对象 ObjId 时，会先把 `body` 归一化为 `key -> ObjId hex 字符串`：

- 如果 item 已经是 ObjId 字符串，直接使用该 ObjId。
- 如果 item 是 `{ "obj_type": "...", "body": ... }`，按 JSON NamedObject 规则计算子对象 ObjId。
- 如果 item 是 `{ "obj_type": "...", "jwt": ... }`，按 JWT claims 规则计算子对象 ObjId。

归一化后的 `body` 形态类似：

```json
{
  "body": {
    "readme.txt": "cyfile:7d28f1f3c4f9405ea9812bd6db6d7d25986c8c678fc12f1de4cd6222852700ed"
  }
}
```

规范：

- 内嵌 `body`/`jwt` 是传输优化，用于减少额外抓取；它们不得直接参与上层对象 hash。
- 上层对象 hash 只绑定归一化后的子对象 ObjId 字符串。

## 9. BaseContentObject

实现：`src/ndn-lib/src/base_content.rs`

`BaseContentObject` 是内容对象的通用元信息基类，本身不是独立 NamedObject。当前字段如下：

```rust
pub struct BaseContentObject {
    pub did: Option<DID>,
    pub name: String,
    pub author: String,
    pub owner: DID,
    pub create_time: u64,
    pub last_update_time: u64,
    pub copyright: Option<String>,
    pub tags: Vec<String>,
    pub categories: Vec<String>,
    pub base_on: Option<ObjId>,
    pub directory: HashMap<String, Curator>,
    pub references: HashMap<String, Reference>,
    pub exp: u64,
}
```

序列化行为：

- `did`、`copyright`、`base_on` 为 `None` 时省略。
- `name`、`author` 为空字符串时省略。
- `owner` 为无效 DID 时省略。
- `tags`、`categories`、`directory`、`references` 为空时省略。
- `exp == 0` 时省略。
- `create_time`、`last_update_time` 总是序列化，即使为 `0`。

## 10. FileObject（ObjType: `cyfile`）

实现：`src/ndn-lib/src/fileobj.rs`

`FileObject = BaseContentObject + size + content + flattened meta`：

```rust
pub struct FileObject {
    pub content_obj: BaseContentObject,
    pub size: u64,
    pub content: String,
    pub meta: HashMap<String, serde_json::Value>,
}
```

字段：

- `size`：文件总大小，`0` 时省略。
- `content`：chunk id 或 `clist` id 字符串，空字符串时省略。
- `meta`：额外自定义字段，flatten 到顶层。

示例：

```json
{
  "name": "hello.txt",
  "author": "alice",
  "create_time": 1700000000,
  "last_update_time": 1700000120,
  "size": 12,
  "content": "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5",
  "mime": "text/plain"
}
```

### 10.1 常用 meta

媒体文件的价值就在这些信息里，所以它们属于对象本身，随内容分发。**谁构造 FileObject 谁写，用通用 helper**：Rust 是 `ndn-lib` 的 `probe_media_meta` + `FileObject::apply_media_meta`（实现：`src/ndn-lib/src/media_meta.rs`），TypeScript 是 buckyos-websdk 的 `ndn.probeFileMeta` + `ndn.buildFileObject`。两个实现必须对同样的字节算出同样的结果，否则 ObjId 不同；Rust 是参考实现，并输出 SDK 的测试向量。

例外：包内容（`.pikg` 等）只写 `name`、`size`、`content`。CLI 和服务端都按这三个字段算出同一个 ObjId，不是所有一端都有字节。

下表的键 flatten 在对象顶层。取不到就省略，空对象也不写。

| 键 | 类型 | 适用 | 来源 |
| --- | --- | --- | --- |
| `mime` | string，不带参数 | 全部 | 媒体文件以 magic bytes 为准，其它文件依次用调用方声明的类型、扩展名。判断不出就省略，不写 `application/octet-stream`。不存在 `mime_type` 这个键 |
| `width`、`height` | 整数 | 图片、视频 | 显示尺寸，已应用旋转，所以不另存 orientation |
| `duration_ms` | 整数 | 音频、视频 | MP4、MOV、m4a 的 `mvhd`，FLAC 的 `STREAMINFO`，WAV 的 `fmt`、`data` |
| `video_codec`、`audio_codec` | string | MP4、MOV、m4a | `stsd`：`avc1`/`avc3` → `h264`，`hvc1`/`hev1` → `hevc`，`av01` → `av1`，`vp09` → `vp9`，`mp4a` → `aac`，其它省略 |
| `title`、`artist`、`album` | string | 音频 | ID3v2 的 `TIT2`/`TPE1`/`TALB`，m4a 的 `©nam`/`©ART`/`©alb` |
| `captured_at` | ISO 8601 string | 照片、视频 | `DateTimeOriginal`，缺失时用 `DateTimeDigitized`，再加 `SubSecTimeOriginal` 和 `OffsetTimeOriginal`（用 Digitized 时也可取对应的 Digitized 标签）。没有时区就不带偏移，读取方不能当 UTC。不用 `DateTime`，它是修改时间。视频取 `com.apple.quicktime.creationdate`，缺失时取 `mvhd`（UTC） |
| `geo` | `{ lat, lon, alt?, heading?, accuracy_m? }`，WGS84 | 照片、视频 | EXIF GPS（含 `GPSImgDirection`、`GPSHPositioningError`），`com.apple.quicktime.location.ISO6709`（含 `accuracy.horizontal`）或 `©xyz`。`lat`、`lon` 保留 6 位小数，其余保留 1 位 |
| `camera` | `{ make?, model?, lens? }` | 照片、视频 | EXIF `Make`、`Model`、`LensModel`，`com.apple.quicktime.make`、`model` |
| `exposure` | `{ iso?, f_number?, exposure_time?, focal_length_mm?, focal_length_35mm? }` | 照片 | EXIF。`exposure_time` 是约分后的分数字符串如 `"1/120"`，整数秒写 `"2"`。`f_number`、`focal_length_mm` 保留 2 位小数 |

解析规则（两个实现都必须遵守，否则 ObjId 不同）：

- 只按需读取，单个文件总读取量不超过 8 MiB，超过就放弃这一组字段。任何解析错误只丢弃这一组字段，不能让构造失败。
- EXIF 来源：JPEG 的 APP1（按 `Exif\0\0` 前缀找），HEIC、HEIF、AVIF 的 `Exif` item（经 `iinf`、`iloc` 定位），PNG 的 `eXIf`（`IDAT` 之前），WebP 的 `EXIF`，TIFF 及基于 TIFF 的 RAW 直接读 IFD。
- 尺寸：只有 JPEG 才看 EXIF Orientation（5–8 交换宽高）。HEIF 取主图的 `ispe` 加 `irot`，不叠加 EXIF 方向。视频取 `tkhd` 加旋转矩阵。RAW 取不到就省略。
- 取整：对绝对值四舍五入再恢复符号，结果是 `-0` 时归一成 `0`。
- 分母为 0 的 rational、无效日期（如 `0000:00:00 00:00:00`）直接省略。`lat`、`lon` 超出范围，或恰好是 `(0, 0)`，都省略。
- 字符串取第一个 NUL 之前的值（跳过开头的 NUL），去掉控制字符，trim 后最长 128 个字符。按 Unicode White_Space trim：U+FEFF 不是空白。
- 探测过程不发起任何网络请求，不做逆地理编码，`geo` 只存坐标。
- 字节解析不出的尺寸或时长（如 WebM、MP3），浏览器可以用媒体元素补，所以只有这些字段可能因浏览器而异。

相同字节但 meta 不同的文件，FileObject 的 ObjId 不同，和 `name` 不同时一样；chunk 层的去重不受影响。

## 11. DirObject（ObjType: `cydir`）

实现：`src/ndn-lib/src/dirobj.rs`

`DirObject = BaseContentObject + meta + 目录统计字段 + SimpleObjectMap`：

```rust
pub struct DirObject {
    pub content_obj: BaseContentObject,
    pub meta: HashMap<String, serde_json::Value>,
    pub total_size: u64,
    pub file_count: u64,
    pub file_size: u64,
    pub object_map: SimpleObjectMap,
}
```

JSON 形态：

```json
{
  "name": "root",
  "create_time": 1700000000,
  "last_update_time": 1700000000,
  "total_size": 12,
  "file_count": 1,
  "file_size": 12,
  "body": {
    "hello.txt": {
      "obj_type": "cyfile",
      "body": {
        "name": "hello.txt",
        "create_time": 1700000000,
        "last_update_time": 1700000000,
        "size": 12,
        "content": "mix256:..."
      }
    }
  }
}
```

ObjId 计算：

- `DirObject::gen_obj_id()` 不直接使用序列化出来的完整目录 JSON。
- 它先构造包含基础字段和统计字段的 `real_obj`。
- 再调用 `SimpleObjectMap::gen_obj_id_with_real_obj("cydir", real_obj)`。
- 因此最终参与目录 hash 的 `body` 是 `key -> child ObjId 字符串`，不是内嵌子对象正文。

## 12. PathObject（ObjType: `cypath`）

实现：`src/ndn-lib/src/fileobj.rs`

`PathObject` 表达“语义路径 -> 目标 ObjId”的可验证绑定，常以 JWT 传输并签名。

```rust
pub struct PathObject {
    pub path: String,
    pub iat: u64,
    pub target: ObjId,
    pub exp: u64,
}
```

示例：

```json
{
  "path": "/repo/apps/demo",
  "iat": 1700000200,
  "target": "cyfile:1234567890abcdef",
  "exp": 1700086600
}
```

注意：当前字段名是 `iat`，不是旧文档中的 `uptime`。

## 13. InclusionProof（ObjType: `cyinc`）

实现：`src/ndn-lib/src/base_content.rs`

`InclusionProof` 表达“收录者对内容的收录证明”。实现建议将 JSON 作为 JWT claims 并由收录者签名。

```rust
pub struct InclusionProof {
    pub content_id: String,
    pub content_obj: serde_json::Value,
    pub curator: DID,
    pub editor: Vec<String>,
    pub meta: Option<serde_json::Value>,
    pub rank: i64,
    pub collection: Vec<String>,
    pub review_url: Option<String>,
    pub iat: u64,
    pub exp: u64,
}
```

示例：

```json
{
  "content_id": "cyfile:1234567890abcdef",
  "content_obj": {
    "name": "hello.txt",
    "size": 12,
    "content": "mix256:..."
  },
  "curator": "did:web:curator.example.com",
  "editor": ["did:web:editor.example.com"],
  "meta": {"score": 9.6, "comment": "stable"},
  "rank": 88,
  "collection": ["docs", "featured"],
  "review_url": "https://curator.example.com/review/hello.txt",
  "iat": 1700000300,
  "exp": 1703110300
}
```

## 14. ActionObject（ObjType: `cyact`）

实现：`src/ndn-lib/src/action_obj.rs`

`ActionObject` 表达“某主体对某目标执行某动作”的事件。

```rust
pub struct ActionObject {
    pub subject: ObjId,
    pub action: String,
    pub target: ObjId,
    pub base_on: Option<ObjId>,
    pub details: Option<serde_json::Value>,
    pub iat: u64,
    pub exp: u64,
}
```

已定义 action 常量：

- `viewed`
- `download`
- `installed`
- `shared`
- `liked`
- `unliked`
- `purchased`

示例：

```json
{
  "subject": "cyfile:aaaaaaaaaaaaaaaa",
  "action": "viewed",
  "target": "cymsg:bbbbbbbbbbbbbbbb",
  "base_on": "cyact:cccccccccccccccc",
  "details": {"device": "desktop", "source": "unit-test"},
  "iat": 1700000500,
  "exp": 1700086900
}
```

## 15. RelationObject（ObjType: `cyrel`）

实现：`src/ndn-lib/src/relation_obj.rs`

`RelationObject` 表达两个对象之间的弱关系，可通过 flatten 的 `body` 携带扩展字段。

```rust
pub struct RelationObject {
    pub source: ObjId,
    pub relation: String,
    pub target: ObjId,
    pub body: HashMap<String, serde_json::Value>,
    pub iat: Option<u64>,
    pub exp: Option<u64>,
}
```

已定义关系类型：

- `same`
- `part_of`

`same` 示例：

```json
{
  "source": "cyfile:1234567890abcdef",
  "relation": "same",
  "target": "cyfile:fedcba0987654321"
}
```

`part_of` 示例：

```json
{
  "source": "cyfile:1234567890abcdef",
  "relation": "part_of",
  "target": "sha256:1122334455667788",
  "range": {"start": 0, "end": 12},
  "note": "excerpt",
  "iat": 1700000400,
  "exp": 1700086800
}
```

`range`、`note` 等字段位于 `body`/flatten 区域。

## 16. MsgObject（ObjType: `cymsg`）

实现：`src/ndn-lib/src/msgobj.rs`

`MsgObject` 是不可变消息对象。

> **v2（2026-09-30，breaking change）**：本节是 MsgObject v2 的定义。相对 v1：
>
> - 新增 `to_session`，指定目标实体下的具名会话；`thread.topic` 只作语义 hint，不再参与路由；
> - 新增 `relates_to`（编辑、撤回、回应、话题）与 `mentions`（提及）；
> - 删除 `proof` 字段。需要签名时，与其它标准对象一样使用 §5.2 的 JWT 形式（见 16.5）；
> - 删除 `thread.tunnel_id`（transport 信息属于投递层，不属于消息语义）。
>
> `msgobj.rs` 已按本节实现。v1 对象里的 `proof` 在反序列化时落入 `meta`，`MsgObject::validate()` 会拒绝它。

```rust
pub struct MsgObject {
    pub from: DID,
    pub to: Vec<DID>,
    pub kind: MsgObjKind,
    pub to_session: Option<String>,        // v2，见 16.1
    pub thread: TopicThread,               // 见 16.2
    pub relates_to: Option<MsgRelation>,   // v2，见 16.3
    pub mentions: Option<MsgMentions>,     // v2，见 16.4
    pub workspace: Option<DID>,
    pub created_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub nonce: Option<u64>,
    pub content: MsgContent,
    pub meta: BTreeMap<String, serde_json::Value>,
}

pub struct TopicThread {
    pub topic: Option<String>,
    pub reply_to: Option<ObjId>,
    pub correlation_id: Option<String>,
}

pub struct MsgRelation {
    pub rel: MsgRelType,        // edit | redact | reaction | thread；其它值保留为 Unknown
    pub target: ObjId,          // 被关联的消息，必须是 cymsg
    pub key: Option<String>,    // 仅 reaction：回应内容，例如一个 emoji
}

pub struct MsgMentions {
    pub dids: Vec<DID>,
    pub all: bool,
}
```

序列化规则：

- `Option` 字段为 `None` 时省略；`thread` 的三个字段都为空时整体省略。
- `MsgMentions.dids` 为空时省略，`all` 为 `false` 时省略；两者都省略时 `mentions` 必须为 `None`，不能序列化为空对象。
- `to_session` 不能是空字符串。
- `rel` 使用 snake_case。
- `meta` 是 flatten 的扩展字段，键不能与上面的字段名冲突。`proof` 是保留名，不能作为 `meta` 的键。

这些规则保证同一语义只有一种 canonical JSON，也使不使用 v2 字段、也没有 `proof` 的消息与 v1 得到相同的 ObjId。

实现：

- 反序列化保持宽松，已存储的旧记录总能读出；对象级规则（`to_session`、`mentions`、`relates_to`、`meta` 保留键）由 `MsgObject::validate()` 检查，接收方在入口调用，失败即拒绝。
- `MsgObject::from_json_value_checked(value)` 反序列化、校验，并确认对象重新序列化后的 ObjId 与收到的 JSON 一致（拒绝 `"mentions":{}`、`null` 字段等非 canonical 写法），返回由收到的 JSON 计算的 ObjId。
- 序列化时空的 `mentions` 被省略，因此本实现不会产生 `"mentions":{}`。

`kind` 使用 snake_case 枚举：

- `chat`
- `group_msg`
- `deliver`
- `notify`
- `event`
- `operation`

### 16.1 寻址：`to` 与 `to_session`

- `to` 是接收实体的 DID 列表。
- `to_session` 指定接收实体下的具名会话，对应 MailboxAddress 的 session 部分（`to[0]/to_session`）。省略表示默认会话。
- `to_session` 只能在 `to` 恰有一个 DID 时使用。多目标消息带 `to_session` 是非法对象，接收方拒绝。
- 取值规则与 MailboxAddress 的 session 部分相同：1–200 个字符，不含首尾空白和控制字符，不能是 `.` 或 `..`。
- 接收方如何对待 `to_session` 由接收实体决定。托管会话的实体（例如群）必须严格按它路由：会话不存在时拒绝，不能退回默认会话。个人收件方可以把它映射到自己的本地会话。
- `to_session` 属于对象内容，参与 ObjId 计算，签名时也在 JWT claims 中，任何环节都不能改写。

### 16.2 语义线索：`thread`

- `topic`：发送方给出的主题标签等语义 hint。接收方可以用它辅助归类，但**不能**把它当作路由依据。v1 中用 `topic` 指定会话的做法改用 `to_session`。
- `reply_to`：被回复的消息。
- `correlation_id`：发送方用于关联请求与响应的标识。
- v1 的 `tunnel_id` 已删除。

### 16.3 消息关系：`relates_to`

原消息不可变，所有修改都以新消息表达。关系消息是一条普通的 MsgObject，用 `relates_to` 指向另一条消息：

| `rel` | 含义 | 约束 |
| --- | --- | --- |
| `edit` | 用本消息的 `content` 替换原消息的展示内容 | `from` 必须等于原消息的 `from`；`content` 是完整的新内容，不是差量；每次编辑都指向原消息，不指向上一次编辑；不能编辑关系消息 |
| `redact` | 撤回或删除原消息 | 发送者是原消息作者，或是接收实体规则授权的操作者（例如群管理员）；`content.content` 可以写明原因；撤回原消息同时使它的编辑和回应失效；撤回一条 `reaction` 就是取消该回应 |
| `reaction` | 对原消息的回应 | `key` 必填，不超过 64 字节；`content` 可以为空；同一个 `(from, target, key)` 只算一次 |
| `thread` | 本消息属于以原消息为根的话题 | 根消息本身不能是 `thread` 关系消息 |

通用规则：

- 关系消息的 `to`、`to_session` 和 `kind` 必须与原消息相同。接收方发现不一致时拒绝。
- 多条编辑的先后，由接收方分配的顺序决定，不由 `created_at_ms` 决定。
- 除 `reaction` 外，关系消息的 `content.content` 应当包含可读的回落文本，例如「[已编辑] …」「撤回了一条消息」。
- 接收方不认识的 `rel` 值：保留消息，按普通消息展示，不执行任何关系语义。
- 是否接受某条关系消息（例如编辑时间窗、谁可以删除他人消息），由接收实体的规则决定。

### 16.4 提及：`mentions`

- `dids` 是被提及的 DID；`all` 表示提及目标会话的全体参与者。
- 提醒语义只来自这个字段，接收方不解析正文中的 `@` 文本。正文中如何显示提及由客户端决定。
- 接收方可以按自己的规则忽略或拒绝提及，例如群只允许有权限的成员使用 `all`。

### 16.5 签名：JWT 形式

MsgObject 不设专门的签名字段。需要证明消息确实由 `from` 创建、之后没有被改动时，与 `PathObject`、`InclusionProof` 等标准对象一样，使用 §5.2 的 JWT 形式：

```text
JWT header = {"alg":"EdDSA","kid":"<签名密钥的 DID URL>"}
JWT claims = MsgObject 的 JSON
```

- `alg` 目前只使用 `EdDSA`（Ed25519），与 `named_obj_to_jwt` 一致。
- `kid` 指向的验证方法必须属于 `from`：要么直接列在 `from` 的 DID Document 中，要么是该 DID Document 授权的设备或 Agent 密钥。
- 验证步骤：用 `kid` 对应的公钥验证 JWT 签名；确认该密钥属于 `from`；按 §5.2 从 claims 计算 ObjId。
- 签名覆盖整个对象，包括 `to_session`、`relates_to`、`mentions` 和 `created_at_ms`。
- ObjId 只由 claims 计算，与签名无关。因此同一条消息的 JSON 形式与 JWT 形式是同一个 ObjId，编辑、回应、去重都不受是否签名影响。
- 签名无法伪造，也无法用来改动内容；但它可能在传递中被丢掉，只剩 JSON 形式。只有 JSON 形式的消息，来源只由投递或提供它的一方背书。需要强证明的一方，必须取得 JWT 形式。
- 以 JWT 形式收到 MsgObject 的一方，在保存和转发时应当保留 JWT 原文，供后续读者验证。
- 依赖签名的接收方必须校验。托管会话的实体（例如群）收到签名无效的 JWT 必须拒绝，不能把它降级为 JSON 形式接受。
- 跨 Zone 投递 JWT 形式的消息时，使用 `application/cyfs-named-object+jwt`（《CYFS Protocol》dispatch 一节）。
- 密钥轮换后如何验证历史消息，本版不定义。

实现：

- `MsgObject::to_jwt(key, kid)`：先 `validate()`，再以 `named_obj_to_jwt` 签名。
- `verify_msg_object_jwt(jwt, public_key)`：要求 header 的 `alg = EdDSA` 且带 `kid`，校验签名，再按 `from_json_value_checked` 解出对象；不要求 `exp` 等 JWT 注册声明。
- `decode_msg_object_jwt(jwt)`：只解码不验签，供不依赖签名的场景使用。
- 两者返回 `MsgObjectJwt { msg, obj_id, kid }`。`kid` 对应的公钥由接收方解析；`MsgObjectJwt::kid_did()` 取出 `kid` 的 DID 部分，接收方据此确认密钥属于 `from`。

### 16.6 时间与去重

- `created_at_ms` 是发送方声明的创建时间，只用于展示。接收方不能用它作为排序、同步游标或权限时间窗的依据；需要顺序时，由接收方（例如群 host）在接受消息时自行分配。
- 去重按 ObjId 进行。两条内容完全相同的消息会得到同一个 ObjId，因此发送方应当为每条消息填写随机的 `nonce`，避免被误判为重复消息。

### 16.7 MsgContent

```rust
pub struct MsgContent {
    pub title: Option<String>,
    pub format: Option<MsgContentFormat>,
    pub content: String,
    pub machine: Option<MachineContent>,
    pub refs: Vec<RefItem>,
}
```

`format` 是 MIME 字符串，例如 `text/plain`、`text/markdown`、`application/json`、`application/pdf`。未知 MIME 会以原字符串保留。

引用对象 `RefItem` 支持：

- `data_obj`：引用一个 `ObjId`，可带 `uri_hint`。
- `service_did`：引用一个 DID 服务。

### 16.8 示例

群消息（发往群的具名会话 `release`，提及 Bob；需要签名时，把这段 JSON 作为 JWT claims，见 16.5）：

```json
{
  "from": "did:web:alice.example.com",
  "to": ["did:web:team.example.com"],
  "kind": "group_msg",
  "to_session": "release",
  "thread": {
    "topic": "发布准备",
    "reply_to": "cymsg:010203040506",
    "correlation_id": "corr-001"
  },
  "mentions": {
    "dids": ["did:web:bob.example.com"]
  },
  "workspace": "did:web:workspace.example.com",
  "created_at_ms": 1700000000000,
  "expires_at_ms": 1700086400000,
  "nonce": 7,
  "content": {
    "title": "Hello",
    "format": "application/json",
    "content": "{\"status\":\"ok\"}",
    "machine": {
      "intent": "sync",
      "data": {
        "level": 3,
        "urgent": true
      }
    },
    "refs": [
      {
        "role": "input",
        "target": {
          "type": "data_obj",
          "obj_id": "cyfile:1234567890abcdef",
          "uri_hint": "cyfs://hello.txt"
        },
        "label": "attachment"
      }
    ]
  },
  "priority": 1,
  "lang": "zh-CN"
}
```

回应（Bob 对上一条消息点赞）：

```json
{
  "from": "did:web:bob.example.com",
  "to": ["did:web:team.example.com"],
  "kind": "group_msg",
  "to_session": "release",
  "relates_to": {
    "rel": "reaction",
    "target": "cymsg:0a0b0c0d",
    "key": "👍"
  },
  "created_at_ms": 1700000005000,
  "nonce": 42,
  "content": {}
}
```

管理员删除消息：

```json
{
  "from": "did:web:admin.example.com",
  "to": ["did:web:team.example.com"],
  "kind": "group_msg",
  "to_session": "release",
  "relates_to": {
    "rel": "redact",
    "target": "cymsg:0a0b0c0d"
  },
  "created_at_ms": 1700000009000,
  "nonce": 43,
  "content": {
    "content": "管理员删除了一条消息：违反群规"
  }
}
```

## 17. ReceiptObj（ObjType: `cyrece`）

实现：`src/ndn-lib/src/msgobj.rs`

`ReceiptObj` 是可选的不可变投递回执对象。

```rust
pub struct ReceiptObj {
    pub obj_id: ObjId,
    pub iss: DID,
    pub channel: Option<String>,
    pub iat: u64,
    pub status: ReceiptStatus,
    pub reason: Option<String>,
}
```

`status` 使用 snake_case 枚举：

- `accepted`
- `rejected`
- `quarantined`

示例：

```json
{
  "obj_id": "cymsg:010203040506",
  "iss": "did:web:inbox.example.com",
  "channel": "group",
  "iat": 1700000100000,
  "status": "accepted",
  "reason": "delivered"
}
```

注意：当前实现的 ObjType 是 `cyrece`。旧文档中的 `cymsgr`/`MsgReceiptObj` 不是当前代码里的命名。

## 18. FeedObject（ObjType: `cyfeed`）

实现：`src/ndn-lib/src/feedobj.rs`

> **v1，冻结（2026-12-04）**：字段的集合、每个字段的含义和写法不再改。以后要表达新的东西，加一种名词对象（§19–§23 的做法），或者用 flatten 的 `meta`；真要改字段是 breaking change，要在本节开头写版本说明，做法同 MsgObject v2（§16）。对象里不加版本号。

FeedObject 和 MsgObject 一样是信封。它承载的只是一个宣告：**“观察到某个东西发生了某件事”**。字段都是这个宣告的组成部分：

| 宣告里的 | 字段 |
| --- | --- |
| 谁宣告（谁观察到的） | `publisher`；签名时 JWT 的 `kid` |
| 什么时候 | `iat`（宣告的时间）、`source.captured_at_ms`（看到的时间） |
| 在哪里看到 | `source`（含 `section`）、`link` |
| 关于哪个东西 | `wraps`（名词的这一版）、`references`（评论、引用的目标）、`base_on`（关于同一件事的上一条宣告） |
| 发生了什么 | `kind`、`comment_type`、`act` |
| 给人看的说明和归类 | `content`、`tags`、`mentions`、`publication_category` |
| 以后去哪里查这条宣告的现状 | `entry` |

由此得出一条规则，管以后所有改动：东西本身的事实进名词，信封只说谁、在何时何处、看到了关于什么的什么事。要往信封上加东西，先问它是不是这个宣告的一部分；不是就进名词，或者另立一种名词。`meta` 是给将来留的保险，不是常用的扩展口：来源特有的东西放在名词自己的 `meta` 里，不放在信封上。

```rust
pub struct FeedObject {
    pub kind: FeedKind,                         // post | comment，封闭
    pub comment_type: Option<FeedCommentType>,  // text | like | dislike | bookmark | repost | quote，封闭
    pub publisher: String,                      // DID
    pub iat: u64,                               // Unix 秒（JWT 注册声明）
    pub nonce: Option<String>,
    pub entry: Option<String>,                  // 可变入口：DID，或 https:// / cyfs:// 网址
    pub content: Option<FeedContent>,
    pub wraps: Option<String>,                  // ObjId
    pub references: Vec<FeedReference>,         // [{ relation, object_id }]，relation 开放
    pub tags: Vec<String>,
    pub source: Option<FeedSource>,
    pub act: Option<FeedAct>,                   // added | changed | removed，封闭
    pub link: Option<String>,                   // http(s)：这个东西自己的网址
    pub publication_category: Option<String>,   // 开放，已知 work / product
    pub base_on: Option<String>,                // ObjId：同一条链的上一条宣告
    pub mentions: Option<FeedMentions>,         // { dids }
    pub meta: BTreeMap<String, serde_json::Value>, // flatten
}

pub struct FeedContent {
    pub content_type: FeedContentType,          // JSON 名 type，开放
    pub text: Option<String>,
    pub title: Option<String>,
    pub summary: Option<String>,
    pub cover: Option<String>,                  // ObjId
    pub media: Vec<FeedMediaPart>,              // [{ object, alt? }]，≤ 9
    pub user_status: Option<FeedUserStatus>,    // { preset?, text? }
}

pub struct FeedSource {
    pub kind: String,                           // 开放：web、rss、platform……
    pub original_url: String,                   // http(s)
    pub original_author: Option<String>,
    pub name: Option<String>,                   // 来源的显示名，≤ 120 字
    pub captured_at_ms: u64,
    pub section: Option<String>,                // 开放，只和 act 一起出现
}
```

### 18.1 值域：封闭和开放

- **封闭**：`kind`、`comment_type`、`act`。校验规则依赖它们的值，不认识的值拒绝。
- **开放**：`content.type`、`source.kind`、`source.section`、`references[].relation`、`publication_category`。它们是标签：不认识的值原样保留、照常收下，显示时用 `content` 的标题、摘要、封面；认识的值才有对应的校验。加一种名词，只是给这几个值域多一个值，老的接收方照样收、照样显示。同 MsgObject 不认识的 `rel`（§16.3）。
- **不认识的顶层字段进 `meta`、原样保留**：老的接收方收下带新字段的对象，再序列化出来 ObjId 不变，转发出去仍是同一个对象。嵌套结构里不认识的字段不保留，这样的对象不是 canonical 的，会被拒绝。

已知的 `content.type`：`files`、`text`、`image`、`video`、`audio`、`article`、`link`、`product`、`order`、`event`、`email`、`footprint`。`product` 两用：不包裹对象的是卖家自己发的商品卡片，`wraps` 一个 `cyprod` 的是抓到的商品。

已知的 `source.section`（Agent 浏览器的抓取用，见 buckyos `notepads/agent-browser-capture-objects-todo.md` §3.2）：`page`、`search`、`cart`、`wishlist`、`orders`、`calendar`、`listing`、`inbox`、`sent`。

### 18.2 `act`：发生了什么

`act` 只有三个值，都靠机械比较得出，不靠模型判断。“同一个东西”指名词的身份键相同（§20–§23 各自写明）。

| `act` | 含义 | `wraps` | `base_on` |
| --- | --- | --- | --- |
| `added` | 第一次在这一处看到这个东西，或者 `removed` 之后又出现 | 当前版本 | 第一次没有；再出现时指上一条 |
| `changed` | 同一个东西，名词的 ObjId 和上一次不同 | 新版本 | 上一条 |
| `removed` | 这一处完整列出时没有它，或者来源明说没有了 | 最后看到的版本 | 上一条 |

领域里的动词由 `act` 和 `source.section` 合起来表达（加进购物车 = `added` + `cart`，下单 = `added` + `orders`，改期 = `changed` + `calendar`），不另起一套。东西没变就不产生新的 FeedObject。没有 `source` 的原生发表（动态、评论）不带 `act`。

### 18.3 字段规则

| 字段 | 规则 |
| --- | --- |
| `kind` | `post` 没有 `comment_type`，`comment` 必须有 |
| `publisher` | 以 `did:` 开头 |
| `iat` | Unix 秒：它是 JWT 的注册声明名，RFC 7519 规定是秒。对象里别的时刻都用 `*_ms` |
| `entry` | DID（`did:<method>:<id>`），或带主机名的 `https://` / `cyfs://` 网址。路径布局和命名空间由托管它的一方（例如 HomeStation）检查，信封不绑死 |
| `wraps`、`base_on`、`references[].object_id`、`content.cover`、`content.media[].object` | ObjId（`type:hex` 或 base32），不能是网址 |
| `content` | `text`、`title`、`summary` 合计 ≤ 8000 字（Unicode 标量值），更长的正文存成文件再包裹；`media` ≤ 9；`user_status` 有 `preset` 或非空的 `text`，`text` ≤ 40 字，`preset` ≤ 64 字 |
| `tags` | 话题 ≤ 16、`person:<名字>` ≤ 16、`place:<地点>` ≤ 4，每个 1–64 字 |
| `mentions.dids` | 互不相同的 DID，≤ 20；为空时整个 `mentions` 省略 |
| `link`、`source.original_url` | http(s) 网址 |
| `source.kind`、`source.section`、`references[].relation`、`publication_category` | 不能是空字符串 |
| `meta` | 键不能和上面的字段重名；不许浮点数 |

整个对象 ≤ 64 KiB（JSON 字节数），任何位置都不许浮点数。上限常量随对象一起定义在 `feedobj.rs`（`FEED_MAX_*`）。

### 18.4 校验

`FeedObject::validate()` 检查 §18.3 的规则，并且：

- 有 `act` 就必须有 `source` 和 `wraps`；`changed`、`removed` 必须有 `base_on`。`source.section` 只能和 `act` 一起出现。
- `content.type` 是已知值时，`wraps` 的 ObjType 要对应：`product` ↔ `cyprod` 或不包裹（卖家卡片），`order` ↔ `cyorder`，`event` ↔ `cyevent`，`email` ↔ `cymail`，`footprint` ↔ `cyfoot`，`article` ↔ `cyfile` / `cydir` 或不包裹；其它已知值不能包裹这五种名词。不认识的 `content.type` 不查。
- 评论：`text` 恰有一个 `relation: comment_on` 的引用并带正文；`like` / `dislike` / `bookmark` 恰有一个 `comment_on`、不包裹；`repost` 包裹目标；`quote` 包裹目标并带正文。`post` 要么有 `content`，要么有 `wraps`。

`FeedObject::from_json_value_checked(value)` 同 MsgObject：先拒绝浮点数和封闭值域里不认识的值，再反序列化、校验，并确认重新序列化后的 ObjId 与收到的 JSON 一致（拒绝 `null`、空数组、`"mentions":{"dids":[]}` 等非 canonical 写法），返回由收到的 JSON 计算的 ObjId。

带凭据的地址（例如日历的私密 iCal 地址）不能进对象。这条机器查不出来，由写对象的一方遵守。

### 18.5 签名

同 §5.2：需要签名时，FeedObject 的 JSON 是 JWT claims，header 的 `kid` 指向 `publisher` 的密钥或它授权的设备密钥；ObjId 只由 claims 计算。签名、验签由使用它的一方（HomeStation）按它的对象通用流程做，`feedobj.rs` 不另设 JWT 函数。

### 18.6 子项

`wraps`、`content.cover`、`content.media[].object` 是子项（§25）。`base_on` 和 `references` 指向的是别的宣告，不是这一条的内容，不算子项（同 MsgObject 的 `reply_to`、`relates_to`）。Recursive pin 一条 FeedObject，会连同它包裹的名词、名词的图片和正文一起保留。

### 18.7 示例

购物车里的一件外套降价了（上一条宣告是它加进购物车时的那条）：

```json
{
  "kind": "post",
  "publisher": "did:bns:alice",
  "iat": 1796300000,
  "content": { "type": "product", "title": "Trail Jacket", "summary": "$159 → $129",
               "cover": "cyfile:2121212121212121212121212121212121212121212121212121212121212121" },
  "wraps": "cyprod:4545454545454545454545454545454545454545454545454545454545454545",
  "link": "https://shop.example.com/products/trail-jacket?variant=48213",
  "source": { "kind": "web", "original_url": "https://shop.example.com/products/trail-jacket?variant=48213",
              "name": "Northpeak", "captured_at_ms": 1796300000000, "section": "cart" },
  "act": "changed",
  "base_on": "cyfeed:f4f1ff5154a72d0acaeee42675d8af5fb3d76d9bebf8e6e19153a1e0e149c584"
}
```

测试向量：`feedobj_tests.rs` 的 `feed_object_vectors`，设 `NDN_OBJECT_VECTORS_DIR` 时写出 `feed_object_vectors.json`，buckyos-websdk 的 `tests/feed_object_vectors.json` 就是它。

## 19. 名词对象的共同规则

商品（`cyprod`）、订单（`cyorder`）、活动与日程（`cyevent`）、邮件（`cymail`）是能被 FeedObject 包裹的名词。共用的结构和检查在 `src/ndn-lib/src/record_common.rs`。

| 规则 | 做法 | 为什么 |
| --- | --- | --- |
| 只放事实 | 只放来源公布的、关于这个东西的事实；不放抓取者、抓取时间、在哪一处看到 | 两个人抓到同样的内容得同一个 ObjId；没变就没有新版本 |
| 易变的计数不进 | 浏览数、销量、评论数、“N 人感兴趣”、精确的剩余库存和票数、商品页上的预计送达都不进 | 否则每抓一次都是新版本 |
| 主人的状态分两类 | 属于“这个东西在来源里的样子”的进（订单状态、日程邀请里主人的答复）；主人随手改的不进（邮件的已读、星标、标签、文件夹） | 前者的变化正是要跟踪的；后者会把不变的东西变成很多版本 |
| 身份键 | 每种对象按各自的规则从字段算出身份键，不另设 `uid` 字段 | 用它把同一个东西的各版本串起来 |
| 内容引用只用 ObjId | 图片、附件、长正文都是 `cyfile`，写成 `cyfile:<hex>`；网址只作为数据（`url`） | |
| 不用 `BaseContentObject` | 各类型直接定义自己的字段 | 同 §9 的说明 |
| 时间 | 时刻用 Unix 毫秒整数（`*_ms`）；日期 `YYYY-MM-DD`；活动的当地时间 `YYYY-MM-DDTHH:MM:SS` 加 IANA 时区。不用带偏移的时间字符串 | 同一时刻的不同写法会得到不同 ObjId |
| 钱 | Money：`{ "amount": 整数, "currency": "ISO 4217" }`，`amount` 以这个币种的最小单位计（美元按分，日元按元），非负；折扣也写正数，方向由字段名表示 | 不用浮点数 |
| 整数 | 不超过 2^53-1 | JavaScript 里也精确 |
| 文本 | 存原文，不翻译；没有控制字符（段落类字段可以有换行和制表符）、没有首尾空白、不是空字符串；每个字段有上限 | 写的一方清理、截短，接收方拒绝不合规的 |
| 空值省略 | 空字符串、空数组、空对象、`null`、`false` 的开关都不写；`from_json_value_checked` 拒绝非 canonical 的写法 | 一种语义只有一种写法 |
| 枚举 | 名词里的枚举值都是封闭的，不认识的值拒绝 | |
| 扩展 | 来源特有的字段放 flatten 的 `meta`，键不能和标准字段重名，不许浮点数 | 同 FileObject、MsgObject |
| 浮点数 | 不许；只有 `cyevent` 的 `place.geo` 例外 | 同 `cyfile` 的 `geo`（§10.1） |
| 大小 | 对象 ≤ 64 KiB；内联文字超过上限时存成 `cyfile` 再引用 | 跨 Zone dispatch 的默认上限 |

共用的结构：

| 结构 | 形状 | 规则 |
| --- | --- | --- |
| Money | `{ amount, currency }` | `currency` 是三个大写字母 |
| Party（人或组织） | `{ name?, email?, url?, did?, role?, rsvp?, self? }` | 至少有 `name`、`email`、`url` 之一；`name` ≤ 200；`email` 小写、带 `@`、≤ 254；`did` 只在来源自己写明时才填，不从邮箱推断；`role` ≤ 64 写来源的说法；`rsvp`（`accepted` / `declined` / `tentative` / `needs_action`）和 `self: true` 只用于活动的 `attendees` |
| Place | `{ name?, address?, locality?, region?, country?, postal_code?, geo? }` | 至少有 `name` 或 `address`；`address` 是一行文字（≤ 500）；`country` 是 ISO 3166-1 的两个大写字母；`geo` 和 `cyfile` 的 `geo` 同形同规则（`lat`、`lon` 6 位小数，其余 1 位），不做逆地理编码 |
| Recipient（收件人、账单人） | `{ name?, phone?, place: Place }` | `phone` 按页面上的写法，只去掉空白（≤ 40）；`place` 不带 `geo` |
| 图片 | `"images": ["cyfile:…"]` | 至多 9 张，按来源的顺序 |
| 长正文 | `"body": "cyfile:…"` | `text/markdown` 的文件 |
| `lang` | BCP 47 | 原文的语言，取不到就省略 |

每种名词都有 `validate()`、`from_json_value_checked()`（同 MsgObject）、`identity_key()`、`child_objs()`。测试向量：`record_tests.rs` 的 `record_object_vectors`，设 `NDN_OBJECT_VECTORS_DIR` 时写出 `record_object_vectors.json`（buckyos-websdk 的 `tests/record_object_vectors.json`），每个合法用例带 `object_id` 和 `identity_key`。

## 20. ProductObject（ObjType: `cyprod`）

实现：`src/ndn-lib/src/prodobj.rs`

一个网站上的一件商品（选了规格时是那个规格）此刻公布的样子，包括主人看到的价格。价格和描述放在同一个对象里，不拆成商品和报价；价格变化靠聚合包裹它的 FeedObject 看出来。购物车、心愿单里的是商品，不是订单。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `site` | string，必填 | 网站的主机名，小写，去掉开头的 `www.` |
| `site_id` | string ≤ 128 | 网站自己的商品编号（ASIN、SKU）；选了规格时是规格的编号 |
| `url` | string，必填 | 商品页的网址 |
| `name` | string，必填，≤ 300 | |
| `brand` | string ≤ 120 | |
| `mpn` | string ≤ 64 | 厂商型号 |
| `gtin` | string | 14 位数字（GTIN-8 / 12 / 13 左补零），校验位正确；ISBN-13 也是 GTIN-13 |
| `variant` | object | 选定的规格，原文的键值，至多 8 项，键 ≤ 64、值 ≤ 120 |
| `category` | string ≤ 300 | 网站上的分类路径，用 ` > ` 连接 |
| `images` | §19 | |
| `offer` | object | 见下，不能是空对象 |
| `rating_permille` | 0–1000 | 评分除以满分再乘 1000（4.6 / 5 → 920）。评论数不进 |
| `lang` | §19 | |

`offer`：`price`（一件的售价，不含运费和税）；看不到单一价格时改写 `low_price` / `high_price`（不和 `price` 同时出现，`low_price` ≤ `high_price`）；`list_price`（划线价）；`availability`（`in_stock` / `out_of_stock` / `preorder` / `backorder` / `limited` / `discontinued`）；`condition`（`new` / `used` / `refurbished` / `damaged`）；`seller`（平台上的第三方卖家，≤ 120）；`shipping`（页面写明的固定运费）。`offer` 里的钱用同一个币种。

- **身份键**：`prod:<site>/<site_id>`；没有 `site_id` 时 `prod:<url>`。
- **子项**：`images`。
- 不进对象：评论数、销量、精确库存、预计送达、优惠券、会员价。不同的人看到的价格可能不同，对象记的就是主人看到的。

## 21. OrderObject（ObjType: `cyorder`）

实现：`src/ndn-lib/src/prodobj.rs`

主人在一个网站上下的一张订单，只有商家给了订单号的才是订单。尽量收全：主人查历史订单时要看的（买了什么、花了多少、怎么付的、寄到哪里、发票）都在对象里，以后写评价也从这里进。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `site` | string，必填 | 同 `cyprod` |
| `order_id` | string，必填，≤ 128 | 商家的订单号 |
| `url` | string | 订单详情页 |
| `placed_on` | 日期，必填 | 下单日期 |
| `status` | 必填 | `placed` / `processing` / `shipped` / `delivered` / `cancelled` / `returned` / `refunded`；后四个是终态 |
| `seller`、`buyer` | Party | |
| `items` | 数组，1–100 项，必填 | 见下 |
| `total` | Money | 实付总额 |
| `charges` | ≤ 20 | `{ label ≤ 120, kind?, amount }`，`kind` 取 `subtotal` / `shipping` / `tax` / `discount` / `fee` / `gift_card` / `other`，按页面的顺序 |
| `payments` | ≤ 10 | `{ method ≤ 60, last4?, amount? }`：`last4` 必须是 4 位数字 |
| `ship_to`、`bill_to` | Recipient | |
| `shipments` | ≤ 20 | `{ carrier?, tracking?, tracking_url?, status?, shipped_on?, expected_on?, delivered_on?, items? }`，不能是空对象；`status` 取 `shipped` / `delivered` / `returned`；`items` 是 `items` 的下标，互不相同 |
| `refunds` | ≤ 20 | `{ amount, on?, reason? ≤ 300, items? }` |
| `documents` | ≤ 20 | 发票、收据这类文件：`{ kind, number? ≤ 64, issued_on?, name? ≤ 200, object: cyfile }`，`kind` 取 `invoice` / `receipt` / `credit_note` / `packing_slip` / `return_label` / `other` |
| `notes` | 段落 ≤ 1000 | 下单留言、礼品留言 |

`items[]`：`{ name ≤ 300, site_id?, url?, variant?, image?: cyfile, quantity: 1–1000000, unit_price?, total?, seller?: Party, condition?, status?, return_by?: 日期, review_url? }`。`site_id`、`url` 的取法和 `cyprod` 相同，订单里的一项能对上同一身份键的商品；`status` 只在和整单不同时写；`review_url` 是网站给这一项写评价的入口。

- **身份键**：`order:<site>/<order_id>`。
- **子项**：`items[].image`、`documents[].object`。
- 不进对象：完整卡号、有效期、安全码、账户密码和验证码；推荐和广告。

## 22. EventObject（ObjType: `cyevent`）

实现：`src/ndn-lib/src/eventobj.rs`

一次活动或一条日程。公开的活动和主人日历里的日程是同一种对象。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `uid` | string，必填，≤ 512 | 来源给的身份：iCalendar 的 `UID`；网页上的活动用 `<site>/<活动编号>`，取不到编号时用网址 |
| `recurrence_id` | 同 `start` 的写法 | 重复系列里被单独改过的那一次（iCalendar `RECURRENCE-ID`） |
| `sequence` | 整数 | iCalendar 的 `SEQUENCE`。`DTSTAMP`、`LAST-MODIFIED`、`CREATED` 不进 |
| `url` | string | 活动页 |
| `title` | string，必填，≤ 300 | |
| `summary` | 段落 ≤ 1000 | 简短说明；长的介绍放 `body` |
| `body` | `cyfile` | 活动介绍，Markdown |
| `all_day` | bool | 省略即 false，不写 `false` |
| `start` / `end` | `YYYY-MM-DDTHH:MM:SS` | 当地时间，配 `tz`；不是全天时 `start` 必填；`end` 不早于 `start` |
| `start_date` / `end_date` | 日期 | 全天活动，`start_date` 必填；`end_date` 包含在内、不早于 `start_date`（iCalendar 全天的 `DTEND` 不包含，换算时减一天） |
| `tz` | IANA 时区名 | UTC 写 `UTC`；来源没给时区（浮动时间）就省略 |
| `rrule`、`exdate` | | 写法同 AIWS `buckyos.calendar@1`；`exdate` ≤ 1000，写法同 `start`；超出 AIWS 子集的规则原样留在 `rrule` |
| `status` | | `confirmed` / `tentative` / `cancelled` / `postponed` |
| `attendance` | | `offline` / `online` / `mixed` |
| `place` | Place | 可以带 `geo` |
| `online_url` | string | 线上活动的入口 |
| `organizer` | Party | |
| `performers` | Party 数组，≤ 50 | 演讲人、表演者，`role` 写来源的说法 |
| `attendees` | Party 数组，≤ 200 | 只有日历里的日程才有；每项必须带 `rsvp`；主人自己那一项带 `"self": true`，至多一项 |
| `tickets` | ≤ 10 | `{ name?, price?, low_price?, high_price?, availability? }`，不能是空对象，价格规则同 `cyprod` 的 `offer`；剩余张数不进 |
| `images` | §19 | |
| `categories` | ≤ 8，每个 ≤ 120 | 来源给的分类 |
| `lang` | §19 | |

- **身份键**：`event:<uid>`；有 `recurrence_id` 时 `event:<uid>#<recurrence_id>`。
- **子项**：`body`、`images`。
- 时间写法固定到秒、不带偏移：同一时刻只有一种写法；重复的活动跨过夏令时，仍是当地的同一时刻。排序、提醒时按 `tz` 换算。
- 换成 AIWS 日历表的一条是机械的（websdk `eventToCalendarRecord`）：`title`、`all_day`、时间、`status`（`postponed` 记作 `tentative`）、`ext.tz`、`ext.rrule`、`ext.exdate`、`ext.location`（`place` 的 `name` 和 `address` 拼成一行，线上活动用 `online_url`），`ext.source` 记 `{ object, uid, url }`。

## 23. MailObject（ObjType: `cymail`）

实现：`src/ndn-lib/src/mailobj.rs`

一封电子邮件（RFC 5322 消息）。邮件发出后不变，一封信通常只有一个版本。和 `cymsg` 不同：`cymsg` 是 DID 之间的消息，`cymail` 装的是邮件地址、Message-ID 和线程头。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `message_id` | string ≤ 998 | `Message-ID` 头，连尖括号原样保留 |
| `from` | Party，必填 | |
| `sender` | Party | 和 `from` 不同时才写 |
| `reply_to`、`to`、`cc`、`bcc` | Party 数组，各 ≤ 200 | `bcc` 只有主人发出的信才看得到 |
| `subject` | string ≤ 998 | 解码后的主题 |
| `date_ms` | 整数 | `Date` 头换成的 UTC 毫秒 |
| `in_reply_to` | string ≤ 998 | |
| `references` | ≤ 20，每个 ≤ 998 | 只留最后 20 个 |
| `list_id` | string ≤ 998 | `List-Id` |
| `text` | 段落 ≤ 8000 | 纯文本正文；更长时截短，全文在 `body` |
| `body` | `cyfile` | 纯文本全文；`text` 放得下时不写 |
| `html` | `cyfile` | HTML 正文的原文 |
| `raw` | `cyfile` | 整封信的原文（`message/rfc822`） |
| `attachments` | ≤ 32 | `{ name? ≤ 255, mime? ≤ 255, size?, object?: cyfile, cid? }`，不能是空对象；`cid` 是正文引用的内嵌图片；太大没存的只有名字、类型和大小 |
| `lang` | §19 | |

- **身份键**：`mail:<message_id>`；没有 `Message-ID` 时 `mail:<raw 的 ObjId>`；只从网页读、没有原文时，`mail:<from.email>/<date_ms>/<subject 的 SHA-256 的前 16 个十六进制字符>`（缺的部分写空）。
- **子项**：`body`、`html`、`raw`、`attachments[].object`。
- 有原文时，其余字段一律从原文机械解析：同一封信不论由谁、在哪里抓，都得到同一个对象。
- 不进对象：文件夹、标签、已读、星标、重要性、推迟；`Received`、DKIM 等其他头（都在原文里）。

## 24. PackageMeta（ObjType: `pkg`）

实现：`src/package-lib/src/meta.rs`

`PackageMeta` flatten 继承 `FileObject`，并增加版本语义：

```rust
pub struct PackageMeta {
    pub _base: FileObject,
    pub version: String,
    pub version_tag: Option<String>,
    pub deps: HashMap<String, String>,
}
```

字段：

- `version`：版本字符串。
- `version_tag`：可选标签，例如 `stable`、`beta`、`latest`。
- `deps`：依赖映射，`pkg_name -> version_req_str`。

示例：

```json
{
  "name": "demo.pkg",
  "author": "alice",
  "owner": "did:bns:buckyos.ai",
  "create_time": 1700000000,
  "last_update_time": 1700000100,
  "exp": 1700086400,
  "size": 4096,
  "content": "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5",
  "channel": "nightly",
  "version": "1.2.3",
  "version_tag": "stable",
  "deps": {
    "demo.dep": ">=0.9.0"
  }
}
```

`PackageMeta::from_str()` 通过 `name_lib::EncodedDocument` 读取 JSON/JWT 等编码文档，再反序列化为 `PackageMeta`。

## 25. 当前可识别的标准对象子项遍历

`KnownStandardObject::from_obj_data()` 当前识别九类对象：

- `cydir` -> `KnownStandardObject::Dir`
- `cyfile` -> `KnownStandardObject::File`
- `clist` -> `KnownStandardObject::ChunkList`
- `cymsg` -> `KnownStandardObject::Msg`（正文是 JSON 或 JWT，JWT 只取 claims，不验签）
- `cyfeed` -> `KnownStandardObject::Feed`（同上，JSON 或 JWT）
- `cyfoot` -> `KnownStandardObject::Footprint`，先章图、后附件，按首次出现去重。
- `cyprod`、`cyorder`、`cyevent`、`cymail` -> `KnownStandardObject::Product` / `Order` / `Event` / `Mail`

`get_child_objs()` 的行为：

- 对 `DirObject`：遍历目录 `body`，返回每个子项 ObjId；如果子项是内嵌对象/JWT，同时返回归一化后的子对象 JSON 字符串。
- 对 `FileObject`：解析 `content` 为 ObjId 并返回。
- 对 `ChunkList`：返回每个 `ChunkId` 对应的 ObjId。
- 对 `MsgObject`：返回 `content.refs` 里每个 `DataObj` 的 `obj_id`（附件）。`ServiceDid` 引用、`thread.reply_to`、`relates_to.target` 指向的是别的消息或服务，不是这条消息的内容，不算子项。
- 对 `FeedObject`：返回 `wraps`、`content.cover`、`content.media[].object`。`base_on`、`references` 指向别的宣告，不算子项。
- 对四种名词：返回各自写明的子项（§20–§23），都是 `cyfile`。

所以 Recursive pin 一条 FeedObject，会沿 `wraps` 保留它包裹的名词，再沿名词保留图片、正文、附件和发票。

这些子项就是 named store 级联展开（`parse_obj_refs`）与 NDN 递归拉取的边：Recursive pin 一条消息会级联保留它的附件；NDM 登记一条消息对象时，登记者也要持有它引用的附件。

## 26. Rust 参考结构

以下定义摘取当前实现的协议关键字段，省略了部分 impl：

```rust
pub struct ObjId {
    pub obj_type: String,
    pub obj_hash: Vec<u8>,
}

pub struct FileObject {
    pub content_obj: BaseContentObject,
    pub size: u64,
    pub content: String,
    pub meta: HashMap<String, serde_json::Value>,
}

pub struct DirObject {
    pub content_obj: BaseContentObject,
    pub meta: HashMap<String, serde_json::Value>,
    pub total_size: u64,
    pub file_count: u64,
    pub file_size: u64,
    pub object_map: SimpleObjectMap,
}

pub struct PathObject {
    pub path: String,
    pub iat: u64,
    pub target: ObjId,
    pub exp: u64,
}

pub struct InclusionProof {
    pub content_id: String,
    pub content_obj: serde_json::Value,
    pub curator: DID,
    pub editor: Vec<String>,
    pub meta: Option<serde_json::Value>,
    pub rank: i64,
    pub collection: Vec<String>,
    pub review_url: Option<String>,
    pub iat: u64,
    pub exp: u64,
}

pub struct ActionObject {
    pub subject: ObjId,
    pub action: String,
    pub target: ObjId,
    pub base_on: Option<ObjId>,
    pub details: Option<serde_json::Value>,
    pub iat: u64,
    pub exp: u64,
}

pub struct RelationObject {
    pub source: ObjId,
    pub relation: String,
    pub target: ObjId,
    pub body: HashMap<String, serde_json::Value>,
    pub iat: Option<u64>,
    pub exp: Option<u64>,
}

// v2（§16）
pub struct MsgObject {
    pub from: DID,
    pub to: Vec<DID>,
    pub kind: MsgObjKind,
    pub to_session: Option<String>,
    pub thread: TopicThread,
    pub relates_to: Option<MsgRelation>,
    pub mentions: Option<MsgMentions>,
    pub workspace: Option<DID>,
    pub created_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub nonce: Option<u64>,
    pub content: MsgContent,
    pub meta: BTreeMap<String, serde_json::Value>,
}

pub struct MsgRelation {
    pub rel: MsgRelType,
    pub target: ObjId,
    pub key: Option<String>,
}

pub struct MsgMentions {
    pub dids: Vec<DID>,
    pub all: bool,
}

pub struct ReceiptObj {
    pub obj_id: ObjId,
    pub iss: DID,
    pub channel: Option<String>,
    pub iat: u64,
    pub status: ReceiptStatus,
    pub reason: Option<String>,
}

// v1，冻结（§18）
pub struct FeedObject {
    pub kind: FeedKind,
    pub comment_type: Option<FeedCommentType>,
    pub publisher: String,
    pub iat: u64,
    pub nonce: Option<String>,
    pub entry: Option<String>,
    pub content: Option<FeedContent>,
    pub wraps: Option<String>,
    pub references: Vec<FeedReference>,
    pub tags: Vec<String>,
    pub source: Option<FeedSource>,
    pub act: Option<FeedAct>,
    pub link: Option<String>,
    pub publication_category: Option<String>,
    pub base_on: Option<String>,
    pub mentions: Option<FeedMentions>,
    pub meta: BTreeMap<String, serde_json::Value>,
}

// §20–§23：字段见各节，都带 flatten 的 meta
pub struct ProductObject { pub site: String, pub url: String, pub name: String, /* … */ }
pub struct OrderObject { pub site: String, pub order_id: String, pub placed_on: String, pub status: String, pub items: Vec<OrderItem>, /* … */ }
pub struct EventObject { pub uid: String, pub title: String, /* … */ }
pub struct MailObject { pub from: Party, /* … */ }

pub struct ChunkList {
    pub total_size: u64,
    pub body: Vec<ChunkId>,
}

pub struct PackageMeta {
    pub _base: FileObject,
    pub version: String,
    pub version_tag: Option<String>,
    pub deps: HashMap<String, String>,
}
```

## 27. FootprintObject（`cyfoot`）

一个对象只记录一个人对一次到达、离开或到访的陈述。发表时用 `content.type = "footprint"` 的 FeedObject 包裹该对象，`wraps` 指向具体版本。下例是最小正文。

```json
{"v":1,"actor":"did:bns:alice","visit_id":"b7c3e1d8426f4a59941763bc0a5d128f","kind":"arrive","occurred_at_ms":1774658400000,"place":{"name":"樱花园"}}
```

- `actor` 是本人 DID。`visit_id` 为安全随机的 16 字节小写十六进制串。一次访问用 `arrive` 和 `leave` 共用标识与地点快照，或只用一个独立的 `checkin`。再次到访另取标识。
- 可选的 `origin` 记录足迹最初的创建页或创建应用。`url` 和 `app_id` 至少填写一项，也可同时填写。普通网页只需提供 `{"origin":{"url":"https://travel.example/trips/42#visit-7"}}`。`url` 是最长 2048 个字符的 HTTP(S) 绝对网址，须有主机名，不含用户凭据、空白、控制字符或反斜杠。查询参数和片段原样保存，创建方应避免写入临时令牌或带有访问权限的分享链接。
- `app_id`、`workspace_id`、`source_id`、`record_id` 分别标识应用、工作区、来源表和记录。各标识为 1 到 256 个字符的单行字符串，不带首尾空白或控制字符。`origin` 拒绝其他键。来源参与对象摘要，不参与身份键、配对、授权或子项遍历。导入保留原值。来源声明不能证明应用身份，打开网页仍须遵守目标站点的访问控制。
- `occurred_at_ms` 为 0 到 253402300799999 的 UTC Unix 毫秒整数。`tz` 可记录当地时区。`place` 至少给出名称或地址。`geo` 中经纬度最多六位小数，其他测量值最多一位，精度半径非负。
- 可选 `companions` 最多 20 人，每项提供 `name` 和可选 DID。DID 互异并排除本人。`title` 最多 300 字符，`note` 最多 1000 字符。`stamp` 和至多九项互异有序的 `attachments` 只接受 `cyfile`。章可以同时出现在附件中。
- 正文按 RFC 8785 编码，最多 64 KiB。对象 ID 为 `cyfoot:` 加正文 SHA-256 小写十六进制。未知字段只接受顶层 `x_*` 扩展，扩展参与摘要，不参与授权、子项遍历和配对。身份键为 `footprint:` 加规范数组 `["cyfoot", actor, visit_id, kind]` 的 SHA-256 小写十六进制。
- 原始 JSON 和相同 claims 的 JWT 共用 ID。拒绝重复键、显式 null 和不规范的空字段。签名核验另用 `verify_footprint_jwt`，调用方须提供可信的 DID 公钥。签名只确认署名。互操作向量见 WebSDK 的 `tests/footprint_object_vectors.json`。
