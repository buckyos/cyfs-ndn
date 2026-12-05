# ndn_dir_server

类似传统的static dir http server,通过简单配置，就可以构造一个支持cyfs://的 http server

## 初始化
- 语义根目录
- NamedStoreMgr配置路径
- 模式：LocalLink or InStore
- URL路径前缀 比如/ndn/readme -> /readme
- 是否支持域名里的objid发现
- 可选的私钥，用来构造path-obj jwt

## 支持 O-Link
通过NamedStoreMgr作为底层，直接支持O-Link

## 支持R-Link
核心逻辑：如果在语义根目录下存在
/readme.txt
/readme.txt.cyobj  （包含对象化后的信息，和必要的path-object-jwt)

则: readme.cyobj是readme.txt对象化后的信息，可以用来构造cyfs://所需要的必要信息
通过 /ndn/readme.txt 可以访问

管理员可以随意把文件/目录复制到该目录，该ndn_dir_server会定期自动进行对象化（更新xxxx.cyobj)
根据模式的不同，会选择是否保留原始文件
选择 LocalLink模式：保留 ，选择InStore模式，原始文件在保存到NamedStoreMgr中后，会被删除

文件在自动对象化的过程中，会向根目录寻找 object.template,根据obj-type找到模板（只作用于单独的文件，见下）

## 文件内容的分块
文件按 32 MiB（`CHUNK_DEFAULT_SIZE`）切成连续的 `mix256` chunk：

- 空文件：`content` 为空串，没有 chunk。
- 不超过 32 MiB：`content` 是唯一那个 chunk 的 id。
- 超过 32 MiB：`content` 是 chunk list（`clist:`）的 id；各块 32 MiB，最后一块是余下的部分。clist 对象存入 NamedStoreMgr。
- LocalLink 模式不复制数据：每个 chunk 以 Local Link 登记为原文件的一段（`ChunkLocalInfo` 带 range，qcid 按整个文件计算）。InStore 模式把各段写入 NamedStoreMgr。

单独的文件（不在对象化目录里）也按这个规则分块。超过 32 MiB 的单独文件以前是一个整文件 chunk，现在是 clist；不超过 32 MiB 的文件 id 不变。

### object.template格式
`object.template` 只在语义根目录读取一次，作用于本次扫描中所有自动对象化的**单独文件**。按 obj-type 查找模板，只读取对应对象里的 `meta` 字段作为默认元数据。

```json
{
  "cyfile": {
    "meta": {
      "content_type": "application/octet-stream",
      "tags": ["example"]
    }
  }
}
```

- `cyfile.meta` 会应用到单独文件自动生成的 `FileObject`。`meta` 必须是 JSON object，其中的 key/value 原样写入目标对象。
- 文件对象的 `meta` 在 `FileObject` 序列化时是 flatten 的：`cyfile.meta` 里的字段会出现在 `obj_json` 顶层，而不是嵌套在 `meta` 字段下。
- 模板中的其它字段不会被合并到对象中。`cydir` 段不再使用：对象化目录是 PIKG `dir` 形式，目录和其中的文件都不带模板元数据。
- 模板变化会刷新单独文件的 sidecar，不刷新目录。

## 文件夹的自动对象化
默认文件夹不会对象化（而是作为语义路径存在），但如果文件夹的根目录有 dirobj.meta, 则说明用户希望该文件夹变成一个对象
比如 存在 /images/v2002/a.iso, /images/dirobj.meta
此时对象化后，如果模式为InStore 只会有 /images.cyobj

对象化目录的结果是 PIKG `dir` 形式的对象闭包。它与 buckyos `PikgDirContent::from_local_dir` 和 websdk `pikg.buildDirClosure` 对同样文件给出的 id 相同，因此可以直接作为本地模型等 PIKG 包的下载服务：

- `DirObject` 只有 `name`、`total_size`、`file_count`、`file_size`、`body`，`create_time`、`last_update_time` 为 0，没有 `meta`。`body` 里的每个子项都是对象 id（`cyfile:…` 或 `cydir:…`），不内联对象。
- 子 `FileObject` 只有 `name`、`size`、`content`，时间为 0；不加 MIME、媒体元数据或模板元数据。
- 子目录同样是 `DirObject`，`name` 为子目录名。
- 闭包中的每个 cydir、cyfile、clist 都存入 NamedStoreMgr，可以按 id 取：`GET <prefix>/<obj id>?resp=raw`。每个 chunk 也可以按 id 取：`GET <prefix>/<chunk id>`。
- id 只取决于名字、目录结构和内容：同样的文件放在另一个路径下、mtime 不同，得到同一个 cydir id。
- 根 `DirObject` 的 `name` 是 `dirobj.meta` 里的 `"name"`，没有时是目录自己的名字。
- 不进入闭包的条目（按名字，在任何一层都一样；先按名字跳过，不看它是什么）：
  - 以 `.` 开头的条目（如 `.DS_Store`、`._*`、`.git`、`.cache`、`.Trashes`、`.Spotlight-V100`）
  - `*.cyobj`、`dirobj.meta`、`object.template`
  - 文件管理器留下的：`__MACOSX`、`Thumbs.db`、`ehthumbs.db`、`desktop.ini`、`$RECYCLE.BIN`、`System Volume Information`（大小写要完全相同）
  - 指向文件的符号链接按文件处理；其他符号链接和特殊文件跳过
- 名字不是 UTF-8 或含 `\` 的条目会让整个目录对象化失败。
- websdk 的 `buckyos pikg build --content-dir`（模型 App 就地算权重的 `cydir`）用同一份名单；会让两边读法不同的条目（指向目录的符号链接、特殊文件）它直接拒绝。`from_local_dir` 和 `pikg.buildDirClosure` 不跳过任何名字，所以要和它们 id 一致，目录里不要放上面这些条目。
- 扫描器用目录签名判断是否需要刷新：签名覆盖闭包内各条目的相对路径、类型、大小、mtime 和 `dirobj.meta` 的内容。只改 mtime 会重新计算，但 id 不变。

### dirobj.meta格式
`dirobj.meta` 是目录对象化标记，内容可以为空：

```json
{
  "name": "model"
}
```

- `name` 可选，字符串，非空时作为根 `DirObject.name`。
- 其它字段（包括 `meta`）被忽略：PIKG `dir` 形式不带元数据。文件为空、不是合法 JSON 时，按目录名对象化，不会中断。

### 自动生成的.cyobj格式
自动对象化会在源路径旁边写入 `<name>.cyobj` sidecar。该文件不是 `meta` 模板，而是对象化结果记录：

```json
{
  "obj_type": "cyfile",
  "obj_id": "cyfile:...",
  "obj_json": {
    "name": "readme.txt",
    "size": 123,
    "content": "mix256:...",
    "content_type": "text/plain"
  },
  "path_obj_jwt": "...",
  "source_qcid": "...",
  "source_mtime": 1710000000,
  "source_size": 123,
  "source_template_qcid": "tpl:..."
}
```

- `obj_type` 是内嵌对象类型，如 `cyfile` 或 `cydir`。
- `obj_id` 是 `obj_json` 的对象ID。
- `obj_json` 是实际 NamedObject JSON；单独文件的模板元数据会体现在这里。目录的 `obj_json` 是根 `DirObject` 的规范 JSON。
- `path_obj_jwt` 只有配置了签名私钥时才会生成。
- `source_qcid`、`source_mtime`、`source_size` 用于扫描器判断 sidecar 是否需要刷新。目录对象化时 `source_qcid` 保存目录签名，`source_mtime` 为空，`source_size` 为目录总大小。
- `source_template_qcid` 保存单独文件对象化时使用的根目录 `object.template` 签名；模板内容变化时，即使源文件内容未变，也会刷新 sidecar。目录的 sidecar 里该字段为空。

## 添加任意NamedObject
通过手工创建xxx.cyobj,也可以在该路径位置创建任意NamedObject。扫描器把对象化目录之外的每个 `.cyobj` 里的对象存入 NamedStoreMgr，于是它既能按路径取（`/ndn/xxx`），也能按 id 取（`GET <prefix>/<obj id>?resp=raw`）。支持两种写法：

- sidecar 记录（上面的格式，`obj_type` + `obj_json`，可带 `obj_id`）。带了 `obj_id` 时必须与 `obj_json` 算出的 id 一致，否则不发布。
- 裸对象：文件内容就是对象 JSON。对象类型取自文件名，必须命名为 `<name>.<obj type>.cyobj`。比如 PackageMeta 写成 `qwen3-5-4b.pkg.cyobj`，按路径是 `/ndn/qwen3-5-4b.pkg`，按 id 是 `pkg:…`。

对象化目录里的 `.cyobj` 不会被发布。

## ndn-dir-serve
`ndn-toolkit` 带一个可直接运行的例子，用 LocalLink 模式把一个目录作为下载服务：

```
cargo run --release -p ndn-toolkit --example ndn-dir-serve -- \
    --root <dir> --listen 127.0.0.1:<port> --store <dir> [--prefix /ndn] [--scan-interval 60]
```

- `--root` 是语义根目录，`--store` 是 NamedStore 的目录（不存在会创建），`--prefix` 默认 `/ndn`，`--scan-interval` 是重新扫描的秒数（默认 60）。
- 启动时先扫描一次，然后在 stdout 打印 `prefix http://<listen><prefix>`，再按行打印 `<obj id>\t<相对路径>`：每个对象化目录（`cydir:…`）和每个发布的 `.cyobj` 对象，单独文件不打印。日志写到 stderr。
- 之后放进来的目录和对象在下一次扫描时发布，不再打印。
- 发布一个模型：把权重目录放进 `--root`，在里面放 `dirobj.meta`（如 `{"name":"model"}`）。PackageMeta 写成 `--root` 下的 `<name>.pkg.cyobj`，其中 `content` 填打印出来的 cydir id。
- 客户端用 `CyfsNdnClient::pull_dir_resumable(<prefix url>, <cydir id>, …)` 断点续传拉取。
