# CYFS协议现有标准对象

本文档只统计当前仓库里已经有具体结构定义、编码逻辑，或者可以直接给出实例的 CYFS 标准对象。

- 统一“编码后写文件，再从文件解码”的回环测试已经覆盖：
  - `cyfile` / `cypath` / `cyinc` / `cyrel` / `cyact` / `cymsg` / `cyrece` / `pkg`
- 对应测试：
  - `src/ndn-lib/src/object.rs` 中的 `test_non_chunk_named_object_file_roundtrip`
  - `src/package-lib/src/meta.rs` 中的 `test_package_meta_file_roundtrip`

## 1. 当前已实现的标准对象

| ObjType | Rust类型 | 说明 | 文件回环测试 |
| --- | --- | --- | --- |
| `cyfile` | `FileObject` | 文件对象 | 是 |
| `cydir` | `DirObject` | 目录对象 | 否，单独有 `gen_obj_id()` |
| `cypath` | `PathObject` | 路径映射对象 | 是 |
| `cyinc` | `InclusionProof` | 收录证明 | 是 |
| `cyrel` | `RelationObject` | 对象关系 | 是 |
| `cyact` | `ActionObject` | 行为对象 | 是 |
| `cymsg` | `MsgObject` | 消息对象 | 是 |
| `cyrece` | `ReceiptObj` | 投递回执对象 | 是 |
| `cyfeed` | `FeedObject` | 宣告（信封），v1 冻结 | 否，用测试向量验证 |
| `cyprod` | `ProductObject` | 商品 | 否，用测试向量验证 |
| `cyorder` | `OrderObject` | 订单 | 否，用测试向量验证 |
| `cyevent` | `EventObject` | 活动与日程 | 否，用测试向量验证 |
| `cymail` | `MailObject` | 电子邮件 | 否，用测试向量验证 |
| `cymap` | `SimpleObjectMap` | 简单对象映射容器 | 否，作为容器组件使用 |
| `clist` | `ChunkList` | 简单 ChunkList | 否，属于 Chunk 相关对象 |
| `pkg` | `PackageMeta` | 包元数据对象 | 是 |

说明：当前实现没有 `cymsgr` / `MsgReceiptObj`。旧文档或草案里出现的消息回执类型已经被当前 `cyrece` / `ReceiptObj` 取代。

## 2. 非 Chunk NamedObject 实际实例

下面的内容直接来自当前新增测试打印出的 `objid:objjson` 结果，可作为最小可用实例。

### 2.1 `cyfile` / `FileObject`

```text
cyfile:7d28f1f3c4f9405ea9812bd6db6d7d25986c8c678fc12f1de4cd6222852700ed:{"author":"alice","content":"mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5","create_time":1700000000,"last_update_time":1700000120,"mime":"text/plain","name":"hello.txt","size":12}
```

### 2.2 `cypath` / `PathObject`

```text
cypath:b521d401720124f900410e86079ee5a0fee1a1959bce4f74e8240e7281d6adaf:{"exp":1700086600,"iat":1700000200,"path":"/repo/apps/demo","target":"cyfile:1234567890abcdef"}
```

### 2.3 `cyinc` / `InclusionProof`

```text
cyinc:8b3dcc5e386d81cf636dcaff5ebb9a470aa332fd21dfb2c1669e3c2279e58299:{"collection":["docs","featured"],"content_id":"cyfile:1234567890abcdef","content_obj":{"content":"mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5","name":"hello.txt","size":12},"curator":"did:web:curator.example.com","editor":["did:web:editor.example.com"],"exp":1703110300,"iat":1700000300,"meta":{"comment":"stable","score":9.6},"rank":88,"review_url":"https://curator.example.com/review/hello.txt"}
```

### 2.4 `cyrel` / `RelationObject`

```text
cyrel:c79bd4eee65382062625c86ad5c9845882743dc5fe125a74798b40167cae0461:{"exp":1700086800,"iat":1700000400,"note":"excerpt","range":{"end":12,"start":0},"relation":"part_of","source":"cyfile:1234567890abcdef","target":"sha256:1122334455667788"}
```

### 2.5 `cyact` / `ActionObject`

```text
cyact:3dcf493420e0d82f36e9c3ea4484c3cc29b5001694354d05b03199f14d88dcef:{"action":"viewed","base_on":"cyact:cccccccccccccccc","details":{"device":"desktop","source":"unit-test"},"exp":1700086900,"iat":1700000500,"subject":"cyfile:aaaaaaaaaaaaaaaa","target":"cymsg:bbbbbbbbbbbbbbbb"}
```

### 2.6 `cymsg` / `MsgObject`

MsgObject v2 实例（群的具名会话 `release`，提及 Bob），与《CYFS 标准对象》§16.8 第一个示例相同。

```text
cymsg:535396821c77ebea40eb91725b6523a7e60e5544f10c1052d34903a5d1de28dc:{"content":{"content":"{\"status\":\"ok\"}","format":"application/json","machine":{"data":{"level":3,"urgent":true},"intent":"sync"},"refs":[{"label":"attachment","role":"input","target":{"obj_id":"cyfile:1234567890abcdef","type":"data_obj","uri_hint":"cyfs://hello.txt"}}],"title":"Hello"},"created_at_ms":1700000000000,"expires_at_ms":1700086400000,"from":"did:web:alice.example.com","kind":"group_msg","lang":"zh-CN","mentions":{"dids":["did:web:bob.example.com"]},"nonce":7,"priority":1,"thread":{"correlation_id":"corr-001","reply_to":"cymsg:010203040506","topic":"发布准备"},"to":["did:web:team.example.com"],"to_session":"release","workspace":"did:web:workspace.example.com"}
```

### 2.7 `cyrece` / `ReceiptObj`

```text
cyrece:f7564f5b1ceed3ff854d5413034a67d51149a515ef8a46f3e8ff1d583d13ca72:{"channel":"group","iat":1700000100000,"iss":"did:web:inbox.example.com","obj_id":"cymsg:010203040506","reason":"delivered","status":"accepted"}
```

### 2.8 `pkg` / `PackageMeta`

```text
pkg:368aa598c5e58c225c149f5e15a59cf548be23ddf6871456adad28519753727e:{"author":"alice","channel":"nightly","content":"mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5","create_time":1700000000,"deps":{"demo.dep":">=0.9.0"},"exp":1700086400,"last_update_time":1700000100,"name":"demo.pkg","owner":"did:bns:buckyos.ai","size":4096,"version":"1.2.3","version_tag":"stable"}
```

### 2.9 `cyfeed` / `FeedObject`

购物车里的商品降价了（`act: changed`，《CYFS 标准对象》§18.7 的示例）。

```text
cyfeed:c65e6cc4a70feddb48e1e136bed4b3f0e2517e32672f89140d48a67f4833726b:{"act":"changed","base_on":"cyfeed:f4f1ff5154a72d0acaeee42675d8af5fb3d76d9bebf8e6e19153a1e0e149c584","content":{"cover":"cyfile:2121212121212121212121212121212121212121212121212121212121212121","summary":"$159 → $129","title":"Trail Jacket","type":"product"},"iat":1796300000,"kind":"post","link":"https://shop.example.com/products/trail-jacket?variant=48213","publisher":"did:bns:alice","source":{"captured_at_ms":1796300000000,"kind":"web","name":"Northpeak","original_url":"https://shop.example.com/products/trail-jacket?variant=48213","section":"cart"},"wraps":"cyprod:4545454545454545454545454545454545454545454545454545454545454545"}
```

### 2.10 `cyprod` / `ProductObject`

```text
cyprod:a10e76c1a43f9c05e899f321ad7c2dbdec2a286ec0259a7856a3921916e342d4:{"brand":"Northpeak","category":"Outdoor > Jackets","gtin":"00812345678901","images":["cyfile:2121212121212121212121212121212121212121212121212121212121212121","cyfile:2222222222222222222222222222222222222222222222222222222222222222"],"lang":"en","mpn":"NP-TJ-26","name":"Trail Jacket","offer":{"availability":"in_stock","condition":"new","list_price":{"amount":15900,"currency":"USD"},"price":{"amount":12900,"currency":"USD"},"seller":"Northpeak Outfitters","shipping":{"amount":0,"currency":"USD"}},"rating_permille":920,"site":"shop.example.com","site_id":"48213-BLK-M","url":"https://shop.example.com/products/trail-jacket?variant=48213","variant":{"Color":"Black","Size":"M"}}
```

### 2.11 `cyorder` / `OrderObject`

```text
cyorder:b660b859b7dc0efcaf2501d1f3e4f062caef067956b2b2a30ededf14fd949e40:{"bill_to":{"name":"Owner Example","place":{"address":"100 Example St Apt 4","country":"US"}},"buyer":{"email":"owner@example.com","name":"Owner Example"},"charges":[{"amount":{"amount":15900,"currency":"USD"},"kind":"subtotal","label":"Items"},{"amount":{"amount":0,"currency":"USD"},"kind":"shipping","label":"Shipping & handling"},{"amount":{"amount":1120,"currency":"USD"},"kind":"tax","label":"Estimated tax"},{"amount":{"amount":500,"currency":"USD"},"kind":"discount","label":"Promotion applied"}],"documents":[{"issued_on":"2026-12-06","kind":"invoice","name":"Invoice.pdf","number":"INV-2026-0042","object":"cyfile:3131313131313131313131313131313131313131313131313131313131313131"}],"items":[{"condition":"new","image":"cyfile:2121212121212121212121212121212121212121212121212121212121212121","name":"Trail Jacket","quantity":1,"return_by":"2027-01-05","review_url":"https://shop.example.com/review/48213","site_id":"48213-BLK-M","total":{"amount":12900,"currency":"USD"},"unit_price":{"amount":12900,"currency":"USD"},"url":"https://shop.example.com/products/trail-jacket?variant=48213","variant":{"Color":"Black","Size":"M"}},{"name":"Wool Socks","quantity":2,"seller":{"name":"Sock Co"},"status":"returned","unit_price":{"amount":1500,"currency":"USD"}}],"notes":"Leave at the front desk.\nThank you!","order_id":"112-3456789-0123456","payments":[{"amount":{"amount":16520,"currency":"USD"},"last4":"4242","method":"Visa"}],"placed_on":"2026-12-06","refunds":[{"amount":{"amount":3000,"currency":"USD"},"items":[1],"on":"2026-12-20","reason":"Wrong size"}],"seller":{"name":"Northpeak Outfitters","url":"https://shop.example.com/sellers/np"},"ship_to":{"name":"Owner Example","phone":"+1-510-555-0100","place":{"address":"100 Example St Apt 4","country":"US","locality":"Fremont","postal_code":"94538","region":"CA"}},"shipments":[{"carrier":"UPS","expected_on":"2026-12-10","items":[0],"shipped_on":"2026-12-07","status":"shipped","tracking":"1Z999AA10123456784","tracking_url":"https://www.ups.com/track?tracknum=1Z999AA10123456784"}],"site":"shop.example.com","status":"shipped","total":{"amount":16520,"currency":"USD"},"url":"https://shop.example.com/orders/112-3456789-0123456"}
```

### 2.12 `cyevent` / `EventObject`

公开活动，`place.geo` 是浮点数（与 `cyfile` 的 `geo` 同规则）。

```text
cyevent:68d088c96c2fec425db5b6949cbd22831c001532c7a7bbc6c28027d0ab369301:{"attendance":"offline","body":"cyfile:4141414141414141414141414141414141414141414141414141414141414141","categories":["Home & Lifestyle"],"end":"2026-12-12T21:00:00","images":["cyfile:4242424242424242424242424242424242424242424242424242424242424242"],"lang":"en","organizer":{"name":"Bay Area Gardeners","url":"https://www.eventbrite.com/o/bay-area-gardeners-1"},"performers":[{"name":"Dana Lee","role":"speaker"}],"place":{"address":"40204 Paseo Padre Pkwy, Fremont, CA 94538","country":"US","geo":{"lat":37.548271,"lon":-121.988572},"name":"Fremont Community Center"},"start":"2026-12-12T18:30:00","status":"confirmed","summary":"Bring a cutting to swap.","tickets":[{"availability":"in_stock","name":"General Admission","price":{"amount":0,"currency":"USD"}}],"title":"Bay Area Home Gardening Meetup","tz":"America/Los_Angeles","uid":"eventbrite.com/1234567890","url":"https://www.eventbrite.com/e/home-gardening-meetup-tickets-1234567890"}
```

### 2.13 `cymail` / `MailObject`

```text
cymail:2320e08c30a8305ac9c992e4f5c9c94f224feba887680f2f6c80c35f2a1bfbe6:{"attachments":[{"mime":"image/jpeg","name":"plot.jpg","object":"cyfile:5353535353535353535353535353535353535353535353535353535353535353","size":183021},{"cid":"logo@example.com","mime":"image/png","object":"cyfile:5454545454545454545454545454545454545454545454545454545454545454","size":2048},{"mime":"video/quicktime","name":"video.mov","size":92000000}],"cc":[{"email":"bob@example.com"}],"date_ms":1796300000000,"from":{"email":"alice@example.com","name":"Alice Example"},"html":"cyfile:5151515151515151515151515151515151515151515151515151515151515151","in_reply_to":"<CAF=example-1200@mail.example.com>","lang":"en","list_id":"<gardeners.lists.example.com>","message_id":"<CAF=example-1234@mail.example.com>","raw":"cyfile:5252525252525252525252525252525252525252525252525252525252525252","references":["<CAF=example-1100@mail.example.com>","<CAF=example-1200@mail.example.com>"],"reply_to":[{"email":"replies@example.com"}],"subject":"Re: Garden meetup photos","text":"Hi,\n\nPhotos attached.\n\n— Alice","to":[{"email":"owner@example.com","name":"Owner"}]}
```

以上五个实例取自测试向量（`feedobj_tests.rs`、`record_tests.rs`），ObjId 由测试验证。

## 3. 已实现的容器/Chunk相关对象实例

这些对象当前仓库里已有结构和编码逻辑，但不在本次“非 Chunk NamedObject 文件回环测试”的范围内。

### 3.1 `cydir` / `DirObject`

```json
{
  "name": "root",
  "create_time": 1700000000,
  "last_update_time": 1700000120,
  "total_size": 12,
  "file_count": 1,
  "file_size": 12,
  "body": {
    "hello.txt": {
      "obj_type": "cyfile",
      "body": {
        "author": "alice",
        "content": "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5",
        "create_time": 1700000000,
        "last_update_time": 1700000120,
        "mime": "text/plain",
        "name": "hello.txt",
        "size": 12
      }
    }
  }
}
```

说明：`DirObject::gen_obj_id()` 计算时会先把 `body` 中的真实对象归一化为子对象 `ObjId` 字符串，再计算目录自身 `ObjId`。

### 3.2 `cymap` / `SimpleObjectMap`

```json
{
  "body": {
    "hello.txt": "cyfile:7d28f1f3c4f9405ea9812bd6db6d7d25986c8c678fc12f1de4cd6222852700ed",
    "note": {
      "obj_type": "cymsg",
      "body": {
        "from": "did:web:alice.example.com",
        "to": [
          "did:web:bob.example.com"
        ],
        "kind": "chat",
        "content": {
          "title": "Hello",
          "content": "hi"
        }
      }
    }
  }
}
```

### 3.3 `clist` / `ChunkList`

```json
[
  "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5",
  "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5"
]
```

说明：`ChunkList::gen_obj_id()` 不是普通 JSON 对象哈希，而是先对数组内容求 `clist` 基础哈希，再把总长度编码到 `ObjId` 中。

## 4. 当前只保留 ObjType，尚无独立实例结构的类型

以下类型码仍在 `src/ndn-lib/src/lib.rs` 中启用，但当前仓库里没有稳定、可直接举例的独立结构定义，本文不强行给伪实例：

- `cypack`
- `cylist`

后续如果这些类型补齐了结构体和编码入口，应当把本文升级为“实例文档”，并同步补上对应的回环测试。

## 5. 历史草案中已删除或未启用的类型

以下类型名只在注释、旧文档或历史草案中出现，当前仓库没有启用对应 ObjType 常量，也没有稳定实现；不应在当前协议实例中继续使用：

- `cytrie`
- `cytrie-s`
- `cymap-mtp`
- `cylist-mtree`
- `cl`
- `clist-fix`
- `cl-sf`
