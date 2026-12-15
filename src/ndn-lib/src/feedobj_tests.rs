//! FeedObject rules and the vectors buckyos-websdk is checked against.
//!
//! `NDN_OBJECT_VECTORS_DIR=<buckyos-websdk>/tests cargo test -p ndn-lib --lib feedobj`
//! writes `feed_object_vectors.json` there: `valid[] { name, object, object_id }`
//! and `invalid[] { name, object, problem }`. `src/ndn_types.ts` must accept and
//! reject the same objects with the same ObjId and a message containing `problem`.

use super::*;
use crate::KnownStandardObject;
use serde_json::{json, Value};

const ARTICLE_URL: &str = "https://news.yahoo.co.jp/articles/0a1b2c3d4e5f60718293a4b5c6d7e8f901234567";
const MD: &str = "cyfile:3333333333333333333333333333333333333333333333333333333333333333";
const PROD_V1: &str = "cyprod:4444444444444444444444444444444444444444444444444444444444444444";
const PROD_V2: &str = "cyprod:4545454545454545454545454545454545454545454545454545454545454545";
const FEED_PREV: &str = "cyfeed:f4f1ff5154a72d0acaeee42675d8af5fb3d76d9bebf8e6e19153a1e0e149c584";
const SHOP_URL: &str = "https://shop.example.com/products/trail-jacket?variant=48213";

fn file(n: u8) -> String {
    format!("cyfile:{}", format!("{n:02x}").repeat(32))
}

fn article() -> Value {
    json!({
        "kind": "post",
        "publisher": "did:bns:alice",
        "iat": 1764001700,
        "content": { "type": "article", "title": "半导体出口新规下月生效，日本设备厂商受影响" },
        "wraps": MD,
        "link": ARTICLE_URL,
        "source": { "kind": "web", "original_url": ARTICLE_URL, "captured_at_ms": 1764001700000u64 }
    })
}

fn product(act: &str) -> Value {
    let mut v = json!({
        "kind": "post",
        "publisher": "did:bns:alice",
        "iat": 1796300000,
        "content": { "type": "product", "title": "Trail Jacket", "summary": "$159 → $129", "cover": file(0x21) },
        "wraps": PROD_V2,
        "link": SHOP_URL,
        "source": { "kind": "web", "original_url": SHOP_URL, "name": "Northpeak", "captured_at_ms": 1796300000000u64, "section": "cart" },
        "act": act
    });
    if act != "added" {
        v["base_on"] = json!(FEED_PREV);
    }
    v
}

fn with(mut v: Value, path: &[&str], value: Value) -> Value {
    let mut at = &mut v;
    for key in &path[..path.len() - 1] {
        at = &mut at[*key];
    }
    let last = path[path.len() - 1];
    if value.is_null() {
        at.as_object_mut().unwrap().remove(last);
    } else {
        at[last] = value;
    }
    v
}

/// `source.original_author` grows until the object's JSON is `bytes` long.
fn sized(bytes: usize) -> Value {
    let base = with(article(), &["source", "original_author"], json!(""));
    let pad = bytes - serde_json::to_vec(&base).unwrap().len();
    with(base, &["source", "original_author"], json!("a".repeat(pad)))
}

fn nine_media() -> Vec<Value> {
    (0..9).map(|i| json!({ "object": file(0x11 + i), "alt": format!("配图 {}", i + 1) })).collect()
}

pub(crate) fn feed_vectors() -> Vec<(&'static str, Value, Result<(), &'static str>)> {
    let title_8000 = "标题".repeat(50) + &"𠮷".repeat(7900);
    let mut media_10 = nine_media();
    media_10.push(json!({ "object": file(0x1a), "alt": "配图 10" }));
    vec![
        ("bare", json!({ "kind": "post", "publisher": "did:bns:alice", "iat": 1764001700, "content": { "type": "article" } }), Ok(())),
        ("minimal", article(), Ok(())),
        (
            "full_9_media",
            with(
                with(
                    with(article(), &["content"], json!({
                        "type": "article",
                        "title": "半导体出口新规下月生效，日本设备厂商受影响",
                        "summary": "政府公布了先进制程设备的出口许可细则，多家设备厂商表示正在评估订单。",
                        "cover": file(0x11),
                        "media": nine_media()
                    })),
                    &["source", "original_author"],
                    json!("共同通信"),
                ),
                &["tags"],
                json!(["科技", "经济", "国际"]),
            ),
            Ok(()),
        ),
        ("tags_16", with(article(), &["tags"], json!((1..=16).map(|i| format!("标签{i}")).collect::<Vec<_>>())), Ok(())),
        (
            "tags_by_dimension",
            with(
                article(),
                &["tags"],
                json!((0..16).map(|i| format!("t{i}")).chain((0..16).map(|i| format!("person:p{i}"))).chain((0..4).map(|i| format!("place:l{i}"))).collect::<Vec<_>>()),
            ),
            Ok(()),
        ),
        (
            "inline_8000",
            with(article(), &["content"], json!({ "type": "article", "title": "标题".repeat(50), "summary": "𠮷".repeat(7900) })),
            Ok(()),
        ),
        ("correction_base_on", with(with(with(article(), &["iat"], json!(1764005300)), &["source", "captured_at_ms"], json!(1764005300000u64)), &["base_on"], json!(FEED_PREV)), Ok(())),
        ("size_65536", sized(65536), Ok(())),
        ("record_added", product("added"), Ok(())),
        ("footprint", json!({"kind":"post","publisher":"did:bns:alice","iat":1,"content":{"type":"footprint"},"wraps":format!("cyfoot:{}", "a".repeat(64))}), Ok(())),
        ("footprint_without_wraps", json!({"kind":"post","publisher":"did:bns:alice","iat":1,"content":{"type":"footprint"}}), Err("content.type footprint does not match wraps (none)")),
        ("footprint_wraps_product", with(product("added"), &["content", "type"], json!("footprint")), Err("content.type footprint does not match wraps cyprod")),
        ("link_wraps_footprint", with(with(article(), &["content", "type"], json!("link")), &["wraps"], json!(format!("cyfoot:{}", "a".repeat(64)))), Err("content.type link does not match wraps cyfoot")),
        ("record_changed", product("changed"), Ok(())),
        ("record_removed", with(product("removed"), &["content", "summary"], json!("从购物车拿掉了")), Ok(())),
        ("article_act_added", with(with(article(), &["act"], json!("added")), &["source", "section"], json!("listing")), Ok(())),
        (
            "seller_card",
            json!({ "kind": "post", "publisher": "did:bns:alice", "iat": 1764001700, "entry": "did:bns:plant-stand",
                    "content": { "type": "product", "title": "Plant stand" }, "link": "https://shop.example.com/p/1", "publication_category": "product" }),
            Ok(()),
        ),
        (
            "comment_like",
            json!({ "kind": "comment", "comment_type": "like", "publisher": "did:bns:bob", "iat": 1,
                    "references": [{ "relation": "comment_on", "object_id": FEED_PREV }] }),
            Ok(()),
        ),
        (
            "comment_dislike",
            json!({ "kind": "comment", "comment_type": "dislike", "publisher": "did:bns:bob", "iat": 1,
                    "references": [{ "relation": "comment_on", "object_id": FEED_PREV }] }),
            Ok(()),
        ),
        ("unknown_content_type", with(with(product("added"), &["content", "type"], json!("flight")), &["wraps"], json!("cyflight:5555555555555555555555555555555555555555555555555555555555555555")), Ok(())),
        ("unknown_section_and_source_kind", with(with(product("added"), &["source", "section"], json!("watchlist")), &["source", "kind"], json!("app")), Ok(())),
        ("unknown_relation", with(article(), &["references"], json!([{ "relation": "translation_of", "object_id": FEED_PREV }])), Ok(())),
        ("unknown_top_level_field", with(with(article(), &["x_reach"], json!({ "views": 3 })), &["x_note"], json!("kept")), Ok(())),
        ("mentions_and_status", with(with(article(), &["mentions"], json!({ "dids": ["did:bns:bob"] })), &["content", "user_status"], json!({ "preset": "swimming" })), Ok(())),
        ("entry_url", with(article(), &["entry"], json!("https://example.org/home/alice/feed/@/garden-0001")), Ok(())),
        ("entry_cyfs_elsewhere", with(article(), &["entry"], json!("cyfs://hs.example.net/u/alice/feed/7")), Ok(())),
        ("wraps_is_url", with(article(), &["wraps"], json!("https://reflow.example.org/_data/md/7eec8758d56a244a.md")), Err("wraps must be an ObjId, not a URL")),
        ("wraps_short_hash", with(article(), &["wraps"], json!("cyfile:1234")), Err("wraps: invalid ObjId")),
        ("base_on_is_url", with(article(), &["base_on"], json!("https://example.org/a")), Err("base_on must be an ObjId, not a URL")),
        ("cover_is_url", with(article(), &["content", "cover"], json!("https://cdn.example.org/a.jpg")), Err("content.cover must be an ObjId, not a URL")),
        ("media_is_url", with(article(), &["content", "media"], json!([{ "object": "https://cdn.example.org/a.jpg", "alt": "配图" }])), Err("content.media.object must be an ObjId, not a URL")),
        ("media_10", with(article(), &["content", "media"], json!(media_10)), Err("at most 9 media parts")),
        ("tags_17", with(article(), &["tags"], json!((1..=17).map(|i| format!("标签{i}")).collect::<Vec<_>>())), Err("at most 16 tags")),
        ("place_tags_5", with(article(), &["tags"], json!((0..5).map(|i| format!("place:l{i}")).collect::<Vec<_>>())), Err("at most 4 place tags")),
        ("link_not_http", with(article(), &["link"], json!("ftp://example.org/a")), Err("link must be an http(s) URL")),
        ("original_url_not_http", with(article(), &["source", "original_url"], json!("ftp://example.org/a")), Err("source.original_url must be an http(s) URL")),
        ("publisher_not_a_did", with(article(), &["publisher"], json!("alice")), Err("publisher must be a DID")),
        ("iat_is_a_float", with(article(), &["iat"], json!(1764001700.5)), Err("floating point numbers are not allowed")),
        ("float_in_meta", with(article(), &["x_score"], json!({ "v": 0.5 })), Err("floating point numbers are not allowed")),
        ("inline_8001", with(article(), &["content"], json!({ "type": "article", "title": title_8000.clone() + "a" })), Err("inline content exceeds 8000 characters")),
        ("size_65537", sized(65537), Err("object too large")),
        ("kind_unknown", with(article(), &["kind"], json!("story")), Err("kind must be one of post, comment")),
        ("comment_type_unknown", with(with(article(), &["kind"], json!("comment")), &["comment_type"], json!("clap")), Err("comment_type must be one of text, like, dislike, bookmark, repost, quote")),
        ("act_unknown", with(product("added"), &["act"], json!("moved")), Err("act must be one of added, changed, removed")),
        ("post_with_comment_type", with(article(), &["comment_type"], json!("like")), Err("a post has no comment_type")),
        ("changed_without_base_on", with(product("changed"), &["base_on"], Value::Null), Err("act changed requires base_on")),
        ("removed_without_base_on", with(product("removed"), &["base_on"], Value::Null), Err("act removed requires base_on")),
        ("act_without_wraps", with(with(product("added"), &["wraps"], Value::Null), &["content", "type"], json!("link")), Err("act requires source and wraps")),
        ("act_without_source", with(product("added"), &["source"], Value::Null), Err("act requires source and wraps")),
        ("section_without_act", with(article(), &["source", "section"], json!("listing")), Err("source.section is only allowed with act")),
        ("product_wraps_order", with(product("added"), &["wraps"], json!("cyorder:4444444444444444444444444444444444444444444444444444444444444444")), Err("content.type product does not match wraps cyorder")),
        ("event_without_wraps", json!({ "kind": "post", "publisher": "did:bns:alice", "iat": 1, "content": { "type": "event", "title": "Meetup" } }), Err("content.type event does not match wraps (none)")),
        ("article_wraps_product", with(article(), &["wraps"], json!(PROD_V1)), Err("content.type article does not match wraps cyprod")),
        ("link_wraps_product", with(product("added"), &["content", "type"], json!("link")), Err("content.type link does not match wraps cyprod")),
        ("entry_ftp", with(article(), &["entry"], json!("ftp://example.org/x")), Err("entry must be a DID or an https:// / cyfs:// URL")),
        ("empty_tags", with(article(), &["tags"], json!([])), Err("FeedObject JSON is not in canonical form")),
        ("null_field", { let mut v = article(); v["base_on"] = Value::Null; v }, Err("FeedObject JSON is not in canonical form")),
        ("empty_mentions", with(article(), &["mentions"], json!({ "dids": [] })), Err("FeedObject JSON is not in canonical form")),
        ("unknown_nested_field", with(article(), &["source", "x_extra"], json!("dropped")), Err("FeedObject JSON is not in canonical form")),
        ("duplicate_mentions", with(article(), &["mentions"], json!({ "dids": ["did:bns:bob", "did:bns:bob"] })), Err("mentions are distinct DIDs")),
        ("empty_status", with(article(), &["content", "user_status"], json!({ "text": " " })), Err("a status has a preset or a text")),
        ("like_without_target", json!({ "kind": "comment", "comment_type": "like", "publisher": "did:bns:bob", "iat": 1 }), Err("a like/dislike/bookmark references exactly one comment_on target")),
        ("quote_without_text", json!({ "kind": "comment", "comment_type": "quote", "publisher": "did:bns:bob", "iat": 1, "wraps": FEED_PREV }), Err("a quote wraps its target and carries text")),
    ]
}

fn check(object: &Value) -> NdnResult<String> {
    FeedObject::from_json_value_checked(object.clone()).map(|(_, id)| id.to_string())
}

#[test]
fn feed_object_vectors() {
    let mut valid = Vec::new();
    let mut invalid = Vec::new();
    for (name, object, expected) in feed_vectors() {
        match (check(&object), expected) {
            (Ok(id), Ok(())) => valid.push(json!({ "name": name, "object": object, "object_id": id })),
            (Err(e), Err(problem)) => {
                assert!(e.to_string().contains(problem), "{name}: {e}");
                invalid.push(json!({ "name": name, "object": object, "problem": problem }));
            }
            (Ok(id), Err(problem)) => panic!("{name} accepted as {id}, expected {problem}"),
            (Err(e), Ok(())) => panic!("{name} refused: {e}"),
        }
    }
    let out = json!({ "valid": valid, "invalid": invalid });
    if let Ok(dir) = std::env::var("NDN_OBJECT_VECTORS_DIR") {
        let path = std::path::Path::new(&dir).join("feed_object_vectors.json");
        std::fs::write(&path, serde_json::to_string_pretty(&out).unwrap() + "\n").unwrap();
    }
}

#[test]
fn vectors_keep_the_ids_homestation_and_spider_had() {
    let ids: std::collections::HashMap<_, _> = feed_vectors()
        .into_iter()
        .filter_map(|(name, object, expected)| expected.ok().map(|_| (name, check(&object).unwrap())))
        .collect();
    assert_eq!(ids["bare"], "cyfeed:8041ee65c7c8a76c07f501c32bb7d30859efca43ef56840f6dbe684b0d77a87b");
    assert_eq!(ids["minimal"], FEED_PREV);
}

#[test]
fn unknown_fields_and_values_survive_a_round_trip() {
    let object = with(with(product("added"), &["content", "type"], json!("flight")), &["x_reach"], json!({ "views": 3 }));
    let object = with(object, &["wraps"], json!("cyflight:5555555555555555555555555555555555555555555555555555555555555555"));
    let (feed, id) = FeedObject::from_json_value_checked(object.clone()).unwrap();
    assert_eq!(feed.content.as_ref().unwrap().content_type, FeedContentType::Unknown("flight".into()));
    assert_eq!(feed.meta["x_reach"], json!({ "views": 3 }));
    let again = serde_json::to_value(&feed).unwrap();
    assert_eq!(again, object);
    assert_eq!(feed.gen_obj_id().0, id);
}

#[test]
fn reserved_meta_keys_are_refused() {
    let mut feed: FeedObject = serde_json::from_value(article()).unwrap();
    feed.meta.insert("wraps".into(), json!("x"));
    assert!(feed.validate().unwrap_err().to_string().contains("feed meta key 'wraps' is reserved"));
}

#[test]
fn children_are_what_it_wraps_and_shows() {
    let object = with(with(product("changed"), &["content", "media"], json!([{ "object": file(0x22) }])), &["references"], json!([{ "relation": "comment_on", "object_id": FEED_PREV }]));
    let (feed, id) = FeedObject::from_json_value_checked(object).unwrap();
    let (_, body) = feed.gen_obj_id();
    let known = KnownStandardObject::from_obj_data(&id, &body).unwrap();
    let children: Vec<String> = known.get_child_objs().unwrap().into_iter().map(|(id, _)| id.to_string()).collect();
    assert_eq!(children, vec![PROD_V2.to_string(), file(0x21), file(0x22)]);
    assert_eq!(feed.comment_target(), None);
}

#[test]
fn comment_targets() {
    let like: FeedObject = serde_json::from_value(feed_vectors().into_iter().find(|v| v.0 == "comment_like").unwrap().1).unwrap();
    assert_eq!(like.comment_target(), Some(FEED_PREV));
    let repost = json!({ "kind": "comment", "comment_type": "repost", "publisher": "did:bns:bob", "iat": 1, "wraps": FEED_PREV });
    let (repost, _) = FeedObject::from_json_value_checked(repost).unwrap();
    assert_eq!(repost.comment_target(), Some(FEED_PREV));
    assert!(FeedCommentType::Like.is_toggle() && !FeedCommentType::Quote.is_toggle());
}
