//! FeedObject v1 (`cyfeed`, `CYFS 标准对象` §18), frozen.
//!
//! A FeedObject is an announcement: "someone observed something happen". Facts
//! about the thing itself live in the object it wraps; the envelope only says
//! who observed what, when, where, and what happened.
//!
//! Value domains are either closed (`kind`, `comment_type`, `act`: rules depend
//! on them, unknown values are rejected) or open (`content.type`, `source.kind`,
//! `source.section`, `references[].relation`, `publication_category`: unknown
//! values are kept and shown through `content`). Unknown top-level fields land
//! in the flattened `meta` and survive a re-serialization unchanged.

use crate::{
    try_build_named_object_by_json, NamedObject, NdnError, NdnResult, ObjId, OBJ_TYPE_DIR,
    OBJ_TYPE_FILE, OBJ_TYPE_FOOTPRINT,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;

pub const OBJ_TYPE_FEED: &str = "cyfeed";
pub const OBJ_TYPE_PRODUCT: &str = "cyprod";
pub const OBJ_TYPE_ORDER: &str = "cyorder";
pub const OBJ_TYPE_EVENT: &str = "cyevent";
pub const OBJ_TYPE_MAIL: &str = "cymail";

/// Largest FeedObject, in bytes of its JSON (the cross-Zone dispatch default).
pub const FEED_MAX_OBJECT_BYTES: usize = 65536;
/// Largest inline text (`content.text` + `title` + `summary`, in chars); longer bodies are wrapped files.
pub const FEED_MAX_INLINE_TEXT: usize = 8000;
pub const FEED_MAX_MEDIA_PARTS: usize = 9;
/// Tags per dimension: plain tags are topics, `person:<name>` and `place:<name>` carry their dimension.
pub const FEED_TAG_LIMITS: [(&str, usize); 3] = [("topic", 16), ("person", 16), ("place", 4)];
pub const FEED_MAX_TAG_CHARS: usize = 64;
pub const FEED_MAX_MENTIONS: usize = 20;
pub const FEED_MAX_STATUS_TEXT: usize = 40;
pub const FEED_MAX_STATUS_PRESET: usize = 64;
pub const FEED_MAX_SOURCE_NAME: usize = 120;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedKind {
    Post,
    Comment,
}

impl FeedKind {
    pub const ALL: [&'static str; 2] = ["post", "comment"];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedCommentType {
    Text,
    Like,
    Dislike,
    Bookmark,
    Repost,
    Quote,
}

impl FeedCommentType {
    pub const ALL: [&'static str; 6] = ["text", "like", "dislike", "bookmark", "repost", "quote"];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Like => "like",
            Self::Dislike => "dislike",
            Self::Bookmark => "bookmark",
            Self::Repost => "repost",
            Self::Quote => "quote",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "text" => Self::Text,
            "like" => Self::Like,
            "dislike" => Self::Dislike,
            "bookmark" => Self::Bookmark,
            "repost" => Self::Repost,
            "quote" => Self::Quote,
            _ => return None,
        })
    }

    /// Switch-like interactions: one logical state per (publisher, target, type).
    pub fn is_toggle(self) -> bool {
        matches!(self, Self::Like | Self::Dislike | Self::Bookmark | Self::Repost)
    }
}

/// What happened to the wrapped thing, decided by mechanical comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedAct {
    Added,
    Changed,
    Removed,
}

impl FeedAct {
    pub const ALL: [&'static str; 3] = ["added", "changed", "removed"];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Changed => "changed",
            Self::Removed => "removed",
        }
    }
}

/// `content.type`, an open value domain: unknown values are kept verbatim.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FeedContentType {
    Files,
    Text,
    Image,
    Video,
    Audio,
    Article,
    Link,
    Product,
    Order,
    Event,
    Footprint,
    Email,
    Unknown(String),
}

impl FeedContentType {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Files => "files",
            Self::Text => "text",
            Self::Image => "image",
            Self::Video => "video",
            Self::Audio => "audio",
            Self::Article => "article",
            Self::Link => "link",
            Self::Product => "product",
            Self::Order => "order",
            Self::Event => "event",
            Self::Footprint => "footprint",
            Self::Email => "email",
            Self::Unknown(value) => value.as_str(),
        }
    }

    pub fn is_known(&self) -> bool {
        !matches!(self, Self::Unknown(_))
    }

    /// The `wraps` this content type requires (`None` in the list allows no `wraps`).
    /// `None` for a type that names no wrapped object.
    fn wraps_rule(&self) -> Option<&'static [Option<&'static str>]> {
        match self {
            Self::Product => Some(&[None, Some(OBJ_TYPE_PRODUCT)]),
            Self::Order => Some(&[Some(OBJ_TYPE_ORDER)]),
            Self::Event => Some(&[Some(OBJ_TYPE_EVENT)]),
            Self::Footprint => Some(&[Some(OBJ_TYPE_FOOTPRINT)]),
            Self::Email => Some(&[Some(OBJ_TYPE_MAIL)]),
            Self::Article => Some(&[None, Some(OBJ_TYPE_FILE), Some(OBJ_TYPE_DIR)]),
            _ => None,
        }
    }
}

impl From<&str> for FeedContentType {
    fn from(value: &str) -> Self {
        match value {
            "files" => Self::Files,
            "text" => Self::Text,
            "image" => Self::Image,
            "video" => Self::Video,
            "audio" => Self::Audio,
            "article" => Self::Article,
            "link" => Self::Link,
            "product" => Self::Product,
            "order" => Self::Order,
            "event" => Self::Event,
            "footprint" => Self::Footprint,
            "email" => Self::Email,
            other => Self::Unknown(other.to_string()),
        }
    }
}

impl Serialize for FeedContentType {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for FeedContentType {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Ok(Self::from(value.as_str()))
    }
}

/// The ObjTypes of the noun objects a FeedObject announces.
pub const FEED_NOUN_TYPES: [&str; 5] = [OBJ_TYPE_PRODUCT, OBJ_TYPE_ORDER, OBJ_TYPE_EVENT, OBJ_TYPE_MAIL, OBJ_TYPE_FOOTPRINT];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedMediaPart {
    pub object: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alt: Option<String>,
}

/// The publisher's status carried on a post: a preset of the system list and/or a short text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedUserStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// What the announcement shows: a description of what happened, not the thing itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedContent {
    #[serde(rename = "type")]
    pub content_type: FeedContentType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cover: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub media: Vec<FeedMediaPart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_status: Option<FeedUserStatus>,
}

impl FeedContent {
    pub fn new(content_type: FeedContentType, text: Option<String>) -> Self {
        Self {
            content_type,
            text,
            title: None,
            summary: None,
            cover: None,
            media: vec![],
            user_status: None,
        }
    }
}

/// People the object @-mentions (the MsgObject `MsgMentions` shape without `all`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedMentions {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dids: Vec<String>,
}

impl FeedMentions {
    fn is_none_or_empty(value: &Option<Self>) -> bool {
        value.as_ref().map_or(true, |m| m.dids.is_empty())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedReference {
    /// Open value domain; `comment_on` is the one with rules.
    pub relation: String,
    pub object_id: String,
}

/// Where the thing was observed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedSource {
    /// Open value domain (`web`, `rss`, `platform`, ...).
    pub kind: String,
    pub original_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_author: Option<String>,
    /// Display name of the site or source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub captured_at_ms: u64,
    /// Which part of the source it was seen in (`page`, `cart`, `orders`, `calendar`,
    /// `inbox`, ...). Open value domain; only together with `act`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
}

/// The immutable announcement unit. Its ObjId is computed from the claims; a
/// signed one travels as a JWT (`CYFS 标准对象` §5.2) whose claims are this object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeedObject {
    pub kind: FeedKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment_type: Option<FeedCommentType>,
    pub publisher: String,
    /// JWT registered claim, Unix seconds.
    pub iat: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nonce: Option<String>,
    /// Mutable entry: a DID or an `https://` / `cyfs://` URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<FeedContent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wraps: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<FeedReference>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<FeedSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub act: Option<FeedAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_on: Option<String>,
    #[serde(default, skip_serializing_if = "FeedMentions::is_none_or_empty")]
    pub mentions: Option<FeedMentions>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", flatten)]
    pub meta: BTreeMap<String, Value>,
}

/// Top-level keys that `meta` must not use.
pub const FEED_OBJECT_RESERVED_KEYS: &[&str] = &[
    "kind",
    "comment_type",
    "publisher",
    "iat",
    "nonce",
    "entry",
    "content",
    "wraps",
    "references",
    "tags",
    "source",
    "act",
    "link",
    "publication_category",
    "base_on",
    "mentions",
];

fn invalid(message: impl Into<String>) -> NdnError {
    NdnError::InvalidData(message.into())
}

/// `person` / `place` for tags with that prefix, `topic` otherwise.
pub fn feed_tag_dimension(tag: &str) -> &'static str {
    if tag.starts_with("person:") {
        "person"
    } else if tag.starts_with("place:") {
        "place"
    } else {
        "topic"
    }
}

/// The tag without its dimension prefix.
pub fn feed_tag_value(tag: &str) -> &str {
    match feed_tag_dimension(tag) {
        "topic" => tag,
        dimension => &tag[dimension.len() + 1..],
    }
}

pub fn validate_feed_tags(tags: &[String]) -> NdnResult<()> {
    for tag in tags {
        if feed_tag_value(tag).trim().is_empty() || tag.chars().count() > FEED_MAX_TAG_CHARS {
            return Err(invalid(format!("a tag has 1–{FEED_MAX_TAG_CHARS} characters")));
        }
    }
    for (dimension, limit) in FEED_TAG_LIMITS {
        if tags.iter().filter(|t| feed_tag_dimension(t) == dimension).count() > limit {
            return Err(invalid(if dimension == "topic" {
                format!("at most {limit} tags")
            } else {
                format!("at most {limit} {dimension} tags")
            }));
        }
    }
    Ok(())
}

pub fn validate_feed_mentions(dids: &[String]) -> NdnResult<()> {
    if dids.len() > FEED_MAX_MENTIONS {
        return Err(invalid(format!("at most {FEED_MAX_MENTIONS} mentions")));
    }
    let mut seen = std::collections::HashSet::new();
    for did in dids {
        if !did.starts_with("did:") || !seen.insert(did.as_str()) {
            return Err(invalid("mentions are distinct DIDs"));
        }
    }
    Ok(())
}

pub fn validate_feed_user_status(status: &FeedUserStatus) -> NdnResult<()> {
    let text = status.text.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let preset = status.preset.as_deref().filter(|p| !p.is_empty());
    if text.is_none() && preset.is_none() {
        return Err(invalid("a status has a preset or a text"));
    }
    if text.is_some_and(|t| t.chars().count() > FEED_MAX_STATUS_TEXT)
        || preset.is_some_and(|p| p.chars().count() > FEED_MAX_STATUS_PRESET)
    {
        return Err(invalid(format!(
            "a status text has at most {FEED_MAX_STATUS_TEXT} characters"
        )));
    }
    Ok(())
}

pub fn is_http_url(value: &str) -> bool {
    match url::Url::parse(value) {
        Ok(url) => matches!(url.scheme(), "http" | "https") && url.host_str().is_some_and(|h| !h.is_empty()),
        Err(_) => false,
    }
}

/// An ObjId field: `type:hex` or base32, never a URL.
fn parse_obj_ref(field: &str, value: &str) -> NdnResult<ObjId> {
    if value.contains("://") {
        return Err(invalid(format!("{field} must be an ObjId, not a URL")));
    }
    match ObjId::new(value) {
        Ok(id) if !id.obj_type.is_empty() && id.obj_hash.len() == 32 => Ok(id),
        _ => Err(invalid(format!("{field}: invalid ObjId {value:?}"))),
    }
}

/// `did:<method>:<id>`, or an `https://` / `cyfs://` URL with a host. The path
/// layout under the host belongs to whoever serves the entry.
fn valid_entry(entry: &str) -> bool {
    if entry.starts_with("did:") {
        let parts: Vec<&str> = entry.splitn(3, ':').collect();
        return parts.len() == 3 && !parts[1].is_empty() && !parts[2].is_empty();
    }
    match url::Url::parse(entry) {
        Ok(url) => matches!(url.scheme(), "https" | "cyfs") && url.host_str().is_some_and(|h| !h.is_empty()),
        Err(_) => false,
    }
}

/// Floats are refused everywhere in a FeedObject, `meta` included.
pub(crate) fn find_float(value: &Value, path: &str) -> Option<String> {
    match value {
        Value::Number(n) if n.is_f64() => Some(path.to_string()),
        Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(i, item)| find_float(item, &format!("{path}[{i}]"))),
        Value::Object(map) => map.iter().find_map(|(key, item)| {
            find_float(item, &if path.is_empty() { key.clone() } else { format!("{path}.{key}") })
        }),
        _ => None,
    }
}

/// Closed value domains are checked on the received JSON so the message names the field.
fn check_closed(value: &Value, field: &str, allowed: &[&str]) -> NdnResult<()> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(s)) if allowed.contains(&s.as_str()) => Ok(()),
        Some(_) => Err(invalid(format!("{field} must be one of {}", allowed.join(", ")))),
    }
}

impl FeedObject {
    /// Object-level rules (`CYFS 标准对象` §18.4). Deserialization stays lenient;
    /// receivers call this at ingress and reject the object on error.
    pub fn validate(&self) -> NdnResult<()> {
        if !self.publisher.starts_with("did:") {
            return Err(invalid("publisher must be a DID"));
        }
        match (self.kind, self.comment_type) {
            (FeedKind::Post, Some(_)) => return Err(invalid("a post has no comment_type")),
            (FeedKind::Comment, None) => return Err(invalid("a comment needs comment_type")),
            _ => {}
        }
        if let Some(entry) = &self.entry {
            if !valid_entry(entry) {
                return Err(invalid("entry must be a DID or an https:// / cyfs:// URL"));
            }
        }
        let wraps = self.wraps.as_deref().map(|w| parse_obj_ref("wraps", w)).transpose()?;
        if let Some(base_on) = &self.base_on {
            parse_obj_ref("base_on", base_on)?;
        }
        for reference in &self.references {
            if reference.relation.is_empty() {
                return Err(invalid("reference relation is empty"));
            }
            parse_obj_ref("references.object_id", &reference.object_id)?;
        }
        if let Some(content) = &self.content {
            if content.content_type.as_str().is_empty() {
                return Err(invalid("content.type is empty"));
            }
            if let Some(cover) = &content.cover {
                parse_obj_ref("content.cover", cover)?;
            }
            if content.media.len() > FEED_MAX_MEDIA_PARTS {
                return Err(invalid(format!("at most {FEED_MAX_MEDIA_PARTS} media parts")));
            }
            for media in &content.media {
                parse_obj_ref("content.media.object", &media.object)?;
            }
            if let Some(status) = &content.user_status {
                validate_feed_user_status(status)?;
            }
            let inline = [&content.text, &content.title, &content.summary]
                .into_iter()
                .flatten()
                .map(|s| s.chars().count())
                .sum::<usize>();
            if inline > FEED_MAX_INLINE_TEXT {
                return Err(invalid(format!(
                    "inline content exceeds {FEED_MAX_INLINE_TEXT} characters; wrap a file instead"
                )));
            }
            let wraps_type = wraps.as_ref().map(|w| w.obj_type.as_str());
            let matches = match content.content_type.wraps_rule() {
                Some(allowed) => allowed.contains(&wraps_type),
                None => !content.content_type.is_known()
                    || wraps_type.map_or(true, |t| !FEED_NOUN_TYPES.contains(&t)),
            };
            if !matches {
                return Err(invalid(format!(
                    "content.type {} does not match wraps {}",
                    content.content_type.as_str(),
                    wraps_type.unwrap_or("(none)")
                )));
            }
        }
        if let Some(link) = &self.link {
            if !is_http_url(link) {
                return Err(invalid("link must be an http(s) URL"));
            }
        }
        if let Some(source) = &self.source {
            if source.kind.is_empty() {
                return Err(invalid("source.kind is empty"));
            }
            if !is_http_url(&source.original_url) {
                return Err(invalid("source.original_url must be an http(s) URL"));
            }
            if source
                .name
                .as_ref()
                .is_some_and(|n| n.trim().is_empty() || n.chars().count() > FEED_MAX_SOURCE_NAME)
            {
                return Err(invalid(format!("source.name has 1–{FEED_MAX_SOURCE_NAME} characters")));
            }
            if let Some(section) = &source.section {
                if section.is_empty() {
                    return Err(invalid("source.section is empty"));
                }
                if self.act.is_none() {
                    return Err(invalid("source.section is only allowed with act"));
                }
            }
        }
        if let Some(act) = self.act {
            if self.source.is_none() || self.wraps.is_none() {
                return Err(invalid("act requires source and wraps"));
            }
            if act != FeedAct::Added && self.base_on.is_none() {
                return Err(invalid(format!("act {} requires base_on", act.as_str())));
            }
        }
        if self.publication_category.as_deref() == Some("") {
            return Err(invalid("publication_category is empty"));
        }
        validate_feed_tags(&self.tags)?;
        if let Some(mentions) = &self.mentions {
            validate_feed_mentions(&mentions.dids)?;
        }
        let comment_on = self.references.iter().filter(|r| r.relation == "comment_on").count();
        let has_text = self
            .content
            .as_ref()
            .and_then(|c| c.text.as_ref())
            .is_some_and(|t| !t.trim().is_empty());
        match self.comment_type {
            Some(FeedCommentType::Text) => {
                if comment_on != 1 {
                    return Err(invalid("a text comment references exactly one comment_on target"));
                }
                if !has_text {
                    return Err(invalid("a text comment needs text"));
                }
            }
            Some(FeedCommentType::Like) | Some(FeedCommentType::Dislike) | Some(FeedCommentType::Bookmark) => {
                if comment_on != 1 || self.wraps.is_some() {
                    return Err(invalid(
                        "a like/dislike/bookmark references exactly one comment_on target",
                    ));
                }
            }
            Some(FeedCommentType::Repost) => {
                if self.wraps.is_none() {
                    return Err(invalid("a repost wraps its target"));
                }
            }
            Some(FeedCommentType::Quote) => {
                if self.wraps.is_none() || !has_text {
                    return Err(invalid("a quote wraps its target and carries text"));
                }
            }
            None => {
                if self.content.is_none() && self.wraps.is_none() {
                    return Err(invalid("a post is self-contained or wraps an object"));
                }
            }
        }
        if let Some(key) = self.meta.keys().find(|k| FEED_OBJECT_RESERVED_KEYS.contains(&k.as_str())) {
            return Err(invalid(format!("feed meta key '{key}' is reserved")));
        }
        for (key, value) in &self.meta {
            if find_float(value, key).is_some() {
                return Err(invalid("floating point numbers are not allowed"));
            }
        }
        let size = serde_json::to_vec(self).map(|v| v.len()).unwrap_or(usize::MAX);
        if size > FEED_MAX_OBJECT_BYTES {
            return Err(invalid("object too large"));
        }
        Ok(())
    }

    /// Parse a received FeedObject JSON (or JWT claims), validate it and make
    /// sure it re-serializes to the same canonical JSON. Returns the ObjId
    /// computed from `value` itself.
    pub fn from_json_value_checked(value: Value) -> NdnResult<(Self, ObjId)> {
        if !value.is_object() {
            return Err(invalid("a FeedObject is a JSON object"));
        }
        if find_float(&value, "").is_some() {
            return Err(invalid("floating point numbers are not allowed"));
        }
        check_closed(&value, "kind", &FeedKind::ALL)?;
        check_closed(&value, "comment_type", &FeedCommentType::ALL)?;
        check_closed(&value, "act", &FeedAct::ALL)?;
        let (obj_id, _) = try_build_named_object_by_json(OBJ_TYPE_FEED, &value)?;
        let feed: FeedObject = serde_json::from_value(value)
            .map_err(|e| NdnError::DecodeError(format!("invalid FeedObject: {e}")))?;
        feed.validate()?;
        let normalized = serde_json::to_value(&feed)
            .map_err(|e| NdnError::InvalidData(format!("serialize FeedObject failed: {e}")))?;
        let (normalized_id, _) = try_build_named_object_by_json(OBJ_TYPE_FEED, &normalized)?;
        if normalized_id != obj_id {
            return Err(invalid("FeedObject JSON is not in canonical form"));
        }
        Ok((feed, obj_id))
    }

    pub fn mentions_did(&self, did: &str) -> bool {
        self.mentions.as_ref().is_some_and(|m| m.dids.iter().any(|d| d == did))
    }

    /// The object a comment or interaction is about: the wrapped object for
    /// reposts and quotes, otherwise the `comment_on` reference.
    pub fn comment_target(&self) -> Option<&str> {
        match self.comment_type {
            Some(FeedCommentType::Repost) | Some(FeedCommentType::Quote) => self.wraps.as_deref(),
            Some(_) => self
                .references
                .iter()
                .find(|r| r.relation == "comment_on")
                .map(|r| r.object_id.as_str()),
            None => None,
        }
    }

    /// The objects this announcement fixes as its content: the wrapped object,
    /// the cover and the media parts. `base_on` and `references` point at other
    /// announcements and are not content.
    pub fn child_objs(&self) -> Vec<ObjId> {
        let content = self.content.as_ref();
        self.wraps
            .iter()
            .chain(content.and_then(|c| c.cover.as_ref()))
            .chain(content.into_iter().flat_map(|c| c.media.iter().map(|m| &m.object)))
            .filter_map(|id| ObjId::new(id).ok())
            .collect()
    }
}

impl NamedObject for FeedObject {
    fn get_obj_type() -> &'static str {
        OBJ_TYPE_FEED
    }
}

#[cfg(test)]
#[path = "feedobj_tests.rs"]
mod tests;
