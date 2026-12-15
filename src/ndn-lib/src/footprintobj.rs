use crate::record_common::*;
use crate::{try_build_named_object_by_json, NamedObject, NdnResult, ObjId};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const OBJ_TYPE_FOOTPRINT: &str = "cyfoot";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FootprintKind {
    Arrive,
    Leave,
    Checkin,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FootprintOrigin {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FootprintObject {
    pub v: u8,
    pub actor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<FootprintOrigin>,
    pub visit_id: String,
    pub kind: FootprintKind,
    pub occurred_at_ms: u64,
    pub place: Place,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tz: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub companions: Vec<Party>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stamp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<String>,
    #[serde(flatten)]
    pub meta: BTreeMap<String, Value>,
}

pub const FOOTPRINT_OBJECT_RESERVED_KEYS: &[&str] = &[
    "v",
    "actor",
    "origin",
    "visit_id",
    "kind",
    "occurred_at_ms",
    "tz",
    "place",
    "companions",
    "stamp",
    "title",
    "note",
    "attachments",
];

fn check_did(did: &str) -> NdnResult<()> {
    check_line("did", did, 256)?;
    let (method, id) = did
        .strip_prefix("did:")
        .and_then(|s| s.split_once(':'))
        .unwrap_or_default();
    let mut bytes = id.bytes();
    let valid = std::iter::from_fn(|| {
        bytes.next().map(|b| {
            if b == b'%' {
                bytes.next().is_some_and(|x| x.is_ascii_hexdigit())
                    && bytes.next().is_some_and(|x| x.is_ascii_hexdigit())
            } else {
                b.is_ascii_alphanumeric() || b"._:-".contains(&b)
            }
        })
    })
    .all(|ok| ok);
    if method.is_empty()
        || !method
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        || id.is_empty()
        || id.ends_with(':')
        || !valid
    {
        return Err(invalid("a bare DID is required"));
    }
    Ok(())
}

fn check_json(v: &Value) -> NdnResult<()> {
    match v {
        Value::Number(n) => {
            let x = n.as_f64().ok_or_else(|| invalid("invalid number"))?;
            if x.abs() > RECORD_MAX_SAFE_INTEGER as f64 || (x == 0.0 && x.is_sign_negative()) {
                return Err(invalid("unsafe number"));
            }
        }
        Value::Object(m) => {
            for v in m.values() {
                check_json(v)?;
            }
        }
        Value::Array(a) if !a.is_empty() => {
            for v in a {
                check_json(v)?;
            }
        }
        Value::Null | Value::Array(_) => return Err(invalid("omit null and empty arrays")),
        _ => {}
    }
    Ok(())
}

fn strict_json(data: &str) -> NdnResult<Value> {
    if data.len() > RECORD_MAX_OBJECT_BYTES {
        return Err(invalid("object too large"));
    }
    let value = serde_json::from_str(data).map_err(|e| invalid(e.to_string()))?;
    let mut stack = Vec::new();
    let mut chars = data.char_indices();
    while let Some((start, c)) = chars.next() {
        match c {
            '{' => stack.push(BTreeSet::new()),
            '}' => {
                stack.pop();
            }
            '"' => {
                while let Some((end, ch)) = chars.next() {
                    if ch == '\\' {
                        chars.next();
                    } else if ch == '"' {
                        if data[end + 1..].trim_start().starts_with(':') {
                            let key: String = serde_json::from_str(&data[start..=end])
                                .map_err(|e| invalid(e.to_string()))?;
                            if !stack.last_mut().is_some_and(|keys| keys.insert(key)) {
                                return Err(invalid("duplicate key"));
                            }
                        }
                        break;
                    }
                }
            }
            '-' if !data[..start].ends_with(['e', 'E']) => {
                let token = data[start..]
                    .split([',', ']', '}'])
                    .next()
                    .unwrap_or_default()
                    .trim();
                if token.parse::<f64>() == Ok(0.0) {
                    return Err(invalid("negative zero"));
                }
            }
            _ => {}
        }
    }
    Ok(value)
}

impl FootprintObject {
    pub fn validate(&self) -> NdnResult<()> {
        if self.v != 1 {
            return Err(invalid("unsupported footprint version"));
        }
        check_did(&self.actor)?;
        if let Some(origin) = &self.origin {
            if let Some(url) = &origin.url {
                check_url("origin.url", url)?;
                let (scheme, rest) = url.split_once("://").unwrap_or_default();
                let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
                if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
                    || authority.is_empty()
                    || authority.contains('@')
                    || url.contains('\\')
                    || url.contains(char::is_whitespace)
                {
                    return Err(invalid("origin.url must be an absolute HTTP(S) URL without credentials"));
                }
            } else if origin.app_id.is_none() {
                return Err(invalid("origin requires url or app_id"));
            }
            check_opt_line("origin.app_id", &origin.app_id, 256)?;
            check_opt_line("origin.workspace_id", &origin.workspace_id, 256)?;
            check_opt_line("origin.source_id", &origin.source_id, 256)?;
            check_opt_line("origin.record_id", &origin.record_id, 256)?;
        }
        if self.visit_id.len() != 32
            || !self
                .visit_id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(invalid("invalid visit_id"));
        }
        if self.occurred_at_ms > 253402300799999 {
            return Err(invalid("invalid occurred_at_ms"));
        }
        if let Some(tz) = &self.tz {
            check_tz("tz", tz)?;
        }
        self.place.check("place", true)?;
        if self
            .place
            .geo
            .as_ref()
            .and_then(|g| g.accuracy_m)
            .is_some_and(|r| r < 0.0)
        {
            return Err(invalid("negative accuracy_m"));
        }
        check_parties("companions", &self.companions, 20)?;
        let mut seen = BTreeSet::from([&self.actor]);
        for c in &self.companions {
            if c.name.is_none() || c.email.is_some() || c.role.is_some() || c.url.is_some() {
                return Err(invalid("companions take only name and optional did"));
            }
            if let Some(did) = &c.did {
                check_did(did)?;
                if !seen.insert(did) {
                    return Err(invalid("duplicate companion or actor"));
                }
            }
        }
        check_opt_file_ref("stamp", &self.stamp)?;
        check_images("attachments", &self.attachments)?;
        if self.attachments.iter().collect::<BTreeSet<_>>().len() != self.attachments.len() {
            return Err(invalid("duplicate attachment"));
        }
        check_opt_line("title", &self.title, 300)?;
        if let Some(note) = &self.note {
            check_para("note", note, 1000)?;
        }
        check_record_meta(&self.meta, FOOTPRINT_OBJECT_RESERVED_KEYS)?;
        if self
            .meta
            .keys()
            .any(|k| !k.starts_with("x_") || k.len() == 2)
        {
            return Err(invalid("unknown footprint field"));
        }
        check_record_size(self)?;
        let v = serde_json::to_value(self).map_err(|e| invalid(e.to_string()))?;
        check_json(&v)?;
        if try_build_named_object_by_json(OBJ_TYPE_FOOTPRINT, &v)?
            .1
            .len()
            > RECORD_MAX_OBJECT_BYTES
        {
            return Err(invalid("object too large"));
        }
        Ok(())
    }

    pub fn from_json_value_checked(value: Value) -> NdnResult<(Self, ObjId)> {
        check_json(&value)?;
        record_from_json_checked(OBJ_TYPE_FOOTPRINT, value, &["place.geo"], Self::validate)
    }

    pub fn from_obj_data_checked(expected: &ObjId, data: &str) -> NdnResult<Self> {
        let raw;
        let json = if data.trim_start().starts_with('{') {
            data
        } else {
            let parts: Vec<_> = data.split('.').collect();
            if parts.len() != 3 || parts[1].len() > 90000 {
                return Err(invalid("invalid footprint JWT"));
            }
            raw = URL_SAFE_NO_PAD
                .decode(parts[1])
                .map_err(|e| invalid(e.to_string()))?;
            std::str::from_utf8(&raw).map_err(|e| invalid(e.to_string()))?
        };
        let (obj, id) = Self::from_json_value_checked(strict_json(json)?)?;
        if &id != expected {
            return Err(invalid("Footprint ObjId mismatch"));
        }
        Ok(obj)
    }

    pub fn identity_key(&self) -> String {
        let key = json!([OBJ_TYPE_FOOTPRINT, self.actor, self.visit_id, self.kind]);
        crate::build_obj_id("footprint", &key.to_string()).to_string()
    }

    pub fn child_objs(&self) -> Vec<ObjId> {
        let mut seen = BTreeSet::new();
        file_ids(
            self.stamp
                .iter()
                .chain(&self.attachments)
                .filter(|id| seen.insert(*id)),
        )
    }
}

impl NamedObject for FootprintObject {
    fn get_obj_type() -> &'static str {
        OBJ_TYPE_FOOTPRINT
    }
}

pub fn verify_footprint_jwt(
    expected: &ObjId,
    jwt: &str,
    signer: &str,
    key: &jsonwebtoken::DecodingKey,
) -> NdnResult<FootprintObject> {
    let obj = FootprintObject::from_obj_data_checked(expected, jwt)?;
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::EdDSA);
    validation.required_spec_claims.clear();
    validation.validate_exp = false;
    validation.validate_aud = false;
    let token =
        jsonwebtoken::decode::<Value>(jwt, key, &validation).map_err(|e| invalid(e.to_string()))?;
    if obj.actor != signer
        || token
            .header
            .kid
            .as_deref()
            .and_then(|s| s.split('#').next())
            != Some(signer)
    {
        return Err(invalid("footprint signer must match actor"));
    }
    Ok(obj)
}
