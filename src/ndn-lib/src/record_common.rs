//! Structures and rules shared by the noun objects a FeedObject announces
//! (`cyprod`, `cyorder`, `cyevent`, `cymail`; `CYFS 标准对象` §19–§23).
//!
//! A noun object holds only facts the source published about the thing: who
//! captured it, when and where are on the FeedObject. Same facts, same ObjId.
//! The writer cleans text (no control characters, no surrounding whitespace,
//! cut to the limit) and omits empty values; receivers reject anything else so
//! one meaning has one spelling.

use crate::feedobj::find_float;
use crate::{try_build_named_object_by_json, MediaGeo, NdnError, NdnResult, ObjId, OBJ_TYPE_FILE};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Largest noun object, in bytes of its JSON.
pub const RECORD_MAX_OBJECT_BYTES: usize = 65536;
/// Integers stay exact in JavaScript.
pub const RECORD_MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
pub const RECORD_MAX_IMAGES: usize = 9;
pub const RECORD_MAX_URL_CHARS: usize = 2048;
pub const RECORD_MAX_VARIANT_ITEMS: usize = 8;

pub(crate) fn invalid(message: impl Into<String>) -> NdnError {
    NdnError::InvalidData(message.into())
}

pub(crate) fn is_false(value: &bool) -> bool {
    !*value
}

/// Rust's `char::is_whitespace` (Unicode White_Space).
fn has_surrounding_whitespace(value: &str) -> bool {
    value.trim() != value
}

fn check_text(field: &str, value: &str, max: usize, multiline: bool) -> NdnResult<()> {
    if value.is_empty() {
        return Err(invalid(format!("{field} is empty")));
    }
    if value
        .chars()
        .any(|c| c.is_control() && !(multiline && (c == '\n' || c == '\t')))
    {
        return Err(invalid(format!("{field} has control characters")));
    }
    if has_surrounding_whitespace(value) {
        return Err(invalid(format!("{field} has surrounding whitespace")));
    }
    if value.chars().count() > max {
        return Err(invalid(format!("{field} exceeds {max} characters")));
    }
    Ok(())
}

/// One line of text: no control characters.
pub(crate) fn check_line(field: &str, value: &str, max: usize) -> NdnResult<()> {
    check_text(field, value, max, false)
}

/// A paragraph: line breaks and tabs allowed.
pub(crate) fn check_para(field: &str, value: &str, max: usize) -> NdnResult<()> {
    check_text(field, value, max, true)
}

pub(crate) fn check_opt_line(field: &str, value: &Option<String>, max: usize) -> NdnResult<()> {
    value.as_deref().map_or(Ok(()), |v| check_line(field, v, max))
}

pub(crate) fn check_url(field: &str, value: &str) -> NdnResult<()> {
    check_line(field, value, RECORD_MAX_URL_CHARS)?;
    if !crate::is_http_url(value) {
        return Err(invalid(format!("{field} must be an http(s) URL")));
    }
    Ok(())
}

pub(crate) fn check_opt_url(field: &str, value: &Option<String>) -> NdnResult<()> {
    value.as_deref().map_or(Ok(()), |v| check_url(field, v))
}

pub(crate) fn check_safe(field: &str, value: u64) -> NdnResult<()> {
    if value > RECORD_MAX_SAFE_INTEGER {
        return Err(invalid(format!("{field} exceeds 2^53-1")));
    }
    Ok(())
}

pub(crate) fn check_one_of(field: &str, value: &str, allowed: &[&str]) -> NdnResult<()> {
    if !allowed.contains(&value) {
        return Err(invalid(format!("{field} must be one of {}", allowed.join(", "))));
    }
    Ok(())
}

pub(crate) fn check_opt_one_of(field: &str, value: &Option<String>, allowed: &[&str]) -> NdnResult<()> {
    value.as_deref().map_or(Ok(()), |v| check_one_of(field, v, allowed))
}

pub(crate) fn check_max(field: &str, len: usize, max: usize) -> NdnResult<()> {
    if len > max {
        return Err(invalid(format!("{field} has more than {max} entries")));
    }
    Ok(())
}

fn digits(value: &str, count: usize) -> bool {
    value.len() == count && value.bytes().all(|b| b.is_ascii_digit())
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        _ => 28,
    }
}

fn valid_date(value: &str) -> bool {
    let parts: Vec<&str> = value.split('-').collect();
    if parts.len() != 3 || !digits(parts[0], 4) || !digits(parts[1], 2) || !digits(parts[2], 2) {
        return false;
    }
    let (year, month, day) = (
        parts[0].parse::<u32>().unwrap(),
        parts[1].parse::<u32>().unwrap(),
        parts[2].parse::<u32>().unwrap(),
    );
    (1..=12).contains(&month) && day >= 1 && day <= days_in_month(year, month)
}

fn valid_local_datetime(value: &str) -> bool {
    let Some((date, time)) = value.split_once('T') else { return false };
    let parts: Vec<&str> = time.split(':').collect();
    valid_date(date)
        && parts.len() == 3
        && parts.iter().all(|p| digits(p, 2))
        && parts[0].parse::<u32>().unwrap() <= 23
        && parts[1].parse::<u32>().unwrap() <= 59
        && parts[2].parse::<u32>().unwrap() <= 59
}

/// `YYYY-MM-DD`, a real calendar day.
pub(crate) fn check_date(field: &str, value: &str) -> NdnResult<()> {
    if !valid_date(value) {
        return Err(invalid(format!("{field} must be a date YYYY-MM-DD")));
    }
    Ok(())
}

pub(crate) fn check_opt_date(field: &str, value: &Option<String>) -> NdnResult<()> {
    value.as_deref().map_or(Ok(()), |v| check_date(field, v))
}

/// `YYYY-MM-DDTHH:MM:SS`, wall-clock time without offset (the zone is `tz`).
pub(crate) fn check_local_datetime(field: &str, value: &str) -> NdnResult<()> {
    if !valid_local_datetime(value) {
        return Err(invalid(format!("{field} must be a local time YYYY-MM-DDTHH:MM:SS")));
    }
    Ok(())
}

/// A `cyfile` ObjId in its `cyfile:<hex>` form.
pub(crate) fn check_file_ref(field: &str, value: &str) -> NdnResult<()> {
    let ok = ObjId::new(value)
        .map(|id| id.obj_type == OBJ_TYPE_FILE && id.obj_hash.len() == 32 && id.to_string() == value)
        .unwrap_or(false);
    if !ok {
        return Err(invalid(format!("{field} must be a cyfile ObjId")));
    }
    Ok(())
}

pub(crate) fn check_opt_file_ref(field: &str, value: &Option<String>) -> NdnResult<()> {
    value.as_deref().map_or(Ok(()), |v| check_file_ref(field, v))
}

pub(crate) fn check_images(field: &str, images: &[String]) -> NdnResult<()> {
    check_max(field, images.len(), RECORD_MAX_IMAGES)?;
    for (i, image) in images.iter().enumerate() {
        check_file_ref(&format!("{field}[{i}]"), image)?;
    }
    Ok(())
}

/// A lowercase host name without a leading `www.`.
pub(crate) fn check_site(field: &str, value: &str) -> NdnResult<()> {
    let label_ok = |label: &str| {
        !label.is_empty()
            && label.len() <= 63
            && label.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !label.starts_with('-')
            && !label.ends_with('-')
    };
    if value.len() > 253 || value.starts_with("www.") || !value.split('.').all(label_ok) {
        return Err(invalid(format!("{field} must be a lowercase host name without www.")));
    }
    Ok(())
}

pub(crate) fn check_lang(field: &str, value: &str) -> NdnResult<()> {
    let mut parts = value.split('-');
    let first = parts.next().unwrap_or_default();
    let ok = value.len() <= 35
        && (2..=8).contains(&first.len())
        && first.bytes().all(|b| b.is_ascii_alphabetic())
        && parts.all(|p| (1..=8).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_alphanumeric()));
    if !ok {
        return Err(invalid(format!("{field} must be a BCP 47 language tag")));
    }
    Ok(())
}

pub(crate) fn check_opt_lang(field: &str, value: &Option<String>) -> NdnResult<()> {
    value.as_deref().map_or(Ok(()), |v| check_lang(field, v))
}

/// An IANA time zone name as AIWS writes it (`Asia/Shanghai`, `UTC`).
pub(crate) fn check_tz(field: &str, value: &str) -> NdnResult<()> {
    let ok = !value.is_empty()
        && value.len() <= 64
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"_+/-".contains(&b))
        && !value.starts_with('/')
        && !value.ends_with('/');
    if !ok {
        return Err(invalid(format!("{field} must be an IANA time zone name")));
    }
    Ok(())
}

fn check_email(field: &str, value: &str) -> NdnResult<()> {
    check_line(field, value, 254)?;
    let ok = value.split_once('@').is_some_and(|(local, domain)| !local.is_empty() && !domain.is_empty())
        && !value.chars().any(|c| c.is_whitespace() || c.is_ascii_uppercase());
    if !ok {
        return Err(invalid(format!("{field} must be a lowercase email address")));
    }
    Ok(())
}

pub(crate) fn check_variant(field: &str, variant: &BTreeMap<String, String>) -> NdnResult<()> {
    check_max(field, variant.len(), RECORD_MAX_VARIANT_ITEMS)?;
    for (key, value) in variant {
        check_line(&format!("{field} key"), key, 64)?;
        check_line(&format!("{field}.{key}"), value, 120)?;
    }
    Ok(())
}

/// Indexes into `items` (a shipment's or a refund's items).
pub(crate) fn check_item_indexes(field: &str, indexes: &[u32], items: usize) -> NdnResult<()> {
    check_max(field, indexes.len(), 100)?;
    let mut seen = std::collections::BTreeSet::new();
    for index in indexes {
        if *index as usize >= items || !seen.insert(*index) {
            return Err(invalid(format!("{field} must list distinct indexes into items")));
        }
    }
    Ok(())
}

/// `{ amount, currency }`: `amount` in the currency's minor unit (cents for
/// USD, yen for JPY), never a float; `currency` is ISO 4217.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Money {
    pub amount: u64,
    pub currency: String,
}

impl Money {
    pub fn new(amount: u64, currency: impl Into<String>) -> Self {
        Self { amount, currency: currency.into() }
    }

    pub(crate) fn check(&self, field: &str) -> NdnResult<()> {
        check_safe(&format!("{field}.amount"), self.amount)?;
        if self.currency.len() != 3 || !self.currency.bytes().all(|b| b.is_ascii_uppercase()) {
            return Err(invalid(format!("{field}.currency must be an ISO 4217 code")));
        }
        Ok(())
    }
}

pub(crate) fn check_opt_money(field: &str, value: &Option<Money>) -> NdnResult<()> {
    value.as_ref().map_or(Ok(()), |m| m.check(field))
}

/// A single price, or a range when no single price is shown; all in one currency.
pub(crate) fn check_price_set(
    field: &str,
    price: &Option<Money>,
    low: &Option<Money>,
    high: &Option<Money>,
    others: &[&Option<Money>],
) -> NdnResult<()> {
    check_opt_money(&format!("{field}.price"), price)?;
    check_opt_money(&format!("{field}.low_price"), low)?;
    check_opt_money(&format!("{field}.high_price"), high)?;
    if price.is_some() && (low.is_some() || high.is_some()) {
        return Err(invalid(format!("{field}.price cannot be combined with low_price/high_price")));
    }
    if let (Some(low), Some(high)) = (low, high) {
        if low.amount > high.amount {
            return Err(invalid(format!("{field}.low_price is above high_price")));
        }
    }
    let mut currencies = [price, low, high].into_iter().chain(others.iter().copied()).flatten().map(|m| &m.currency);
    if let Some(first) = currencies.next() {
        if currencies.any(|c| c != first) {
            return Err(invalid(format!("{field} uses more than one currency")));
        }
    }
    Ok(())
}

pub const PARTY_RSVP: [&str; 4] = ["accepted", "declined", "tentative", "needs_action"];

/// A person or an organization. `email` is lower case; `did` only when the
/// source names it, never inferred from an address. `rsvp` and `self` are only
/// on an event's attendees.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Party {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub did: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rsvp: Option<String>,
    #[serde(rename = "self", default, skip_serializing_if = "is_false")]
    pub is_self: bool,
}

impl Party {
    pub(crate) fn check(&self, field: &str, attendee: bool) -> NdnResult<()> {
        if self.name.is_none() && self.email.is_none() && self.url.is_none() {
            return Err(invalid(format!("{field} needs a name, email or url")));
        }
        check_opt_line(&format!("{field}.name"), &self.name, 200)?;
        if let Some(email) = &self.email {
            check_email(&format!("{field}.email"), email)?;
        }
        check_opt_url(&format!("{field}.url"), &self.url)?;
        if let Some(did) = &self.did {
            check_line(&format!("{field}.did"), did, 256)?;
            if !did.starts_with("did:") {
                return Err(invalid(format!("{field}.did must be a DID")));
            }
        }
        check_opt_line(&format!("{field}.role"), &self.role, 64)?;
        if attendee {
            match &self.rsvp {
                Some(rsvp) => check_one_of(&format!("{field}.rsvp"), rsvp, &PARTY_RSVP)?,
                None => return Err(invalid(format!("{field}.rsvp is required"))),
            }
        } else if self.rsvp.is_some() || self.is_self {
            return Err(invalid(format!("{field}: rsvp and self are only for attendees")));
        }
        Ok(())
    }
}

pub(crate) fn check_opt_party(field: &str, value: &Option<Party>) -> NdnResult<()> {
    value.as_ref().map_or(Ok(()), |p| p.check(field, false))
}

pub(crate) fn check_parties(field: &str, parties: &[Party], max: usize) -> NdnResult<()> {
    check_max(field, parties.len(), max)?;
    for (i, party) in parties.iter().enumerate() {
        party.check(&format!("{field}[{i}]"), false)?;
    }
    Ok(())
}

/// A place. `address` is one line; `geo` has the shape and rules of a
/// `cyfile`'s `geo` (6 decimals for `lat` / `lon`, 1 for the rest); no reverse
/// geocoding.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Place {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locality: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub postal_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub geo: Option<MediaGeo>,
}

fn rounded(value: f64, scale: f64) -> bool {
    value.is_finite() && (value * scale).round() / scale == value
}

impl Place {
    pub(crate) fn check(&self, field: &str, geo_allowed: bool) -> NdnResult<()> {
        if self.name.is_none() && self.address.is_none() {
            return Err(invalid(format!("{field} needs a name or an address")));
        }
        check_opt_line(&format!("{field}.name"), &self.name, 300)?;
        check_opt_line(&format!("{field}.address"), &self.address, 500)?;
        check_opt_line(&format!("{field}.locality"), &self.locality, 120)?;
        check_opt_line(&format!("{field}.region"), &self.region, 120)?;
        if let Some(country) = &self.country {
            if country.len() != 2 || !country.bytes().all(|b| b.is_ascii_uppercase()) {
                return Err(invalid(format!("{field}.country must be an ISO 3166-1 alpha-2 code")));
            }
        }
        check_opt_line(&format!("{field}.postal_code"), &self.postal_code, 32)?;
        if let Some(geo) = &self.geo {
            if !geo_allowed {
                return Err(invalid(format!("{field} has no geo")));
            }
            let in_range = (-90.0..=90.0).contains(&geo.lat) && (-180.0..=180.0).contains(&geo.lon);
            let tenths = [geo.alt, geo.heading, geo.accuracy_m].into_iter().flatten().all(|v| rounded(v, 10.0));
            if !in_range || !rounded(geo.lat, 1e6) || !rounded(geo.lon, 1e6) || !tenths {
                return Err(invalid(format!("{field}.geo must be lat/lon with 6 decimals in range")));
            }
        }
        Ok(())
    }
}

/// A recipient of an order (`ship_to`) or its bill (`bill_to`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Recipient {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// As the page writes it, only whitespace removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phone: Option<String>,
    pub place: Place,
}

impl Recipient {
    pub(crate) fn check(&self, field: &str) -> NdnResult<()> {
        check_opt_line(&format!("{field}.name"), &self.name, 200)?;
        if let Some(phone) = &self.phone {
            check_line(&format!("{field}.phone"), phone, 40)?;
            if phone.chars().any(char::is_whitespace) {
                return Err(invalid(format!("{field}.phone must not contain whitespace")));
            }
        }
        self.place.check(&format!("{field}.place"), false)
    }
}

pub(crate) fn check_record_meta(meta: &BTreeMap<String, Value>, reserved: &[&str]) -> NdnResult<()> {
    if let Some(key) = meta.keys().find(|k| reserved.contains(&k.as_str())) {
        return Err(invalid(format!("meta key '{key}' is reserved")));
    }
    for (key, value) in meta {
        if find_float(value, key).is_some() {
            return Err(invalid("floating point numbers are not allowed"));
        }
    }
    Ok(())
}

pub(crate) fn check_record_size<T: Serialize>(obj: &T) -> NdnResult<()> {
    let size = serde_json::to_vec(obj).map(|v| v.len()).unwrap_or(usize::MAX);
    if size > RECORD_MAX_OBJECT_BYTES {
        return Err(invalid("object too large"));
    }
    Ok(())
}

fn find_float_outside(value: &Value, path: &str, allowed: &[&str]) -> bool {
    if allowed.iter().any(|prefix| path == *prefix) {
        return false;
    }
    match value {
        Value::Number(n) => n.is_f64(),
        Value::Array(items) => items.iter().any(|item| find_float_outside(item, path, allowed)),
        Value::Object(map) => map.iter().any(|(key, item)| {
            let path = if path.is_empty() { key.clone() } else { format!("{path}.{key}") };
            find_float_outside(item, &path, allowed)
        }),
        _ => false,
    }
}

/// The checked parse every noun object shares (same as `MsgObject`): floats
/// only where the type allows them, decode, validate, and the value must be
/// the canonical serialization. Returns the ObjId computed from `value`.
pub(crate) fn record_from_json_checked<T: DeserializeOwned + Serialize>(
    obj_type: &str,
    value: Value,
    float_paths: &[&str],
    validate: impl Fn(&T) -> NdnResult<()>,
) -> NdnResult<(T, ObjId)> {
    if !value.is_object() {
        return Err(invalid(format!("a {obj_type} is a JSON object")));
    }
    if find_float_outside(&value, "", float_paths) {
        return Err(invalid("floating point numbers are not allowed"));
    }
    let (obj_id, _) = try_build_named_object_by_json(obj_type, &value)?;
    let obj: T = serde_json::from_value(value)
        .map_err(|e| NdnError::DecodeError(format!("invalid {obj_type}: {e}")))?;
    validate(&obj)?;
    let normalized = serde_json::to_value(&obj)
        .map_err(|e| invalid(format!("serialize {obj_type} failed: {e}")))?;
    let (normalized_id, _) = try_build_named_object_by_json(obj_type, &normalized)?;
    if normalized_id != obj_id {
        return Err(invalid(format!("{obj_type} JSON is not in canonical form")));
    }
    Ok((obj, obj_id))
}

pub(crate) fn file_ids<'a>(ids: impl IntoIterator<Item = &'a String>) -> Vec<ObjId> {
    ids.into_iter().filter_map(|id| ObjId::new(id).ok()).collect()
}
