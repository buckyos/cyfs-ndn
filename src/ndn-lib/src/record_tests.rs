//! Noun object rules and the vectors buckyos-websdk is checked against.
//!
//! `NDN_OBJECT_VECTORS_DIR=<buckyos-websdk>/tests cargo test -p ndn-lib --lib record_tests`
//! writes `record_object_vectors.json` there: `valid[] { name, obj_type, object,
//! object_id, identity_key }` and `invalid[] { name, obj_type, object, problem }`.

use crate::*;
use serde_json::{json, Value};

fn file(n: u8) -> String {
    format!("cyfile:{}", format!("{n:02x}").repeat(32))
}

fn set(mut v: Value, path: &str, value: Value) -> Value {
    let keys: Vec<&str> = path.split('.').collect();
    let mut at = &mut v;
    for key in &keys[..keys.len() - 1] {
        at = match key.parse::<usize>() {
            Ok(i) => &mut at[i],
            Err(_) => &mut at[*key],
        };
    }
    let last = keys[keys.len() - 1];
    match (value.is_null(), last.parse::<usize>()) {
        (true, _) => {
            at.as_object_mut().unwrap().remove(last);
        }
        (false, Ok(i)) => at[i] = value,
        (false, Err(_)) => at[last] = value,
    }
    v
}

/// `null` written as a value (not a removal).
fn set_null(mut v: Value, path: &str) -> Value {
    let keys: Vec<&str> = path.split('.').collect();
    let mut at = &mut v;
    for key in &keys[..keys.len() - 1] {
        at = &mut at[*key];
    }
    at[keys[keys.len() - 1]] = Value::Null;
    v
}

fn product_min() -> Value {
    json!({ "site": "shop.example.com", "url": "https://shop.example.com/products/trail-jacket", "name": "Trail Jacket" })
}

fn product_full() -> Value {
    json!({
        "site": "shop.example.com", "site_id": "48213-BLK-M",
        "url": "https://shop.example.com/products/trail-jacket?variant=48213",
        "name": "Trail Jacket", "brand": "Northpeak", "mpn": "NP-TJ-26", "gtin": "00812345678901",
        "variant": { "Color": "Black", "Size": "M" }, "category": "Outdoor > Jackets",
        "images": [file(0x21), file(0x22)], "lang": "en", "rating_permille": 920,
        "offer": {
            "price": { "amount": 12900, "currency": "USD" },
            "list_price": { "amount": 15900, "currency": "USD" },
            "availability": "in_stock", "condition": "new", "seller": "Northpeak Outfitters",
            "shipping": { "amount": 0, "currency": "USD" }
        }
    })
}

fn order_min() -> Value {
    json!({ "site": "shop.example.com", "order_id": "112-3456789-0123456", "placed_on": "2026-12-06", "status": "placed",
            "items": [{ "name": "Trail Jacket", "quantity": 1 }] })
}

fn order_full() -> Value {
    json!({
        "site": "shop.example.com", "order_id": "112-3456789-0123456",
        "url": "https://shop.example.com/orders/112-3456789-0123456",
        "placed_on": "2026-12-06", "status": "shipped",
        "seller": { "name": "Northpeak Outfitters", "url": "https://shop.example.com/sellers/np" },
        "buyer": { "name": "Owner Example", "email": "owner@example.com" },
        "items": [
            { "name": "Trail Jacket", "site_id": "48213-BLK-M", "url": "https://shop.example.com/products/trail-jacket?variant=48213",
              "variant": { "Color": "Black", "Size": "M" }, "image": file(0x21), "quantity": 1,
              "unit_price": { "amount": 12900, "currency": "USD" }, "total": { "amount": 12900, "currency": "USD" },
              "condition": "new", "return_by": "2027-01-05", "review_url": "https://shop.example.com/review/48213" },
            { "name": "Wool Socks", "quantity": 2, "unit_price": { "amount": 1500, "currency": "USD" },
              "seller": { "name": "Sock Co" }, "status": "returned" }
        ],
        "total": { "amount": 16520, "currency": "USD" },
        "charges": [
            { "label": "Items", "kind": "subtotal", "amount": { "amount": 15900, "currency": "USD" } },
            { "label": "Shipping & handling", "kind": "shipping", "amount": { "amount": 0, "currency": "USD" } },
            { "label": "Estimated tax", "kind": "tax", "amount": { "amount": 1120, "currency": "USD" } },
            { "label": "Promotion applied", "kind": "discount", "amount": { "amount": 500, "currency": "USD" } }
        ],
        "payments": [ { "method": "Visa", "last4": "4242", "amount": { "amount": 16520, "currency": "USD" } } ],
        "ship_to": { "name": "Owner Example", "phone": "+1-510-555-0100",
                     "place": { "address": "100 Example St Apt 4", "locality": "Fremont", "region": "CA", "country": "US", "postal_code": "94538" } },
        "bill_to": { "name": "Owner Example", "place": { "address": "100 Example St Apt 4", "country": "US" } },
        "shipments": [ { "carrier": "UPS", "tracking": "1Z999AA10123456784", "tracking_url": "https://www.ups.com/track?tracknum=1Z999AA10123456784",
                         "status": "shipped", "shipped_on": "2026-12-07", "expected_on": "2026-12-10", "items": [0] } ],
        "refunds": [ { "amount": { "amount": 3000, "currency": "USD" }, "on": "2026-12-20", "reason": "Wrong size", "items": [1] } ],
        "documents": [ { "kind": "invoice", "number": "INV-2026-0042", "issued_on": "2026-12-06", "name": "Invoice.pdf", "object": file(0x31) } ],
        "notes": "Leave at the front desk.\nThank you!"
    })
}

fn event_public() -> Value {
    json!({
        "uid": "eventbrite.com/1234567890", "url": "https://www.eventbrite.com/e/home-gardening-meetup-tickets-1234567890",
        "title": "Bay Area Home Gardening Meetup", "summary": "Bring a cutting to swap.", "body": file(0x41),
        "start": "2026-12-12T18:30:00", "end": "2026-12-12T21:00:00", "tz": "America/Los_Angeles",
        "status": "confirmed", "attendance": "offline",
        "place": { "name": "Fremont Community Center", "address": "40204 Paseo Padre Pkwy, Fremont, CA 94538",
                   "country": "US", "geo": { "lat": 37.548271, "lon": -121.988572 } },
        "organizer": { "name": "Bay Area Gardeners", "url": "https://www.eventbrite.com/o/bay-area-gardeners-1" },
        "performers": [ { "name": "Dana Lee", "role": "speaker" } ],
        "tickets": [ { "name": "General Admission", "price": { "amount": 0, "currency": "USD" }, "availability": "in_stock" } ],
        "images": [file(0x42)], "categories": ["Home & Lifestyle"], "lang": "en"
    })
}

fn event_calendar() -> Value {
    json!({
        "uid": "7kq3c0example@google.com", "sequence": 2, "title": "Design review",
        "start": "2026-12-08T10:00:00", "end": "2026-12-08T11:00:00", "tz": "America/Los_Angeles",
        "rrule": "FREQ=WEEKLY;BYDAY=TU", "exdate": ["2026-12-22T10:00:00"], "status": "confirmed", "attendance": "online",
        "online_url": "https://meet.google.com/abc-defg-hij",
        "organizer": { "name": "Alice", "email": "alice@example.com" },
        "attendees": [ { "email": "bob@example.com", "rsvp": "accepted" },
                       { "email": "owner@example.com", "rsvp": "needs_action", "self": true } ]
    })
}

fn event_all_day() -> Value {
    json!({ "uid": "holiday-2026-12-24@example.com", "title": "Office closed", "all_day": true,
            "start_date": "2026-12-24", "end_date": "2026-12-26", "recurrence_id": "2026-12-24" })
}

fn mail_min() -> Value {
    json!({ "from": { "email": "news@example.com" } })
}

fn mail_full() -> Value {
    json!({
        "message_id": "<CAF=example-1234@mail.example.com>",
        "from": { "name": "Alice Example", "email": "alice@example.com" },
        "reply_to": [ { "email": "replies@example.com" } ],
        "to": [ { "name": "Owner", "email": "owner@example.com" } ],
        "cc": [ { "email": "bob@example.com" } ],
        "subject": "Re: Garden meetup photos",
        "date_ms": 1796300000000u64,
        "in_reply_to": "<CAF=example-1200@mail.example.com>",
        "references": ["<CAF=example-1100@mail.example.com>", "<CAF=example-1200@mail.example.com>"],
        "list_id": "<gardeners.lists.example.com>",
        "text": "Hi,\n\nPhotos attached.\n\n— Alice",
        "html": file(0x51), "raw": file(0x52),
        "attachments": [ { "name": "plot.jpg", "mime": "image/jpeg", "size": 183021, "object": file(0x53) },
                         { "mime": "image/png", "size": 2048, "object": file(0x54), "cid": "logo@example.com" },
                         { "name": "video.mov", "mime": "video/quicktime", "size": 92000000 } ],
        "lang": "en"
    })
}

type Vector = (&'static str, &'static str, Value, Result<&'static str, &'static str>);

/// `(name, obj_type, object, Ok(identity_key) | Err(problem))`.
pub(crate) fn record_vectors() -> Vec<Vector> {
    let p = OBJ_TYPE_PRODUCT;
    let o = OBJ_TYPE_ORDER;
    let e = OBJ_TYPE_EVENT;
    let m = OBJ_TYPE_MAIL;
    vec![
        ("product_minimal", p, product_min(), Ok("prod:https://shop.example.com/products/trail-jacket")),
        ("product_full", p, product_full(), Ok("prod:shop.example.com/48213-BLK-M")),
        ("product_meta", p, set(set(product_min(), "x_asin_parent", json!("B0PARENT")), "x_badges", json!(["Best seller"])), Ok("prod:https://shop.example.com/products/trail-jacket")),
        ("product_price_range", p, set(product_min(), "offer", json!({ "low_price": { "amount": 9900, "currency": "JPY" }, "high_price": { "amount": 12900, "currency": "JPY" } })), Ok("prod:https://shop.example.com/products/trail-jacket")),
        ("product_missing_name", p, set(product_min(), "name", Value::Null), Err("missing field `name`")),
        ("product_empty_images", p, set(product_min(), "images", json!([])), Err("cyprod JSON is not in canonical form")),
        ("product_null_brand", p, set_null(product_min(), "brand"), Err("cyprod JSON is not in canonical form")),
        ("product_float_price", p, set(product_full(), "offer.price.amount", json!(129.5)), Err("floating point numbers are not allowed")),
        ("product_gtin_check_digit", p, set(product_full(), "gtin", json!("00812345678905")), Err("gtin must be 14 digits with a valid check digit")),
        ("product_gtin_13", p, set(product_full(), "gtin", json!("0812345678901")), Err("gtin must be 14 digits with a valid check digit")),
        ("product_site_www", p, set(product_min(), "site", json!("www.shop.example.com")), Err("site must be a lowercase host name without www.")),
        ("product_site_upper", p, set(product_min(), "site", json!("Shop.example.com")), Err("site must be a lowercase host name without www.")),
        ("product_name_301", p, set(product_min(), "name", json!("x".repeat(301))), Err("name exceeds 300 characters")),
        ("product_name_padded", p, set(product_min(), "name", json!(" Trail Jacket")), Err("name has surrounding whitespace")),
        ("product_name_newline", p, set(product_min(), "name", json!("Trail\nJacket")), Err("name has control characters")),
        ("product_empty_name", p, set(product_min(), "name", json!("")), Err("name is empty")),
        ("product_currency_lower", p, set(product_full(), "offer.price.currency", json!("usd")), Err("offer.price.currency must be an ISO 4217 code")),
        ("product_two_currencies", p, set(product_full(), "offer.list_price.currency", json!("EUR")), Err("offer uses more than one currency")),
        ("product_price_and_range", p, set(product_full(), "offer.low_price", json!({ "amount": 1, "currency": "USD" })), Err("offer.price cannot be combined with low_price/high_price")),
        ("product_empty_offer", p, set(product_min(), "offer", json!({})), Err("offer is empty")),
        ("product_availability_unknown", p, set(product_full(), "offer.availability", json!("InStock")), Err("offer.availability must be one of in_stock, out_of_stock, preorder, backorder, limited, discontinued")),
        ("product_rating_1001", p, set(product_full(), "rating_permille", json!(1001)), Err("rating_permille must be 0–1000")),
        ("product_image_url", p, set(product_full(), "images.0", json!("https://cdn.example.com/a.jpg")), Err("images[0] must be a cyfile ObjId")),
        ("product_image_dir", p, set(product_full(), "images.0", json!("cydir:2121212121212121212121212121212121212121212121212121212121212121")), Err("images[0] must be a cyfile ObjId")),
        ("product_url_ftp", p, set(product_min(), "url", json!("ftp://shop.example.com/a")), Err("url must be an http(s) URL")),
        ("product_meta_number", p, set(product_min(), "x_rank", json!(3)), Ok("prod:https://shop.example.com/products/trail-jacket")),
        ("product_meta_float", p, set(product_min(), "x_score", json!(4.5)), Err("floating point numbers are not allowed")),
        ("product_variant_9", p, set(product_min(), "variant", json!((0..9).map(|i| (format!("k{i}"), json!("v"))).collect::<serde_json::Map<_, _>>())), Err("variant has more than 8 entries")),
        ("product_lang_bad", p, set(product_min(), "lang", json!("english!")), Err("lang must be a BCP 47 language tag")),
        ("product_unknown_nested", p, set(product_full(), "offer.x_coupon", json!("SAVE5")), Err("cyprod JSON is not in canonical form")),

        ("order_minimal", o, order_min(), Ok("order:shop.example.com/112-3456789-0123456")),
        ("order_full", o, order_full(), Ok("order:shop.example.com/112-3456789-0123456")),
        ("order_meta", o, set(order_min(), "x_prime", json!(true)), Ok("order:shop.example.com/112-3456789-0123456")),
        ("order_delivered", o, set(set(order_full(), "status", json!("delivered")), "shipments.0.delivered_on", json!("2026-12-09")), Ok("order:shop.example.com/112-3456789-0123456")),
        ("order_missing_items", o, set(order_min(), "items", Value::Null), Err("missing field `items`")),
        ("order_no_items", o, set(order_min(), "items", json!([])), Err("items has no entries")),
        ("order_missing_order_id", o, set(order_min(), "order_id", Value::Null), Err("missing field `order_id`")),
        ("order_status_unknown", o, set(order_min(), "status", json!("in_transit")), Err("status must be one of placed, processing, shipped, delivered, cancelled, returned, refunded")),
        ("order_placed_on_time", o, set(order_min(), "placed_on", json!("2026-12-06T10:00:00Z")), Err("placed_on must be a date YYYY-MM-DD")),
        ("order_placed_on_feb_30", o, set(order_min(), "placed_on", json!("2026-02-30")), Err("placed_on must be a date YYYY-MM-DD")),
        ("order_last4_5", o, set(order_full(), "payments.0.last4", json!("42424")), Err("payments[0].last4 must be 4 digits")),
        ("order_last4_letters", o, set(order_full(), "payments.0.last4", json!("42x2")), Err("payments[0].last4 must be 4 digits")),
        ("order_quantity_0", o, set(order_min(), "items.0.quantity", json!(0)), Err("items[0].quantity must be 1–1000000")),
        ("order_float_total", o, set(order_full(), "total.amount", json!(165.2)), Err("floating point numbers are not allowed")),
        ("order_shipment_index", o, set(order_full(), "shipments.0.items", json!([2])), Err("shipments[0].items must list distinct indexes into items")),
        ("order_empty_shipment", o, set(order_full(), "shipments", json!([{}])), Err("shipments[0] is empty")),
        ("order_document_kind", o, set(order_full(), "documents.0.kind", json!("bill")), Err("documents[0].kind must be one of invoice, receipt, credit_note, packing_slip, return_label, other")),
        ("order_document_url", o, set(order_full(), "documents.0.object", json!("https://shop.example.com/invoice.pdf")), Err("documents[0].object must be a cyfile ObjId")),
        ("order_ship_to_geo", o, set(order_full(), "ship_to.place.geo", json!({ "lat": 37, "lon": -121 })), Err("ship_to.place has no geo")),
        ("order_phone_spaces", o, set(order_full(), "ship_to.phone", json!("+1 510 555 0100")), Err("ship_to.phone must not contain whitespace")),
        ("order_party_without_name", o, set(order_full(), "seller", json!({ "role": "seller" })), Err("seller needs a name, email or url")),
        ("order_email_upper", o, set(order_full(), "buyer.email", json!("Owner@Example.com")), Err("buyer.email must be a lowercase email address")),
        ("order_country_lower", o, set(order_full(), "ship_to.place.country", json!("us")), Err("ship_to.place.country must be an ISO 3166-1 alpha-2 code")),
        ("order_place_without_address", o, set(order_full(), "bill_to.place", json!({ "country": "US" })), Err("bill_to.place needs a name or an address")),
        ("order_notes_1001", o, set(order_min(), "notes", json!("n".repeat(1001))), Err("notes exceeds 1000 characters")),
        ("order_rsvp_outside_event", o, set(order_full(), "buyer.rsvp", json!("accepted")), Err("buyer: rsvp and self are only for attendees")),

        ("event_public", e, event_public(), Ok("event:eventbrite.com/1234567890")),
        ("event_calendar", e, event_calendar(), Ok("event:7kq3c0example@google.com")),
        ("event_all_day_override", e, event_all_day(), Ok("event:holiday-2026-12-24@example.com#2026-12-24")),
        ("event_meta", e, set(event_public(), "x_going", json!("12")), Ok("event:eventbrite.com/1234567890")),
        ("event_cancelled", e, set(event_public(), "status", json!("cancelled")), Ok("event:eventbrite.com/1234567890")),
        ("event_start_offset", e, set(event_public(), "start", json!("2026-12-12T18:30:00-08:00")), Err("start must be a local time YYYY-MM-DDTHH:MM:SS")),
        ("event_start_minutes", e, set(event_public(), "start", json!("2026-12-12T18:30")), Err("start must be a local time YYYY-MM-DDTHH:MM:SS")),
        ("event_end_before_start", e, set(event_public(), "end", json!("2026-12-12T17:00:00")), Err("end is before start")),
        ("event_end_date_before_start_date", e, set(event_all_day(), "end_date", json!("2026-12-23")), Err("end_date is before start_date")),
        ("event_all_day_with_start", e, set(event_all_day(), "start", json!("2026-12-24T00:00:00")), Err("an all-day event has start_date / end_date, not start / end")),
        ("event_timed_without_start", e, set(event_public(), "start", Value::Null), Err("a timed event needs start")),
        ("event_timed_with_start_date", e, set(event_public(), "start_date", json!("2026-12-12")), Err("a timed event has start / end, not start_date / end_date")),
        ("event_all_day_false_written", e, set(event_public(), "all_day", json!(false)), Err("cyevent JSON is not in canonical form")),
        ("event_recurrence_id_date_on_timed", e, set(event_calendar(), "recurrence_id", json!("2026-12-15")), Err("recurrence_id must be a local time YYYY-MM-DDTHH:MM:SS")),
        ("event_tz_offset", e, set(event_public(), "tz", json!("GMT -8")), Err("tz must be an IANA time zone name")),
        ("event_status_rescheduled", e, set(event_public(), "status", json!("rescheduled")), Err("status must be one of confirmed, tentative, cancelled, postponed")),
        ("event_geo_7_decimals", e, set(event_public(), "place.geo.lat", json!(37.5482711)), Err("place.geo must be lat/lon with 6 decimals in range")),
        ("event_geo_out_of_range", e, set(event_public(), "place.geo.lat", json!(91.5)), Err("place.geo must be lat/lon with 6 decimals in range")),
        ("event_float_outside_geo", e, set(event_public(), "x_popularity", json!(0.7)), Err("floating point numbers are not allowed")),
        ("event_attendee_without_rsvp", e, set(event_calendar(), "attendees.0", json!({ "email": "bob@example.com" })), Err("attendees[0].rsvp is required")),
        ("event_two_selves", e, set(event_calendar(), "attendees.0.self", json!(true)), Err("attendees has more than one self")),
        ("event_performer_rsvp", e, set(event_public(), "performers.0.rsvp", json!("accepted")), Err("performers[0]: rsvp and self are only for attendees")),
        ("event_ticket_two_currencies", e, set(event_public(), "tickets.0", json!({ "low_price": { "amount": 1000, "currency": "USD" }, "high_price": { "amount": 2000, "currency": "EUR" } })), Err("tickets[0] uses more than one currency")),
        ("event_categories_9", e, set(event_public(), "categories", json!((0..9).map(|i| format!("c{i}")).collect::<Vec<_>>())), Err("categories has more than 8 entries")),
        ("event_missing_title", e, set(event_public(), "title", Value::Null), Err("missing field `title`")),
        ("event_empty_exdate", e, set(event_calendar(), "exdate", json!([])), Err("cyevent JSON is not in canonical form")),

        ("mail_minimal", m, mail_min(), Ok("mail:news@example.com//e3b0c44298fc1c14")),
        ("mail_full", m, mail_full(), Ok("mail:<CAF=example-1234@mail.example.com>")),
        ("mail_raw_only", m, set(set(mail_min(), "raw", json!(file(0x52))), "subject", json!("Hello")), Ok("mail:cyfile:5252525252525252525252525252525252525252525252525252525252525252")),
        ("mail_from_page", m, set(set(set(mail_min(), "subject", json!("Your order has shipped")), "date_ms", json!(1796300000000u64)), "text", json!("It is on its way.")), Ok("mail:news@example.com/1796300000000/7c48ef2d3feda4a2")),
        ("mail_meta", m, set(mail_full(), "x_mailer", json!("Example Mail 3")), Ok("mail:<CAF=example-1234@mail.example.com>")),
        ("mail_missing_from", m, set(mail_full(), "from", Value::Null), Err("missing field `from`")),
        ("mail_from_upper", m, set(mail_full(), "from.email", json!("Alice@Example.com")), Err("from.email must be a lowercase email address")),
        ("mail_text_8001", m, set(mail_min(), "text", json!("t".repeat(8001))), Err("text exceeds 8000 characters")),
        ("mail_subject_newline", m, set(mail_min(), "subject", json!("a\nb")), Err("subject has control characters")),
        ("mail_references_21", m, set(mail_full(), "references", json!((0..21).map(|i| format!("<r{i}@x>")).collect::<Vec<_>>())), Err("references has more than 20 entries")),
        ("mail_attachment_empty", m, set(mail_full(), "attachments.2", json!({})), Err("attachments[2] is empty")),
        ("mail_html_not_file", m, set(mail_full(), "html", json!("cydir:5151515151515151515151515151515151515151515151515151515151515151")), Err("html must be a cyfile ObjId")),
        ("mail_float_date", m, set(mail_full(), "date_ms", json!(1796300000000.5)), Err("floating point numbers are not allowed")),
        ("mail_date_unsafe", m, set(mail_full(), "date_ms", json!(9007199254740992u64)), Err("date_ms exceeds 2^53-1")),
        ("mail_empty_to", m, set(mail_full(), "to", json!([])), Err("cymail JSON is not in canonical form")),
    ]
}

fn check(obj_type: &str, object: &Value) -> NdnResult<(String, String)> {
    let v = object.clone();
    match obj_type {
        OBJ_TYPE_PRODUCT => ProductObject::from_json_value_checked(v).map(|(o, id)| (id.to_string(), o.identity_key())),
        OBJ_TYPE_ORDER => OrderObject::from_json_value_checked(v).map(|(o, id)| (id.to_string(), o.identity_key())),
        OBJ_TYPE_EVENT => EventObject::from_json_value_checked(v).map(|(o, id)| (id.to_string(), o.identity_key())),
        OBJ_TYPE_MAIL => MailObject::from_json_value_checked(v).map(|(o, id)| (id.to_string(), o.identity_key())),
        _ => unreachable!(),
    }
}

#[test]
fn record_object_vectors() {
    let mut valid = Vec::new();
    let mut invalid = Vec::new();
    for (name, obj_type, object, expected) in record_vectors() {
        match (check(obj_type, &object), expected) {
            (Ok((id, key)), Ok(expected_key)) => {
                assert_eq!(key, expected_key, "{name}");
                valid.push(json!({ "name": name, "obj_type": obj_type, "object": object, "object_id": id, "identity_key": key }));
            }
            (Err(e), Err(problem)) => {
                assert!(e.to_string().contains(problem), "{name}: {e}");
                invalid.push(json!({ "name": name, "obj_type": obj_type, "object": object, "problem": problem }));
            }
            (Ok((id, _)), Err(problem)) => panic!("{name} accepted as {id}, expected {problem}"),
            (Err(e), Ok(_)) => panic!("{name} refused: {e}"),
        }
    }
    let out = json!({ "valid": valid, "invalid": invalid });
    if let Ok(dir) = std::env::var("NDN_OBJECT_VECTORS_DIR") {
        let path = std::path::Path::new(&dir).join("record_object_vectors.json");
        std::fs::write(&path, serde_json::to_string_pretty(&out).unwrap() + "\n").unwrap();
    }
}

// `129.0` is a float in JSON text but an integer once a JS runtime parses it,
// so it stays out of the shared vectors.
#[test]
fn integral_float_is_refused() {
    let object = set(product_full(), "offer.price.amount", json!(129.0));
    let err = check(OBJ_TYPE_PRODUCT, &object).unwrap_err();
    assert!(err.to_string().contains("floating point numbers are not allowed"), "{err}");
}

#[test]
fn reserved_meta_keys_are_refused() {
    let mut product: ProductObject = serde_json::from_value(product_min()).unwrap();
    product.meta.insert("name".into(), json!("x"));
    assert_eq!(product.validate().unwrap_err().to_string(), "invalid data: meta key 'name' is reserved");
}

#[test]
fn children_are_the_files_they_hold() {
    let cases = [
        (OBJ_TYPE_PRODUCT, product_full(), vec![file(0x21), file(0x22)]),
        (OBJ_TYPE_ORDER, order_full(), vec![file(0x21), file(0x31)]),
        (OBJ_TYPE_EVENT, event_public(), vec![file(0x41), file(0x42)]),
        (OBJ_TYPE_MAIL, mail_full(), vec![file(0x51), file(0x52), file(0x53), file(0x54)]),
    ];
    for (obj_type, object, expected) in cases {
        let (id, body) = try_build_named_object_by_json(obj_type, &object).unwrap();
        let known = KnownStandardObject::from_obj_data(&id, &body).unwrap();
        let children: Vec<String> = known.get_child_objs().unwrap().into_iter().map(|(id, _)| id.to_string()).collect();
        assert_eq!(children, expected, "{obj_type}");
    }
}

#[test]
fn gtin_check_digits() {
    assert!(gtin_check_digit_ok("00812345678901"));
    assert!(gtin_check_digit_ok("09780306406157"));
    assert!(!gtin_check_digit_ok("09780306406158"));
}
