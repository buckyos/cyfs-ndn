//! Product (`cyprod`, `CYFS 标准对象` §20) and order (`cyorder`, §21): what a
//! shop published about one item, and one order the owner placed.

use crate::record_common::*;
use crate::{NamedObject, NdnResult, ObjId, OBJ_TYPE_ORDER, OBJ_TYPE_PRODUCT};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const PRODUCT_AVAILABILITY: [&str; 6] =
    ["in_stock", "out_of_stock", "preorder", "backorder", "limited", "discontinued"];
pub const PRODUCT_CONDITION: [&str; 4] = ["new", "used", "refurbished", "damaged"];

/// The offer as the owner saw it. One item's price without shipping or tax;
/// `low_price` / `high_price` when no single price is shown.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProductOffer {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub low_price: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_price: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list_price: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub availability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seller: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shipping: Option<Money>,
}

impl ProductOffer {
    fn check(&self, field: &str) -> NdnResult<()> {
        if *self == Self::default() {
            return Err(invalid(format!("{field} is empty")));
        }
        check_opt_money(&format!("{field}.list_price"), &self.list_price)?;
        check_opt_money(&format!("{field}.shipping"), &self.shipping)?;
        check_price_set(field, &self.price, &self.low_price, &self.high_price, &[&self.list_price, &self.shipping])?;
        check_opt_one_of(&format!("{field}.availability"), &self.availability, &PRODUCT_AVAILABILITY)?;
        check_opt_one_of(&format!("{field}.condition"), &self.condition, &PRODUCT_CONDITION)?;
        check_opt_line(&format!("{field}.seller"), &self.seller, 120)
    }
}

/// One item (the chosen variant, when there is one) of one site, as published
/// now, price included. Price history comes from the FeedObjects that wrap
/// successive versions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProductObject {
    /// Host name, lower case, without `www.`.
    pub site: String,
    /// The site's own id of the item (ASIN, SKU), of the variant when chosen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site_id: Option<String>,
    pub url: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brand: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mpn: Option<String>,
    /// 14 digits (GTIN-8/12/13 left-padded), valid check digit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gtin: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub variant: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offer: Option<ProductOffer>,
    /// Rating over its maximum, times 1000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating_permille: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", flatten)]
    pub meta: BTreeMap<String, Value>,
}

pub const PRODUCT_OBJECT_RESERVED_KEYS: &[&str] = &[
    "site", "site_id", "url", "name", "brand", "mpn", "gtin", "variant", "category", "images", "offer",
    "rating_permille", "lang",
];

/// GTIN check digit (mod 10, weights 3 and 1 from the right).
pub fn gtin_check_digit_ok(digits: &str) -> bool {
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let values: Vec<u32> = digits.bytes().map(|b| (b - b'0') as u32).collect();
    let (body, check) = values.split_at(values.len() - 1);
    let sum: u32 = body.iter().rev().enumerate().map(|(i, v)| if i % 2 == 0 { v * 3 } else { *v }).sum();
    (10 - sum % 10) % 10 == check[0]
}

impl ProductObject {
    pub fn validate(&self) -> NdnResult<()> {
        check_site("site", &self.site)?;
        check_opt_line("site_id", &self.site_id, 128)?;
        check_url("url", &self.url)?;
        check_line("name", &self.name, 300)?;
        check_opt_line("brand", &self.brand, 120)?;
        check_opt_line("mpn", &self.mpn, 64)?;
        if let Some(gtin) = &self.gtin {
            if gtin.len() != 14 || !gtin_check_digit_ok(gtin) {
                return Err(invalid("gtin must be 14 digits with a valid check digit"));
            }
        }
        check_variant("variant", &self.variant)?;
        check_opt_line("category", &self.category, 300)?;
        check_images("images", &self.images)?;
        if let Some(offer) = &self.offer {
            offer.check("offer")?;
        }
        if self.rating_permille.is_some_and(|r| r > 1000) {
            return Err(invalid("rating_permille must be 0–1000"));
        }
        check_opt_lang("lang", &self.lang)?;
        check_record_meta(&self.meta, PRODUCT_OBJECT_RESERVED_KEYS)?;
        check_record_size(self)
    }

    pub fn from_json_value_checked(value: Value) -> NdnResult<(Self, ObjId)> {
        record_from_json_checked(OBJ_TYPE_PRODUCT, value, &[], Self::validate)
    }

    /// `prod:<site>/<site_id>`, or `prod:<url>` without a site id.
    pub fn identity_key(&self) -> String {
        match &self.site_id {
            Some(site_id) => format!("prod:{}/{}", self.site, site_id),
            None => format!("prod:{}", self.url),
        }
    }

    pub fn child_objs(&self) -> Vec<ObjId> {
        file_ids(&self.images)
    }
}

impl NamedObject for ProductObject {
    fn get_obj_type() -> &'static str {
        OBJ_TYPE_PRODUCT
    }
}

pub const ORDER_STATUS: [&str; 7] =
    ["placed", "processing", "shipped", "delivered", "cancelled", "returned", "refunded"];
/// An order no longer changes after one of these.
pub const ORDER_FINAL_STATUS: [&str; 4] = ["delivered", "cancelled", "returned", "refunded"];
pub const ORDER_CHARGE_KIND: [&str; 7] = ["subtotal", "shipping", "tax", "discount", "fee", "gift_card", "other"];
pub const ORDER_SHIPMENT_STATUS: [&str; 3] = ["shipped", "delivered", "returned"];
pub const ORDER_DOCUMENT_KIND: [&str; 6] =
    ["invoice", "receipt", "credit_note", "packing_slip", "return_label", "other"];
pub const ORDER_MAX_ITEMS: usize = 100;
pub const ORDER_MAX_QUANTITY: u64 = 1_000_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderItem {
    pub name: String,
    /// Same as a product's `site_id`, so the item matches the product.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub variant: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    pub quantity: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit_price: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seller: Option<Party>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<String>,
    /// Only when it differs from the order's (a partial return).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_by: Option<String>,
    /// Where the site takes a review of this item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_url: Option<String>,
}

impl OrderItem {
    fn check(&self, field: &str) -> NdnResult<()> {
        check_line(&format!("{field}.name"), &self.name, 300)?;
        check_opt_line(&format!("{field}.site_id"), &self.site_id, 128)?;
        check_opt_url(&format!("{field}.url"), &self.url)?;
        check_variant(&format!("{field}.variant"), &self.variant)?;
        check_opt_file_ref(&format!("{field}.image"), &self.image)?;
        if self.quantity == 0 || self.quantity > ORDER_MAX_QUANTITY {
            return Err(invalid(format!("{field}.quantity must be 1–{ORDER_MAX_QUANTITY}")));
        }
        check_opt_money(&format!("{field}.unit_price"), &self.unit_price)?;
        check_opt_money(&format!("{field}.total"), &self.total)?;
        check_opt_party(&format!("{field}.seller"), &self.seller)?;
        check_opt_one_of(&format!("{field}.condition"), &self.condition, &PRODUCT_CONDITION)?;
        check_opt_one_of(&format!("{field}.status"), &self.status, &ORDER_STATUS)?;
        check_opt_date(&format!("{field}.return_by"), &self.return_by)?;
        check_opt_url(&format!("{field}.review_url"), &self.review_url)
    }
}

/// One line of the cost breakdown, in the page's order and words.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderCharge {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub amount: Money,
}

/// `method` in the page's words ("Visa", "PayPal"); `last4` only as the page shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderPayment {
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last4: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount: Option<Money>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderShipment {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carrier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracking: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracking_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shipped_on: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_on: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_on: Option<String>,
    /// Indexes into the order's `items`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRefund {
    pub amount: Money,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<u32>,
}

/// An invoice, receipt and the like, stored as a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderDocument {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issued_on: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub object: String,
}

/// One order the owner placed on one site: only with a merchant's order id.
/// Kept as complete as the pages show it: what was bought, what it cost, how
/// it was paid, where it went, and its invoices.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderObject {
    pub site: String,
    pub order_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub placed_on: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seller: Option<Party>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buyer: Option<Party>,
    pub items: Vec<OrderItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<Money>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub charges: Vec<OrderCharge>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub payments: Vec<OrderPayment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ship_to: Option<Recipient>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bill_to: Option<Recipient>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shipments: Vec<OrderShipment>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refunds: Vec<OrderRefund>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub documents: Vec<OrderDocument>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", flatten)]
    pub meta: BTreeMap<String, Value>,
}

pub const ORDER_OBJECT_RESERVED_KEYS: &[&str] = &[
    "site", "order_id", "url", "placed_on", "status", "seller", "buyer", "items", "total", "charges", "payments",
    "ship_to", "bill_to", "shipments", "refunds", "documents", "notes",
];

impl OrderObject {
    pub fn validate(&self) -> NdnResult<()> {
        check_site("site", &self.site)?;
        check_line("order_id", &self.order_id, 128)?;
        check_opt_url("url", &self.url)?;
        check_date("placed_on", &self.placed_on)?;
        check_one_of("status", &self.status, &ORDER_STATUS)?;
        check_opt_party("seller", &self.seller)?;
        check_opt_party("buyer", &self.buyer)?;
        if self.items.is_empty() {
            return Err(invalid("items has no entries"));
        }
        check_max("items", self.items.len(), ORDER_MAX_ITEMS)?;
        for (i, item) in self.items.iter().enumerate() {
            item.check(&format!("items[{i}]"))?;
        }
        check_opt_money("total", &self.total)?;
        check_max("charges", self.charges.len(), 20)?;
        for (i, charge) in self.charges.iter().enumerate() {
            let field = format!("charges[{i}]");
            check_line(&format!("{field}.label"), &charge.label, 120)?;
            check_opt_one_of(&format!("{field}.kind"), &charge.kind, &ORDER_CHARGE_KIND)?;
            charge.amount.check(&format!("{field}.amount"))?;
        }
        check_max("payments", self.payments.len(), 10)?;
        for (i, payment) in self.payments.iter().enumerate() {
            let field = format!("payments[{i}]");
            check_line(&format!("{field}.method"), &payment.method, 60)?;
            if let Some(last4) = &payment.last4 {
                if last4.len() != 4 || !last4.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid(format!("{field}.last4 must be 4 digits")));
                }
            }
            check_opt_money(&format!("{field}.amount"), &payment.amount)?;
        }
        if let Some(ship_to) = &self.ship_to {
            ship_to.check("ship_to")?;
        }
        if let Some(bill_to) = &self.bill_to {
            bill_to.check("bill_to")?;
        }
        check_max("shipments", self.shipments.len(), 20)?;
        for (i, shipment) in self.shipments.iter().enumerate() {
            let field = format!("shipments[{i}]");
            if *shipment == OrderShipment::default() {
                return Err(invalid(format!("{field} is empty")));
            }
            check_opt_line(&format!("{field}.carrier"), &shipment.carrier, 60)?;
            check_opt_line(&format!("{field}.tracking"), &shipment.tracking, 64)?;
            check_opt_url(&format!("{field}.tracking_url"), &shipment.tracking_url)?;
            check_opt_one_of(&format!("{field}.status"), &shipment.status, &ORDER_SHIPMENT_STATUS)?;
            check_opt_date(&format!("{field}.shipped_on"), &shipment.shipped_on)?;
            check_opt_date(&format!("{field}.expected_on"), &shipment.expected_on)?;
            check_opt_date(&format!("{field}.delivered_on"), &shipment.delivered_on)?;
            check_item_indexes(&format!("{field}.items"), &shipment.items, self.items.len())?;
        }
        check_max("refunds", self.refunds.len(), 20)?;
        for (i, refund) in self.refunds.iter().enumerate() {
            let field = format!("refunds[{i}]");
            refund.amount.check(&format!("{field}.amount"))?;
            check_opt_date(&format!("{field}.on"), &refund.on)?;
            if let Some(reason) = &refund.reason {
                check_para(&format!("{field}.reason"), reason, 300)?;
            }
            check_item_indexes(&format!("{field}.items"), &refund.items, self.items.len())?;
        }
        check_max("documents", self.documents.len(), 20)?;
        for (i, document) in self.documents.iter().enumerate() {
            let field = format!("documents[{i}]");
            check_one_of(&format!("{field}.kind"), &document.kind, &ORDER_DOCUMENT_KIND)?;
            check_opt_line(&format!("{field}.number"), &document.number, 64)?;
            check_opt_date(&format!("{field}.issued_on"), &document.issued_on)?;
            check_opt_line(&format!("{field}.name"), &document.name, 200)?;
            check_file_ref(&format!("{field}.object"), &document.object)?;
        }
        if let Some(notes) = &self.notes {
            check_para("notes", notes, 1000)?;
        }
        check_record_meta(&self.meta, ORDER_OBJECT_RESERVED_KEYS)?;
        check_record_size(self)
    }

    pub fn from_json_value_checked(value: Value) -> NdnResult<(Self, ObjId)> {
        record_from_json_checked(OBJ_TYPE_ORDER, value, &[], Self::validate)
    }

    /// `order:<site>/<order_id>`.
    pub fn identity_key(&self) -> String {
        format!("order:{}/{}", self.site, self.order_id)
    }

    pub fn child_objs(&self) -> Vec<ObjId> {
        file_ids(self.items.iter().filter_map(|i| i.image.as_ref()).chain(self.documents.iter().map(|d| &d.object)))
    }
}

impl NamedObject for OrderObject {
    fn get_obj_type() -> &'static str {
        OBJ_TYPE_ORDER
    }
}
