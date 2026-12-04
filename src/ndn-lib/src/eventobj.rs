//! Event (`cyevent`, `CYFS 标准对象` §22): a public event or an entry of the
//! owner's calendar. It maps mechanically onto one record of the AIWS table
//! `buckyos.calendar@1`.

use crate::record_common::*;
use crate::{NamedObject, NdnResult, ObjId, OBJ_TYPE_EVENT};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const EVENT_STATUS: [&str; 4] = ["confirmed", "tentative", "cancelled", "postponed"];
pub const EVENT_ATTENDANCE: [&str; 3] = ["offline", "online", "mixed"];
pub const EVENT_MAX_EXDATE: usize = 1000;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventTicket {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub low_price: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_price: Option<Money>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub availability: Option<String>,
}

/// Times are wall-clock (`YYYY-MM-DDTHH:MM:SS`) in `tz`, never with an offset;
/// an all-day event has `start_date` / `end_date` instead, `end_date`
/// inclusive.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventObject {
    /// The source's identity: iCalendar `UID`, `<site>/<event id>`, or the URL.
    pub uid: String,
    /// The occurrence of a series this entry overrides, written like `start`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recurrence_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// The description as Markdown, a `cyfile`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub all_day: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_date: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_date: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tz: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rrule: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exdate: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attendance: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<Place>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub online_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organizer: Option<Party>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub performers: Vec<Party>,
    /// Only on calendar entries; each with `rsvp`, the owner's with `self`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attendees: Vec<Party>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tickets: Vec<EventTicket>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub categories: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", flatten)]
    pub meta: BTreeMap<String, Value>,
}

pub const EVENT_OBJECT_RESERVED_KEYS: &[&str] = &[
    "uid", "recurrence_id", "sequence", "url", "title", "summary", "body", "all_day", "start", "end", "start_date",
    "end_date", "tz", "rrule", "exdate", "status", "attendance", "place", "online_url", "organizer", "performers",
    "attendees", "tickets", "images", "categories", "lang",
];

impl EventObject {
    fn check_start_like(&self, field: &str, value: &str) -> NdnResult<()> {
        if self.all_day {
            check_date(field, value)
        } else {
            check_local_datetime(field, value)
        }
    }

    pub fn validate(&self) -> NdnResult<()> {
        check_line("uid", &self.uid, 512)?;
        if let Some(sequence) = self.sequence {
            check_safe("sequence", sequence)?;
        }
        check_opt_url("url", &self.url)?;
        check_line("title", &self.title, 300)?;
        if let Some(summary) = &self.summary {
            check_para("summary", summary, 1000)?;
        }
        check_opt_file_ref("body", &self.body)?;
        if self.all_day {
            if self.start.is_some() || self.end.is_some() {
                return Err(invalid("an all-day event has start_date / end_date, not start / end"));
            }
            let Some(start_date) = &self.start_date else {
                return Err(invalid("an all-day event needs start_date"));
            };
            check_date("start_date", start_date)?;
            if let Some(end_date) = &self.end_date {
                check_date("end_date", end_date)?;
                if end_date < start_date {
                    return Err(invalid("end_date is before start_date"));
                }
            }
        } else {
            if self.start_date.is_some() || self.end_date.is_some() {
                return Err(invalid("a timed event has start / end, not start_date / end_date"));
            }
            let Some(start) = &self.start else {
                return Err(invalid("a timed event needs start"));
            };
            check_local_datetime("start", start)?;
            if let Some(end) = &self.end {
                check_local_datetime("end", end)?;
                if end < start {
                    return Err(invalid("end is before start"));
                }
            }
        }
        if let Some(recurrence_id) = &self.recurrence_id {
            self.check_start_like("recurrence_id", recurrence_id)?;
        }
        if let Some(tz) = &self.tz {
            check_tz("tz", tz)?;
        }
        check_opt_line("rrule", &self.rrule, 1000)?;
        check_max("exdate", self.exdate.len(), EVENT_MAX_EXDATE)?;
        for (i, exdate) in self.exdate.iter().enumerate() {
            self.check_start_like(&format!("exdate[{i}]"), exdate)?;
        }
        check_opt_one_of("status", &self.status, &EVENT_STATUS)?;
        check_opt_one_of("attendance", &self.attendance, &EVENT_ATTENDANCE)?;
        if let Some(place) = &self.place {
            place.check("place", true)?;
        }
        check_opt_url("online_url", &self.online_url)?;
        check_opt_party("organizer", &self.organizer)?;
        check_parties("performers", &self.performers, 50)?;
        check_max("attendees", self.attendees.len(), 200)?;
        for (i, attendee) in self.attendees.iter().enumerate() {
            attendee.check(&format!("attendees[{i}]"), true)?;
        }
        if self.attendees.iter().filter(|a| a.is_self).count() > 1 {
            return Err(invalid("attendees has more than one self"));
        }
        check_max("tickets", self.tickets.len(), 10)?;
        for (i, ticket) in self.tickets.iter().enumerate() {
            let field = format!("tickets[{i}]");
            if *ticket == EventTicket::default() {
                return Err(invalid(format!("{field} is empty")));
            }
            check_opt_line(&format!("{field}.name"), &ticket.name, 120)?;
            check_price_set(&field, &ticket.price, &ticket.low_price, &ticket.high_price, &[])?;
            check_opt_one_of(
                &format!("{field}.availability"),
                &ticket.availability,
                &crate::PRODUCT_AVAILABILITY,
            )?;
        }
        check_images("images", &self.images)?;
        check_max("categories", self.categories.len(), 8)?;
        for (i, category) in self.categories.iter().enumerate() {
            check_line(&format!("categories[{i}]"), category, 120)?;
        }
        check_opt_lang("lang", &self.lang)?;
        check_record_meta(&self.meta, EVENT_OBJECT_RESERVED_KEYS)?;
        check_record_size(self)
    }

    /// `place.geo` holds floats, like a `cyfile`'s `geo`.
    pub fn from_json_value_checked(value: Value) -> NdnResult<(Self, ObjId)> {
        record_from_json_checked(OBJ_TYPE_EVENT, value, &["place.geo"], Self::validate)
    }

    /// `event:<uid>`, `event:<uid>#<recurrence_id>` for an overridden occurrence.
    pub fn identity_key(&self) -> String {
        match &self.recurrence_id {
            Some(recurrence_id) => format!("event:{}#{}", self.uid, recurrence_id),
            None => format!("event:{}", self.uid),
        }
    }

    pub fn child_objs(&self) -> Vec<ObjId> {
        file_ids(self.body.iter().chain(self.images.iter()))
    }
}

impl NamedObject for EventObject {
    fn get_obj_type() -> &'static str {
        OBJ_TYPE_EVENT
    }
}
