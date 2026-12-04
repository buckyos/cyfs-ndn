//! Email (`cymail`, `CYFS 标准对象` §23): one RFC 5322 message. A sent
//! message does not change; the owner's folders, labels and read state are not
//! part of it.

use crate::record_common::*;
use crate::{NamedObject, NdnResult, ObjId, OBJ_TYPE_MAIL};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const MAIL_MAX_TEXT: usize = 8000;
pub const MAIL_MAX_HEADER: usize = 998;
pub const MAIL_MAX_REFERENCES: usize = 20;
pub const MAIL_MAX_RECIPIENTS: usize = 200;
pub const MAIL_MAX_ATTACHMENTS: usize = 32;

/// An attachment. One too large to keep has only its name, type and size.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailAttachment {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object: Option<String>,
    /// Content-ID of an inline image the body refers to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cid: Option<String>,
}

/// With the original message, every field is parsed from it mechanically, so
/// one message gives one object whoever captures it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MailObject {
    /// The `Message-ID` header, angle brackets kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    pub from: Party,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<Party>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reply_to: Vec<Party>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub to: Vec<Party>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cc: Vec<Party>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bcc: Vec<Party>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// The `Date` header as UTC milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    /// The last 20 of `References`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list_id: Option<String>,
    /// The plain-text body, cut at 8000 characters; the whole text is `body`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// The HTML body as received (`text/html`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub html: Option<String>,
    /// The whole message (`message/rfc822`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<MailAttachment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", flatten)]
    pub meta: BTreeMap<String, Value>,
}

pub const MAIL_OBJECT_RESERVED_KEYS: &[&str] = &[
    "message_id", "from", "sender", "reply_to", "to", "cc", "bcc", "subject", "date_ms", "in_reply_to", "references",
    "list_id", "text", "body", "html", "raw", "attachments", "lang",
];

impl MailObject {
    pub fn validate(&self) -> NdnResult<()> {
        check_opt_line("message_id", &self.message_id, MAIL_MAX_HEADER)?;
        self.from.check("from", false)?;
        check_opt_party("sender", &self.sender)?;
        check_parties("reply_to", &self.reply_to, MAIL_MAX_RECIPIENTS)?;
        check_parties("to", &self.to, MAIL_MAX_RECIPIENTS)?;
        check_parties("cc", &self.cc, MAIL_MAX_RECIPIENTS)?;
        check_parties("bcc", &self.bcc, MAIL_MAX_RECIPIENTS)?;
        check_opt_line("subject", &self.subject, MAIL_MAX_HEADER)?;
        if let Some(date_ms) = self.date_ms {
            check_safe("date_ms", date_ms)?;
        }
        check_opt_line("in_reply_to", &self.in_reply_to, MAIL_MAX_HEADER)?;
        check_max("references", self.references.len(), MAIL_MAX_REFERENCES)?;
        for (i, reference) in self.references.iter().enumerate() {
            check_line(&format!("references[{i}]"), reference, MAIL_MAX_HEADER)?;
        }
        check_opt_line("list_id", &self.list_id, MAIL_MAX_HEADER)?;
        if let Some(text) = &self.text {
            check_para("text", text, MAIL_MAX_TEXT)?;
        }
        check_opt_file_ref("body", &self.body)?;
        check_opt_file_ref("html", &self.html)?;
        check_opt_file_ref("raw", &self.raw)?;
        check_max("attachments", self.attachments.len(), MAIL_MAX_ATTACHMENTS)?;
        for (i, attachment) in self.attachments.iter().enumerate() {
            let field = format!("attachments[{i}]");
            if *attachment == MailAttachment::default() {
                return Err(invalid(format!("{field} is empty")));
            }
            check_opt_line(&format!("{field}.name"), &attachment.name, 255)?;
            check_opt_line(&format!("{field}.mime"), &attachment.mime, 255)?;
            if let Some(size) = attachment.size {
                check_safe(&format!("{field}.size"), size)?;
            }
            check_opt_file_ref(&format!("{field}.object"), &attachment.object)?;
            check_opt_line(&format!("{field}.cid"), &attachment.cid, MAIL_MAX_HEADER)?;
        }
        check_opt_lang("lang", &self.lang)?;
        check_record_meta(&self.meta, MAIL_OBJECT_RESERVED_KEYS)?;
        check_record_size(self)
    }

    pub fn from_json_value_checked(value: Value) -> NdnResult<(Self, ObjId)> {
        record_from_json_checked(OBJ_TYPE_MAIL, value, &[], Self::validate)
    }

    /// `mail:<message_id>`; without one, `mail:<raw>`; read from a web page
    /// without the original, `mail:<from.email>/<date_ms>/<first 16 hex of
    /// SHA-256(subject)>`.
    pub fn identity_key(&self) -> String {
        if let Some(message_id) = &self.message_id {
            return format!("mail:{message_id}");
        }
        if let Some(raw) = &self.raw {
            return format!("mail:{raw}");
        }
        let subject = hex::encode(Sha256::digest(self.subject.as_deref().unwrap_or_default().as_bytes()));
        format!(
            "mail:{}/{}/{}",
            self.from.email.as_deref().unwrap_or_default(),
            self.date_ms.map(|d| d.to_string()).unwrap_or_default(),
            &subject[..16]
        )
    }

    pub fn child_objs(&self) -> Vec<ObjId> {
        file_ids(
            self.body
                .iter()
                .chain(self.html.iter())
                .chain(self.raw.iter())
                .chain(self.attachments.iter().filter_map(|a| a.object.as_ref())),
        )
    }
}

impl NamedObject for MailObject {
    fn get_obj_type() -> &'static str {
        OBJ_TYPE_MAIL
    }
}
