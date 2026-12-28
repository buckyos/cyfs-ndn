use crate::{ChunkList, ChunkType, HashMethod, NdnError, NdnResult, SimpleMapItem};
use crate::{
    OBJ_TYPE_CHUNK_LIST, OBJ_TYPE_DIR, OBJ_TYPE_FILE, OBJ_TYPE_LIST, OBJ_TYPE_OBJMAP,
    OBJ_TYPE_PACK, OBJ_TYPE_PKG,
};
use buckyos_kit::get_by_json_path;
use jsonwebtoken::{encode, DecodingKeyKind, EncodingKey};
use name_lib::EncodedDocument;
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use std::fmt::Display;
use std::str::FromStr;
use std::{collections::HashMap, ops::Range, path::Path};

//objid link to a did::EncodedDocument
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct ObjId {
    pub obj_type: String,
    pub obj_hash: Vec<u8>, //hash result
}

impl Serialize for ObjId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for ObjId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        ObjId::new(&s).map_err(serde::de::Error::custom)
    }
}

impl ObjId {
    pub fn new(objid_str: &str) -> NdnResult<Self> {
        let split = objid_str.split(":").collect::<Vec<&str>>();
        let split_len = split.len();
        match split_len {
            1 => {
                // All encode in base32
                let vec_result = Base32Codec::from_base32(split[0])?;

                let pos = vec_result
                    .iter()
                    .position(|&x| x == b':')
                    .ok_or_else(|| NdnError::InvalidId("separator ':' not found".to_string()))?;

                let obj_type = String::from_utf8(vec_result[..pos].to_vec())
                    .map_err(|_| NdnError::InvalidId("invalid utf8 in obj_type".to_string()))?;
                let obj_hash = vec_result[pos + 1..].to_vec();

                Ok(Self { obj_type, obj_hash })
            }
            2 => {
                let obj_type = split[0].to_string();
                let obj_hash = hex::decode(split[1]).map_err(|e| {
                    NdnError::InvalidId(format!("decode hex failed:{}", e.to_string()))
                })?;

                Ok(Self {
                    obj_type: obj_type,
                    obj_hash: obj_hash,
                })
            }
            _ => {
                return Err(NdnError::InvalidId(objid_str.to_string()));
            }
        }
    }

    pub fn get_length(&self) -> NdnResult<u64> {
        return Err(NdnError::InvalidObjType("not supported".to_string()));
    }

    pub fn new_by_raw(obj_type: String, hash_value: Vec<u8>) -> Self {
        Self {
            obj_type: obj_type,
            obj_hash: hash_value,
        }
    }

    pub fn is_chunk(&self) -> bool {
        ChunkType::is_chunk_type(&self.obj_type)
    }

    pub fn is_chunk_list(&self) -> bool {
        self.obj_type == OBJ_TYPE_CHUNK_LIST
    }

    pub fn is_json(&self) -> bool {
        if self.is_chunk() || self.is_container() {
            return false;
        }

        match self.obj_type.as_str() {
            OBJ_TYPE_PACK => false,
            _ => true,
        }
    }

    pub fn is_dir_object(&self) -> bool {
        self.obj_type == OBJ_TYPE_DIR
    }

    pub fn is_file_object(&self) -> bool {
        self.obj_type == OBJ_TYPE_FILE
    }

    pub fn is_container(&self) -> bool {
        match self.obj_type.as_str() {
            OBJ_TYPE_DIR => true,
            OBJ_TYPE_OBJMAP => true,
            OBJ_TYPE_LIST => true,
            OBJ_TYPE_CHUNK_LIST => true,
            _ => false,
        }
    }

    // Check if the object is a big container, which means it is collection and not in simple mode
    pub fn is_big_container(&self) -> bool {
        match self.obj_type.as_str() {
            OBJ_TYPE_OBJMAP => true,
            OBJ_TYPE_LIST => true,
            OBJ_TYPE_CHUNK_LIST => true,
            _ => false,
        }
    }

    pub fn to_string(&self) -> String {
        let hex_str = hex::encode(self.obj_hash.clone());
        format!("{}:{}", self.obj_type, hex_str)
    }

    pub fn to_filename(&self) -> String {
        let hex_str = hex::encode(self.obj_hash.clone());
        format!("{}.{}", hex_str, self.obj_type)
    }

    pub fn to_base32(&self) -> String {
        let mut vec_result: Vec<u8> = Vec::new();
        vec_result.extend_from_slice(self.obj_type.as_bytes());
        vec_result.push(b':');
        vec_result.extend_from_slice(&self.obj_hash);

        Base32Codec::to_base32(&vec_result)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        ObjIdBytesCodec::to_bytes(&self.obj_type, &self.obj_hash)
    }

    pub fn from_bytes(objid_bytes: &[u8]) -> NdnResult<Self> {
        let (obj_type, obj_hash) = ObjIdBytesCodec::from_bytes(objid_bytes)?;
        Ok(Self { obj_type, obj_hash })
    }

    pub fn from_value(v: &serde_json::Value) -> NdnResult<Self> {
        if let Some(obj_id_str) = v.as_str() {
            return Self::new(obj_id_str);
        }
        return Err(NdnError::InvalidData("ObjId MUST be string".to_string()));
    }

    pub fn from_hostname(hostname: &str) -> NdnResult<Self> {
        let sub_host = hostname.split(".").collect::<Vec<&str>>();
        let first_part = sub_host[0];
        return Self::new(first_part);
    }

    pub fn from_path(path: &str) -> NdnResult<(Self, Option<String>)> {
        let path_parts = path.split("/").collect::<Vec<&str>>();
        let path_parts2 = path_parts.clone();
        let mut part_index = 0;
        let part_len = path_parts.len();
        for part in path_parts {
            let obj_id = Self::new(part);
            if obj_id.is_ok() {
                if part_index < part_len - 1 {
                    return Ok((
                        obj_id.unwrap(),
                        Some(format!("/{}", path_parts2[part_index + 1..].join("/"))),
                    ));
                } else {
                    return Ok((obj_id.unwrap(), None));
                }
            }
            part_index += 1;
        }
        return Err(NdnError::InvalidId(format!(
            "no objid found in path:{}",
            path
        )));
    }
}

pub struct Base32Codec {}

impl Base32Codec {
    pub fn to_base32(obj_hash: &[u8]) -> String {
        base32::RFC4648_LOWER_NOPAD.encode(obj_hash)
    }

    pub fn from_base32(base32_str: &str) -> NdnResult<Vec<u8>> {
        base32::RFC4648_LOWER_NOPAD
            .decode(base32_str)
            .map_err(|e| NdnError::InvalidId(format!("decode base32 failed:{}: {}", base32_str, e)))
    }
}

pub struct ObjIdBytesCodec {}

impl ObjIdBytesCodec {
    pub fn to_bytes(obj_type: &str, obj_hash: &[u8]) -> Vec<u8> {
        let mut vec_result: Vec<u8> = Vec::with_capacity(obj_type.len() + obj_hash.len() + 1);
        vec_result.extend_from_slice(obj_type.as_bytes());
        vec_result.push(b':');
        vec_result.extend_from_slice(obj_hash);
        return vec_result;
    }

    pub fn from_bytes(objid_bytes: &[u8]) -> NdnResult<(String, Vec<u8>)> {
        if objid_bytes.len() < 3 {
            return Err(NdnError::InvalidId("objid bytes too short".to_string()));
        }
        let pos = objid_bytes
            .iter()
            .position(|&x| x == b':')
            .ok_or_else(|| NdnError::InvalidId("separator ':' not found".to_string()))?;

        let obj_type = String::from_utf8(objid_bytes[..pos].to_vec())
            .map_err(|_| NdnError::InvalidId("invalid utf8 in obj_type".to_string()))?;
        let obj_hash = objid_bytes[pos + 1..].to_vec();

        Ok((obj_type, obj_hash))
    }
}

impl Display for ObjId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.to_base32())
    }
}

impl From<ObjId> for Vec<u8> {
    fn from(obj_id: ObjId) -> Self {
        obj_id.to_bytes()
    }
}

impl TryFrom<&[u8]> for ObjId {
    type Error = NdnError;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        Self::from_bytes(value)
    }
}

impl TryFrom<Vec<u8>> for ObjId {
    type Error = NdnError;

    fn try_from(value: Vec<u8>) -> Result<Self, Self::Error> {
        Self::from_bytes(&value)
    }
}

impl TryFrom<&str> for ObjId {
    type Error = NdnError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

pub trait NamedObject: Serialize {
    fn get_obj_type() -> &'static str;

    fn gen_obj_id(&self) -> (ObjId, String) {
        let json_value = serde_json::to_value(self).expect("failed to serialize named object");
        build_named_object_by_json(Self::get_obj_type(), &json_value)
    }
}

//obj_data_str 可以是jwt或json_string
pub fn load_named_obj<T: DeserializeOwned>(obj_data_str: &str) -> NdnResult<T> {
    let obj_json = load_named_object_from_obj_str(obj_data_str)?;
    serde_json::from_value(obj_json).map_err(|e| {
        NdnError::DecodeError(format!(
            "deserialize object from obj_data_str failed: {}",
            e
        ))
    })
}

pub fn load_named_obj_from_file<T: DeserializeOwned, P: AsRef<Path>>(
    obj_file_path: P,
) -> NdnResult<T> {
    let obj_data_str = std::fs::read_to_string(obj_file_path.as_ref()).map_err(|e| {
        NdnError::IoError(format!(
            "read named object file failed ({}): {}",
            obj_file_path.as_ref().display(),
            e
        ))
    })?;
    load_named_obj(&obj_data_str)
}

//只验证objid,不会验证jwt.jwt通常需要读取特定对象的字段后才能决定怎么验证，无法自动化验证
pub fn load_named_obj_and_verify<T: DeserializeOwned>(
    obj_id: &ObjId,
    obj_data_str: &str,
) -> NdnResult<T> {
    let obj_json = load_named_object_from_obj_str(obj_data_str)?;
    let (actual_id, _) = try_build_named_object_by_json(&obj_id.obj_type, &obj_json)?;
    if actual_id != *obj_id {
        return Err(NdnError::InvalidId(format!(
            "verify named object failed for obj_id:{}",
            obj_id
        )));
    }

    serde_json::from_value(obj_json).map_err(|e| {
        NdnError::DecodeError(format!(
            "deserialize object from obj_data_str failed: {}",
            e
        ))
    })
}

pub fn load_named_obj_and_verify_from_file<T: DeserializeOwned, P: AsRef<Path>>(
    obj_id: &ObjId,
    obj_file_path: P,
) -> NdnResult<T> {
    let obj_data_str = std::fs::read_to_string(obj_file_path.as_ref()).map_err(|e| {
        NdnError::IoError(format!(
            "read named object file failed ({}): {}",
            obj_file_path.as_ref().display(),
            e
        ))
    })?;
    load_named_obj_and_verify(obj_id, &obj_data_str)
}

pub fn extract_objid_by_path(obj_json: &serde_json::Value, path: &str) -> NdnResult<ObjId> {
    let target = get_by_json_path(obj_json, path)
        .ok_or_else(|| NdnError::InvalidParam(format!("objid path not found: {}", path)))?;
    //尝试将target转换成ObjId
    ObjId::from_value(&target)
        .map_err(|e| NdnError::InvalidData(format!("invalid objid at path {}: {}", path, e)))
}
/*
usage:
let obj_data_str = load_obj_data_from_file("test_fileobj")
let fileobj:FileObject = load_obj_from_str(obj_data_str)?;
let (fileobj_id,obj_body_str2) = fileobj.gen_obj_id()
*/

//-------------------------------------------------------------------
pub fn build_obj_id(obj_type: &str, obj_json_str: &str) -> ObjId {
    let hash_value: Vec<u8> = Sha256::digest(obj_json_str.as_bytes()).to_vec();
    ObjId::new_by_raw(obj_type.to_string(), hash_value)
}

/// Build an object ID and its canonical JSON, rejecting values JCS cannot encode.
pub fn try_build_named_object_by_json(
    obj_type: &str,
    json_value: &serde_json::Value,
) -> NdnResult<(ObjId, String)> {
    let json_str = serde_jcs::to_string(json_value).map_err(|e| {
        NdnError::InvalidData(format!(
            "canonicalize named object ({obj_type}) failed: {e}"
        ))
    })?;
    let obj_id = build_obj_id(obj_type, &json_str);
    Ok((obj_id, json_str))
}

/// Compatibility wrapper for callers whose values are known to support JCS.
/// Use [`try_build_named_object_by_json`] for fallible or untrusted input.
///
/// # Panics
///
/// Panics if JCS serialization fails. Failed input is never replaced with `{}`.
pub fn build_named_object_by_json(
    obj_type: &str,
    json_value: &serde_json::Value,
) -> (ObjId, String) {
    try_build_named_object_by_json(obj_type, json_value)
        .expect("failed to canonicalize named object")
}

pub fn build_named_object_by_jwt(obj_type: &str, jwt_str: &str) -> NdnResult<(ObjId, String)> {
    let claims = name_lib::decode_jwt_claim_without_verify(jwt_str)
        .map_err(|e| NdnError::DecodeError(format!("decode jwt failed:{}", e.to_string())))?;
    try_build_named_object_by_json(obj_type, &claims)
}

/// Return false on either an ID mismatch or a JCS serialization failure.
pub fn verify_named_object(obj_id: &ObjId, json_value: &serde_json::Value) -> bool {
    try_build_named_object_by_json(&obj_id.obj_type, json_value)
        .is_ok_and(|(actual_id, _)| actual_id == *obj_id)
}

pub fn verify_named_object_from_str(obj_id: &ObjId, obj_str: &str) -> NdnResult<serde_json::Value> {
    let obj_json = serde_json::from_str(obj_str)
        .map_err(|e| NdnError::InvalidId(format!("failed to parse obj_str:{}", e.to_string())))?;
    let (actual_id, _) = try_build_named_object_by_json(&obj_id.obj_type, &obj_json)?;
    if actual_id != *obj_id {
        return Err(NdnError::InvalidId(format!(
            "verify named object failed:{}",
            obj_str
        )));
    }
    Ok(obj_json)
}

pub fn verify_named_object_from_jwt(obj_id: &ObjId, jwt_str: &str) -> NdnResult<bool> {
    let claims = name_lib::decode_jwt_claim_without_verify(jwt_str)
        .map_err(|e| NdnError::DecodeError(format!("decode jwt failed:{}", e.to_string())))?;

    let (actual_id, _) = try_build_named_object_by_json(&obj_id.obj_type, &claims)?;
    Ok(actual_id == *obj_id)
}

pub fn load_named_object_from_obj_str(obj_str: &str) -> NdnResult<serde_json::Value> {
    let head = obj_str.trim_start();
    if head.starts_with('{') || head.starts_with('[') {
        let obj_json = serde_json::from_str(obj_str).map_err(|e| {
            NdnError::InvalidId(format!("failed to parse obj_str:{}", e.to_string()))
        })?;
        return Ok(obj_json);
    } else {
        let claims = name_lib::decode_jwt_claim_without_verify(obj_str)
            .map_err(|e| NdnError::DecodeError(format!("decode jwt failed:{}", e.to_string())))?;
        return Ok(claims);
    }
}

/// Checks that `obj_str`, JSON or JWT, is the content `obj_id` names.
pub fn verify_object_content(obj_id: &ObjId, obj_str: &str) -> NdnResult<()> {
    let matches = if obj_id.is_chunk() {
        return Err(NdnError::InvalidObjType(obj_id.to_string()));
    } else if obj_id.is_chunk_list() {
        ChunkList::from_json(obj_str)?.gen_obj_id().0 == *obj_id
    } else {
        let mut value = load_named_object_from_obj_str(obj_str)?;
        verify_named_object(obj_id, &value)
            || (obj_id.is_dir_object()
                && name_embedded_items(&mut value)?
                && verify_named_object(obj_id, &value))
    };
    if matches {
        Ok(())
    } else {
        Err(NdnError::InvalidId(format!("content does not match object id {obj_id}")))
    }
}

/// A directory may carry children in its text, while its ID is computed over
/// their IDs. Replaces each such child by its ID; false when there is none.
fn name_embedded_items(dir: &mut serde_json::Value) -> NdnResult<bool> {
    let mut found = false;
    let items = dir.get_mut("body").and_then(|body| body.as_object_mut());
    for item in items.into_iter().flat_map(|body| body.values_mut()) {
        if item.is_object() {
            let embedded: SimpleMapItem = serde_json::from_value(item.take())
                .map_err(|e| NdnError::InvalidData(format!("invalid directory item: {e}")))?;
            *item = serde_json::Value::String(embedded.get_obj_id()?.0.to_string());
            found = true;
        }
    }
    Ok(found)
}

pub fn named_obj_str_to_jwt(
    obj_json_str: &String,
    key: &EncodingKey,
    kid: Option<String>,
) -> NdnResult<String> {
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
    header.typ = None; // 默认为 JWT，设置为None以节约空间
    header.kid = kid;
    let obj_json = serde_json::from_str::<serde_json::Value>(&obj_json_str)
        .map_err(|error| NdnError::Internal(format!("Failed to parse json string :{}", error)))?;
    let jwt_str = encode(&header, &obj_json, key)
        .map_err(|error| NdnError::Internal(format!("Failed to generate jwt token :{}", error)))?;

    Ok(jwt_str)
}

pub fn named_obj_to_jwt(
    obj_json: &serde_json::Value,
    key: &EncodingKey,
    kid: Option<String>,
) -> NdnResult<String> {
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
    header.typ = None; // 默认为 JWT，设置为None以节约空间
    header.kid = kid;
    let jwt_str = encode(&header, &obj_json, key)
        .map_err(|error| NdnError::Internal(format!("Failed to generate jwt token :{}", error)))?;

    Ok(jwt_str)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cyfs_http::cyfs_get_obj_id_from_url;
    use crate::{
        ActionObject, CanonValue, InclusionProof, MachineContent, MsgContent, MsgContentFormat,
        MsgMentions, MsgObjKind, MsgObject, PathObject, ReceiptObj, ReceiptStatus, RefItem,
        RefRole, RefTarget, RelationObject, TopicThread, ACTION_TYPE_VIEWED,
    };
    use name_lib::DID;
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::collections::{BTreeMap, HashMap};
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn test_obj_id() {
        let obj_id = ObjId::new("sha256:0203040506").unwrap();

        // Test bytes encoding
        let obj_bytes = obj_id.to_bytes();
        let obj_id = ObjId::from_bytes(&obj_bytes).unwrap();
        assert_eq!(obj_id.obj_type, "sha256");
        assert_eq!(obj_id.obj_hash, hex::decode("0203040506").unwrap());

        //println!("obj_id : {:?}",obj_id);
        assert_eq!(obj_id.to_string(), "sha256:0203040506");
        //println!("obj_id to base32 : {}",obj_id.to_base32());
        assert_eq!(obj_id.to_base32(), "onugcmrvgy5aeayeauda");

        let obj_id2 = ObjId::new("onugcmrvgy5aeayeauda").unwrap();
        assert_eq!(obj_id2.to_string(), "sha256:0203040506");

        let obj_host = "onugcmrvgy5aeayeauda.ndn.cyfs.com";
        let obj_id3 = ObjId::from_hostname(obj_host).unwrap();
        assert_eq!(obj_id3.to_string(), "sha256:0203040506");

        let obj_path = "/sha256:0203040506/test.txt";
        let (obj_id4, obj_path2) = ObjId::from_path(obj_path).unwrap();
        assert_eq!(obj_id4.to_string(), "sha256:0203040506");
        assert_eq!(obj_path2, Some("/test.txt".to_string()));

        let (obj_id5, obj_path3) =
            cyfs_get_obj_id_from_url("http://www.cyfs.com/abc/sha256:0203040506/def/test.txt")
                .unwrap();
        assert_eq!(obj_id5.to_string(), "sha256:0203040506");
        assert_eq!(obj_path3, Some("/def/test.txt".to_string()));

        let (obj_id6, obj_path4) = cyfs_get_obj_id_from_url(
            "http://onugcmrvgy5aeayeauda.ndn.cyfs.com/abc/sha256:0203040506/def/test.txt",
        )
        .unwrap();
        assert_eq!(obj_id6.to_string(), "sha256:0203040506");
        assert_eq!(
            obj_path4,
            Some("/abc/sha256:0203040506/def/test.txt".to_string())
        );
    }

    #[test]
    fn test_obj_id_rejects_noncanonical_base32() {
        // "sha256:" + 4 bytes = 88 bits in 18 symbols, so the last symbol has 2 unused bits.
        let encoded = ObjId::new("sha256:02030405").unwrap().to_base32();
        assert_eq!(encoded, "onugcmrvgy5aeayeau");
        assert_eq!(ObjId::new(&encoded).unwrap().to_string(), "sha256:02030405");

        let rejected = [
            // Nonzero unused bits: a second spelling of the same id.
            "onugcmrvgy5aeayeav".to_string(),
            // 19 symbols: no byte sequence encodes to this length.
            format!("{}a", encoded),
            encoded.to_uppercase(),
            format!("{}======", encoded),
        ];
        for id in rejected {
            assert!(
                matches!(ObjId::new(&id), Err(NdnError::InvalidId(_))),
                "accepted {}",
                id
            );
        }
    }

    #[test]
    fn test_obj_id_from_value() {
        let str_value = json!("sha256:0203040506");
        let obj_id = ObjId::from_value(&str_value).unwrap();
        assert_eq!(obj_id.to_string(), "sha256:0203040506");

        let obj_value = json!({
            "obj_type": "sha256",
            "obj_hash": [2, 3, 4, 5, 6]
        });
        let err = ObjId::from_value(&obj_value).err().unwrap();
        assert!(matches!(err, NdnError::InvalidData(_)));
    }

    #[test]
    fn test_obj_id_serde_as_string() {
        let obj_id = ObjId::new("sha256:0203040506").unwrap();

        let v = serde_json::to_value(&obj_id).unwrap();
        assert_eq!(v, json!("sha256:0203040506"));

        let parsed: ObjId = serde_json::from_value(json!("sha256:0203040506")).unwrap();
        assert_eq!(parsed, obj_id);

        let parse_obj: Result<ObjId, _> = serde_json::from_value(json!({
            "obj_type": "sha256",
            "obj_hash": [2, 3, 4, 5, 6]
        }));
        assert!(parse_obj.is_err());
    }

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct TestObjWithObjId {
        inode: u64,
        target: ObjId,
    }

    #[test]
    fn test_custom_object_with_obj_id_serde() {
        let obj = TestObjWithObjId {
            inode: 42,
            target: ObjId::new("sha256:0203040506").unwrap(),
        };

        let value = serde_json::to_value(&obj).unwrap();
        assert_eq!(
            value,
            json!({
                "inode": 42,
                "target": "sha256:0203040506"
            })
        );

        let parsed: TestObjWithObjId = serde_json::from_value(value).unwrap();
        assert_eq!(parsed, obj);

        let old_style: Result<TestObjWithObjId, _> = serde_json::from_value(json!({
            "inode": 42,
            "target": {
                "obj_type": "sha256",
                "obj_hash": [2, 3, 4, 5, 6]
            }
        }));
        assert!(old_style.is_err());
    }

    #[test]
    fn test_extract_objid_by_path_ok() {
        let obj_json = json!({
            "target": "sha256:0203040506",
            "body": {
                "items": [
                    {
                        "id": "sha256:010203"
                    }
                ]
            }
        });

        let obj_id = extract_objid_by_path(&obj_json, "/target").unwrap();
        assert_eq!(obj_id.to_string(), "sha256:0203040506");

        let nested_obj_id = extract_objid_by_path(&obj_json, "/body/items/0/id").unwrap();
        assert_eq!(nested_obj_id.to_string(), "sha256:010203");
    }

    #[test]
    fn test_extract_objid_by_path_not_found() {
        let obj_json = json!({
            "target": "sha256:0203040506"
        });

        let err = extract_objid_by_path(&obj_json, "/body/missing").unwrap_err();
        assert!(matches!(err, NdnError::InvalidParam(_)));
    }

    #[test]
    fn test_extract_objid_by_path_invalid_objid() {
        let obj_json = json!({
            "target": {
                "obj_type": "sha256",
                "obj_hash": [2, 3, 4, 5, 6]
            }
        });

        let err = extract_objid_by_path(&obj_json, "/target").unwrap_err();
        assert!(matches!(err, NdnError::InvalidData(_)));
    }

    #[test]
    fn test_build_obj_id() {
        let json_value = json!({"age":18,"name":"test"});
        let (obj_id, json_str) = build_named_object_by_json("jobj", &json_value);
        assert_eq!(obj_id.obj_type, "jobj");
        //assert_eq!(obj_id.obj_id_string,"02KQC625Y4B1QGSCNPKSK0G0M2E204YBSYF77SYG0QJKEFEXAPBG");
        //assert_eq!(obj_id.to_string(),"jobj:02KQC625Y4B1QGSCNPKSK0G0M2E204YBSYF77SYG0QJKEFEXAPBG");
        let json_value2 = json!({"name":"test","age":18});
        let (obj_id2, json_str2) = build_named_object_by_json("jobj", &json_value2);
        assert_eq!(obj_id, obj_id2);

        let json_str = serde_json::to_string_pretty(&json_value2).unwrap();
        let json_value3 = serde_json::from_str::<serde_json::Value>(&json_str).unwrap();
        let (obj_id3, json_str3) = build_named_object_by_json("jobj", &json_value3);
        assert_eq!(obj_id2, obj_id3);
        println!("obj_id2#base32 : {}", obj_id2.to_base32());
        println!("obj_id2#string : {}", obj_id2.to_string());

        assert_eq!(verify_named_object(&obj_id, &json_value2), true);
    }

    #[test]
    fn test_build_obj_id_uses_jcs_number_canonicalization() {
        let json_value = serde_json::from_str::<serde_json::Value>(r#"{"b":1.0,"a":1e0}"#).unwrap();
        let (obj_id, json_str) = build_named_object_by_json("jobj", &json_value);

        assert_eq!(json_str, r#"{"a":1,"b":1}"#);
        assert_eq!(obj_id, build_obj_id("jobj", r#"{"a":1,"b":1}"#));
    }

    #[test]
    fn test_named_object_rejects_canonicalization_errors() {
        // The dev dependency enables arbitrary_precision so these are valid
        // Values, but their numbers cannot be represented by JCS's finite f64.
        let empty_id = build_obj_id("jobj", "{}");
        for input in [r#"{"n":1e400}"#, r#"{"nested":[{"n":-2e400}]}"#] {
            let value: serde_json::Value = serde_json::from_str(input).unwrap();
            let err = try_build_named_object_by_json("jobj", &value).unwrap_err();
            assert!(
                matches!(err, NdnError::InvalidData(ref msg) if msg.contains("invalid float value"))
            );
            assert!(!verify_named_object(&empty_id, &value));
            assert!(matches!(
                verify_named_object_from_str(&empty_id, input),
                Err(NdnError::InvalidData(_))
            ));
            assert!(matches!(
                load_named_obj_and_verify::<serde_json::Value>(&empty_id, input),
                Err(NdnError::InvalidData(_))
            ));
        }

        // An actual empty object remains valid and keeps its existing ID.
        assert_eq!(
            try_build_named_object_by_json("jobj", &json!({})).unwrap(),
            (empty_id.clone(), "{}".to_string())
        );
        assert!(verify_named_object(&empty_id, &json!({})));
    }

    #[test]
    #[should_panic(expected = "failed to canonicalize named object")]
    fn test_legacy_builder_does_not_replace_failed_input() {
        let value = serde_json::from_str(r#"{"n":1e400}"#).unwrap();
        build_named_object_by_json("jobj", &value);
    }

    #[test]
    fn test_named_object_jwt_rejects_canonicalization_errors() {
        let claims: serde_json::Value = serde_json::from_str(r#"{"n":1e400}"#).unwrap();
        let key = EncodingKey::from_secret(b"canonicalization-test-key");
        let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256);
        let jwt = encode(&header, &claims, &key).unwrap();
        let empty_id = build_obj_id("jobj", "{}");

        assert!(matches!(
            build_named_object_by_jwt("jobj", &jwt),
            Err(NdnError::InvalidData(_))
        ));
        assert!(matches!(
            verify_named_object_from_jwt(&empty_id, &jwt),
            Err(NdnError::InvalidData(_))
        ));
        assert!(matches!(
            load_named_obj_and_verify::<serde_json::Value>(&empty_id, &jwt),
            Err(NdnError::InvalidData(_))
        ));

        let valid_claims = json!({"b": 1.0, "a": 2});
        let valid_jwt = encode(&header, &valid_claims, &key).unwrap();
        let expected = build_named_object_by_json("jobj", &valid_claims);
        assert_eq!(
            build_named_object_by_jwt("jobj", &valid_jwt).unwrap(),
            expected
        );
        assert!(verify_named_object_from_jwt(&expected.0, &valid_jwt).unwrap());
        assert!(!verify_named_object_from_jwt(&empty_id, &valid_jwt).unwrap());
    }

    fn assert_jcs_fixture(case_name: &str, input_json: &str, expected_canonical_json: &str) {
        let input_value = serde_json::from_str::<serde_json::Value>(input_json)
            .unwrap_or_else(|e| panic!("failed to parse input fixture {case_name}: {e}"));
        let expected_value = serde_json::from_str::<serde_json::Value>(expected_canonical_json)
            .unwrap_or_else(|e| panic!("failed to parse expected fixture {case_name}: {e}"));

        let (actual_obj_id, actual_json) = build_named_object_by_json("jobj", &input_value);
        let (expected_obj_id, expected_json) = build_named_object_by_json("jobj", &expected_value);

        assert_eq!(actual_json, expected_canonical_json, "fixture: {case_name}");
        assert_eq!(
            expected_json, expected_canonical_json,
            "fixture: {case_name}"
        );
        assert_eq!(actual_obj_id, expected_obj_id, "fixture: {case_name}");
    }

    #[test]
    fn test_rfc8785_fixture_cjk_text() {
        let expected_text = format!(
            "{}",
            "\u{4e2d}\u{6587}\u{ff0c}\u{7e41}\u{9ad4}\u{ff0c}\u{304b}\u{306a}\u{ff0c}\u{d55c}\u{ae00}"
        );
        let expected_json = format!(r#"{{"message":"{}"}}"#, expected_text);

        assert_jcs_fixture(
            "cjk-text",
            r#"{"message":"\u4e2d\u6587\uff0c\u7e41\u9ad4\uff0c\u304b\u306a\uff0c\ud55c\uae00"}"#,
            &expected_json,
        );
    }

    #[test]
    fn test_rfc8785_fixture_utf16_key_sorting() {
        let expected_json = format!(r#"{{"A":3,"{}":2,"{}":1}}"#, "\u{10000}", "\u{e000}");

        assert_jcs_fixture(
            "utf16-key-sorting",
            r#"{"\ue000":1,"\ud800\udc00":2,"A":3}"#,
            &expected_json,
        );
    }

    #[test]
    fn test_rfc8785_fixture_number_canonicalization() {
        assert_jcs_fixture(
            "number-canonicalization",
            r#"{"unsafe_int":"18446744073709551615","safe_int":9007199254740991,"numbers":[333333333.33333329,1E30,4.50,2e-3,0.000000000000000000000000001]}"#,
            r#"{"numbers":[333333333.3333333,1e+30,4.5,0.002,1e-27],"safe_int":9007199254740991,"unsafe_int":"18446744073709551615"}"#,
        );
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct TestNamedObject {
        name: String,
        age: u32,
    }

    impl NamedObject for TestNamedObject {
        fn get_obj_type() -> &'static str {
            "jobj"
        }
    }

    #[test]
    fn test_named_object_trait() {
        let obj = TestNamedObject {
            name: "test".to_string(),
            age: 18,
        };

        let (obj_id, obj_str) = obj.gen_obj_id();
        let obj_json = serde_json::to_value(&obj).unwrap();
        let (obj_id2, obj_str2) = build_named_object_by_json("jobj", &obj_json);

        assert_eq!(obj_id, obj_id2);
        assert_eq!(obj_str, obj_str2);
    }

    #[test]
    fn test_load_obj_from_str() {
        let obj = TestNamedObject {
            name: "test".to_string(),
            age: 18,
        };
        let obj_str = serde_json::to_string(&obj).unwrap();

        let obj2: TestNamedObject = load_named_obj(&obj_str).unwrap();
        assert_eq!(obj2.name, "test");
        assert_eq!(obj2.age, 18);
    }

    #[test]
    fn test_load_named_obj_and_verify() {
        let obj = TestNamedObject {
            name: "test".to_string(),
            age: 18,
        };

        let (obj_id, obj_str) = obj.gen_obj_id();
        let obj2: TestNamedObject = load_named_obj_and_verify(&obj_id, &obj_str).unwrap();
        assert_eq!(obj2.name, "test");
        assert_eq!(obj2.age, 18);

        let bad_obj_id = ObjId::new("jobj:123456").unwrap();
        let err = load_named_obj_and_verify::<TestNamedObject>(&bad_obj_id, &obj_str).unwrap_err();
        assert!(matches!(err, NdnError::InvalidId(_)));
    }

    fn did_web(host: &str) -> DID {
        DID::new("web", host)
    }

    fn assert_named_object_file_roundtrip<T>(case_name: &str, obj: &T) -> serde_json::Value
    where
        T: NamedObject + DeserializeOwned,
    {
        let (obj_id, obj_str) = obj.gen_obj_id();
        let temp_dir = tempdir().unwrap();
        let file_path = temp_dir.path().join(format!("{}.json", case_name));
        fs::write(&file_path, &obj_str).unwrap();

        let decoded: T = load_named_obj_and_verify_from_file(&obj_id, &file_path).unwrap();
        let decoded_json = serde_json::to_value(&decoded).unwrap();
        let encoded_json: serde_json::Value = serde_json::from_str(&obj_str).unwrap();
        assert_eq!(decoded_json, encoded_json);

        json!({
            "objid": obj_id.to_string(),
            "objjson": encoded_json,
        })
    }

    #[test]
    fn test_non_chunk_named_object_file_roundtrip() {
        let mut file_object = crate::FileObject::new(
            "hello.txt".to_string(),
            12,
            "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5"
                .to_string(),
        );
        file_object.content_obj.create_time = 1_700_000_000;
        file_object.content_obj.last_update_time = 1_700_000_120;
        file_object.author = "alice".to_string();
        file_object
            .meta
            .insert("mime".to_string(), json!("text/plain"));

        let path_object = PathObject {
            path: "/repo/apps/demo".to_string(),
            iat: 1_700_000_200,
            target: ObjId::new("cyfile:1234567890abcdef").unwrap(),
            exp: 1_700_086_600,
            host: None,
        };

        let inclusion_content = json!({
            "name": "hello.txt",
            "size": 12,
            "content": "mix256:80c00940db74383f24e9a59c3eaf03f301a24e8c21252055cc118a662405fe3bf175d5"
        });
        let mut inclusion_proof = InclusionProof::new(
            ObjId::new("cyfile:1234567890abcdef").unwrap(),
            inclusion_content,
            did_web("curator.example.com"),
            88,
            vec!["docs".to_string(), "featured".to_string()],
        );
        inclusion_proof.editor = vec!["did:web:editor.example.com".to_string()];
        inclusion_proof.review_url =
            Some("https://curator.example.com/review/hello.txt".to_string());
        inclusion_proof.meta = Some(json!({"score": 9.6, "comment": "stable"}));
        inclusion_proof.iat = 1_700_000_300;
        inclusion_proof.exp = 1_703_110_300;

        let mut relation_object = RelationObject::create_by_link_data(
            ObjId::new("cyfile:1234567890abcdef").unwrap(),
            crate::ObjectLinkData::PartOf(ObjId::new("sha256:1122334455667788").unwrap(), 0..12),
        );
        relation_object.iat = Some(1_700_000_400);
        relation_object.exp = Some(1_700_086_800);
        relation_object
            .body
            .insert("note".to_string(), json!("excerpt"));

        let action_object = ActionObject {
            subject: ObjId::new("cyfile:aaaaaaaaaaaaaaaa").unwrap(),
            action: ACTION_TYPE_VIEWED.to_string(),
            target: ObjId::new("cymsg:bbbbbbbbbbbbbbbb").unwrap(),
            base_on: Some(ObjId::new("cyact:cccccccccccccccc").unwrap()),
            details: Some(json!({"device": "desktop", "source": "unit-test"})),
            iat: 1_700_000_500,
            exp: 1_700_086_900,
        };

        let mut machine_data = BTreeMap::new();
        machine_data.insert("level".to_string(), CanonValue::U64(3));
        machine_data.insert("urgent".to_string(), CanonValue::Bool(true));
        let msg_object = MsgObject {
            from: did_web("alice.example.com"),
            to: vec![did_web("team.example.com")],
            kind: MsgObjKind::GroupMsg,
            to_session: Some("release".to_string()),
            thread: TopicThread {
                topic: Some("发布准备".to_string()),
                reply_to: Some(ObjId::new("cymsg:010203040506").unwrap()),
                correlation_id: Some("corr-001".to_string()),
            },
            relates_to: None,
            mentions: Some(MsgMentions {
                dids: vec![did_web("bob.example.com")],
                all: false,
            }),
            workspace: Some(did_web("workspace.example.com")),
            created_at_ms: 1_700_000_000_000,
            expires_at_ms: Some(1_700_086_400_000),
            nonce: Some(7),
            content: MsgContent {
                title: Some("Hello".to_string()),
                format: Some(MsgContentFormat::ApplicationJson),
                content: "{\"status\":\"ok\"}".to_string(),
                machine: Some(MachineContent {
                    intent: Some("sync".to_string()),
                    data: machine_data,
                }),
                refs: vec![RefItem {
                    role: RefRole::Input,
                    target: RefTarget::DataObj {
                        obj_id: ObjId::new("cyfile:1234567890abcdef").unwrap(),
                        uri_hint: Some("cyfs://hello.txt".to_string()),
                    },
                    label: Some("attachment".to_string()),
                }],
            },
            meta: BTreeMap::from([
                ("priority".to_string(), json!(1)),
                ("lang".to_string(), json!("zh-CN")),
            ]),
        };

        let msg_receipt = ReceiptObj {
            obj_id: ObjId::new("cymsg:010203040506").unwrap(),
            iss: did_web("inbox.example.com"),
            channel: Some("group".to_string()),
            iat: 1_700_000_100_000,
            status: ReceiptStatus::Accepted,
            reason: Some("delivered".to_string()),
        };

        let reports = vec![
            assert_named_object_file_roundtrip("file_object", &file_object),
            assert_named_object_file_roundtrip("path_object", &path_object),
            assert_named_object_file_roundtrip("inclusion_proof", &inclusion_proof),
            assert_named_object_file_roundtrip("relation_object", &relation_object),
            assert_named_object_file_roundtrip("action_object", &action_object),
            assert_named_object_file_roundtrip("msg_object", &msg_object),
            assert_named_object_file_roundtrip("msg_receipt", &msg_receipt),
        ];

        assert_eq!(reports.len(), 7);
        assert!(reports.iter().all(|report| report.get("objid").is_some()));
        assert!(reports.iter().all(|report| report.get("objjson").is_some()));
        println!("{}", serde_json::to_string_pretty(&reports).unwrap());
    }

    #[test]
    fn test_load_named_obj_from_file() {
        let obj = TestNamedObject {
            name: "file-test".to_string(),
            age: 20,
        };
        let temp_dir = tempdir().unwrap();
        let file_path = temp_dir.path().join("test_named_object.json");
        fs::write(&file_path, serde_json::to_string(&obj).unwrap()).unwrap();

        let decoded: TestNamedObject = load_named_obj_from_file(&file_path).unwrap();
        assert_eq!(decoded.name, "file-test");
        assert_eq!(decoded.age, 20);
    }
}
