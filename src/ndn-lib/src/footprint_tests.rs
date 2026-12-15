use crate::*;
use serde_json::{json, Value};

fn examples() -> Vec<(Value, &'static str)> {
    vec![
        (
            json!({
              "v": 1,
              "actor": "did:bns:alice",
              "visit_id": "b7c3e1d8426f4a59941763bc0a5d128f",
              "kind": "arrive",
              "occurred_at_ms": 1774658400000u64,
              "tz": "Asia/Tokyo",
              "place": {"name": "樱花园", "country": "JP", "geo": {"lat": 35.123456, "lon": 139.654321}},
              "companions": [{"name": "小禾", "did": "did:bns:he"}, {"name": "阿婆"}],
              "title": "雨停了",
              "note": "桥边第一棵开了。",
              "stamp": "cyfile:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
              "attachments": [
                "cyfile:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "cyfile:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
              ]
            }),
            "cyfoot:7eeebddbf99556d21bd2245c3f9a51e0b99c1b9b64f9dc566d17307702ea6cb8",
        ),
        (
            json!({
              "v": 1,
              "actor": "did:bns:alice",
              "visit_id": "b7c3e1d8426f4a59941763bc0a5d128f",
              "kind": "leave",
              "occurred_at_ms": 1774664700000u64,
              "tz": "Asia/Tokyo",
              "place": {"name": "樱花园", "country": "JP", "geo": {"lat": 35.123456, "lon": 139.654321}}
            }),
            "cyfoot:07f423dfde92dcc51f3d26c4e5b59bf681015f7032ea14341d74aad34d734b6f",
        ),
        (
            json!({
              "v": 1,
              "actor": "did:bns:alice",
              "visit_id": "70dab85336524c06aaf3b740ef3d012c",
              "kind": "checkin",
              "occurred_at_ms": 1774677600000u64,
              "tz": "Asia/Tokyo",
              "place": {"name": "樱花园"}
            }),
            "cyfoot:7cbf56e2909136be546d3f6ee8a25d13dbd2a5d2f3a314b8584b89cbb03460b5",
        ),
        (
            json!({"v":1,"actor":"did:bns:a","visit_id":"f".repeat(32),"kind":"leave","occurred_at_ms":0,"place":{"address":"A"},"x_test":{"a":1},
                   "origin":{"url":"https://aiws-trip.example/trip/day?id=day&block=passport&record=r1","app_id":"aiworkspace","workspace_id":"trip","source_id":"visits","record_id":"r1"}}),
            "",
        ),
    ]
}
#[test]
fn footprint_vectors() {
    let mut valid = vec![];
    let mut invalid = vec![];
    let mut inputs = examples();
    let mut web = inputs[2].0.clone();
    web["origin"] = json!({"url":"https://example.org/trips/42?day=2#visit-7"});
    inputs.push((web, ""));
    for (input, expected) in inputs {
        let (obj, id) = FootprintObject::from_json_value_checked(input.clone()).unwrap();
        let (_, canonical) = try_build_named_object_by_json("cyfoot", &input).unwrap();
        if !expected.is_empty() {
            assert_eq!(id.to_string(), expected);
        }
        let known = KnownStandardObject::from_obj_data(&id, &canonical).unwrap();
        let children = known.get_child_objs().unwrap();
        assert_eq!(
            children,
            obj.child_objs()
                .into_iter()
                .map(|i| (i, None))
                .collect::<Vec<_>>()
        );
        valid.push(json!({"object":input,"object_id":id,"canonical":canonical,"identity_key":obj.identity_key(),"children":obj.child_objs()}));
    }
    for (name, patch) in [
        (
            "self",
            json!({"companions":[{"name":"A","did":"did:bns:alice"}]}),
        ),
        (
            "duplicate",
            json!({"companions":[{"name":"A","did":"did:bns:a"},{"name":"B","did":"did:bns:a"}]}),
        ),
        ("extra", json!({"companions":[{"name":"A","role":"guest"}]})),
        (
            "geo",
            json!({"place":{"name":"A","geo":{"lat":91,"lon":2}}}),
        ),
        (
            "precision",
            json!({"place":{"name":"A","geo":{"lat":1.1234567,"lon":2}}}),
        ),
        (
            "accuracy",
            json!({"place":{"name":"A","geo":{"lat":1,"lon":2,"accuracy_m":-1}}}),
        ),
        ("visit", json!({"visit_id":"F".repeat(32)})),
        ("actor", json!({"actor":"did:bns:a#b"})),
        ("origin_no_locator", json!({"origin":{"workspace_id":"ws"}})),
        ("origin_empty", json!({"origin":{}})),
        ("origin_relative_url", json!({"origin":{"app_id":"maps","url":"/trip/1"}})),
        ("origin_bad_scheme", json!({"origin":{"url":"javascript:alert(1)"}})),
        ("origin_bad_authority", json!({"origin":{"url":"https:///trip"}})),
        ("origin_credentials", json!({"origin":{"url":"https://user:pass@example.org/"}})),
        ("origin_spaces", json!({"origin":{"url":"https://example.org/a b"}})),
        ("origin_long_url", json!({"origin":{"url":format!("https://example.org/{}", "a".repeat(2048))}})),
        ("origin_blank", json!({"origin":{"app_id":" "}})),
        ("origin_null", json!({"origin":{"app_id":"maps","record_id":null}})),
        ("origin_long", json!({"origin":{"app_id":"maps","source_id":"a".repeat(257)}})),
        ("origin_extra", json!({"origin":{"app_id":"maps","other":"x"}})),
        ("empty", json!({"note":""})),
        ("kind", json!({"kind":"other"})),
        ("url", json!({"stamp":"https://example.org"})),
        ("version", json!({"v":2})),
        ("null", json!({"tz":null})),
        ("list", json!({"attachments":[]})),
        ("unknown", json!({"workspace_id":"ws"})),
        ("bigint", json!({"x_n":9007199254740992u64})),
        ("float", json!({"x_n":0.1})),
        ("time", json!({"occurred_at_ms":253402300800000u64})),
    ] {
        let mut input = examples().remove(0).0;
        input
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        let err = FootprintObject::from_json_value_checked(input.clone()).unwrap_err();
        invalid.push(json!({"name":name,"object":input,"error":err.to_string()}));
    }
    let mut input = examples().remove(0).0;
    input["x_big"] = json!("x".repeat(65536));
    assert!(FootprintObject::from_json_value_checked(input).is_err());
    if let Ok(dir) = std::env::var("NDN_OBJECT_VECTORS_DIR") {
        let vectors = json!({"valid":valid,"invalid":invalid});
        std::fs::write(
            std::path::Path::new(&dir).join("footprint_object_vectors.json"),
            serde_json::to_string_pretty(&vectors).unwrap() + "\n",
        )
        .unwrap();
    }
}

#[test]
fn origin_changes_the_object_but_not_the_visit() {
    let (mut v, _) = examples().remove(0);
    let (a, first) = FootprintObject::from_json_value_checked(v.clone()).unwrap();
    v["origin"] = json!({"app_id":"maps"});
    let (b, second) = FootprintObject::from_json_value_checked(v).unwrap();
    assert_ne!(first, second);
    assert_eq!(a.identity_key(), b.identity_key());
    assert_eq!(a.child_objs(), b.child_objs());
}

#[test]
fn footprint_raw_and_jwt() {
    let (v, _) = examples().pop().unwrap();
    let (id, s) = try_build_named_object_by_json("cyfoot", &v).unwrap();
    for raw in [
        s.replace("\"v\":1", r#""v":0,"\u0076":1"#),
        s.replace(":0", ":-0"),
        s.replace("\"A\"", r#""\ud800""#),
    ] {
        assert!(FootprintObject::from_obj_data_checked(&id, &raw).is_err());
    }
    let (private, public) = crate::msgobj::tests::test_keys();
    let jwt = named_obj_to_jwt(&v, &private, Some("did:bns:a#key".into())).unwrap();
    let obj = verify_footprint_jwt(&id, &jwt, "did:bns:a", &public).unwrap();
    assert_eq!(
        obj,
        FootprintObject::from_obj_data_checked(&id, &s).unwrap()
    );
    assert!(verify_footprint_jwt(&id, &jwt, "did:bns:b", &public).is_err());
    assert!(verify_footprint_jwt(&id, &(jwt + "a"), "did:bns:a", &public).is_err());
}
