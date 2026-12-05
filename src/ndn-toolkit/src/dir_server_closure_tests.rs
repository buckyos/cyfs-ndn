//! cyfs-ndn-dir as the download service of local-model weights: a `dirobj.meta` directory
//! becomes a PIKG `dir` closure (the ids `PikgDirContent::from_local_dir` gives), every object
//! and chunk of it is served by id, `.cyobj` drops are published by id, and
//! `pull_dir_resumable` gets it all back.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use filetime::{set_file_mtime, FileTime};
use named_store::NamedDataMgr;
use ndn_lib::{
    try_build_named_object_by_json, ChunkId, ChunkList, ChunkType, DirObject, FileObject, ObjId,
    SimpleMapItem, CHUNK_DEFAULT_SIZE, OBJ_TYPE_CHUNK_LIST, OBJ_TYPE_DIR, OBJ_TYPE_FILE,
};
use serde_json::{json, Value};
use tempfile::TempDir;

use crate::cyfs_ndn_dir_pull::DirPullOptions;
use crate::cyfs_ndn_dir_server::{cyobj_object_id, SidecarRecord};
use crate::cyfs_tests::{
    create_test_store_mgr, make_server_client_pair, mix256_from_bytes, pseudo_random_bytes,
};

const BASE: &str = "http://local.test/ndn";
const BIG: usize = CHUNK_DEFAULT_SIZE as usize + 1024 * 1024 + 7;

/// The content of a weights directory: one file above 32 MiB, a small one, an empty one, a sub
/// directory.
fn weights() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("model.gguf", pseudo_random_bytes(BIG, 7)),
        ("config.json", br#"{"architectures":["Qwen"]}"#.to_vec()),
        ("empty.txt", Vec::new()),
        ("tokenizer/vocab.txt", pseudo_random_bytes(70_000, 9)),
    ]
}

fn write_files(dir: &Path, files: &[(&str, Vec<u8>)]) {
    for (path, bytes) in files {
        let full = dir.join(path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(full, bytes).unwrap();
    }
}

/// `PikgDirContent::from_local_dir` (buckyos `kernel/buckyos-api/src/pikg/dir_form.rs`), step for
/// step: the id `buckyos pikg` gives a plain directory.
fn pikg_dir_id(path: &Path, name: &str) -> (ObjId, u64) {
    let mut entries: Vec<_> = std::fs::read_dir(path).unwrap().map(|e| e.unwrap()).collect();
    entries.sort_by_key(|entry| entry.file_name());
    let mut dir = DirObject::new(Some(name.to_string()));
    for entry in entries {
        let name = entry.file_name().into_string().unwrap();
        if entry.file_type().unwrap().is_dir() {
            let (id, size) = pikg_dir_id(&entry.path(), &name);
            dir.add_directory(name, id, size).unwrap();
            continue;
        }
        let bytes = std::fs::read(entry.path()).unwrap();
        let chunks: Vec<ChunkId> = bytes.chunks(CHUNK_DEFAULT_SIZE as usize).map(mix256_from_bytes).collect();
        let content = match chunks.len() {
            0 => String::new(),
            1 => chunks[0].to_string(),
            _ => ChunkList::from_chunk_list(chunks).unwrap().gen_obj_id().0.to_string(),
        };
        let file = FileObject::new(name.clone(), bytes.len() as u64, content);
        let (id, _) = try_build_named_object_by_json(OBJ_TYPE_FILE, &serde_json::to_value(&file).unwrap()).unwrap();
        dir.file_size += bytes.len() as u64;
        dir.file_count += 1;
        dir.total_size += bytes.len() as u64;
        dir.object_map.insert(name, SimpleMapItem::ObjId(id));
    }
    let (id, _) = dir.gen_obj_id().unwrap();
    (id, dir.total_size)
}

// ---------------------------------------------------------------------
// The `dir` form check (the rules of dir_form.rs `parse_node` / `walk_closure`, plus "every time
// is 0" and "a file carries nothing but name, size and content")
// ---------------------------------------------------------------------

const DIR_FIELDS: [&str; 17] = [
    "did", "name", "author", "owner", "create_time", "last_update_time", "copyright", "tags", "categories",
    "base_on", "directory", "references", "exp", "total_size", "file_count", "file_size", "body",
];
const FILE_FIELDS: [&str; 5] = ["name", "size", "content", "create_time", "last_update_time"];

struct ClosureFile {
    size: u64,
    chunks: Vec<ChunkId>,
}

#[derive(Default)]
struct Closure {
    objects: Vec<ObjId>,
    files: BTreeMap<String, ClosureFile>,
}

async fn stored_json(store: &NamedDataMgr, id: &ObjId) -> Value {
    let text = store.get_object(id).await.unwrap_or_else(|e| panic!("{} not stored: {e}", id.to_string()));
    let value: Value = serde_json::from_str(&text).unwrap();
    let recomputed = if id.obj_type == OBJ_TYPE_CHUNK_LIST {
        ChunkList::from_json_value(value.clone()).unwrap().gen_obj_id().0
    } else {
        try_build_named_object_by_json(&id.obj_type, &value).unwrap().0
    };
    assert_eq!(&recomputed, id);
    value
}

fn canonical_id(text: &str) -> ObjId {
    let id = ObjId::new(text).unwrap();
    assert_eq!(id.to_string(), text, "not a canonical id");
    id
}

fn assert_times_zero(id: &ObjId, object: &serde_json::Map<String, Value>) {
    for field in ["create_time", "last_update_time"] {
        assert_eq!(object.get(field), Some(&json!(0)), "{} {field}", id.to_string());
    }
}

fn assert_mix256(chunk: &ChunkId) -> u64 {
    assert_eq!(chunk.chunk_type, ChunkType::Mix256);
    let length = chunk.get_length().unwrap();
    assert_eq!(chunk.hash_result.len(), ChunkId::mix_length_and_hash_result(length, &[0u8; 32]).len());
    length
}

async fn check_dir_form(store: &NamedDataMgr, root: &ObjId) -> Closure {
    let mut closure = Closure::default();
    let mut stack = vec![(root.clone(), String::new())];
    while let Some((dir_id, prefix)) = stack.pop() {
        let value = stored_json(store, &dir_id).await;
        let object = value.as_object().unwrap();
        for key in object.keys() {
            assert!(DIR_FIELDS.contains(&key.as_str()), "dir {} has {key}", dir_id.to_string());
        }
        assert_times_zero(&dir_id, object);
        let (mut sum, mut files, mut direct) = (0u64, 0u64, 0u64);
        let body = object.get("body").and_then(Value::as_object).cloned().unwrap_or_default();
        for (name, child) in body {
            assert!(!name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\', '\0']));
            let child_id = canonical_id(child.as_str().expect("children are referenced by id"));
            let path = if prefix.is_empty() { name.clone() } else { format!("{prefix}/{name}") };
            if child_id.obj_type == OBJ_TYPE_DIR {
                let child_value = stored_json(store, &child_id).await;
                assert_eq!(child_value["name"], json!(name));
                sum += child_value["total_size"].as_u64().unwrap();
                stack.push((child_id, path));
                continue;
            }
            assert_eq!(child_id.obj_type, OBJ_TYPE_FILE);
            let file = check_file(store, &child_id, &name, &mut closure).await;
            sum += file.size;
            files += 1;
            direct += file.size;
            closure.files.insert(path, file);
        }
        assert_eq!(object["total_size"], json!(sum));
        assert_eq!(object["file_count"], json!(files));
        assert_eq!(object["file_size"], json!(direct));
        closure.objects.push(dir_id);
    }
    closure
}

async fn check_file(store: &NamedDataMgr, id: &ObjId, name: &str, closure: &mut Closure) -> ClosureFile {
    let value = stored_json(store, id).await;
    let object = value.as_object().unwrap();
    for key in object.keys() {
        assert!(FILE_FIELDS.contains(&key.as_str()), "file {name} has {key}");
    }
    assert_times_zero(id, object);
    assert_eq!(object["name"], json!(name));
    let size = object.get("size").map(|v| v.as_u64().unwrap()).unwrap_or(0);
    let content = object.get("content").map(|v| v.as_str().unwrap()).unwrap_or("");
    let chunks = if content.is_empty() {
        assert_eq!(size, 0);
        Vec::new()
    } else {
        let content_id = canonical_id(content);
        if content_id.is_chunk() {
            vec![ChunkId::from_obj_id(&content_id)]
        } else {
            assert_eq!(content_id.obj_type, OBJ_TYPE_CHUNK_LIST);
            let list = stored_json(store, &content_id).await;
            closure.objects.push(content_id);
            ChunkList::from_json_value(list).unwrap().body
        }
    };
    let mut total = 0u64;
    for (index, chunk) in chunks.iter().enumerate() {
        let length = assert_mix256(chunk);
        if index + 1 < chunks.len() {
            assert_eq!(length, CHUNK_DEFAULT_SIZE);
        } else {
            assert!(length > 0 && length <= CHUNK_DEFAULT_SIZE);
        }
        total += length;
    }
    assert_eq!(total, size, "{name}");
    closure.objects.push(id.clone());
    ClosureFile { size, chunks }
}

// ---------------------------------------------------------------------

#[tokio::test]
async fn weights_dir_is_a_pikg_dir_closure_served_by_id_and_pulled_back() {
    let tmp = TempDir::new().unwrap();
    let (server, client, store) = make_server_client_pair(&tmp.path().join("a")).await;
    let root = server.config().semantic_root.clone();
    let files = weights();
    let big = &files[0].1;

    let weights_dir = root.join("qwen-weights");
    write_files(&weights_dir, &files);
    std::fs::write(weights_dir.join("dirobj.meta"), br#"{"name":"model","meta":{"not":"used"}}"#).unwrap();
    std::fs::write(weights_dir.join(".gitattributes"), b"*.gguf filter=lfs").unwrap();
    std::fs::write(weights_dir.join("notes.cyobj"), b"{}").unwrap();
    // a big file on its own, outside any objectified directory (a hard link: no second copy)
    std::fs::hard_link(weights_dir.join("model.gguf"), root.join("standalone.gguf")).unwrap();

    assert_eq!(server.scan_and_objectify().await.unwrap(), 2);
    let sidecar = SidecarRecord::read_from(&root.join("qwen-weights.cyobj")).unwrap();
    assert_eq!(sidecar.obj_type, OBJ_TYPE_DIR);
    let dir_id = ObjId::new(&sidecar.obj_id).unwrap();

    // the PIKG `dir` form, with the id the PIKG builder gives the same files
    let closure = check_dir_form(&store, &dir_id).await;
    let paths: Vec<&str> = closure.files.keys().map(String::as_str).collect();
    assert_eq!(paths, vec!["config.json", "empty.txt", "model.gguf", "tokenizer/vocab.txt"]);
    assert_eq!(closure.files["model.gguf"].chunks.len(), 2);
    assert!(closure.files["empty.txt"].chunks.is_empty());
    assert_eq!(stored_json(&store, &dir_id).await["name"], json!("model"));
    let plain = tmp.path().join("plain");
    write_files(&plain, &files);
    assert_eq!(pikg_dir_id(&plain, "model").0, dir_id);

    // every object and every chunk by id, over HTTP
    for id in closure.objects.iter() {
        client.get(format!("{BASE}/{}", id.to_string())).raw().obj_id(id.clone()).send().await.unwrap().object().await.unwrap();
    }
    for (path, file) in closure.files.iter() {
        let bytes = &files.iter().find(|(p, _)| p == path).unwrap().1;
        let mut offset = 0usize;
        for chunk in file.chunks.iter() {
            let got = client.get(format!("{BASE}/{}", chunk.to_string())).obj_id(chunk.to_obj_id()).send().await.unwrap().bytes().await.unwrap();
            assert_eq!(got[..], bytes[offset..offset + got.len()], "{path}");
            offset += got.len();
        }
        assert_eq!(offset, bytes.len());
    }

    // the standalone big file is a chunk list too, and streams whole
    let standalone = SidecarRecord::read_from(&root.join("standalone.gguf.cyobj")).unwrap();
    let content = ObjId::new(standalone.obj_json["content"].as_str().unwrap()).unwrap();
    assert_eq!(content.obj_type, OBJ_TYPE_CHUNK_LIST);
    let streamed = client.get(format!("{BASE}/standalone.gguf")).send().await.unwrap().bytes().await.unwrap();
    assert!(streamed == *big);

    // a PackageMeta dropped as `<name>.pkg.cyobj` is published by id
    let package_meta = json!({
        "name": "qwen3-5-4b-q4-k-m.model",
        "version": "1.0.0",
        "size": closure.files.values().map(|f| f.size).sum::<u64>(),
        "content": dir_id.to_string(),
        "create_time": 0,
        "last_update_time": 0,
        "deps": {}
    });
    let meta_path = root.join("qwen3-5-4b-q4-k-m.pkg.cyobj");
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&package_meta).unwrap()).unwrap();
    assert_eq!(server.scan_and_objectify().await.unwrap(), 1);
    let (meta_id, _) = try_build_named_object_by_json("pkg", &package_meta).unwrap();
    assert_eq!(cyobj_object_id(&meta_path).unwrap(), meta_id);
    let (_, got) = client.get(format!("{BASE}/{}", meta_id.to_string())).raw().obj_id(meta_id.clone()).send().await.unwrap().object().await.unwrap();
    assert_eq!(got, package_meta);

    // the same files in another directory, other mtimes: the same cydir
    let (server_b, _, store_b) = make_server_client_pair(&tmp.path().join("b")).await;
    let elsewhere = server_b.config().semantic_root.join("mirror").join("v1");
    write_files(&elsewhere, &files);
    std::fs::write(elsewhere.join("dirobj.meta"), br#"{"name":"model"}"#).unwrap();
    for (path, _) in files.iter() {
        set_file_mtime(elsewhere.join(path), FileTime::from_unix_time(978_307_200, 0)).unwrap();
    }
    server_b.scan_and_objectify().await.unwrap();
    let sidecar_b = SidecarRecord::read_from(&server_b.config().semantic_root.join("mirror/v1.cyobj")).unwrap();
    assert_eq!(sidecar_b.obj_id, sidecar.obj_id);
    check_dir_form(&store_b, &dir_id).await;

    // L3-1 takes it back, complete
    let local = create_test_store_mgr(&tmp.path().join("client")).await;
    let target = tmp.path().join("pulled");
    let opts = DirPullOptions { retry_initial: Duration::from_millis(10), ..Default::default() };
    let result = client.pull_dir_resumable(BASE, &dir_id, &target, &local, opts).await.unwrap();
    assert_eq!(result.files.len(), 4);
    for (path, bytes) in files.iter() {
        assert!(std::fs::read(target.join(path)).unwrap() == *bytes, "{path}");
    }
    assert!(local.is_object_stored(&dir_id, None).await.unwrap());
    let tail = local.get_chunk_data(&closure.files["model.gguf"].chunks[1]).await.unwrap();
    assert!(tail[..] == big[CHUNK_DEFAULT_SIZE as usize..]);
}

#[tokio::test]
async fn root_name_is_the_directory_name_unless_the_marker_names_it() {
    let files = vec![("a.txt", b"alpha".to_vec()), ("sub/b.txt", b"beta".to_vec())];
    let tmp = TempDir::new().unwrap();
    let (server, _, store) = make_server_client_pair(tmp.path()).await;
    let root = server.config().semantic_root.clone();
    write_files(&root.join("model"), &files);
    std::fs::write(root.join("model/dirobj.meta"), b"").unwrap();
    write_files(&root.join("renamed"), &files);
    std::fs::write(root.join("renamed/dirobj.meta"), br#"{"name":"model"}"#).unwrap();
    write_files(&root.join("other"), &files);
    std::fs::write(root.join("other/dirobj.meta"), b"{}").unwrap();
    server.scan_and_objectify().await.unwrap();

    let id_of = |name: &str| ObjId::new(&SidecarRecord::read_from(&root.join(format!("{name}.cyobj"))).unwrap().obj_id).unwrap();
    assert_eq!(id_of("model"), id_of("renamed"));
    assert_ne!(id_of("model"), id_of("other"));
    let plain = tmp.path().join("plain");
    write_files(&plain, &files);
    assert_eq!(pikg_dir_id(&plain, "other").0, id_of("other"));
    assert_eq!(stored_json(&store, &id_of("other")).await["name"], json!("other"));

    // a touched file is objectified again, to the same id
    set_file_mtime(root.join("model/a.txt"), FileTime::from_unix_time(1_000_000_000, 0)).unwrap();
    assert_eq!(server.scan_and_objectify().await.unwrap(), 1);
    assert_eq!(id_of("model"), id_of("renamed"));
}

#[tokio::test]
async fn cyobj_records_are_published_only_when_their_id_holds() {
    let tmp = TempDir::new().unwrap();
    let (server, client, store) = make_server_client_pair(tmp.path()).await;
    let root = server.config().semantic_root.clone();

    let object = json!({"name": "receipt", "amount": 3});
    let (good_id, _) = try_build_named_object_by_json("cyrece", &object).unwrap();
    let record = json!({"obj_type": "cyrece", "obj_id": good_id.to_string(), "obj_json": object});
    std::fs::write(root.join("good.cyobj"), record.to_string()).unwrap();
    let (other_id, _) = try_build_named_object_by_json("cyrece", &json!({"name": "other"})).unwrap();
    let lying = json!({"obj_type": "cyrece", "obj_id": other_id.to_string(), "obj_json": {"name": "lie"}});
    std::fs::write(root.join("lying.cyobj"), lying.to_string()).unwrap();
    std::fs::write(root.join("untyped.cyobj"), json!({"name": "no type"}).to_string()).unwrap();

    assert_eq!(server.scan_and_objectify().await.unwrap(), 1);
    assert!(store.get_object(&good_id).await.is_ok());
    assert!(store.get_object(&other_id).await.is_err());

    // by id, and by path (`/ndn/good` resolves through `good.cyobj`)
    let (_, got) = client.get(format!("{BASE}/{}", good_id.to_string())).raw().obj_id(good_id.clone()).send().await.unwrap().object().await.unwrap();
    assert_eq!(got, object);
    let resp = client.get(format!("{BASE}/good")).send().await.unwrap();
    assert_eq!(resp.meta().cyfs_headers.obj_id.as_ref(), Some(&good_id));
}

#[tokio::test]
async fn junk_left_by_file_managers_is_not_in_the_closure() {
    let files = vec![("model.gguf", b"gguf".to_vec()), ("sub/b.bin", b"beta".to_vec()), ("empty/.keep", Vec::new())];
    let tmp = TempDir::new().unwrap();
    let (server, _, _) = make_server_client_pair(tmp.path()).await;
    let root = server.config().semantic_root.clone();
    for dir in ["clean", "junk"] {
        write_files(&root.join(dir), &files);
        std::fs::write(root.join(dir).join("dirobj.meta"), br#"{"name":"model"}"#).unwrap();
    }
    let junk = root.join("junk");
    let names = [
        ".DS_Store", "._model.gguf", ".git/HEAD", "sub/.DS_Store", "m.gguf.cyobj", "sub/dirobj.meta", "object.template",
        "__MACOSX/._model.gguf", "Thumbs.db", "sub/ehthumbs.db", "desktop.ini", "$RECYCLE.BIN/x", "System Volume Information/x",
    ];
    write_files(&junk, &names.iter().map(|name| (*name, b"junk".to_vec())).collect::<Vec<_>>());
    #[cfg(unix)]
    std::os::unix::fs::symlink(junk.join("sub"), junk.join(".linked")).unwrap();
    server.scan_and_objectify().await.unwrap();

    let id_of = |name: &str| SidecarRecord::read_from(&root.join(format!("{name}.cyobj"))).unwrap().obj_id;
    assert_eq!(id_of("junk"), id_of("clean"));
}
