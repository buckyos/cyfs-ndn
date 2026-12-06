use super::*;
use buckyos_kit::*;
use name_lib::DID;
use named_store::{NamedDataMgr, NamedLocalStore, StoreLayout, StoreTarget};
use ndn_lib::{ChunkList, FileObject, ObjId, StoreMode, CHUNK_DEFAULT_SIZE};
use ndn_toolkit::{cacl_file_object, CheckMode};
use tempfile::tempdir;
use tokio::io::AsyncWriteExt;

async fn setup_test_env() -> (PackageEnv, tempfile::TempDir) {
    unsafe {
        std::env::set_var("BUCKY_LOG", "debug");
    }
    init_logging("test_package_lib", false);
    let temp_dir = tempdir().unwrap();
    let env = PackageEnv::new(temp_dir.path().to_path_buf());

    // 创建pkgs目录
    tokio_fs::create_dir_all(env.get_install_dir())
        .await
        .unwrap();

    (env, temp_dir)
}

async fn create_test_store_mgr(base_dir: &Path) -> NamedDataMgr {
    let store = NamedLocalStore::get_named_store_by_path(base_dir.join("named_store"))
        .await
        .unwrap();
    let store_id = store.store_id().to_string();
    let store_ref = Arc::new(tokio::sync::Mutex::new(store));

    let store_mgr = NamedDataMgr::new();
    store_mgr.register_store(store_ref).await;
    store_mgr
        .add_layout(StoreLayout::new(
            1,
            vec![StoreTarget {
                store_id,
                device_did: String::new(),
                capacity: None,
                used: None,
                readonly: false,
                enabled: true,
                weight: 1,
            }],
            0,
            0,
        ))
        .await;

    store_mgr
}

async fn create_test_pkg_archive(base_dir: &Path) -> PathBuf {
    let archive_path = base_dir.join("test-pkg.tar.gz");
    let file = File::create(&archive_path).await.unwrap();
    let encoder = async_compression::tokio::write::GzipEncoder::new(file);
    let mut builder = tokio_tar::Builder::new(encoder);

    let payload = b"hello from package";
    let mut header = tokio_tar::Header::new_gnu();
    header.set_size(payload.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder
        .append_data(&mut header, "bin/hello.txt", &payload[..])
        .await
        .unwrap();

    let mut encoder = builder.into_inner().await.unwrap();
    encoder.shutdown().await.unwrap();

    archive_path
}

fn insert_pkg_meta_to_db(env: &PackageEnv, pkg_meta: &PackageMeta) -> ObjId {
    let meta_db = MetaIndexDb::create_or_open(env.get_meta_db_path()).unwrap();
    let (meta_obj_id, pkg_meta_str) = pkg_meta.gen_obj_id();
    meta_db
        .add_pkg_meta(
            &meta_obj_id.to_string(),
            &pkg_meta_str,
            &pkg_meta.author,
            None,
        )
        .unwrap();
    meta_db
        .set_pkg_version(
            &pkg_meta.name,
            &pkg_meta.author,
            &pkg_meta.version,
            &meta_obj_id.to_string(),
            pkg_meta.version_tag.as_deref(),
        )
        .unwrap();
    meta_obj_id
}

async fn create_indexed_object_dir(env: &PackageEnv, pkg_meta: &PackageMeta) -> PathBuf {
    let meta_obj_id = insert_pkg_meta_to_db(env, pkg_meta);
    let object_dir = env
        .get_pkg_object_dir(&meta_obj_id.to_string(), pkg_meta)
        .unwrap();
    tokio_fs::create_dir_all(&object_dir).await.unwrap();
    object_dir
}

#[test]
fn test_package_env_config_parse() {
    let current = serde_json::from_str::<PackageEnvConfig>(
        r#"{"enable_meta_db":true,"prefix":"nightly-linux-amd64"}"#,
    )
    .unwrap();
    assert!(current.enable_meta_db);
    assert_eq!(
        serde_json::to_value(&current).unwrap()["enable_meta_db"],
        true
    );

    assert!(
        serde_json::from_str::<PackageEnvConfig>(r#"{"prefix":"nightly-freebsd-amd64"}"#)
            .is_err()
    );
}

#[tokio::test]
async fn test_meta_db_load_success_and_missing_object_directory() {
    let (mut env, _temp) = setup_test_env().await;
    env.config.enable_meta_db = true;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, Some("stable"));
    let object_dir = create_indexed_object_dir(&env, &pkg_meta).await;

    let loaded = env.load("test.pkg#1.0.0:stable").await.unwrap();
    assert_eq!(loaded.full_path, object_dir);

    tokio_fs::remove_dir_all(&object_dir).await.unwrap();
    let friendly_dir = env.work_dir.join("test.pkg");
    tokio_fs::create_dir_all(&friendly_dir).await.unwrap();
    let error = env.load("test.pkg#1.0.0:stable").await.unwrap_err();
    assert!(matches!(error, PkgError::FileNotFoundError(_)));
}

#[tokio::test]
async fn test_meta_db_load_missing_db_does_not_create_or_fallback() {
    let (mut env, _temp) = setup_test_env().await;
    env.config.enable_meta_db = true;
    let db_path = env.get_meta_db_path();
    let friendly_dir = env.work_dir.join("test.pkg");
    tokio_fs::create_dir_all(&friendly_dir).await.unwrap();

    let error = env.load("test.pkg").await.unwrap_err();
    assert!(matches!(error, PkgError::MetaDbError(_)));
    assert!(!db_path.exists());
}

#[tokio::test]
async fn test_meta_db_load_rejects_corrupt_and_incompatible_db() {
    let (mut env, _temp) = setup_test_env().await;
    env.config.enable_meta_db = true;
    let db_path = env.get_meta_db_path();
    tokio_fs::write(&db_path, b"not a sqlite database")
        .await
        .unwrap();
    assert!(matches!(
        env.load("test.pkg").await.unwrap_err(),
        PkgError::MetaDbError(_)
    ));

    tokio_fs::remove_file(&db_path).await.unwrap();
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute("CREATE TABLE pkg_metas (metaobjid TEXT PRIMARY KEY)", [])
        .unwrap();
    assert!(matches!(
        env.load("test.pkg").await.unwrap_err(),
        PkgError::MetaDbError(_)
    ));
}

#[tokio::test]
async fn test_meta_db_not_found_does_not_check_friendly_directory() {
    let (mut env, _temp) = setup_test_env().await;
    env.config.enable_meta_db = true;
    MetaIndexDb::create_or_open(env.get_meta_db_path()).unwrap();
    tokio_fs::create_dir_all(env.work_dir.join("test.pkg"))
        .await
        .unwrap();

    assert!(matches!(
        env.load("test.pkg").await.unwrap_err(),
        PkgError::FileNotFoundError(_)
    ));
}

#[tokio::test]
async fn test_meta_db_load_rejects_mismatched_metadata_fields() {
    let (mut env, _temp) = setup_test_env().await;
    env.config.enable_meta_db = true;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let meta_db = MetaIndexDb::create_or_open(env.get_meta_db_path()).unwrap();

    let wrong_name = PackageMeta::new("other.pkg", "1.0.0", "test", &owner, Some("stable"));
    let (wrong_name_id, wrong_name_json) = wrong_name.gen_obj_id();
    meta_db
        .add_pkg_meta(
            &wrong_name_id.to_string(),
            &wrong_name_json,
            &wrong_name.author,
            None,
        )
        .unwrap();
    meta_db
        .set_pkg_version(
            "test.pkg",
            "test",
            "1.0.0",
            &wrong_name_id.to_string(),
            Some("stable"),
        )
        .unwrap();
    assert!(matches!(
        env.load("test.pkg#1.0.0:stable").await.unwrap_err(),
        PkgError::LoadError(_, _)
    ));

    let wrong_version =
        PackageMeta::new("version.pkg", "2.0.0", "test", &owner, Some("stable"));
    let (wrong_version_id, wrong_version_json) = wrong_version.gen_obj_id();
    meta_db
        .add_pkg_meta(
            &wrong_version_id.to_string(),
            &wrong_version_json,
            &wrong_version.author,
            None,
        )
        .unwrap();
    meta_db
        .set_pkg_version(
            "version.pkg",
            "test",
            "1.0.0",
            &wrong_version_id.to_string(),
            Some("stable"),
        )
        .unwrap();
    assert!(matches!(
        env.load("version.pkg#1.0.0:stable").await.unwrap_err(),
        PkgError::LoadError(_, _)
    ));

    let wrong_tag = PackageMeta::new("tag.pkg", "1.0.0", "test", &owner, Some("beta"));
    let (wrong_tag_id, wrong_tag_json) = wrong_tag.gen_obj_id();
    meta_db
        .add_pkg_meta(
            &wrong_tag_id.to_string(),
            &wrong_tag_json,
            &wrong_tag.author,
            None,
        )
        .unwrap();
    meta_db
        .set_pkg_version(
            "tag.pkg",
            "test",
            "1.0.0",
            &wrong_tag_id.to_string(),
            Some("stable"),
        )
        .unwrap();
    assert!(matches!(
        env.load("tag.pkg#1.0.0:stable").await.unwrap_err(),
        PkgError::LoadError(_, _)
    ));

    let indexed_meta = PackageMeta::new("obj.pkg", "1.0.0", "test", &owner, None);
    let replacement_meta = PackageMeta::new("obj.pkg", "1.0.1", "test", &owner, None);
    let (indexed_obj_id, _) = indexed_meta.gen_obj_id();
    let (_, replacement_json) = replacement_meta.gen_obj_id();
    meta_db
        .add_pkg_meta(
            &indexed_obj_id.to_string(),
            &replacement_json,
            &replacement_meta.author,
            None,
        )
        .unwrap();
    assert!(matches!(
        env.load(&format!("obj.pkg#{}", indexed_obj_id.to_string()))
            .await
            .unwrap_err(),
        PkgError::LoadError(_, _)
    ));
}

#[tokio::test]
async fn test_directory_load_ignores_db_and_rejects_version_resolution() {
    let (env, _temp) = setup_test_env().await;
    let db_path = env.get_meta_db_path();
    tokio_fs::write(&db_path, b"corrupt DB that must remain unopened")
        .await
        .unwrap();
    let friendly_dir = env.work_dir.join("test.pkg");
    tokio_fs::create_dir_all(&friendly_dir).await.unwrap();

    let loaded = env.load("test.pkg").await.unwrap();
    assert_eq!(loaded.full_path, friendly_dir);
    for request in ["test.pkg#1.0.0", "test.pkg#>=1.0.0", "test.pkg#:latest"] {
        assert!(matches!(
            env.load(request).await.unwrap_err(),
            PkgError::VersionError(_)
        ));
    }
    assert_eq!(
        tokio_fs::read(&db_path).await.unwrap(),
        b"corrupt DB that must remain unopened"
    );
}

#[tokio::test]
async fn test_directory_load_by_obj_id_is_exact() {
    let (env, _temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let (meta_obj_id, _) = pkg_meta.gen_obj_id();
    let object_dir = env
        .get_pkg_object_dir(&meta_obj_id.to_string(), &pkg_meta)
        .unwrap();
    tokio_fs::create_dir_all(&object_dir).await.unwrap();

    let loaded = env
        .load(&format!("test.pkg#{}", meta_obj_id.to_string()))
        .await
        .unwrap();
    assert_eq!(loaded.full_path, object_dir);
    assert!(matches!(
        env.load("missing.pkg").await.unwrap_err(),
        PkgError::FileNotFoundError(_)
    ));
}

#[tokio::test]
async fn test_modes_share_candidate_order_and_prefixed_package_id() {
    let (mut env, _temp) = setup_test_env().await;
    env.config.prefix = Some("nightly-linux-amd64".to_owned());
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let prefixed_name = "nightly-linux-amd64.demo";
    let generic_dir = env.work_dir.join("demo");
    let prefixed_dir = env.work_dir.join(prefixed_name);
    tokio_fs::create_dir_all(&generic_dir).await.unwrap();
    tokio_fs::create_dir_all(&prefixed_dir).await.unwrap();

    let directory_loaded = env.load("demo").await.unwrap();
    assert_eq!(directory_loaded.pkg_id.name, prefixed_name);
    assert_eq!(directory_loaded.full_path, prefixed_dir);
    assert_eq!(
        env.load(prefixed_name).await.unwrap().full_path,
        prefixed_dir
    );

    let pkg_meta = PackageMeta::new(prefixed_name, "1.0.0", "test", &owner, None);
    let object_dir = create_indexed_object_dir(&env, &pkg_meta).await;
    env.config.enable_meta_db = true;
    let db_loaded = env.load("demo").await.unwrap();
    assert_eq!(db_loaded.pkg_id.name, prefixed_name);
    assert_eq!(db_loaded.full_path, object_dir);
    assert_eq!(env.load(prefixed_name).await.unwrap().full_path, object_dir);

    let generic_friendly_dir = env.work_dir.join("fallback");
    tokio_fs::create_dir_all(&generic_friendly_dir)
        .await
        .unwrap();
    let generic_meta = PackageMeta::new("fallback", "1.0.0", "test", &owner, None);
    let generic_object_dir = create_indexed_object_dir(&env, &generic_meta).await;
    assert_eq!(
        env.load("fallback").await.unwrap().full_path,
        generic_object_dir
    );
    env.config.enable_meta_db = false;
    assert_eq!(
        env.load("fallback").await.unwrap().full_path,
        generic_friendly_dir
    );

    let explicit = PackageId::parse(&format!("{}#1.0.0", prefixed_name)).unwrap();
    let before = env.package_id_candidates(&explicit).unwrap();
    env.config.enable_meta_db = true;
    let after = env.package_id_candidates(&explicit).unwrap();
    assert_eq!(before, after);
    assert_eq!(before, vec![explicit]);
}

#[tokio::test]
async fn test_parent_uses_its_own_meta_db_mode() {
    let child_temp = tempdir().unwrap();
    let parent_temp = tempdir().unwrap();
    let mut parent_config = PackageEnvConfig::default();
    parent_config.enable_meta_db = true;
    tokio_fs::write(
        parent_temp.path().join("pkg.cfg.json"),
        serde_json::to_vec(&parent_config).unwrap(),
    )
    .await
    .unwrap();
    let parent_env = PackageEnv::new(parent_temp.path().to_path_buf());
    tokio_fs::create_dir_all(parent_env.get_install_dir())
        .await
        .unwrap();
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("parent.pkg", "1.0.0", "test", &owner, None);
    let object_dir = create_indexed_object_dir(&parent_env, &pkg_meta).await;

    let mut child_env = PackageEnv::new(child_temp.path().to_path_buf());
    child_env.config.enable_meta_db = false;
    child_env.config.parent = Some(parent_temp.path().to_path_buf());
    let loaded = child_env.load("parent.pkg").await.unwrap();
    assert_eq!(loaded.full_path, object_dir);

    let directory_parent_temp = tempdir().unwrap();
    let friendly_dir = directory_parent_temp.path().join("directory.pkg");
    tokio_fs::create_dir_all(&friendly_dir).await.unwrap();
    let mut db_child = PackageEnv::new(child_temp.path().join("db-child"));
    db_child.config.enable_meta_db = true;
    db_child.config.parent = Some(directory_parent_temp.path().to_path_buf());
    let loaded = db_child.load("directory.pkg").await.unwrap();
    assert_eq!(loaded.full_path, friendly_dir);
}

#[tokio::test]
async fn test_load_by_meta_obj_id_is_exact() {
    let (mut env, _temp) = setup_test_env().await;
    env.config.enable_meta_db = true;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta_v1 = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let pkg_meta_v2 = PackageMeta::new("test.pkg", "2.0.0", "test", &owner, None);

    let meta_obj_id_v1 = insert_pkg_meta_to_db(&env, &pkg_meta_v1);
    let meta_obj_id_v2 = insert_pkg_meta_to_db(&env, &pkg_meta_v2);
    //println!("meta_obj_id_v1: {}", meta_obj_id_v1.to_string());

    let object_path_v1 = env
        .get_pkg_object_dir(&meta_obj_id_v1.to_string(), &pkg_meta_v1)
        .unwrap();
    let object_path_v2 = env
        .get_pkg_object_dir(&meta_obj_id_v2.to_string(), &pkg_meta_v2)
        .unwrap();
    tokio_fs::create_dir_all(&object_path_v1).await.unwrap();
    tokio_fs::create_dir_all(&object_path_v2).await.unwrap();

    let media_info = env
        .load(&format!("test.pkg#{}", meta_obj_id_v1.to_string()))
        .await
        .unwrap();
    assert_eq!(media_info.full_path, object_path_v1);
    assert_ne!(media_info.full_path, object_path_v2);

    let (meta_obj_id, pkg_meta) = env
        .get_pkg_meta(&format!("test.pkg#{}", meta_obj_id_v1.to_string()))
        .await
        .unwrap();
    assert_eq!(meta_obj_id, meta_obj_id_v1.to_string());
    assert_eq!(pkg_meta.version, "1.0.0");
}

#[tokio::test]
async fn test_set_pkg_meta_to_index_db_persists_meta() {
    let (env, _temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.2.3", "test", &owner, Some("stable"));
    let (meta_obj_id, _) = pkg_meta.gen_obj_id();

    env.set_pkg_meta_to_index_db(&meta_obj_id.to_string(), &pkg_meta)
        .await
        .unwrap();

    let (stored_meta_obj_id, stored_meta) =
        env.get_pkg_meta("test.pkg#1.2.3:stable").await.unwrap();
    assert_eq!(stored_meta_obj_id, meta_obj_id.to_string());
    assert_eq!(stored_meta, pkg_meta);
}

#[tokio::test]
async fn test_set_pkg_meta_to_index_db_rejects_read_only_env() {
    let (mut env, _temp) = setup_test_env().await;
    env.config.ready_only = true;

    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.2.3", "test", &owner, None);
    let (meta_obj_id, _) = pkg_meta.gen_obj_id();

    let err = env
        .set_pkg_meta_to_index_db(&meta_obj_id.to_string(), &pkg_meta)
        .await
        .err()
        .expect("read-only env should reject index updates");

    assert!(matches!(err, PkgError::InstallError(_, _)));
}

#[tokio::test]
async fn test_check_pkg_ready_handles_chunklist_missing_chunks() {
    let (env, temp) = setup_test_env().await;
    let store_mgr = create_test_store_mgr(temp.path()).await;
    let file_path = temp.path().join("pkg.data");
    let file_bytes = vec![7u8; CHUNK_DEFAULT_SIZE as usize + 17];
    tokio_fs::write(&file_path, &file_bytes).await.unwrap();

    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let mut pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let (file_obj, _, _) = cacl_file_object(
        Some(&store_mgr),
        &file_path,
        &FileObject::default(),
        true,
        &CheckMode::ByFullHash,
        StoreMode::StoreInNamedMgr,
        None,
    )
    .await
    .unwrap();
    pkg_meta.size = file_obj.size;
    pkg_meta.content = file_obj.content.clone();

    let chunk_list = ChunkList::from_json(
        store_mgr
            .get_object(&ObjId::new(&pkg_meta.content).unwrap())
            .await
            .unwrap()
            .as_str(),
    )
    .unwrap();
    let missing_chunk = chunk_list.body[0].clone();
    store_mgr.remove_chunk(&missing_chunk).await.unwrap();

    let meta_db = MetaIndexDb::create_or_open(env.get_meta_db_path()).unwrap();
    let (meta_obj_id, pkg_meta_str) = pkg_meta.gen_obj_id();
    meta_db
        .add_pkg_meta(
            &meta_obj_id.to_string(),
            &pkg_meta_str,
            &pkg_meta.author,
            None,
        )
        .unwrap();
    meta_db
        .set_pkg_version(
            &pkg_meta.name,
            &pkg_meta.author,
            &pkg_meta.version,
            &meta_obj_id.to_string(),
            pkg_meta.version_tag.as_deref(),
        )
        .unwrap();

    let mut missing_chunks = Vec::new();
    PackageEnv::check_pkg_ready(
        &env.get_meta_db_path(),
        "test.pkg#1.0.0",
        &store_mgr,
        &mut missing_chunks,
    )
    .await
    .unwrap();

    assert_eq!(missing_chunks, vec![missing_chunk]);
}

#[tokio::test]
async fn test_check_deps_ready_only_checks_dependencies() {
    let (env, temp) = setup_test_env().await;
    let store_mgr = create_test_store_mgr(temp.path()).await;
    let file_path = temp.path().join("dep.data");
    let file_bytes = vec![9u8; CHUNK_DEFAULT_SIZE as usize + 23];
    tokio_fs::write(&file_path, &file_bytes).await.unwrap();

    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();

    let mut dep_meta = PackageMeta::new("dep.pkg", "1.0.0", "test", &owner, None);
    let (dep_file_obj, _, _) = cacl_file_object(
        Some(&store_mgr),
        &file_path,
        &FileObject::default(),
        true,
        &CheckMode::ByFullHash,
        StoreMode::StoreInNamedMgr,
        None,
    )
    .await
    .unwrap();
    dep_meta.size = dep_file_obj.size;
    dep_meta.content = dep_file_obj.content.clone();

    let chunk_list = ChunkList::from_json(
        store_mgr
            .get_object(&ObjId::new(&dep_meta.content).unwrap())
            .await
            .unwrap()
            .as_str(),
    )
    .unwrap();
    let missing_chunk = chunk_list.body[0].clone();
    store_mgr.remove_chunk(&missing_chunk).await.unwrap();

    let dep_meta_obj_id = insert_pkg_meta_to_db(&env, &dep_meta);

    let mut root_meta = PackageMeta::new("root.pkg", "1.0.0", "test", &owner, None);
    root_meta
        .deps
        .insert("dep.pkg".to_string(), "1.0.0".to_string());
    let _root_meta_obj_id = insert_pkg_meta_to_db(&env, &root_meta);

    let mut pkg_missing_chunks = Vec::new();
    PackageEnv::check_pkg_ready(
        &env.get_meta_db_path(),
        "root.pkg#1.0.0",
        &store_mgr,
        &mut pkg_missing_chunks,
    )
    .await
    .unwrap();
    assert!(pkg_missing_chunks.is_empty());

    let mut dep_missing_chunks = Vec::new();
    PackageEnv::check_deps_ready(
        &env.get_meta_db_path(),
        "root.pkg#1.0.0",
        &store_mgr,
        &mut dep_missing_chunks,
    )
    .await
    .unwrap();
    assert_eq!(dep_missing_chunks, vec![missing_chunk.clone()]);

    let mut dep_self_missing = Vec::new();
    PackageEnv::check_pkg_ready(
        &env.get_meta_db_path(),
        &format!("dep.pkg#{}", dep_meta_obj_id.to_string()),
        &store_mgr,
        &mut dep_self_missing,
    )
    .await
    .unwrap();
    assert_eq!(dep_self_missing, vec![missing_chunk]);
}

#[tokio::test]
async fn test_get_pkg_object_dir_uses_filename_once() {
    let (env, _temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let (meta_obj_id, _) = pkg_meta.gen_obj_id();
    let pkg_dir = env
        .get_pkg_object_dir(&meta_obj_id.to_string(), &pkg_meta)
        .unwrap();

    assert_eq!(
        pkg_dir,
        env.get_install_dir()
            .join("test.pkg")
            .join(meta_obj_id.to_filename())
    );
}

#[tokio::test]
async fn test_cacl_pkg_deps_metas_detects_cycles() {
    let (env, _temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();

    let mut pkg_a = PackageMeta::new("cycle.a", "1.0.0", "test", &owner, None);
    let mut pkg_b = PackageMeta::new("cycle.b", "1.0.0", "test", &owner, None);
    pkg_a
        .deps
        .insert("cycle.b".to_string(), "1.0.0".to_string());
    pkg_b
        .deps
        .insert("cycle.a".to_string(), "1.0.0".to_string());

    insert_pkg_meta_to_db(&env, &pkg_a);
    insert_pkg_meta_to_db(&env, &pkg_b);

    let mut deps = HashMap::new();
    let err = env
        .cacl_pkg_deps_metas(&pkg_a, &mut deps)
        .await
        .err()
        .expect("dependency cycle should be rejected");
    assert!(matches!(err, PkgError::LoadError(_, _)));
}

#[tokio::test]
async fn test_do_install_pkg_from_data_only_creates_unversioned_friendly_path() {
    let (env, temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let meta_obj_id = insert_pkg_meta_to_db(&env, &pkg_meta);
    let object_dir = env
        .get_pkg_object_dir(&meta_obj_id.to_string(), &pkg_meta)
        .unwrap();
    let archive_path = create_test_pkg_archive(temp.path()).await;
    let file = File::open(&archive_path).await.unwrap();
    let chunk_reader: ChunkReader = Box::pin(file);

    env.do_install_pkg_from_data(&pkg_meta, &meta_obj_id, chunk_reader, false)
        .await
        .unwrap();

    let friendly_path = env.work_dir.join("test.pkg");
    let old_versioned_path = env.work_dir.join("test.pkg#1.0.0");
    assert!(tokio_fs::metadata(&object_dir).await.unwrap().is_dir());
    assert!(tokio_fs::symlink_metadata(&friendly_path).await.is_ok());
    assert!(tokio_fs::metadata(&friendly_path).await.unwrap().is_dir());
    assert!(tokio_fs::symlink_metadata(&old_versioned_path)
        .await
        .is_err());
}

#[tokio::test]
async fn test_prefixed_install_preserves_complete_unique_name_in_friendly_path() {
    let (env, temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new(
        "nightly-apple-aarch64.filebrowser.buckyos.ai",
        "1.0.0",
        "test",
        &owner,
        None,
    );
    let meta_obj_id = insert_pkg_meta_to_db(&env, &pkg_meta);
    let archive_path = create_test_pkg_archive(temp.path()).await;
    let file = File::open(&archive_path).await.unwrap();
    let chunk_reader: ChunkReader = Box::pin(file);

    env.do_install_pkg_from_data(&pkg_meta, &meta_obj_id, chunk_reader, false)
        .await
        .unwrap();

    let friendly_path = env.work_dir.join("filebrowser.buckyos.ai");
    assert!(tokio_fs::metadata(&friendly_path).await.unwrap().is_dir());
    assert!(tokio_fs::symlink_metadata(env.work_dir.join("ai"))
        .await
        .is_err());
}

#[tokio::test]
async fn test_do_install_pkg_from_data_copy_friendly_path_when_link_disabled() {
    let (mut env, temp) = setup_test_env().await;
    env.config.enable_link = false;

    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let meta_obj_id = insert_pkg_meta_to_db(&env, &pkg_meta);
    let object_dir = env
        .get_pkg_object_dir(&meta_obj_id.to_string(), &pkg_meta)
        .unwrap();
    let archive_path = create_test_pkg_archive(temp.path()).await;
    let file = File::open(&archive_path).await.unwrap();
    let chunk_reader: ChunkReader = Box::pin(file);

    env.do_install_pkg_from_data(&pkg_meta, &meta_obj_id, chunk_reader, false)
        .await
        .unwrap();

    let friendly_path = env.work_dir.join("test.pkg");
    assert!(tokio_fs::metadata(&object_dir).await.unwrap().is_dir());
    assert!(tokio_fs::metadata(&friendly_path).await.unwrap().is_dir());

    tokio_fs::write(object_dir.join("bin/hello.txt"), "object only")
        .await
        .unwrap();
    assert_eq!(
        tokio_fs::read_to_string(friendly_path.join("bin/hello.txt"))
            .await
            .unwrap(),
        "hello from package"
    );
    assert!(tokio_fs::symlink_metadata(&friendly_path)
        .await
        .unwrap()
        .file_type()
        .is_dir());
}

async fn install_test_archive(
    env: &PackageEnv,
    base_dir: &Path,
    pkg_meta: &PackageMeta,
    meta_obj_id: &ObjId,
) -> PkgResult<()> {
    let archive_path = create_test_pkg_archive(base_dir).await;
    let file = File::open(&archive_path).await.unwrap();
    env.do_install_pkg_from_data(pkg_meta, meta_obj_id, Box::pin(file), false)
        .await
}

#[tokio::test]
async fn test_already_installed_pkg_repairs_missing_or_broken_friendly_path() {
    let (env, temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let pkg_id = pkg_meta.try_get_package_id().unwrap();
    let meta_obj_id = insert_pkg_meta_to_db(&env, &pkg_meta);
    install_test_archive(&env, temp.path(), &pkg_meta, &meta_obj_id)
        .await
        .unwrap();

    let friendly_path = env.work_dir.join("test.pkg");
    remove_friendly_path(&friendly_path).await.unwrap();
    assert!(tokio_fs::symlink_metadata(&friendly_path).await.is_err());
    let err = install_test_archive(&env, temp.path(), &pkg_meta, &meta_obj_id)
        .await
        .unwrap_err();
    assert!(matches!(err, PkgError::PackageAlreadyInstalled(_)));
    assert_eq!(
        tokio_fs::read_to_string(friendly_path.join("bin/hello.txt"))
            .await
            .unwrap(),
        "hello from package"
    );

    let stale_dir = env.work_dir.join("stale");
    tokio_fs::create_dir_all(&stale_dir).await.unwrap();
    env.update_friendly_path(&pkg_id, Path::new("stale"), &stale_dir, &friendly_path)
        .await
        .unwrap();
    tokio_fs::remove_dir(&stale_dir).await.unwrap();
    assert!(tokio_fs::symlink_metadata(&friendly_path).await.is_ok());
    assert!(tokio_fs::metadata(&friendly_path).await.is_err());
    let err = install_test_archive(&env, temp.path(), &pkg_meta, &meta_obj_id)
        .await
        .unwrap_err();
    assert!(matches!(err, PkgError::PackageAlreadyInstalled(_)));
    assert_eq!(
        tokio_fs::read_to_string(friendly_path.join("bin/hello.txt"))
            .await
            .unwrap(),
        "hello from package"
    );
}

#[tokio::test]
async fn test_install_pkg_repairs_friendly_path_without_package_content() {
    let (mut env, temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let mut pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    // 包内容不在任何 named store 中，env 也没有配置 named_store_config_path
    pkg_meta.content = "mix256:deadbeef".to_string();
    let meta_obj_id = insert_pkg_meta_to_db(&env, &pkg_meta);
    install_test_archive(&env, temp.path(), &pkg_meta, &meta_obj_id)
        .await
        .unwrap();

    let friendly_path = env.work_dir.join("test.pkg");
    remove_friendly_path(&friendly_path).await.unwrap();
    let err = env
        .install_pkg("test.pkg#1.0.0", false, false)
        .await
        .unwrap_err();
    assert!(matches!(err, PkgError::PackageAlreadyInstalled(_)));
    assert_eq!(
        tokio_fs::read_to_string(friendly_path.join("bin/hello.txt"))
            .await
            .unwrap(),
        "hello from package"
    );
}

#[tokio::test]
async fn test_install_newer_version_replaces_friendly_link() {
    let (env, temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let v1_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let v1_obj_id = insert_pkg_meta_to_db(&env, &v1_meta);
    install_test_archive(&env, temp.path(), &v1_meta, &v1_obj_id)
        .await
        .unwrap();
    let v2_meta = PackageMeta::new("test.pkg", "1.0.1", "test", &owner, None);
    let v2_obj_id = insert_pkg_meta_to_db(&env, &v2_meta);
    install_test_archive(&env, temp.path(), &v2_meta, &v2_obj_id)
        .await
        .unwrap();

    let v2_dir = env
        .get_pkg_object_dir(&v2_obj_id.to_string(), &v2_meta)
        .unwrap();
    tokio_fs::write(v2_dir.join("bin/hello.txt"), "v2")
        .await
        .unwrap();
    assert_eq!(
        tokio_fs::read_to_string(env.work_dir.join("test.pkg/bin/hello.txt"))
            .await
            .unwrap(),
        "v2"
    );
}

#[cfg(target_family = "unix")]
#[tokio::test]
async fn test_update_friendly_path_copies_when_link_fails() {
    let (env, _temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let pkg_id = pkg_meta.try_get_package_id().unwrap();
    let target_dir = env.work_dir.join("object");
    tokio_fs::create_dir_all(target_dir.join("bin"))
        .await
        .unwrap();
    tokio_fs::write(target_dir.join("bin/hello.txt"), "copied")
        .await
        .unwrap();
    let friendly_path = env.work_dir.join("test.pkg");

    // 超过 PATH_MAX 的链接目标让 symlink 失败
    let too_long_target = "x".repeat(8192);
    env.update_friendly_path(
        &pkg_id,
        Path::new(&too_long_target),
        &target_dir,
        &friendly_path,
    )
    .await
    .unwrap();
    assert!(!tokio_fs::symlink_metadata(&friendly_path)
        .await
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(
        tokio_fs::read_to_string(friendly_path.join("bin/hello.txt"))
            .await
            .unwrap(),
        "copied"
    );
}

#[cfg(target_family = "windows")]
#[tokio::test]
async fn test_create_junction_links_directory() {
    let temp = tempdir().unwrap();
    let target_dir = temp.path().join("target dir");
    tokio_fs::create_dir_all(target_dir.join("bin"))
        .await
        .unwrap();
    tokio_fs::write(target_dir.join("bin/hello.txt"), "junction")
        .await
        .unwrap();
    let junction_path = temp.path().join("link dir");

    create_junction(&target_dir, &junction_path).await.unwrap();
    assert!(tokio_fs::symlink_metadata(&junction_path)
        .await
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(
        tokio_fs::read_to_string(junction_path.join("bin/hello.txt"))
            .await
            .unwrap(),
        "junction"
    );

    remove_friendly_path(&junction_path).await.unwrap();
    assert!(tokio_fs::symlink_metadata(&junction_path).await.is_err());
    assert!(tokio_fs::metadata(target_dir.join("bin/hello.txt"))
        .await
        .is_ok());
}

#[tokio::test]
async fn test_friendly_link_target_is_relative_object_dir() {
    let (env, _temp) = setup_test_env().await;
    let owner = DID::from_str("did:bns:buckyos.ai").unwrap();
    let pkg_meta = PackageMeta::new("test.pkg", "1.0.0", "test", &owner, None);
    let meta_obj_id = insert_pkg_meta_to_db(&env, &pkg_meta);
    let package_name = PackageName::parse(&pkg_meta.name).unwrap();

    let (synlink_target, target_dir, friendly_path) =
        env.get_pkg_install_paths(&package_name, &meta_obj_id);
    assert!(synlink_target.is_relative());
    assert_eq!(env.work_dir.join(&synlink_target), target_dir);
    assert_eq!(friendly_path, env.work_dir.join("test.pkg"));
    // Windows 解析符号链接目标时不把 `/` 当分隔符
    #[cfg(target_family = "windows")]
    assert!(!synlink_target.to_string_lossy().contains('/'));
}

#[tokio::test]
async fn test_try_update_index_db() {
    let (env, temp) = setup_test_env().await;

    let new_db_path = temp.path().join("new_index.db");
    MetaIndexDb::create_or_open(&new_db_path).unwrap();

    env.try_update_index_db(&new_db_path).await.unwrap();

    let db_path = env.work_dir.join("pkgs/meta_index.db");
    assert!(tokio_fs::metadata(&db_path).await.is_ok());
    MetaIndexDb::open_existing_readonly(db_path).unwrap();
}
