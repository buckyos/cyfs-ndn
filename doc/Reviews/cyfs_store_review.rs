// 在临时副本的 test_http_backend_mgr::tests 内 include，复用上游的回环服务和工厂。
// 断言表达分布式存储的目标，故意从独立的观察点读取。
mod cyfs_store_review {
    use super::*;

    struct Fixture {
        store: Arc<tokio::sync::Mutex<NamedStore>>,
        remote: NamedStoreHttpBackend,
        url: String,
        server: tokio::task::JoinHandle<()>,
        _dir: tempfile::TempDir,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    impl Fixture {
        async fn start() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let origin = tempfile::tempdir_in(dir.path()).unwrap().keep();
            let front = tempfile::tempdir_in(dir.path()).unwrap().keep();
            let mgr = Arc::new(NamedDataMgr::new());
            mgr.register_store(make_local_store("origin", &origin).await)
                .await;
            let target = StoreTarget {
                store_id: "origin".to_owned(),
                device_did: String::new(),
                weight: 1,
                capacity: None,
                used: None,
                readonly: false,
                enabled: true,
            };
            mgr.add_layout(StoreLayout::new(1, vec![target], 0, 0))
                .await;
            let (url, server) = start_http_server(mgr).await;
            let store = make_remote_store("front", &front, &url).await;
            let remote = NamedStoreHttpBackend::new(HttpBackendConfig {
                base_url: format!("{url}/ndn"),
            });
            Self {
                store,
                remote,
                url,
                server,
                _dir: dir,
            }
        }
    }

    #[tokio::test]
    async fn direct_http_object_control() {
        let f = Fixture::start().await;
        let id = make_obj_id(7);
        let obj = r#"{"remote":true}"#;
        f.remote.put_object(&id, obj).await.unwrap();
        assert_eq!(f.remote.get_object(&id).await.unwrap(), obj);
    }

    #[tokio::test]
    async fn object_visible_at_origin() {
        let f = Fixture::start().await;
        let id = make_obj_id(7);
        let obj = r#"{"remote":true}"#;
        let front = f.store.lock().await;
        front.put_object(&id, obj).await.unwrap();
        assert_eq!(front.get_object(&id).await.unwrap(), obj);
        drop(front);
        assert_eq!(f.remote.get_object(&id).await.expect("origin GET"), obj);
    }

    #[tokio::test]
    async fn chunk_read_from_fresh_index() {
        let f = Fixture::start().await;
        let data = b"readable after losing the front DB";
        let id = calc_chunk_id(data);
        f.store.lock().await.put_chunk(&id, data).await.unwrap();
        let (mut src, _) = f.remote.open_chunk_reader(&id, 0).await.unwrap();
        let mut bytes = Vec::new();
        src.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, data);

        let empty = tempfile::tempdir().unwrap();
        let replacement = make_remote_store("front", empty.path(), &f.url).await;
        let (mut reader, _) = replacement
            .lock()
            .await
            .open_chunk_reader(&id, 0)
            .await
            .expect("read with a fresh front DB");
        bytes.clear();
        reader.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, data);
    }
}
