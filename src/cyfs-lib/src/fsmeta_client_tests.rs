use super::*;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Clone)]
struct MockHandler {
    state: Arc<Mutex<MockState>>,
}

struct MockState {
    root_dir: IndexNodeId,
    next_txn: u64,
    next_inode: IndexNodeId,
    next_dentry: u64,
    inodes: HashMap<IndexNodeId, NodeRecord>,
    dentries: HashMap<(IndexNodeId, String), DentryRecord>,
    next_list_session: u64,
    list_sessions: HashMap<u64, (BTreeMap<String, FsMetaListEntry>, Option<String>)>,
    dir_rev: HashMap<IndexNodeId, u64>,
    lease_seq: HashMap<IndexNodeId, u64>,
    obj_stats: HashMap<ObjId, ObjStat>,
}

impl MockHandler {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(MockState {
                root_dir: 1,
                next_txn: 0,
                next_inode: 1,
                next_dentry: 0,
                inodes: HashMap::new(),
                dentries: HashMap::new(),
                next_list_session: 0,
                list_sessions: HashMap::new(),
                dir_rev: HashMap::new(),
                lease_seq: HashMap::new(),
                obj_stats: HashMap::new(),
            })),
        }
    }
}

#[async_trait::async_trait]
impl FsMetaHandler for MockHandler {
    async fn handle_root_dir(&self, _ctx: RPCContext) -> Result<IndexNodeId, RPCErrors> {
        Ok(self.state.lock().unwrap().root_dir)
    }

    async fn handle_resolve_path_ex(
        &self,
        path: &NfsPath,
        sym_count: u32,
        _ctx: RPCContext,
    ) -> NdnResult<Option<FsMetaResolvePathResp>> {
        let state = self.state.lock().unwrap();

        let root_id = state.root_dir;
        if path.is_root() {
            let node = state.inodes.get(&root_id).cloned();
            return Ok(node.map(|inode| FsMetaResolvePathResp {
                item: FsMetaResolvePathItem::Inode {
                    inode_id: root_id,
                    inode,
                },
                inner_path: None,
            }));
        }

        let components = path.components();

        let mut current_id = root_id;

        for (i, component) in components.iter().enumerate() {
            let is_last = i == components.len() - 1;

            let dentry = state
                .dentries
                .get(&(current_id, component.to_string()))
                .cloned();

            match dentry {
                Some(d) => match d.target {
                    DentryTarget::IndexNodeId(id) => {
                        if is_last {
                            let node = state.inodes.get(&id).cloned();
                            return Ok(node.map(|inode| FsMetaResolvePathResp {
                                item: FsMetaResolvePathItem::Inode {
                                    inode_id: id,
                                    inode,
                                },
                                inner_path: None,
                            }));
                        }
                        current_id = id;
                    }
                    DentryTarget::SymLink(target_path) => {
                        let tail = if i + 1 >= components.len() {
                            None
                        } else {
                            Some(format!("/{}", components[i + 1..].join("/")))
                        };
                        if sym_count == 0 {
                            return Ok(Some(FsMetaResolvePathResp {
                                item: FsMetaResolvePathItem::SymLink(target_path),
                                inner_path: tail,
                            }));
                        }
                        return Err(NdnError::Unsupported(
                            "mock handler does not support symbolic link expansion".to_string(),
                        ));
                    }
                    DentryTarget::ObjId(obj_id) => {
                        let tail = if i + 1 >= components.len() {
                            None
                        } else {
                            Some(format!("/{}", components[i + 1..].join("/")))
                        };
                        return Ok(Some(FsMetaResolvePathResp {
                            item: FsMetaResolvePathItem::ObjId(obj_id),
                            inner_path: tail,
                        }));
                    }
                    DentryTarget::Tombstone => {
                        return Ok(None);
                    }
                },
                None => {
                    return Ok(None);
                }
            }
        }

        Ok(None)
    }

    async fn handle_begin_txn(&self, _ctx: RPCContext) -> Result<String, RPCErrors> {
        let mut state = self.state.lock().unwrap();
        state.next_txn += 1;
        Ok(format!("tx-{}", state.next_txn))
    }

    async fn handle_get_inode(
        &self,
        id: IndexNodeId,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<Option<NodeRecord>, RPCErrors> {
        Ok(self.state.lock().unwrap().inodes.get(&id).cloned())
    }

    async fn handle_set_inode(
        &self,
        node: NodeRecord,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        self.state
            .lock()
            .unwrap()
            .inodes
            .insert(node.inode_id, node);
        Ok(())
    }

    async fn handle_update_inode_state(
        &self,
        node_id: IndexNodeId,
        new_state: NodeState,
        old_state: NodeState,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        let mut state = self.state.lock().unwrap();
        match state.inodes.get_mut(&node_id) {
            Some(node) => {
                if node.state != old_state {
                    return Err(RPCErrors::ReasonError("inode state conflict".to_string()));
                }
                node.state = new_state;
                Ok(())
            }
            None => Err(RPCErrors::ReasonError("inode not found".to_string())),
        }
    }

    async fn handle_alloc_inode(
        &self,
        mut node: NodeRecord,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<IndexNodeId, RPCErrors> {
        let mut state = self.state.lock().unwrap();
        state.next_inode += 1;
        node.inode_id = state.next_inode;
        state.inodes.insert(node.inode_id, node);
        Ok(state.next_inode)
    }

    async fn handle_get_dentry(
        &self,
        parent: IndexNodeId,
        name: String,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<Option<DentryRecord>, RPCErrors> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .dentries
            .get(&(parent, name))
            .cloned())
    }

    async fn handle_list_dentries(
        &self,
        parent: IndexNodeId,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<Vec<DentryRecord>, RPCErrors> {
        let state = self.state.lock().unwrap();
        let mut out = Vec::new();
        for ((p, _), dentry) in state.dentries.iter() {
            if *p == parent {
                out.push(dentry.clone());
            }
        }
        Ok(out)
    }

    async fn handle_start_list(
        &self,
        parent: IndexNodeId,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<u64, RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let mut entries = BTreeMap::new();
        for ((p, _), dentry) in state.dentries.iter() {
            if *p != parent {
                continue;
            }
            let target = dentry.target.clone();
            let inode = match &target {
                DentryTarget::IndexNodeId(id) => state.inodes.get(id).cloned(),
                _ => None,
            };
            entries.insert(
                dentry.name.clone(),
                FsMetaListEntry {
                    name: dentry.name.clone(),
                    target,
                    inode,
                },
            );
        }

        state.next_list_session += 1;
        let list_session_id = state.next_list_session;
        state.list_sessions.insert(list_session_id, (entries, None));
        Ok(list_session_id)
    }

    async fn handle_list_next(
        &self,
        list_session_id: u64,
        page_size: u32,
        _ctx: RPCContext,
    ) -> Result<BTreeMap<String, FsMetaListEntry>, RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let (entries, cursor) = state
            .list_sessions
            .get_mut(&list_session_id)
            .ok_or_else(|| RPCErrors::ReasonError("list session not found".to_string()))?;

        let start_bound = match cursor.as_ref() {
            Some(c) => std::ops::Bound::Excluded(c.clone()),
            None => std::ops::Bound::Unbounded,
        };
        let limit = if page_size == 0 {
            usize::MAX
        } else {
            page_size as usize
        };

        let mut out = BTreeMap::new();
        for (name, entry) in entries
            .range((start_bound, std::ops::Bound::Unbounded))
            .take(limit)
        {
            out.insert(name.clone(), entry.clone());
        }
        if let Some((last_name, _)) = out.iter().next_back() {
            *cursor = Some(last_name.clone());
        }

        Ok(out)
    }

    async fn handle_stop_list(
        &self,
        list_session_id: u64,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        self.state
            .lock()
            .unwrap()
            .list_sessions
            .remove(&list_session_id);
        Ok(())
    }

    async fn handle_create_dentry(
        &self,
        parent: IndexNodeId,
        name: String,
        target: DentryTarget,
        expected_parent_rev: u64,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let parent_rev = state
            .inodes
            .get(&parent)
            .ok_or_else(|| RPCErrors::ReasonError("parent inode not found".to_string()))?
            .rev
            .unwrap_or(0);
        if parent_rev != expected_parent_rev {
            return Err(RPCErrors::ReasonError("rev mismatch".to_string()));
        }
        if state.dentries.contains_key(&(parent, name.clone())) {
            return Err(RPCErrors::ReasonError("dentry already exists".to_string()));
        }

        state.next_dentry += 1;
        let dentry_id = state.next_dentry;
        let record = DentryRecord {
            id: dentry_id,
            parent,
            name: name.clone(),
            target: target.clone(),
            mtime: None,
        };
        state.dentries.insert((parent, name), record);
        if let DentryTarget::IndexNodeId(new_inode_id) = target {
            let node = state
                .inodes
                .get_mut(&new_inode_id)
                .ok_or_else(|| RPCErrors::ReasonError("inode not found".to_string()))?;
            if let Some(existing) = node.ref_by {
                if existing != dentry_id {
                    return Err(RPCErrors::ReasonError(
                        "inode already referenced by another dentry".to_string(),
                    ));
                }
            }
            node.ref_by = Some(dentry_id);
        }
        if let Some(parent_node) = state.inodes.get_mut(&parent) {
            parent_node.rev = Some(parent_rev + 1);
        }
        Ok(())
    }

    async fn handle_delete_dentry(
        &self,
        parent: IndexNodeId,
        name: String,
        expected_parent_rev: u64,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let parent_rev = state
            .inodes
            .get(&parent)
            .ok_or_else(|| RPCErrors::ReasonError("parent inode not found".to_string()))?
            .rev
            .unwrap_or(0);
        if parent_rev != expected_parent_rev {
            return Err(RPCErrors::ReasonError("rev mismatch".to_string()));
        }

        if let Some(record) = state.dentries.remove(&(parent, name)) {
            if let DentryTarget::IndexNodeId(inode_id) = record.target {
                if let Some(node) = state.inodes.get_mut(&inode_id) {
                    if node.ref_by == Some(record.id) {
                        node.ref_by = None;
                    }
                }
            }
            if let Some(parent_node) = state.inodes.get_mut(&parent) {
                parent_node.rev = Some(parent_rev + 1);
            }
        }
        Ok(())
    }

    async fn handle_replace_target(
        &self,
        parent: IndexNodeId,
        name: String,
        expected_old_target: DentryTarget,
        new_target: DentryTarget,
        expected_parent_rev: u64,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let parent_rev = state
            .inodes
            .get(&parent)
            .ok_or_else(|| RPCErrors::ReasonError("parent inode not found".to_string()))?
            .rev
            .unwrap_or(0);
        if parent_rev != expected_parent_rev {
            return Err(RPCErrors::ReasonError("rev mismatch".to_string()));
        }

        let key = (parent, name.clone());
        let mut record = state
            .dentries
            .get(&key)
            .cloned()
            .ok_or_else(|| RPCErrors::ReasonError("dentry not found".to_string()))?;
        if record.target != expected_old_target {
            return Err(RPCErrors::ReasonError("dentry target mismatch".to_string()));
        }

        if record.target == new_target {
            return Ok(());
        }

        let old_target = record.target.clone();
        record.target = new_target.clone();
        state.dentries.insert(key, record.clone());

        if let DentryTarget::IndexNodeId(old_inode_id) = old_target {
            if let Some(node) = state.inodes.get_mut(&old_inode_id) {
                if node.ref_by == Some(record.id) {
                    node.ref_by = None;
                }
            }
        }
        if let DentryTarget::IndexNodeId(new_inode_id) = new_target {
            let node = state
                .inodes
                .get_mut(&new_inode_id)
                .ok_or_else(|| RPCErrors::ReasonError("inode not found".to_string()))?;
            if let Some(existing) = node.ref_by {
                if existing != record.id {
                    return Err(RPCErrors::ReasonError(
                        "inode already referenced by another dentry".to_string(),
                    ));
                }
            }
            node.ref_by = Some(record.id);
        }
        if let Some(parent_node) = state.inodes.get_mut(&parent) {
            parent_node.rev = Some(parent_rev + 1);
        }
        Ok(())
    }

    async fn handle_bump_dir_rev(
        &self,
        dir: IndexNodeId,
        expected_rev: u64,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<u64, RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let current = state.dir_rev.entry(dir).or_insert(0);
        if *current != expected_rev {
            return Err(RPCErrors::ReasonError("rev mismatch".to_string()));
        }
        *current += 1;
        Ok(*current)
    }

    async fn handle_commit(
        &self,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        Ok(())
    }

    async fn handle_rollback(
        &self,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        Ok(())
    }

    async fn handle_acquire_file_lease(
        &self,
        node_id: IndexNodeId,
        _session: SessionId,
        _ttl: Duration,
        _ctx: RPCContext,
    ) -> Result<u64, RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let seq = state.lease_seq.entry(node_id).or_insert(0);
        *seq += 1;
        Ok(*seq)
    }

    async fn handle_renew_file_lease(
        &self,
        node_id: IndexNodeId,
        _session: SessionId,
        lease_seq: u64,
        _ttl: Duration,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        let state = self.state.lock().unwrap();
        let current = state.lease_seq.get(&node_id).copied().unwrap_or(0);
        if current != lease_seq {
            return Err(RPCErrors::ReasonError("lease mismatch".to_string()));
        }
        Ok(())
    }

    async fn handle_release_file_lease(
        &self,
        _node_id: IndexNodeId,
        _session: SessionId,
        _lease_seq: u64,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        Ok(())
    }

    async fn handle_obj_stat_get(
        &self,
        obj_id: ObjId,
        _ctx: RPCContext,
    ) -> Result<Option<ObjStat>, RPCErrors> {
        Ok(self.state.lock().unwrap().obj_stats.get(&obj_id).cloned())
    }

    async fn handle_obj_stat_bump(
        &self,
        obj_id: ObjId,
        delta: i64,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<u64, RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let now = 0u64;
        let entry = state.obj_stats.entry(obj_id.clone()).or_insert(ObjStat {
            obj_id,
            ref_count: 0,
            zero_since: None,
            updated_at: now,
        });
        let next = entry.ref_count as i64 + delta;
        if next < 0 {
            return Err(RPCErrors::ReasonError(
                "ref_count would be negative".to_string(),
            ));
        }
        entry.ref_count = next as u64;
        entry.updated_at = now;
        entry.zero_since = if entry.ref_count == 0 {
            Some(now)
        } else {
            None
        };
        Ok(entry.ref_count)
    }

    async fn handle_obj_stat_list_zero(
        &self,
        older_than_ts: u64,
        limit: u32,
        _ctx: RPCContext,
    ) -> Result<Vec<ObjId>, RPCErrors> {
        let state = self.state.lock().unwrap();
        let mut list = state
            .obj_stats
            .values()
            .filter(|s| s.ref_count == 0)
            .filter(|s| s.zero_since.unwrap_or(0) <= older_than_ts)
            .map(|s| (s.zero_since.unwrap_or(0), s.obj_id.clone()))
            .collect::<Vec<_>>();
        list.sort_by_key(|(ts, _)| *ts);
        Ok(list
            .into_iter()
            .take(limit as usize)
            .map(|(_, id)| id)
            .collect())
    }

    async fn handle_obj_stat_delete_if_zero(
        &self,
        obj_id: ObjId,
        _txid: Option<String>,
        _ctx: RPCContext,
    ) -> Result<bool, RPCErrors> {
        let mut state = self.state.lock().unwrap();
        let should_delete = state
            .obj_stats
            .get(&obj_id)
            .map(|s| s.ref_count == 0)
            .unwrap_or(false);
        if should_delete {
            state.obj_stats.remove(&obj_id);
        }
        Ok(should_delete)
    }

    async fn handle_set_file(
        &self,
        _parent: IndexNodeId,
        _name: String,
        _obj_id: ObjId,
        _ctx: RPCContext,
    ) -> Result<String, RPCErrors> {
        Ok(String::new())
    }

    async fn handle_set_dir(
        &self,
        _parent: IndexNodeId,
        _name: String,
        _dir_obj_id: ObjId,
        _ctx: RPCContext,
    ) -> Result<String, RPCErrors> {
        Ok(String::new())
    }

    async fn handle_delete(
        &self,
        _parent: IndexNodeId,
        _name: String,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        Ok(())
    }

    async fn handle_move_path(
        &self,
        _src_parent: IndexNodeId,
        _src_name: String,
        _dst_parent: IndexNodeId,
        _dst_name: String,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        Ok(())
    }

    async fn handle_symlink(
        &self,
        _link_parent: IndexNodeId,
        _link_name: String,
        _target: String,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        Ok(())
    }

    async fn handle_create_dir(
        &self,
        _parent: IndexNodeId,
        _name: String,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        Ok(())
    }

    async fn handle_open_file_writer(
        &self,
        _parent: IndexNodeId,
        _name: String,
        _flag: OpenWriteFlag,
        _expected_size: Option<u64>,
        _ctx: RPCContext,
    ) -> Result<String, RPCErrors> {
        // Mock implementation - just return a dummy handle
        Ok("mock-file-handle".to_string())
    }

    async fn handle_close_file_writer(
        &self,
        _file_inode_id: IndexNodeId,
        _ctx: RPCContext,
    ) -> Result<(), RPCErrors> {
        Ok(())
    }

    async fn handle_open_file_reader(
        &self,
        _path: NfsPath,
        _ctx: RPCContext,
    ) -> Result<OpenFileReaderResp, RPCErrors> {
        Err(RPCErrors::ReasonError("not implemented".to_string()))
    }
}

struct MockServer {
    url: String,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
    addr: SocketAddr,
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn start_mock_server(handler: FsMetaServerHandler<MockHandler>) -> MockServer {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
    let addr = listener.local_addr().expect("server addr");
    listener.set_nonblocking(true).expect("set nonblocking");
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_flag = shutdown.clone();
    let (ready_tx, ready_rx) = mpsc::channel::<()>();
    let handle = thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio rt");
        let _ = ready_tx.send(());
        while !shutdown_flag.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((mut stream, peer)) => {
                    if let Ok(body) = read_http_body(&mut stream) {
                        if let Ok(req) = serde_json::from_slice::<RPCRequest>(&body) {
                            let ip_from = match peer {
                                SocketAddr::V4(v4) => IpAddr::V4(*v4.ip()),
                                SocketAddr::V6(v6) => IpAddr::V6(*v6.ip()),
                            };
                            let resp = rt
                                .block_on(handler.handle_rpc_call(req, ip_from))
                                .unwrap_or_else(|err| RPCResponse {
                                    result: RPCResult::Failed(err.to_string()),
                                    seq: 0,
                                    trace_id: None,
                                });
                            let resp_body = serde_json::to_vec(&resp).unwrap();
                            let header = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                resp_body.len()
                            );
                            let _ = stream.write_all(header.as_bytes());
                            let _ = stream.write_all(&resp_body);
                            let _ = stream.flush();
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    // Keep serving despite transient accept failures.
                    thread::sleep(Duration::from_millis(10));
                    continue;
                }
            }
        }
    });
    let _ = ready_rx.recv_timeout(Duration::from_secs(1));
    MockServer {
        url: format!("http://{}", addr),
        shutdown,
        handle: Some(handle),
        addr,
    }
}

fn read_http_body(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    // Keep this generous to reduce flaky timeout failures on loaded CI machines.
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut buf = Vec::new();
    let mut temp = [0u8; 4096];
    let mut header_end = None;
    let mut content_len = 0usize;

    loop {
        let n = stream.read(&mut temp)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&temp[..n]);
        if header_end.is_none() {
            if let Some(pos) = find_double_crlf(&buf) {
                header_end = Some(pos + 4);
                content_len = parse_content_length(&buf[..pos + 4]);
            }
        }
        if let Some(end) = header_end {
            if buf.len() >= end + content_len {
                break;
            }
        }
    }

    let end =
        header_end.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::Other, "bad http"))?;
    Ok(buf[end..end + content_len].to_vec())
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_content_length(header: &[u8]) -> usize {
    let header_str = String::from_utf8_lossy(header);
    for line in header_str.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                if let Ok(len) = v.trim().parse::<usize>() {
                    return len;
                }
            }
        }
    }
    0
}

fn sample_node(inode_id: IndexNodeId) -> NodeRecord {
    NodeRecord {
        inode_id,
        ref_by: None,
        read_only: false,
        base_obj_id: None,
        state: NodeState::FileNormal,
        rev: None,
        meta: Some(json!({"k":"v"})),
        lease_client_session: None,
        lease_seq: None,
        lease_expire_at: None,
    }
}

#[tokio::test]
async fn test_krpc_root_and_begin_txn() {
    let handler = MockHandler::new();
    let server = start_mock_server(FsMetaServerHandler::new(handler));
    let client = FsMetaClient::new_krpc(Box::new(kRPC::new(&server.url, None)));

    let root = client.root_dir().await.unwrap();
    assert_eq!(root, 1);

    let txid = client.begin_txn().await.unwrap();
    assert_eq!(txid, "tx-1");
}

#[tokio::test]
async fn test_krpc_inode_and_dentry_flow() {
    let handler = MockHandler::new();
    let server = start_mock_server(FsMetaServerHandler::new(handler));
    let client = FsMetaClient::new_krpc(Box::new(kRPC::new(&server.url, None)));

    let node = sample_node(7);
    client.set_inode(node.clone(), None).await.unwrap();
    let got = client.get_inode(7, None).await.unwrap().unwrap();
    assert_eq!(got.inode_id, 7);

    client
        .create_dentry(
            7,
            "hello".to_string(),
            DentryTarget::IndexNodeId(7),
            0,
            None,
        )
        .await
        .unwrap();
    let dent = client
        .get_dentry(7, "hello".to_string(), None)
        .await
        .unwrap()
        .unwrap();
    match dent.target {
        DentryTarget::IndexNodeId(id) => assert_eq!(id, 7),
        _ => panic!("unexpected dentry target"),
    }

    let list = client.list_dentries(7, None).await.unwrap();
    assert_eq!(list.len(), 1);

    let list_session_id = client.start_list(7, None).await.unwrap();
    let page1 = client.list_next(list_session_id, 1).await.unwrap();
    assert_eq!(page1.len(), 1);
    assert_eq!(page1.keys().next().unwrap(), "hello");
    client.stop_list(list_session_id).await.unwrap();
}

#[tokio::test]
async fn test_krpc_lease_flow() {
    let handler = MockHandler::new();
    let server = start_mock_server(FsMetaServerHandler::new(handler));
    let client = FsMetaClient::new_krpc(Box::new(kRPC::new(&server.url, None)));

    let fence = client
        .acquire_file_lease(9, SessionId("s1".to_string()), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(fence, 1);

    client
        .renew_file_lease(
            9,
            SessionId("s1".to_string()),
            fence,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    client
        .release_file_lease(9, SessionId("s1".to_string()), fence)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_krpc_obj_stat_flow() {
    let handler = MockHandler::new();
    let server = start_mock_server(FsMetaServerHandler::new(handler));
    let client = FsMetaClient::new_krpc(Box::new(kRPC::new(&server.url, None)));

    let obj_id = ObjId::new("sha256:00").unwrap();
    let count = client.obj_stat_bump(obj_id.clone(), 1, None).await.unwrap();
    assert_eq!(count, 1);

    let stat = client.obj_stat_get(obj_id.clone()).await.unwrap().unwrap();
    assert_eq!(stat.ref_count, 1);

    let count = client
        .obj_stat_bump(obj_id.clone(), -1, None)
        .await
        .unwrap();
    assert_eq!(count, 0);

    let zeros = client.obj_stat_list_zero(u64::MAX, 10).await.unwrap();
    assert!(zeros.contains(&obj_id));

    let deleted = client
        .obj_stat_delete_if_zero(obj_id.clone(), None)
        .await
        .unwrap();
    assert!(deleted);
}
