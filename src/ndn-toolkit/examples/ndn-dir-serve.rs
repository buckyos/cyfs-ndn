//! Serve a directory as a cyfs-ndn-dir download service.
//!
//! The directory is objectified in local-link mode (files stay where they are): a sub directory
//! holding a `dirobj.meta` marker becomes a `cydir` in PIKG `dir` form, and a
//! `<name>.<obj type>.cyobj` file (e.g. a PackageMeta as `qwen3.5-4b.pkg.cyobj`) is published by
//! its id. Then `GET <prefix>/<obj id>?resp=raw` answers an object and `GET <prefix>/<chunk id>`
//! a chunk. The directory is scanned again every `--scan-interval` seconds.
//!
//! ```text
//! cargo run --release -p ndn-toolkit --example ndn-dir-serve -- \
//!     --root <dir> --listen 127.0.0.1:<port> --store <dir> [--prefix /ndn] [--scan-interval 60]
//! ```
//!
//! Prints `prefix <url>`, then `<obj id>\t<path>` for every objectified directory and published
//! object (plain files are left out).

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use buckyos_http_server::{HttpServer, ServerError, ServerErrorCode, StreamInfo};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use named_store::{NamedDataMgr, NamedLocalStore, StoreLayout, StoreTarget};
use ndn_toolkit::{cyobj_object_id, NdnDirServer, NdnDirServerConfig, NdnDirServerMode, OBJ_TYPE_FILE};
use tokio::net::TcpListener;

struct Args {
    root: PathBuf,
    listen: SocketAddr,
    store: PathBuf,
    prefix: String,
    scan_interval: Duration,
}

fn usage() -> ! {
    eprintln!(
        "usage: ndn-dir-serve --root <dir> --listen <ip:port> --store <dir> [--prefix /ndn] [--scan-interval <secs>]"
    );
    std::process::exit(2)
}

fn parse_args() -> Args {
    let (mut root, mut listen, mut store) = (None, None, None);
    let mut prefix = "/ndn".to_string();
    let mut scan_interval = Duration::from_secs(60);
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let value = args.next().unwrap_or_else(|| usage());
        match flag.as_str() {
            "--root" => root = Some(PathBuf::from(value)),
            "--listen" => listen = Some(value.parse().unwrap_or_else(|_| usage())),
            "--store" => store = Some(PathBuf::from(value)),
            "--prefix" => prefix = format!("/{}", value.trim_matches('/')),
            "--scan-interval" => scan_interval = Duration::from_secs(value.parse().unwrap_or_else(|_| usage())),
            _ => usage(),
        }
    }
    match (root, listen, store) {
        (Some(root), Some(listen), Some(store)) => Args { root, listen, store, prefix, scan_interval },
        _ => usage(),
    }
}

async fn open_store(dir: &Path) -> NamedDataMgr {
    let store = NamedLocalStore::get_named_store_by_path(dir.to_path_buf())
        .await
        .expect("open the named store");
    let store_id = store.store_id().to_string();
    let mgr = NamedDataMgr::new();
    mgr.register_store(Arc::new(tokio::sync::Mutex::new(store))).await;
    mgr.add_layout(StoreLayout::new(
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
    mgr
}

/// `.cyobj` records the scanner publishes, outside objectified directories, except plain files.
fn published(root: &Path, dir: &Path, out: &mut Vec<(String, String)>) {
    let Ok(read) = std::fs::read_dir(dir) else { return };
    let mut entries: Vec<_> = read.flatten().collect();
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name().to_string_lossy().to_string();
        let path = entry.path();
        if name.starts_with('.') {
            continue;
        }
        if path.is_dir() {
            if !path.join("dirobj.meta").is_file() {
                published(root, &path, out);
            }
            continue;
        }
        let Some(stem) = name.strip_suffix(".cyobj") else { continue };
        match cyobj_object_id(&path) {
            Ok(id) if id.obj_type != OBJ_TYPE_FILE => {
                let rel = path.parent().unwrap().strip_prefix(root).unwrap().join(stem);
                out.push((id.to_string(), rel.to_string_lossy().to_string()));
            }
            Ok(_) => {}
            Err(err) => eprintln!("{}: {err}", path.display()),
        }
    }
}

#[tokio::main]
async fn main() {
    let _ = simplelog::WriteLogger::init(log::LevelFilter::Info, simplelog::Config::default(), std::io::stderr());
    let args = parse_args();
    let root = std::fs::canonicalize(&args.root).expect("--root must be a directory");
    std::fs::create_dir_all(&args.store).expect("create --store");
    let mgr = open_store(&args.store).await;

    let config = NdnDirServerConfig::new(&root, Arc::new(mgr), NdnDirServerMode::LocalLink)
        .url_prefix(args.prefix.clone())
        .scan_interval(args.scan_interval);
    let server = Arc::new(NdnDirServer::new(config));
    server.scan_and_objectify().await.expect("objectify --root");

    let listener = TcpListener::bind(args.listen).await.expect("bind --listen");
    println!("prefix http://{}{}", listener.local_addr().unwrap(), args.prefix);
    let mut objects = Vec::new();
    published(&root, &root, &mut objects);
    for (id, path) in objects {
        println!("{id}\t{path}");
    }

    let scanner = server.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(scanner.config().scan_interval).await;
            if let Err(err) = scanner.scan_and_objectify().await {
                log::warn!("scan failed: {err}");
            }
        }
    });

    loop {
        let Ok((stream, _)) = listener.accept().await else { continue };
        let server = server.clone();
        tokio::spawn(async move {
            let service = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let server = server.clone();
                async move {
                    let req = req.map(|body| {
                        body.map_err(|e| ServerError::new(ServerErrorCode::StreamError, format!("incoming body error: {e}")))
                            .boxed()
                    });
                    let resp = server.serve_request(req, StreamInfo::default()).await.unwrap_or_else(|e| {
                        http::Response::builder()
                            .status(500)
                            .body(Full::new(Bytes::from(e.to_string())).map_err(|never| match never {}).boxed())
                            .unwrap()
                    });
                    Ok::<_, std::io::Error>(resp)
                }
            });
            let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), service).await;
        });
    }
}
