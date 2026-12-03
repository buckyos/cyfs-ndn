use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::{BodyExt, Empty};
use hyper::Request;
use hyper_util::client::legacy::connect::Connect;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::TokioExecutor;
use jsonwebtoken::{decode as jwt_decode, decode_header, TokenData, Validation};
use name_lib::{decode_jwt_claim_without_verify, key_scope, parse_did_doc, DID};
use named_store::{ChunkLocalInfo, NamedDataMgr};
use reqwest::header::{self, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method, StatusCode, Url};
use serde_json::Value;
use std::future::Future;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio_util::io::StreamReader;

pub use crate::cyfs_ndn_dir_pull::{
    release_pulled_dir, DirPullOptions, DirPullProgress, DirPullProgressCallback, DirPullResult, PulledFile,
};

use ndn_lib::{
    apply_cyfs_req_headers, calculate_qcid_from_file_with_metadata, copy_chunk, cyfs_parse_url,
    get_cyfs_resp_headers, ndn_join_path, redact_url_query, try_build_named_object_by_json,
    verify_named_object_from_str, CYFSHttpReqHeaders, CYFSHttpRespHeaders, ChunkHasher, ChunkId,
    ChunkList, ChunkReader, CyfsParent, CyfsParsedUrl, FileObject, NdnAction, NdnError, NdnHint,
    NdnProgressCallback, NdnResult, ObjId, PathObject, ProgressCallbackResult, StoreMode,
    CYFS_CASCADES_MAX_LEN, NDN_PATH_PREFIX, OBJ_TYPE_CHUNK_LIST, OBJ_TYPE_DIR, OBJ_TYPE_FILE,
    OBJ_TYPE_PATH,
};

// =====================================================================
// Path object verification (pluggable)
// =====================================================================

/// Result of verifying a `cyfs-path-obj` JWT.
#[derive(Debug, Clone)]
pub struct VerifiedPathObject {
    pub path: String,
    pub target: ObjId,
    pub iat: u64,
    pub exp: u64,
}

/// Verifier for `cyfs-path-obj` JWTs.
///
/// The verifier owns the full trust-chain check for a Semantic Path JWT:
/// resolve the issuing zone from `requested_host`, pick the public key by
/// the JWT header's `kid`, confirm the kid is allowed to assert paths
/// (W3C `assertionMethod`), verify the signature, and bind the claims back
/// to the request (`path`, `host`).
///
/// The default implementation [`NameClientPathVerifier`] uses
/// `name_client::resolve_did` to fetch the verified `ZoneDocument`; that
/// resolver handles caching, freshness, and BNS lookup internally.
#[async_trait(?Send)]
pub trait PathObjectVerifier: Send + Sync {
    async fn verify(
        &self,
        jwt: &str,
        requested_host: Option<&str>,
        requested_path: Option<&str>,
    ) -> NdnResult<VerifiedPathObject>;
}

/// Production verifier backed by `name_client::resolve_did`.
///
/// Steps:
/// 1. Map `requested_host` → `DID`, then `resolve_did(did, DidDocType::Zone)` to
///    get the verified `ZoneDocument`.
/// 2. Pick `DecodingKey` via `ZoneDocument::get_auth_key(jwt.header.kid)`.
/// 3. Check the kid is allowed in scope `key_scope::ZONE_PUBLISH` via
///    `DIDDocumentTrait::is_key_allowed_in_scope`.
/// 4. Verify JWT signature + `exp`, then check `claims.path == requested_path`
///    and `claims.host == requested_host`.
#[derive(Debug, Default, Clone)]
pub struct NameClientPathVerifier;

#[async_trait(?Send)]
impl PathObjectVerifier for NameClientPathVerifier {
    async fn verify(
        &self,
        jwt: &str,
        requested_host: Option<&str>,
        requested_path: Option<&str>,
    ) -> NdnResult<VerifiedPathObject> {
        let host = requested_host.ok_or_else(|| {
            NdnError::PermissionDenied(
                "cyfs-path-obj verification requires a request host".to_string(),
            )
        })?;

        // 1. host -> DID -> verified ZoneDocument (resolve_did handles cache/freshness)
        let zone_did = DID::from_str(host).map_err(|e| {
            NdnError::InvalidParam(format!("cannot derive zone DID from host {}: {}", host, e))
        })?;
        let encoded = name_client::resolve_did(&zone_did, Some(name_client::DidDocType::Zone))
            .await
            .map_err(|e| {
                NdnError::PermissionDenied(format!(
                    "resolve zone document for {} failed: {}",
                    host, e
                ))
            })?;
        let zone_doc = parse_did_doc(encoded)
            .map_err(|e| NdnError::DecodeError(format!("parse zone doc failed: {}", e)))?;

        // 2. JWT header -> kid -> public key
        let header = decode_header(jwt).map_err(|e| {
            NdnError::DecodeError(format!("decode cyfs-path-obj jwt header failed: {}", e))
        })?;
        let kid_owned = header.kid.clone();
        let kid_ref = kid_owned.as_deref();
        let (decoding_key, _jwk) = zone_doc.get_auth_key(kid_ref).ok_or_else(|| {
            NdnError::PermissionDenied(format!("no key for kid {:?} in zone {}", kid_owned, host))
        })?;

        // 3. capability: kid must be allowed in zone:publish scope
        let key_id = kid_ref.unwrap_or("#main_key");
        if !zone_doc.is_key_allowed_in_scope(key_scope::ZONE_PUBLISH, key_id) {
            return Err(NdnError::PermissionDenied(format!(
                "kid {} not allowed in scope {} for zone {}",
                key_id,
                key_scope::ZONE_PUBLISH,
                host
            )));
        }

        // 4. verify signature + claims (exp validated by jsonwebtoken)
        let mut validation = Validation::new(header.alg);
        validation.validate_exp = true;
        validation.validate_nbf = false;
        let token_data: TokenData<PathObject> = jwt_decode(jwt, &decoding_key, &validation)
            .map_err(|e| {
                NdnError::PermissionDenied(format!("verify cyfs-path-obj signature failed: {}", e))
            })?;
        let claims = token_data.claims;

        // 5. Bind claims to the actual request.
        let claim_host = claims.host.as_deref().ok_or_else(|| {
            NdnError::PermissionDenied(
                "cyfs-path-obj missing host claim; cannot bind to request".to_string(),
            )
        })?;
        if claim_host != host {
            return Err(NdnError::PermissionDenied(format!(
                "cyfs-path-obj host {} != request host {}",
                claim_host, host
            )));
        }
        if let Some(req_path) = requested_path {
            if claims.path != req_path {
                return Err(NdnError::PermissionDenied(format!(
                    "cyfs-path-obj path {} != requested {}",
                    claims.path, req_path
                )));
            }
        }
        let now = buckyos_kit::buckyos_get_unix_timestamp();
        if claims.iat > now + 60 {
            return Err(NdnError::InvalidData(format!(
                "cyfs-path-obj iat {} is in the future (now={})",
                claims.iat, now
            )));
        }

        Ok(VerifiedPathObject {
            path: claims.path,
            target: claims.target,
            iat: claims.iat,
            exp: claims.exp,
        })
    }
}

/// Test-only verifier: decodes JWT claims **without** signature check, enforces
/// only `iat <= now < exp`. Never use in production — it provides no integrity
/// guarantee. Useful for unit tests where minting a real signed JWT against a
/// real zone document would be excessive.
#[derive(Debug, Default, Clone)]
pub struct InsecureFreshOnlyVerifier;

#[async_trait(?Send)]
impl PathObjectVerifier for InsecureFreshOnlyVerifier {
    async fn verify(
        &self,
        jwt: &str,
        _requested_host: Option<&str>,
        requested_path: Option<&str>,
    ) -> NdnResult<VerifiedPathObject> {
        let claims = decode_jwt_claim_without_verify(jwt).map_err(|e| {
            NdnError::DecodeError(format!("decode cyfs-path-obj jwt failed: {}", e))
        })?;

        let path_obj: PathObject = serde_json::from_value(claims).map_err(|e| {
            NdnError::InvalidData(format!("parse cyfs-path-obj jwt claims failed: {}", e))
        })?;

        let now = buckyos_kit::buckyos_get_unix_timestamp();
        if path_obj.iat > now + 60 {
            return Err(NdnError::InvalidData(format!(
                "cyfs-path-obj iat {} is in the future (now={})",
                path_obj.iat, now
            )));
        }
        if path_obj.exp <= now {
            return Err(NdnError::InvalidData(format!(
                "cyfs-path-obj expired at {} (now={})",
                path_obj.exp, now
            )));
        }

        if let Some(req_path) = requested_path {
            if path_obj.path != req_path {
                return Err(NdnError::PermissionDenied(format!(
                    "cyfs-path-obj path {} != requested {}",
                    path_obj.path, req_path
                )));
            }
        }

        Ok(VerifiedPathObject {
            path: path_obj.path,
            target: path_obj.target,
            iat: path_obj.iat,
            exp: path_obj.exp,
        })
    }
}

// =====================================================================
// Transport abstraction
// =====================================================================

pub struct CyfsTransportRequest {
    pub method: Method,
    pub url: String,
    pub headers: HeaderMap,
}

pub struct CyfsTransportResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub content_length: Option<u64>,
    pub body: ChunkReader,
}

type TransportFuture<'a> =
    Pin<Box<dyn Future<Output = NdnResult<CyfsTransportResponse>> + Send + 'a>>;

pub trait CyfsHttpTransport: Send + Sync {
    fn send(&self, request: CyfsTransportRequest) -> TransportFuture<'_>;

    /// `send` with a timeout for this request only (connect to end of body) in place of the
    /// transport's own. Transports without per-request timeouts keep theirs; callers that need
    /// a bound also wrap the whole exchange.
    fn send_with_timeout(&self, request: CyfsTransportRequest, timeout: std::time::Duration) -> TransportFuture<'_> {
        let _ = timeout;
        self.send(request)
    }
}

#[derive(Clone)]
pub struct ReqwestCyfsTransport {
    client: Client,
}

impl ReqwestCyfsTransport {
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

#[derive(Clone)]
pub struct HyperConnectorTransport<C> {
    client: HyperClient<C, Empty<Bytes>>,
}

impl<C> HyperConnectorTransport<C>
where
    C: Connect + Clone + Send + Sync + 'static,
{
    pub fn new(connector: C) -> Self {
        let client = HyperClient::builder(TokioExecutor::new()).build(connector);
        Self { client }
    }
}

impl CyfsHttpTransport for ReqwestCyfsTransport {
    fn send(&self, request: CyfsTransportRequest) -> TransportFuture<'_> {
        self.send_request(request, None)
    }

    fn send_with_timeout(&self, request: CyfsTransportRequest, timeout: std::time::Duration) -> TransportFuture<'_> {
        self.send_request(request, Some(timeout))
    }
}

impl ReqwestCyfsTransport {
    fn send_request(&self, request: CyfsTransportRequest, timeout: Option<std::time::Duration>) -> TransportFuture<'_> {
        Box::pin(async move {
            let mut req = self.client.request(request.method, request.url);
            if let Some(timeout) = timeout {
                req = req.timeout(timeout);
            }
            for (name, value) in request.headers.iter() {
                req = req.header(name, value);
            }

            // The URL may carry a read token in its hint: keep it out of the error.
            let response = req
                .send()
                .await
                .map_err(|e| NdnError::RemoteError(format!("request failed: {}", e.without_url())))?;
            let status = response.status();
            let headers = response.headers().clone();
            let content_length = response.content_length();
            let stream = response.bytes_stream().map(|result| {
                result.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.without_url().to_string()))
            });

            Ok(CyfsTransportResponse {
                status,
                headers,
                content_length,
                body: Box::pin(StreamReader::new(stream)),
            })
        })
    }
}

impl<C> CyfsHttpTransport for HyperConnectorTransport<C>
where
    C: Connect + Clone + Send + Sync + 'static,
{
    fn send(&self, request: CyfsTransportRequest) -> TransportFuture<'_> {
        Box::pin(async move {
            let mut builder = Request::builder()
                .method(request.method.clone())
                .uri(request.url.as_str());
            if let Some(headers) = builder.headers_mut() {
                headers.extend(request.headers.clone());
            }

            let request = builder
                .body(Empty::<Bytes>::new())
                .map_err(|e| NdnError::Internal(format!("build hyper request failed: {}", e)))?;
            let response = self
                .client
                .request(request)
                .await
                .map_err(|e| NdnError::RemoteError(format!("request failed: {}", e)))?;

            let status = response.status();
            let headers = response.headers().clone();
            let content_length = headers
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok());
            let stream = response.into_body().into_data_stream().map(|result| {
                result.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))
            });

            Ok(CyfsTransportResponse {
                status,
                headers,
                content_length,
                body: Box::pin(StreamReader::new(stream)),
            })
        })
    }
}

// =====================================================================
// Client / builder
// =====================================================================

#[derive(Clone)]
pub struct CyfsNdnClient {
    transport: Arc<dyn CyfsHttpTransport>,
    default_store_mgr: Option<NamedDataMgr>,
    default_remote_url: Option<String>,
    session_token: Option<String>,
    obj_id_in_host: bool,
    path_verifier: Arc<dyn PathObjectVerifier>,
}

/// A URL with a `hint` may hold a read token: it is never followed anywhere else.
fn hint_aware_redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        if attempt.previous().iter().any(|u| u.query_pairs().any(|(k, _)| k == "hint")) {
            attempt.stop()
        } else if attempt.previous().len() >= 10 {
            attempt.error("too many redirects")
        } else {
            attempt.follow()
        }
    })
}

pub struct CyfsNdnClientBuilder {
    http_builder: reqwest::ClientBuilder,
    transport: Option<Arc<dyn CyfsHttpTransport>>,
    default_store_mgr: Option<NamedDataMgr>,
    default_remote_url: Option<String>,
    session_token: Option<String>,
    obj_id_in_host: bool,
    path_verifier: Option<Arc<dyn PathObjectVerifier>>,
}

impl CyfsNdnClientBuilder {
    pub fn new() -> Self {
        Self {
            http_builder: Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .redirect(hint_aware_redirects()),
            transport: None,
            default_store_mgr: None,
            default_remote_url: None,
            session_token: None,
            obj_id_in_host: false,
            path_verifier: None,
        }
    }

    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.http_builder = self.http_builder.timeout(timeout);
        self
    }

    pub fn default_remote_url(mut self, url: impl Into<String>) -> Self {
        self.default_remote_url = Some(url.into());
        self
    }

    pub fn session_token(mut self, token: impl Into<String>) -> Self {
        self.session_token = Some(token.into());
        self
    }

    pub fn default_store_mgr(mut self, store_mgr: NamedDataMgr) -> Self {
        self.default_store_mgr = Some(store_mgr);
        self
    }

    pub fn transport<T>(mut self, transport: T) -> Self
    where
        T: CyfsHttpTransport + 'static,
    {
        self.transport = Some(Arc::new(transport));
        self
    }

    pub fn connector<C>(self, connector: C) -> Self
    where
        C: Connect + Clone + Send + Sync + 'static,
    {
        self.transport(HyperConnectorTransport::new(connector))
    }

    pub fn obj_id_in_host(mut self, enabled: bool) -> Self {
        self.obj_id_in_host = enabled;
        self
    }

    pub fn path_verifier<V>(mut self, verifier: V) -> Self
    where
        V: PathObjectVerifier + 'static,
    {
        self.path_verifier = Some(Arc::new(verifier));
        self
    }

    pub fn build(self) -> NdnResult<CyfsNdnClient> {
        let transport = match self.transport {
            Some(transport) => transport,
            None => {
                let client = self.http_builder.build().map_err(|e| {
                    NdnError::Internal(format!("build reqwest client failed: {}", e))
                })?;
                Arc::new(ReqwestCyfsTransport::new(client))
            }
        };

        Ok(CyfsNdnClient {
            transport,
            default_store_mgr: self.default_store_mgr,
            default_remote_url: self.default_remote_url,
            session_token: self.session_token,
            obj_id_in_host: self.obj_id_in_host,
            path_verifier: self
                .path_verifier
                .unwrap_or_else(|| Arc::new(NameClientPathVerifier::default())),
        })
    }
}

impl Default for CyfsNdnClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl CyfsNdnClient {
    pub fn new() -> Self {
        Self::builder()
            .build()
            .expect("default cyfs ndn client builder must succeed")
    }

    pub fn builder() -> CyfsNdnClientBuilder {
        CyfsNdnClientBuilder::new()
    }

    pub fn get(&self, url: impl Into<String>) -> CyfsNdnRequestBuilder {
        self.request(Method::GET, url)
    }

    pub fn request(&self, method: Method, url: impl Into<String>) -> CyfsNdnRequestBuilder {
        CyfsNdnRequestBuilder {
            client: self.clone(),
            method,
            url: url.into(),
            known_obj_id: None,
            range: None,
            progress_callback: None,
            req_headers: CYFSHttpReqHeaders::default(),
            resp_raw: false,
            max_bytes: None,
            timeout: None,
        }
    }

    /// The same client without the Zone session token: for sources outside the Zone.
    pub(crate) fn without_credentials(&self) -> Self {
        let mut client = self.clone();
        client.session_token = None;
        client
    }

    fn gen_obj_url(&self, obj_id: &ObjId) -> NdnResult<String> {
        let base = self.default_remote_url.as_ref().ok_or_else(|| {
            NdnError::InvalidParam("default_remote_url is required to generate obj url".to_string())
        })?;

        if self.obj_id_in_host {
            let url = Url::parse(base).map_err(|e| {
                NdnError::InvalidParam(format!("parse default remote url failed: {}", e))
            })?;
            let host = url
                .host_str()
                .ok_or_else(|| NdnError::InvalidParam(format!("missing host in {}", base)))?;
            let mut with_host = url.clone();
            with_host
                .set_host(Some(format!("{}.{}", obj_id.to_base32(), host).as_str()))
                .map_err(|_| {
                    NdnError::InvalidParam(format!("replace host obj id failed for {}", base))
                })?;
            Ok(with_host.to_string())
        } else {
            Ok(format!(
                "{}/{}",
                base.trim_end_matches('/'),
                obj_id.to_string()
            ))
        }
    }

    fn resolve_related_url(&self, base: &ResolvedUrl, obj_id: &ObjId) -> NdnResult<String> {
        if let Ok(url) = base.replace_obj_id(obj_id) {
            return Ok(url);
        }
        self.gen_obj_url(obj_id)
    }

    /// A request for a part of `base`'s object: the same authorization context
    /// on the same host, none anywhere else.
    fn related_request(&self, base: &ResolvedUrl, url: String) -> CyfsNdnRequestBuilder {
        let inherit = base.same_host(&url);
        let mut request = self.get(url);
        if inherit {
            request.req_headers = base.inherited.clone();
        }
        request
    }

    /// The URL of a part reached by `walk`: by path on `/ndn/`, else by its id.
    fn part_url(&self, base: &ResolvedUrl, obj_id: &ObjId, walk: &str, raw: bool) -> NdnResult<String> {
        match base.ndn_related_url(obj_id, walk, raw) {
            Some(url) => Ok(url),
            None => self.resolve_related_url(base, obj_id),
        }
    }

    async fn fetch_verified_object_by_id(
        &self,
        base: &ResolvedUrl,
        obj_id: &ObjId,
        walk: &str,
    ) -> NdnResult<VerifiedObject> {
        let url = self.part_url(base, obj_id, walk, true)?;
        self.related_request(base, url)
            .obj_id(obj_id.clone())
            .send()
            .await?
            .into_verified_object()
            .await
    }
}

impl Default for CyfsNdnClient {
    fn default() -> Self {
        Self::new()
    }
}

// =====================================================================
// Request builder
// =====================================================================

#[derive(Clone)]
pub struct CyfsNdnRequestBuilder {
    client: CyfsNdnClient,
    method: Method,
    url: String,
    known_obj_id: Option<ObjId>,
    range: Option<Range<u64>>,
    progress_callback: Option<Arc<Mutex<NdnProgressCallback>>>,
    req_headers: CYFSHttpReqHeaders,
    resp_raw: bool,
    max_bytes: Option<u64>,
    timeout: Option<std::time::Duration>,
}

impl CyfsNdnRequestBuilder {
    /// A timeout for this request (connect to end of body) in place of the client's.
    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn obj_id(mut self, obj_id: ObjId) -> Self {
        self.known_obj_id = Some(obj_id);
        self
    }

    pub fn range(mut self, range: Range<u64>) -> Self {
        self.range = Some(range);
        self
    }

    pub fn progress_callback(mut self, callback: Arc<Mutex<NdnProgressCallback>>) -> Self {
        self.progress_callback = Some(callback);
        self
    }

    fn progress_callback_opt(mut self, callback: Option<Arc<Mutex<NdnProgressCallback>>>) -> Self {
        self.progress_callback = callback;
        self
    }

    pub fn original_user(mut self, user: impl Into<String>) -> Self {
        self.req_headers.original_user = Some(user.into());
        self
    }

    pub fn cascades(mut self, cascades: Vec<Value>) -> Self {
        self.req_headers.cascades = Some(cascades);
        self
    }

    pub fn proofs(mut self, proofs: Vec<String>) -> Self {
        self.req_headers.proofs = Some(proofs);
        self
    }

    pub fn access_code(mut self, code: impl Into<String>) -> Self {
        self.req_headers.access_code = Some(code.into());
        self
    }

    /// A pull refuses content over `limit` before fetching any of it
    /// (`NdnError::TooLarge`). A FileObject's `size` is the sender's word, so the
    /// length comes from the chunk ids themselves: one without a length is
    /// refused, and a `size` that disagrees is a verification failure.
    pub fn max_bytes(mut self, limit: u64) -> Self {
        self.max_bytes = Some(limit);
        self
    }

    /// Add `?resp=raw` to the transport URL. Per protocol the server MUST then
    /// return the raw JSON/bytes without attaching any CYFS verification
    /// headers. The client will skip header-driven verification; it must
    /// reconcile the response against a known ObjId (either from the URL or
    /// supplied via [`obj_id`]).
    pub fn raw(mut self) -> Self {
        self.resp_raw = true;
        self
    }

    pub async fn send(self) -> NdnResult<CyfsNdnResponse> {
        if self
            .req_headers
            .cascades
            .as_ref()
            .map(|v| v.len())
            .unwrap_or(0)
            > CYFS_CASCADES_MAX_LEN
        {
            return Err(NdnError::InvalidParam(format!(
                "cyfs-cascades max length is {}",
                CYFS_CASCADES_MAX_LEN
            )));
        }

        let mut resolved_url = ResolvedUrl::parse(&self.url, self.resp_raw)?;
        resolved_url.inherited = self.req_headers.clone();
        let mut headers = HeaderMap::new();

        if let Some(range) = self.range.as_ref() {
            if range.end > range.start {
                headers.insert(
                    header::RANGE,
                    format!("bytes={}-{}", range.start, range.end - 1)
                        .parse()
                        .map_err(|e| {
                            NdnError::InvalidParam(format!("invalid range header value: {}", e))
                        })?,
                );
            }
        }

        if let Some(token) = self.client.session_token.as_ref() {
            headers.insert(
                header::AUTHORIZATION,
                format!("Bearer {}", token).parse().map_err(|e| {
                    NdnError::InvalidParam(format!("invalid authorization header: {}", e))
                })?,
            );
        }

        apply_cyfs_req_headers(&self.req_headers, &mut headers)?;

        let transport_request = CyfsTransportRequest {
            method: self.method.clone(),
            url: resolved_url.transport_url.clone(),
            headers,
        };
        let response = match self.timeout {
            Some(timeout) => self.client.transport.send_with_timeout(transport_request, timeout).await?,
            None => self.client.transport.send(transport_request).await?,
        };

        let status = response.status;
        if !(status.is_success() || status == StatusCode::PARTIAL_CONTENT) {
            return Err(NdnError::from_http_status(
                status,
                redact_url_query(&resolved_url.transport_url),
            ));
        }

        let meta = CyfsResponseMeta::from_response(
            &resolved_url,
            self.known_obj_id.clone(),
            self.resp_raw || resolved_url.parsed.resp_raw,
            &response.headers,
            response.content_length,
            self.client.path_verifier.as_ref(),
        )
        .await?;

        Ok(CyfsNdnResponse {
            client: self.client,
            request: RequestContext {
                resolved_url,
                progress_callback: self.progress_callback,
                range: self.range,
                max_bytes: self.max_bytes,
            },
            meta,
            response,
        })
    }

    pub async fn pull_to_local_file(
        self,
        local_path: impl Into<PathBuf>,
    ) -> NdnResult<CyfsPullResult> {
        self.for_pull()
            .send()
            .await?
            .pull(StoreMode::LocalFile(local_path.into(), 0..0, false), None)
            .await
    }

    pub async fn pull_to_local_file_with_named_store(
        self,
        local_path: impl Into<PathBuf>,
        store_mgr: &NamedDataMgr,
    ) -> NdnResult<CyfsPullResult> {
        self.for_pull()
            .send()
            .await?
            .pull(
                StoreMode::LocalFile(local_path.into(), 0..0, true),
                Some(store_mgr.clone()),
            )
            .await
    }

    pub async fn pull_to_named_store(self, store_mgr: &NamedDataMgr) -> NdnResult<CyfsPullResult> {
        self.for_pull()
            .send()
            .await?
            .pull(StoreMode::StoreInNamedMgr, Some(store_mgr.clone()))
            .await
    }

    /// `/ndn/` serves a FileObject's bytes by default; a pull starts from the
    /// object so it can verify and store it, then fetches its parts by walk.
    fn for_pull(self) -> Self {
        if ResolvedUrl::is_ndn_url(&self.url) {
            self.raw()
        } else {
            self
        }
    }
}

// =====================================================================
// Response metadata / URL parsing
// =====================================================================

#[derive(Clone)]
struct RequestContext {
    resolved_url: ResolvedUrl,
    progress_callback: Option<Arc<Mutex<NdnProgressCallback>>>,
    range: Option<Range<u64>>,
    max_bytes: Option<u64>,
}

/// URL parsed with full knowledge of CYFS semantics.
#[derive(Debug, Clone)]
struct ResolvedUrl {
    original_url: String,
    transport_url: String,
    parsed_full: Url,
    parsed: CyfsParsedUrl,
    locator: Option<ObjLocator>,
    /// `/ndn/` URLs: how to reach an object contained in this one.
    ndn: Option<NdnContext>,
    /// CYFS request headers, repeated on sub-requests to the same host only.
    inherited: CYFSHttpReqHeaders,
}

#[derive(Clone)]
struct NdnContext {
    /// The authorization root and the walk to this URL's object.
    walk: String,
    token: Option<String>,
}

impl std::fmt::Debug for NdnContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NdnContext").field("walk", &self.walk).field("token", &self.token.as_ref().map(|_| "***")).finish()
    }
}

#[derive(Debug, Clone)]
enum ObjLocator {
    HostFirstLabel,
    PathSegment(usize),
}

impl ResolvedUrl {
    fn parse(url: &str, force_raw: bool) -> NdnResult<Self> {
        let parsed_full = Url::parse(url)
            .map_err(|e| NdnError::InvalidParam(format!("parse url {} failed: {}", url, e)))?;

        let mut parsed = cyfs_parse_url(url)?;
        let mut transport_url = url.to_string();
        if force_raw && !parsed.resp_raw {
            transport_url = append_query(&parsed_full, "resp", "raw")?;
            parsed.resp_raw = true;
        }

        let locator = if let Some(obj_id) = parsed.url_obj_id.as_ref() {
            if parsed_full
                .host_str()
                .and_then(|h| ObjId::from_hostname(h).ok())
                .as_ref()
                == Some(obj_id)
            {
                Some(ObjLocator::HostFirstLabel)
            } else {
                parsed_full.path_segments().and_then(|segments| {
                    segments
                        .enumerate()
                        .find(|(_, seg)| ObjId::new(seg).ok().as_ref() == Some(obj_id))
                        .map(|(i, _)| ObjLocator::PathSegment(i))
                })
            }
        } else {
            None
        };

        let ndn = Self::ndn_context(&parsed_full, &parsed)?;
        Ok(Self {
            original_url: url.to_string(),
            transport_url,
            parsed_full,
            parsed,
            locator,
            ndn,
            inherited: CYFSHttpReqHeaders::default(),
        })
    }

    fn is_ndn_url(url: &str) -> bool {
        Url::parse(url).is_ok_and(|u| u.path().starts_with(NDN_PATH_PREFIX))
    }

    fn ndn_context(full: &Url, parsed: &CyfsParsedUrl) -> NdnResult<Option<NdnContext>> {
        let Some(obj_id) = parsed.url_obj_id.as_ref().filter(|_| full.path().starts_with(NDN_PATH_PREFIX)) else {
            return Ok(None);
        };
        let hint = match full.query_pairs().find(|(k, _)| k == "hint") {
            Some((_, raw)) => NdnHint::parse(&raw).map_err(|e| NdnError::InvalidParam(e.to_string()))?,
            None => NdnHint::default(),
        };
        let walk = hint.path.unwrap_or_else(|| {
            let mut walk = obj_id.to_string();
            for step in &parsed.inner_path_steps {
                walk = ndn_join_path(&walk, step);
            }
            walk
        });
        Ok(Some(NdnContext { walk, token: hint.token }))
    }

    /// `/ndn/<obj_id>` of an object this URL's object contains, reached by
    /// `walk` from here; the same host, root and token. `None` off `/ndn/`.
    fn ndn_related_url(&self, obj_id: &ObjId, walk: &str, raw: bool) -> Option<String> {
        let ndn = self.ndn.as_ref()?;
        let mut url = self.parsed_full.clone();
        url.set_path(&format!("{NDN_PATH_PREFIX}{}", obj_id.to_string()));
        let hint = NdnHint { path: Some(ndn_join_path(&ndn.walk, walk)), token: ndn.token.clone() };
        let mut query = hint.to_query().unwrap_or_default();
        if raw {
            query.push_str("&resp=raw");
        }
        url.set_query(Some(&query));
        Some(url.to_string())
    }

    fn same_host(&self, url: &str) -> bool {
        Url::parse(url).is_ok_and(|u| u.host_str() == self.parsed_full.host_str() && u.port_or_known_default() == self.parsed_full.port_or_known_default())
    }

    fn url_obj_id(&self) -> Option<&ObjId> {
        self.parsed.url_obj_id.as_ref()
    }

    fn inner_path_steps(&self) -> &[String] {
        &self.parsed.inner_path_steps
    }

    fn host(&self) -> Option<&str> {
        self.parsed.host.as_deref()
    }

    fn resp_raw(&self) -> bool {
        self.parsed.resp_raw
    }

    fn semantic_path(&self) -> Option<String> {
        if self.url_obj_id().is_some() {
            return None;
        }
        let root = self.parsed.root_locator.trim_end_matches('/');
        if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        }
    }

    fn replace_obj_id(&self, obj_id: &ObjId) -> NdnResult<String> {
        let mut url = self.parsed_full.clone();
        match self.locator.as_ref() {
            Some(ObjLocator::HostFirstLabel) => {
                let host = url.host_str().ok_or_else(|| {
                    NdnError::InvalidParam(format!("missing host in {}", self.original_url))
                })?;
                let mut host_parts = host.split('.').map(String::from).collect::<Vec<_>>();
                if host_parts.is_empty() {
                    return Err(NdnError::InvalidParam(format!(
                        "invalid host {} in {}",
                        host, self.original_url
                    )));
                }
                host_parts[0] = obj_id.to_base32();
                let replaced_host = host_parts.join(".");
                url.set_host(Some(replaced_host.as_str())).map_err(|_| {
                    NdnError::InvalidParam(format!("replace host failed for {}", self.original_url))
                })?;
            }
            Some(ObjLocator::PathSegment(index)) => {
                let segments = match url.path_segments() {
                    Some(segments) => segments.collect::<Vec<_>>(),
                    None => Vec::new(),
                };
                let mut new_segments = segments.iter().map(|s| s.to_string()).collect::<Vec<_>>();
                if *index >= new_segments.len() {
                    return Err(NdnError::InvalidParam(format!(
                        "path segment {} out of range for {}",
                        index, self.original_url
                    )));
                }
                new_segments[*index] = obj_id.to_string();
                url.set_path(&format!("/{}", new_segments.join("/")));
            }
            None => {
                return Err(NdnError::InvalidParam(format!(
                    "cannot replace obj id for {}",
                    self.original_url
                )));
            }
        }
        // Strip any inner_path / query so we can fetch the parent object directly.
        url.set_query(None);
        Ok(url.to_string())
    }
}

fn append_query(url: &Url, key: &str, value: &str) -> NdnResult<String> {
    let mut out = url.clone();
    let pairs = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect::<Vec<_>>();
    {
        let mut qp = out.query_pairs_mut();
        qp.clear();
        for (k, v) in pairs.iter() {
            if k == key {
                continue;
            }
            qp.append_pair(k, v);
        }
        qp.append_pair(key, value);
    }
    Ok(out.to_string())
}

pub struct CyfsResponseMeta {
    pub requested_url: String,
    pub transport_url: String,
    pub known_obj_id: Option<ObjId>,
    pub url_obj_id: Option<ObjId>,
    pub url_inner_path_steps: Vec<String>,
    pub resp_raw: bool,
    pub cyfs_headers: CYFSHttpRespHeaders,
    /// Verified path_object if `cyfs-path-obj` was present and a verifier
    /// accepted it. On success the `target` field binds the semantic path
    /// to a root ObjectId.
    pub path_object: Option<VerifiedPathObject>,
    /// Parents materialized from `cyfs-parents-N`. Each entry carries the
    /// parent ObjId (always) plus the canonical JSON + parsed JSON when the
    /// server chose to inline the full object.
    pub parents: Vec<ResolvedParent>,
}

#[derive(Debug, Clone)]
pub struct ResolvedParent {
    pub obj_id: ObjId,
    pub obj_str: Option<String>,
    pub obj_json: Option<Value>,
}

impl CyfsResponseMeta {
    async fn from_response(
        resolved_url: &ResolvedUrl,
        known_obj_id: Option<ObjId>,
        resp_raw: bool,
        headers: &HeaderMap,
        content_length: Option<u64>,
        path_verifier: &dyn PathObjectVerifier,
    ) -> NdnResult<Self> {
        let mut cyfs_headers = get_cyfs_resp_headers(headers)?;
        if cyfs_headers.chunk_size.is_none() {
            cyfs_headers.chunk_size = content_length;
        }

        // Verify path-obj JWT when we have a semantic URL. The semantic path
        // (when present) is bound into the verifier so claim/path mismatch is
        // rejected up-front. For O-Link URLs the path-obj is still verified
        // for signature + freshness but path-binding is skipped.
        let semantic_path = resolved_url.semantic_path();
        let path_object = match (&cyfs_headers.path_obj, semantic_path.as_deref()) {
            (Some(jwt), Some(path)) if !resp_raw => {
                let verified = path_verifier
                    .verify(jwt, resolved_url.host(), Some(path))
                    .await?;
                Some(verified)
            }
            (Some(jwt), None) if !resp_raw => {
                Some(path_verifier.verify(jwt, resolved_url.host(), None).await?)
            }
            _ => None,
        };

        // Materialize parents: for `json:` variants, re-hash canonical JSON and
        // ensure it matches the declared ObjId (cyfs-parents-N `oid:` form if
        // both exist, otherwise self-consistent via RFC 8785 hashing).
        let mut parents = Vec::with_capacity(cyfs_headers.parents.len());
        for parent in cyfs_headers.parents.iter() {
            parents.push(ResolvedParent::from_header(parent)?);
        }

        Ok(Self {
            requested_url: redact_url_query(&resolved_url.original_url),
            transport_url: redact_url_query(&resolved_url.transport_url),
            known_obj_id,
            url_obj_id: resolved_url.url_obj_id().cloned(),
            url_inner_path_steps: resolved_url.inner_path_steps().to_vec(),
            resp_raw,
            cyfs_headers,
            path_object,
            parents,
        })
    }

    /// The effective ObjectId of the response body, taking all signals into
    /// account.
    ///
    /// Priority — high to low:
    /// 1. Explicit `obj_id(...)` call from the caller.
    /// 2. Verified `cyfs-path-obj` JWT — its `target` claim *binds* the
    ///    semantic path to an ObjId. When present and the URL has no
    ///    inner_path, this overrides the unsigned `cyfs-obj-id` header. If
    ///    both are present and disagree, the call fails (a server cannot
    ///    quietly redirect a signed binding via an unsigned header).
    /// 3. `cyfs-obj-id` response header (unsigned).
    /// 4. URL ObjId (O-Link / R-Link).
    pub fn effective_obj_id(&self) -> NdnResult<Option<ObjId>> {
        if let Some(obj_id) = self.known_obj_id.clone() {
            return Ok(Some(obj_id));
        }
        // When a verified path-obj exists *and* no inner_path is involved, its
        // target is the canonical binding — outranks the unsigned header.
        if let Some(path) = self.path_object.as_ref() {
            if self.url_inner_path_steps.is_empty() && self.parents.is_empty() {
                if let Some(header_id) = self.cyfs_headers.obj_id.as_ref() {
                    if header_id != &path.target {
                        return Err(NdnError::PermissionDenied(format!(
                            "cyfs-obj-id header {} contradicts signed cyfs-path-obj target {}",
                            header_id, path.target
                        )));
                    }
                }
                return Ok(Some(path.target.clone()));
            }
        }
        if let Some(obj_id) = self.cyfs_headers.obj_id.clone() {
            return Ok(Some(obj_id));
        }
        Ok(self.url_obj_id.clone())
    }

    /// Verify the inner_path chain: for each `/@/` segment in the URL, ensure
    /// the parent object (from `cyfs-parents-N`) resolves the expected field
    /// and the result matches either the next parent's ObjId or the final
    /// `cyfs-obj-id`. Only applied when steps + parents are both present.
    pub fn verify_inner_path_chain(&self) -> NdnResult<Option<ObjId>> {
        if self.url_inner_path_steps.is_empty() || self.parents.is_empty() {
            return Ok(None);
        }
        if self.parents.len() < self.url_inner_path_steps.len() {
            return Err(NdnError::InvalidData(format!(
                "cyfs-parents-N count {} is less than inner_path steps {}",
                self.parents.len(),
                self.url_inner_path_steps.len()
            )));
        }

        // If we have a verified path-obj, it binds the first parent's ObjId.
        if let Some(path) = self.path_object.as_ref() {
            let first_parent = &self.parents[0];
            if first_parent.obj_id != path.target {
                return Err(NdnError::InvalidData(format!(
                    "cyfs-path-obj.target {} does not match cyfs-parents-0 {}",
                    path.target, first_parent.obj_id
                )));
            }
        }

        let mut last_resolved: Option<ObjId> = None;
        for (step_idx, step) in self.url_inner_path_steps.iter().enumerate() {
            let parent = &self.parents[step_idx];
            let parent_json = parent.obj_json.as_ref().ok_or_else(|| {
                NdnError::InvalidData(format!(
                    "cyfs-parents-{} missing json payload for inner_path verification",
                    step_idx
                ))
            })?;

            let resolved = resolve_inner_path_step(parent_json, step)?;
            let expected_next: ObjId = if step_idx + 1 < self.url_inner_path_steps.len() {
                self.parents[step_idx + 1].obj_id.clone()
            } else {
                match self.cyfs_headers.obj_id.as_ref() {
                    Some(id) => id.clone(),
                    None => ObjId::from_value(&resolved).map_err(|_| {
                        NdnError::InvalidData(format!(
                            "final inner_path step {} did not resolve to an ObjId and cyfs-obj-id is missing",
                            step
                        ))
                    })?,
                }
            };

            let resolved_obj_id = ObjId::from_value(&resolved).map_err(|_| {
                NdnError::InvalidData(format!(
                    "inner_path step {} result is not an ObjId (value: {})",
                    step, resolved
                ))
            })?;
            if resolved_obj_id != expected_next {
                return Err(NdnError::InvalidData(format!(
                    "inner_path step {} resolves to {} but expected {}",
                    step, resolved_obj_id, expected_next
                )));
            }
            last_resolved = Some(resolved_obj_id);
        }
        Ok(last_resolved)
    }

    /// Locate a parent by its ObjId (useful for looking up an embedded
    /// FileObject without re-fetching it).
    pub fn find_parent(&self, obj_id: &ObjId) -> Option<&ResolvedParent> {
        self.parents.iter().find(|p| &p.obj_id == obj_id)
    }
}

impl ResolvedParent {
    fn from_header(parent: &CyfsParent) -> NdnResult<Self> {
        match parent {
            CyfsParent::ObjId(id) => Ok(Self {
                obj_id: id.clone(),
                obj_str: None,
                obj_json: None,
            }),
            CyfsParent::Json(obj_str) => {
                let obj_json: Value = serde_json::from_str(obj_str).map_err(|e| {
                    NdnError::DecodeError(format!("parse cyfs-parents-N json failed: {}", e))
                })?;
                let obj_id = recompute_parent_obj_id(&obj_json)?;
                Ok(Self {
                    obj_id,
                    obj_str: Some(obj_str.clone()),
                    obj_json: Some(obj_json),
                })
            }
        }
    }
}

fn recompute_parent_obj_id(obj_json: &Value) -> NdnResult<ObjId> {
    // FileObject / DirObject / generic NamedObject paths reuse the RFC 8785
    // Hash. ChunkList needs length-prefix encoding. We sniff the object type
    // by looking at unique fields; fallback is to reject.
    if obj_json.is_array() {
        let chunk_list = ChunkList::from_json_value(obj_json.clone())?;
        let (id, _) = chunk_list.gen_obj_id();
        return Ok(id);
    }
    let obj_type = if obj_json.get("content").is_some() && obj_json.get("size").is_some() {
        OBJ_TYPE_FILE
    } else if obj_json.get("total_size").is_some() || obj_json.get("file_count").is_some() {
        OBJ_TYPE_DIR
    } else if obj_json.get("path").is_some() && obj_json.get("target").is_some() {
        OBJ_TYPE_PATH
    } else {
        return Err(NdnError::InvalidData(
            "unable to infer cyfs-parents-N object type from JSON payload".to_string(),
        ));
    };

    let (obj_id, _) = try_build_named_object_by_json(obj_type, obj_json)?;
    Ok(obj_id)
}

/// Resolve one `/@/` inner_path segment as a JSON path. Supports multi-field
/// steps delimited by `/`; returns the JSON value at the end of the step.
fn resolve_inner_path_step(obj_json: &Value, step: &str) -> NdnResult<Value> {
    let mut current = obj_json.clone();
    for field in step.split('/').filter(|s| !s.is_empty()) {
        current = if let Ok(idx) = field.parse::<usize>() {
            current
                .get(idx)
                .cloned()
                .ok_or_else(|| NdnError::NotFound(format!("inner_path index {} not found", idx)))?
        } else {
            current.get(field).cloned().ok_or_else(|| {
                NdnError::NotFound(format!("inner_path field '{}' not found", field))
            })?
        };
    }
    Ok(current)
}

// =====================================================================
// Response
// =====================================================================

pub struct CyfsNdnResponse {
    client: CyfsNdnClient,
    request: RequestContext,
    meta: CyfsResponseMeta,
    response: CyfsTransportResponse,
}

struct VerifiedObject {
    obj_id: ObjId,
    obj_json: Value,
    obj_str: String,
}

#[derive(Debug, Clone, Default)]
pub struct CyfsPullResult {
    pub obj_id: Option<ObjId>,
    pub total_size: u64,
    pub chunk_count: usize,
    pub stored_objects: Vec<ObjId>,
}

#[derive(Debug, Clone)]
struct KnownObjectToStore {
    obj_id: ObjId,
    obj_str: String,
}

#[derive(Debug, Clone)]
struct LocalChunkLink {
    chunk_id: ChunkId,
    range: Range<u64>,
}

enum PullDescriptor {
    Chunk {
        chunk_id: ChunkId,
        metadata_to_store: Vec<KnownObjectToStore>,
        file_action: Option<NdnAction>,
    },
    ChunkList {
        chunk_list: ChunkList,
        metadata_to_store: Vec<KnownObjectToStore>,
        result_obj_id: Option<ObjId>,
        file_action: Option<NdnAction>,
        file_size: u64,
    },
}

impl CyfsNdnResponse {
    pub fn status(&self) -> StatusCode {
        self.response.status
    }

    pub fn meta(&self) -> &CyfsResponseMeta {
        &self.meta
    }

    pub async fn object(self) -> NdnResult<(ObjId, Value)> {
        let verified = self.into_verified_object().await?;
        Ok((verified.obj_id, verified.obj_json))
    }

    pub async fn object_string(self) -> NdnResult<(ObjId, String)> {
        let verified = self.into_verified_object().await?;
        Ok((verified.obj_id, verified.obj_str))
    }

    pub async fn text(self) -> NdnResult<String> {
        let mut reader = self.reader();
        let mut raw = Vec::new();
        reader.read_to_end(&mut raw).await?;
        String::from_utf8(raw)
            .map_err(|e| NdnError::DecodeError(format!("response body is not utf-8: {}", e)))
    }

    pub async fn bytes(self) -> NdnResult<Vec<u8>> {
        let mut reader = self.reader();
        let mut raw = Vec::new();
        reader.read_to_end(&mut raw).await?;
        Ok(raw)
    }

    pub fn reader(self) -> ChunkReader {
        self.response.body
    }

    async fn into_verified_object(self) -> NdnResult<VerifiedObject> {
        // If the URL had an inner_path chain, verify it up-front. We don't
        // require it for raw responses.
        if !self.meta.resp_raw {
            self.meta.verify_inner_path_chain()?;
        }

        let effective_obj_id = self.meta.effective_obj_id()?;
        let transport_url = self.meta.transport_url.clone();
        let mut reader = self.reader();
        let mut raw = Vec::new();
        (&mut reader).take(MAX_OBJECT_BODY_BYTES + 1).read_to_end(&mut raw).await?;
        if raw.len() as u64 > MAX_OBJECT_BODY_BYTES {
            return Err(NdnError::InvalidData(format!(
                "object body is over {MAX_OBJECT_BODY_BYTES} bytes"
            )));
        }
        let obj_str = String::from_utf8(raw)
            .map_err(|e| NdnError::DecodeError(format!("response body is not utf-8: {}", e)))?;

        let effective_obj_id = effective_obj_id.ok_or_else(|| {
            NdnError::InvalidId(format!(
                "no obj id found in request url / headers for {}",
                transport_url
            ))
        })?;

        let obj_json = if effective_obj_id.obj_type == OBJ_TYPE_CHUNK_LIST {
            let chunk_list = ChunkList::from_json(obj_str.as_str())?;
            let (real_obj_id, _) = clone_chunk_list(&chunk_list)?.gen_obj_id();
            if real_obj_id != effective_obj_id {
                return Err(NdnError::InvalidId(format!(
                    "verify chunklist object failed, expect:{} actual:{}",
                    effective_obj_id.to_string(),
                    real_obj_id.to_string()
                )));
            }
            serde_json::from_str::<Value>(obj_str.as_str())
                .map_err(|e| NdnError::InvalidData(format!("parse chunklist json failed: {}", e)))?
        } else {
            verify_named_object_from_str(&effective_obj_id, obj_str.as_str())?
        };
        Ok(VerifiedObject {
            obj_id: effective_obj_id,
            obj_json,
            obj_str,
        })
    }

    async fn into_verified_chunk_bytes(self, chunk_id: ChunkId) -> NdnResult<Vec<u8>> {
        let mut reader = self.reader();
        let mut bytes = Vec::new();
        // A source that sends more than the id says is not read to its end.
        match chunk_id.get_length() {
            Some(length) => (&mut reader).take(length.saturating_add(1)).read_to_end(&mut bytes).await?,
            None => reader.read_to_end(&mut bytes).await?,
        };
        verify_chunk_bytes(&chunk_id, bytes.as_slice())?;
        Ok(bytes)
    }

    pub async fn pull_to_local_file(
        self,
        local_path: impl Into<PathBuf>,
    ) -> NdnResult<CyfsPullResult> {
        self.pull(StoreMode::LocalFile(local_path.into(), 0..0, false), None)
            .await
    }

    pub async fn pull_to_local_file_with_named_store(
        self,
        local_path: impl Into<PathBuf>,
        store_mgr: &NamedDataMgr,
    ) -> NdnResult<CyfsPullResult> {
        self.pull(
            StoreMode::LocalFile(local_path.into(), 0..0, true),
            Some(store_mgr.clone()),
        )
        .await
    }

    pub async fn pull_to_named_store(self, store_mgr: &NamedDataMgr) -> NdnResult<CyfsPullResult> {
        self.pull(StoreMode::StoreInNamedMgr, Some(store_mgr.clone()))
            .await
    }

    pub async fn pull(
        self,
        pull_mode: StoreMode,
        store_mgr: Option<NamedDataMgr>,
    ) -> NdnResult<CyfsPullResult> {
        let target_store_mgr =
            resolve_target_store_mgr(&pull_mode, store_mgr, self.client.default_store_mgr.clone())?;

        if let Some(descriptor) = self.describe_raw_pull().await? {
            return match descriptor {
                PullDescriptor::Chunk {
                    chunk_id,
                    metadata_to_store,
                    file_action,
                } => {
                    if let Some(limit) = self.request.max_bytes {
                        check_pull_limit(limit, std::iter::once(&chunk_id), None)?;
                    }
                    self.pull_raw_chunk(
                        chunk_id,
                        pull_mode,
                        target_store_mgr,
                        metadata_to_store,
                        file_action,
                    )
                    .await
                }
                PullDescriptor::ChunkList {
                    chunk_list,
                    metadata_to_store,
                    result_obj_id,
                    file_action,
                    file_size,
                } => {
                    if let Some(limit) = self.request.max_bytes {
                        check_pull_limit(limit, chunk_list.body.iter(), Some(file_size))?;
                    }
                    let mut result = self
                        .pull_raw_chunk_list(
                            chunk_list,
                            pull_mode,
                            target_store_mgr,
                            metadata_to_store,
                            file_action,
                            file_size,
                        )
                        .await?;
                    if result.obj_id.is_none() {
                        result.obj_id = result_obj_id;
                    }
                    Ok(result)
                }
            };
        }

        let effective_obj_id = self.meta.effective_obj_id()?.ok_or_else(|| {
            NdnError::InvalidId(format!(
                "cannot infer obj id for {}",
                self.meta.transport_url
            ))
        })?;

        if effective_obj_id.obj_type == OBJ_TYPE_FILE {
            let request = self.request.clone();
            let client = self.client.clone();
            let verified_obj = self.into_verified_object().await?;
            let file_obj: FileObject = serde_json::from_value(verified_obj.obj_json)
                .map_err(|e| NdnError::InvalidData(format!("parse file object failed: {}", e)))?;
            return client
                .pull_file_object(
                    &request.resolved_url,
                    KnownObjectToStore {
                        obj_id: verified_obj.obj_id,
                        obj_str: verified_obj.obj_str,
                    },
                    file_obj,
                    pull_mode,
                    target_store_mgr,
                    request.progress_callback,
                    request.max_bytes,
                )
                .await;
        }

        if effective_obj_id.obj_type == OBJ_TYPE_CHUNK_LIST {
            let request = self.request.clone();
            let client = self.client.clone();
            let verified_obj = self.into_verified_object().await?;
            let chunk_list = ChunkList::from_json_value(verified_obj.obj_json)?;
            if let Some(limit) = request.max_bytes {
                check_pull_limit(limit, chunk_list.body.iter(), None)?;
            }
            return client
                .pull_chunk_list_by_object(
                    &request.resolved_url,
                    pull_mode,
                    target_store_mgr,
                    request.progress_callback,
                    KnownObjectToStore {
                        obj_id: verified_obj.obj_id.clone(),
                        obj_str: verified_obj.obj_str.clone(),
                    },
                    chunk_list,
                    None,
                    0,
                    "",
                )
                .await;
        }

        Err(NdnError::Unsupported(format!(
            "pull is unsupported for object type {}",
            effective_obj_id.obj_type
        )))
    }

    /// Decide up-front whether the body is a raw Chunk/ChunkList stream based
    /// on CYFS response headers + URL signals. Returns `None` when the body is
    /// a NamedObject JSON that needs deserialization before we know what to do.
    async fn describe_raw_pull(&self) -> NdnResult<Option<PullDescriptor>> {
        // Verified inner_path chain gives us the canonical ObjectId of the
        // final value. Protocol allows servers to inline the FileObject /
        // ChunkList via `cyfs-parents-N`, in which case we can start pulling
        // raw chunks immediately without round-tripping for the metadata.
        if !self.meta.resp_raw {
            if let Some(desc) = self.describe_from_inner_path_chain()? {
                return Ok(Some(desc));
            }
        }

        let effective_obj_id = self.meta.effective_obj_id()?.ok_or_else(|| {
            NdnError::InvalidId(format!(
                "cannot infer obj id for {}",
                self.meta.transport_url
            ))
        })?;

        if effective_obj_id.is_chunk() {
            return Ok(Some(PullDescriptor::Chunk {
                chunk_id: ChunkId::from_obj_id(&effective_obj_id),
                metadata_to_store: Vec::new(),
                file_action: None,
            }));
        }

        Ok(None)
    }

    fn describe_from_inner_path_chain(&self) -> NdnResult<Option<PullDescriptor>> {
        if self.meta.parents.is_empty() {
            return Ok(None);
        }

        // A common shape: `.../readme/@/content` where the last parent is a
        // FileObject and cyfs-obj-id is its content chunk(list). Use that to
        // short-circuit into the raw-chunk fast path.
        let last_parent = self.meta.parents.last().unwrap();
        let last_json = match last_parent.obj_json.as_ref() {
            Some(j) => j,
            None => return Ok(None),
        };

        if last_parent.obj_id.is_file_object() {
            let file_obj: FileObject = serde_json::from_value(last_json.clone()).map_err(|e| {
                NdnError::InvalidData(format!(
                    "parse FileObject from cyfs-parents-N failed: {}",
                    e
                ))
            })?;
            let content_obj_id = ObjId::new(file_obj.content.as_str())?;
            let file_store = KnownObjectToStore {
                obj_id: last_parent.obj_id.clone(),
                obj_str: last_parent
                    .obj_str
                    .clone()
                    .unwrap_or_else(|| last_json.to_string()),
            };
            if content_obj_id.is_chunk() {
                return Ok(Some(PullDescriptor::Chunk {
                    chunk_id: ChunkId::from_obj_id(&content_obj_id),
                    metadata_to_store: vec![file_store],
                    file_action: Some(NdnAction::FileOK(last_parent.obj_id.clone(), file_obj.size)),
                }));
            }
            // Chunk-list inline body isn't a case the protocol explicitly
            // requires; defer to object-mode pull.
        }
        Ok(None)
    }

    async fn pull_raw_chunk(
        self,
        chunk_id: ChunkId,
        pull_mode: StoreMode,
        target_store_mgr: Option<NamedDataMgr>,
        metadata_to_store: Vec<KnownObjectToStore>,
        file_action: Option<NdnAction>,
    ) -> NdnResult<CyfsPullResult> {
        let effective_obj_id = self.meta.effective_obj_id()?;
        let header_chunk_size = self.meta.cyfs_headers.chunk_size;
        let is_range_request = self.request.range.is_some();
        let progress_callback = self.request.progress_callback.clone();
        let original_url = redact_url_query(&self.request.resolved_url.original_url);
        let mut reader = self.reader();

        // For a Range request, the server returns a sub-slice, so full
        // chunk-id verification is not feasible in a single shot; we trust
        // cyfs-chunk-size + the outer caller to re-verify across all ranges.
        let chunk_size = chunk_id
            .get_length()
            .unwrap_or_else(|| header_chunk_size.unwrap_or_default());

        let mut stored_objects = Vec::new();
        if let Some(store_mgr) = target_store_mgr.as_ref() {
            for item in metadata_to_store.iter() {
                store_mgr.put_object(&item.obj_id, &item.obj_str).await?;
                stored_objects.push(item.obj_id.clone());
            }
        }

        match &pull_mode {
            StoreMode::StoreInNamedMgr => {
                let store_mgr = target_store_mgr
                    .as_ref()
                    .ok_or_else(|| NdnError::NotFound("named store mgr is required".to_string()))?;
                if is_range_request {
                    return Err(NdnError::Unsupported(
                        "range pull into named store is not supported".to_string(),
                    ));
                }
                store_mgr
                    .put_chunk_by_reader(&chunk_id, chunk_size, reader)
                    .await?;

                call_progress_callback(
                    &progress_callback,
                    format!("chunk:{}", chunk_id.to_string()),
                    NdnAction::ChunkOK(chunk_id.clone(), chunk_size),
                )
                .await?;

                if let Some(file_action) = file_action {
                    call_progress_callback(&progress_callback, original_url.clone(), file_action)
                        .await?;
                }

                return Ok(CyfsPullResult {
                    obj_id: effective_obj_id,
                    total_size: chunk_size,
                    chunk_count: 1,
                    stored_objects,
                });
            }
            StoreMode::LocalFile(path, range, _) => {
                ensure_local_file_exists(path).await?;
                let mut writer = pull_mode.open_local_writer().await?;
                let total_size = if is_range_request {
                    // Range response: copy raw bytes only; skip chunk-id match.
                    let written = tokio::io::copy(&mut reader, &mut writer).await?;
                    written
                } else {
                    let hasher = Some(ChunkHasher::new_with_hash_method(
                        chunk_id.chunk_type.to_hash_method()?,
                    )?);
                    copy_chunk(chunk_id.clone(), &mut reader, &mut writer, hasher, None).await?
                };
                writer.flush().await?;

                if !is_range_request && pull_mode.need_store_to_named_mgr() {
                    let store_mgr = target_store_mgr.as_ref().ok_or_else(|| {
                        NdnError::NotFound("named store mgr is required".to_string())
                    })?;
                    let (qcid, metadata) = calculate_qcid_from_file_with_metadata(path).await?;
                    let local_info = ChunkLocalInfo::new(
                        path.to_string_lossy().to_string(),
                        qcid.to_string(),
                        &metadata,
                        Some(range.start..range.start + total_size),
                    );
                    store_mgr
                        .add_chunk_by_link_to_local_file(&chunk_id, total_size, &local_info)
                        .await?;
                }

                call_progress_callback(
                    &progress_callback,
                    format!("chunk:{}", chunk_id.to_string()),
                    NdnAction::ChunkOK(chunk_id.clone(), total_size),
                )
                .await?;

                if let Some(file_action) = file_action {
                    call_progress_callback(&progress_callback, original_url.clone(), file_action)
                        .await?;
                }

                return Ok(CyfsPullResult {
                    obj_id: effective_obj_id,
                    total_size,
                    chunk_count: 1,
                    stored_objects,
                });
            }
            StoreMode::NoStore => {
                let mut sink = tokio::io::sink();
                let total_size = if is_range_request {
                    tokio::io::copy(&mut reader, &mut sink).await?
                } else {
                    let hasher = Some(ChunkHasher::new_with_hash_method(
                        chunk_id.chunk_type.to_hash_method()?,
                    )?);
                    copy_chunk(chunk_id.clone(), &mut reader, &mut sink, hasher, None).await?
                };
                call_progress_callback(
                    &progress_callback,
                    format!("chunk:{}", chunk_id.to_string()),
                    NdnAction::ChunkOK(chunk_id, total_size),
                )
                .await?;
                Ok(CyfsPullResult {
                    obj_id: effective_obj_id,
                    total_size,
                    chunk_count: 1,
                    stored_objects,
                })
            }
        }
    }

    async fn pull_raw_chunk_list(
        self,
        chunk_list: ChunkList,
        pull_mode: StoreMode,
        target_store_mgr: Option<NamedDataMgr>,
        metadata_to_store: Vec<KnownObjectToStore>,
        file_action: Option<NdnAction>,
        file_size: u64,
    ) -> NdnResult<CyfsPullResult> {
        let effective_obj_id = self.meta.effective_obj_id()?;
        let progress_callback = self.request.progress_callback.clone();
        let original_url = self.request.resolved_url.original_url.clone();
        let mut reader = self.reader();
        let mut local_writer = open_local_writer_if_needed(&pull_mode).await?;
        let mut pending_links = Vec::new();
        let mut total_size = 0u64;
        let mut stored_objects = Vec::new();

        if let Some(store_mgr) = target_store_mgr.as_ref() {
            for item in metadata_to_store.iter() {
                store_mgr.put_object(&item.obj_id, &item.obj_str).await?;
                stored_objects.push(item.obj_id.clone());
            }
        }

        for chunk_id in chunk_list.body.iter() {
            let chunk_size = chunk_id.get_length().ok_or_else(|| {
                NdnError::InvalidData(format!(
                    "chunk {} does not include length",
                    chunk_id.to_string()
                ))
            })?;
            let mut chunk_bytes = vec![0u8; chunk_size as usize];
            reader.read_exact(chunk_bytes.as_mut_slice()).await?;
            verify_chunk_bytes(chunk_id, chunk_bytes.as_slice())?;

            if let Some(writer) = local_writer.as_mut() {
                writer.write_all(chunk_bytes.as_slice()).await?;
            }

            if matches!(pull_mode, StoreMode::StoreInNamedMgr) {
                let store_mgr = target_store_mgr
                    .as_ref()
                    .ok_or_else(|| NdnError::NotFound("named store mgr is required".to_string()))?;
                store_mgr
                    .put_chunk(chunk_id, chunk_bytes.as_slice())
                    .await?;
            } else if pull_mode.need_store_to_named_mgr() {
                pending_links.push(LocalChunkLink {
                    chunk_id: chunk_id.clone(),
                    range: total_size..total_size + chunk_size,
                });
            }

            total_size += chunk_size;
            call_progress_callback(
                &progress_callback,
                format!("chunk:{}", chunk_id.to_string()),
                NdnAction::ChunkOK(chunk_id.clone(), chunk_size),
            )
            .await?;
        }

        if let Some(writer) = local_writer.as_mut() {
            writer.flush().await?;
        }

        finalize_local_links(
            &pull_mode,
            target_store_mgr.as_ref(),
            &pending_links,
            local_file_path(&pull_mode),
        )
        .await?;

        if let Some(file_action) = file_action {
            call_progress_callback(&progress_callback, original_url, file_action).await?;
        }

        Ok(CyfsPullResult {
            obj_id: effective_obj_id,
            total_size: file_size.max(total_size),
            chunk_count: chunk_list.body.len(),
            stored_objects,
        })
    }
}

// =====================================================================
// Client-side pull helpers for FileObject / ChunkList metadata flows
// =====================================================================

impl CyfsNdnClient {
    async fn pull_file_object(
        &self,
        base: &ResolvedUrl,
        file_obj_store: KnownObjectToStore,
        file_obj: FileObject,
        pull_mode: StoreMode,
        target_store_mgr: Option<NamedDataMgr>,
        progress_callback: Option<Arc<Mutex<NdnProgressCallback>>>,
        max_bytes: Option<u64>,
    ) -> NdnResult<CyfsPullResult> {
        if let Some(limit) = max_bytes.filter(|limit| file_obj.size > *limit) {
            return Err(NdnError::TooLarge(format!("the file declares {} bytes, over {limit}", file_obj.size)));
        }
        if file_obj.content.is_empty() && file_obj.size == 0 {
            if let Some(store_mgr) = target_store_mgr.as_ref() {
                store_mgr.put_object(&file_obj_store.obj_id, &file_obj_store.obj_str).await?;
            }
            return Ok(CyfsPullResult {
                obj_id: Some(file_obj_store.obj_id.clone()),
                total_size: 0,
                chunk_count: 0,
                stored_objects: vec![file_obj_store.obj_id],
            });
        }
        let content_obj_id = ObjId::new(file_obj.content.as_str())?;

        if content_obj_id.is_chunk() {
            let chunk_id = ChunkId::from_obj_id(&content_obj_id);
            if let Some(limit) = max_bytes {
                check_pull_limit(limit, std::iter::once(&chunk_id), Some(file_obj.size))?;
            }
            let url = self.part_url(base, &chunk_id.to_obj_id(), "content", false)?;
            return self
                .related_request(base, url)
                .obj_id(chunk_id.to_obj_id())
                .progress_callback_opt(progress_callback)
                .send()
                .await?
                .pull_raw_chunk(
                    chunk_id,
                    pull_mode,
                    target_store_mgr,
                    vec![file_obj_store.clone()],
                    Some(NdnAction::FileOK(
                        file_obj_store.obj_id.clone(),
                        file_obj.size,
                    )),
                )
                .await;
        }

        if content_obj_id.obj_type != OBJ_TYPE_CHUNK_LIST {
            return Err(NdnError::Unsupported(format!(
                "unsupported file content obj type: {}",
                content_obj_id.obj_type
            )));
        }

        let chunk_list_obj = self
            .fetch_verified_object_by_id(base, &content_obj_id, "content")
            .await?;
        let chunk_list = ChunkList::from_json_value(chunk_list_obj.obj_json)?;
        if let Some(limit) = max_bytes {
            check_pull_limit(limit, chunk_list.body.iter(), Some(file_obj.size))?;
        }
        let chunklist_store = KnownObjectToStore {
            obj_id: chunk_list_obj.obj_id.clone(),
            obj_str: chunk_list_obj.obj_str.clone(),
        };

        let mut result = self
            .pull_chunk_list_by_object(
                base,
                pull_mode,
                target_store_mgr.clone(),
                progress_callback.clone(),
                chunklist_store.clone(),
                chunk_list,
                Some(file_obj_store.clone()),
                file_obj.size,
                "content/@/",
            )
            .await?;

        if let Some(store_mgr) = target_store_mgr.as_ref() {
            store_mgr
                .put_object(&file_obj_store.obj_id, &file_obj_store.obj_str)
                .await?;
            if !result.stored_objects.contains(&file_obj_store.obj_id) {
                result.stored_objects.push(file_obj_store.obj_id.clone());
            }
        }

        call_progress_callback(
            &progress_callback,
            redact_url_query(&base.original_url),
            NdnAction::FileOK(file_obj_store.obj_id.clone(), file_obj.size),
        )
        .await?;

        result.obj_id = Some(file_obj_store.obj_id);
        result.total_size = file_obj.size;
        Ok(result)
    }

    async fn pull_chunk_list_by_object(
        &self,
        base: &ResolvedUrl,
        pull_mode: StoreMode,
        target_store_mgr: Option<NamedDataMgr>,
        progress_callback: Option<Arc<Mutex<NdnProgressCallback>>>,
        chunklist_store: KnownObjectToStore,
        chunk_list: ChunkList,
        file_obj: Option<KnownObjectToStore>,
        file_size: u64,
        chunk_walk_prefix: &str,
    ) -> NdnResult<CyfsPullResult> {
        let mut local_writer = open_local_writer_if_needed(&pull_mode).await?;
        let mut pending_links = Vec::new();
        let mut total_size = 0u64;

        if let Some(store_mgr) = target_store_mgr.as_ref() {
            store_mgr
                .put_object(&chunklist_store.obj_id, &chunklist_store.obj_str)
                .await?;
        }

        for (index, chunk_id) in chunk_list.body.iter().enumerate() {
            let chunk_size = chunk_id.get_length().ok_or_else(|| {
                NdnError::InvalidData(format!(
                    "chunk {} does not include length",
                    chunk_id.to_string()
                ))
            })?;
            let walk = format!("{chunk_walk_prefix}{index}");
            let chunk_url = self.part_url(base, &chunk_id.to_obj_id(), &walk, false)?;
            let chunk_resp = self
                .related_request(base, chunk_url)
                .obj_id(chunk_id.to_obj_id())
                .progress_callback_opt(progress_callback.clone())
                .send()
                .await?;
            let chunk_bytes = chunk_resp
                .into_verified_chunk_bytes(chunk_id.clone())
                .await?;

            if let Some(writer) = local_writer.as_mut() {
                writer.write_all(chunk_bytes.as_slice()).await?;
            }

            if matches!(pull_mode, StoreMode::StoreInNamedMgr) {
                let store_mgr = target_store_mgr
                    .as_ref()
                    .ok_or_else(|| NdnError::NotFound("named store mgr is required".to_string()))?;
                store_mgr
                    .put_chunk(chunk_id, chunk_bytes.as_slice())
                    .await?;
            } else if pull_mode.need_store_to_named_mgr() {
                pending_links.push(LocalChunkLink {
                    chunk_id: chunk_id.clone(),
                    range: total_size..total_size + chunk_size,
                });
            }

            total_size += chunk_size;
            call_progress_callback(
                &progress_callback,
                format!("chunk:{}", chunk_id.to_string()),
                NdnAction::ChunkOK(chunk_id.clone(), chunk_size),
            )
            .await?;
        }

        if let Some(writer) = local_writer.as_mut() {
            writer.flush().await?;
        }

        finalize_local_links(
            &pull_mode,
            target_store_mgr.as_ref(),
            &pending_links,
            local_file_path(&pull_mode),
        )
        .await?;

        let mut result = CyfsPullResult {
            obj_id: Some(
                file_obj
                    .as_ref()
                    .map(|v| v.obj_id.clone())
                    .unwrap_or_else(|| chunklist_store.obj_id.clone()),
            ),
            total_size,
            chunk_count: chunk_list.body.len(),
            stored_objects: Vec::new(),
        };

        if target_store_mgr.is_some() {
            result.stored_objects.push(chunklist_store.obj_id);
            if let Some(file_obj) = file_obj {
                result.stored_objects.push(file_obj.obj_id);
            }
        }

        if file_size > 0 {
            result.total_size = file_size;
        }

        Ok(result)
    }
}

// =====================================================================
// Utilities
// =====================================================================

/// A source decides how long a body is: a named object, a ChunkList of a very large file
/// included, is far below this.
const MAX_OBJECT_BODY_BYTES: u64 = 64 * 1024 * 1024;

/// Whether content made of `chunks` may be pulled under `limit`: their own
/// lengths decide, and `declared` (a FileObject's `size`) must agree with them.
fn check_pull_limit<'a>(limit: u64, chunks: impl Iterator<Item = &'a ChunkId>, declared: Option<u64>) -> NdnResult<()> {
    let mut total = 0u64;
    for chunk in chunks {
        let length = chunk
            .get_length()
            .ok_or_else(|| NdnError::VerifyError(format!("chunk {} does not include length", chunk.to_string())))?;
        total = total
            .checked_add(length)
            .ok_or_else(|| NdnError::TooLarge(format!("the content is over {limit} bytes")))?;
    }
    if total > limit {
        return Err(NdnError::TooLarge(format!("the content is {total} bytes, over {limit}")));
    }
    if declared.is_some_and(|declared| declared != total) {
        return Err(NdnError::VerifyError(format!("declared size {} does not match the {total} bytes of its chunks", declared.unwrap_or_default())));
    }
    Ok(())
}

fn resolve_target_store_mgr(
    pull_mode: &StoreMode,
    explicit_store_mgr: Option<NamedDataMgr>,
    default_store_mgr: Option<NamedDataMgr>,
) -> NdnResult<Option<NamedDataMgr>> {
    if matches!(pull_mode, StoreMode::StoreInNamedMgr) || pull_mode.need_store_to_named_mgr() {
        return explicit_store_mgr
            .or(default_store_mgr)
            .map(Some)
            .ok_or_else(|| {
                NdnError::NotFound(
                    "named store mgr is required for current pull target".to_string(),
                )
            });
    }
    Ok(explicit_store_mgr.or(default_store_mgr))
}

fn local_file_path(pull_mode: &StoreMode) -> Option<&PathBuf> {
    match pull_mode {
        StoreMode::LocalFile(path, _, _) => Some(path),
        _ => None,
    }
}

async fn ensure_local_file_exists(path: &Path) -> NdnResult<()> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if !path.exists() {
        tokio::fs::File::create(path).await?;
    }
    Ok(())
}

async fn open_local_writer_if_needed(
    pull_mode: &StoreMode,
) -> NdnResult<Option<ndn_lib::ChunkWriter>> {
    if let StoreMode::LocalFile(path, _, _) = pull_mode {
        ensure_local_file_exists(path).await?;
        return Ok(Some(pull_mode.open_local_writer().await?));
    }
    Ok(None)
}

async fn finalize_local_links(
    pull_mode: &StoreMode,
    store_mgr: Option<&NamedDataMgr>,
    links: &[LocalChunkLink],
    local_path: Option<&PathBuf>,
) -> NdnResult<()> {
    if !pull_mode.need_store_to_named_mgr() || links.is_empty() {
        return Ok(());
    }

    let store_mgr = store_mgr.ok_or_else(|| {
        NdnError::NotFound("named store mgr is required for local-link pull".to_string())
    })?;
    let local_path = local_path.ok_or_else(|| {
        NdnError::InvalidParam("local file path is required for local-link pull".to_string())
    })?;

    let (qcid, metadata) = calculate_qcid_from_file_with_metadata(local_path).await?;
    let start_offset = match pull_mode {
        StoreMode::LocalFile(_, range, _) => range.start,
        _ => 0,
    };

    for link in links.iter() {
        let local_info = ChunkLocalInfo::new(
            local_path.to_string_lossy().to_string(),
            qcid.to_string(),
            &metadata,
            Some(start_offset + link.range.start..start_offset + link.range.end),
        );
        store_mgr
            .add_chunk_by_link_to_local_file(
                &link.chunk_id,
                link.range.end - link.range.start,
                &local_info,
            )
            .await?;
    }

    Ok(())
}

async fn call_progress_callback(
    progress_callback: &Option<Arc<Mutex<NdnProgressCallback>>>,
    inner_path: String,
    action: NdnAction,
) -> NdnResult<()> {
    if let Some(callback) = progress_callback {
        let mut callback = callback.lock().await;
        let result = callback(inner_path, action).await?;
        if !matches!(
            result,
            ProgressCallbackResult::Continue | ProgressCallbackResult::Skip
        ) {
            return Err(NdnError::InvalidState("break by user".to_string()));
        }
    }
    Ok(())
}

fn clone_chunk_list(chunk_list: &ChunkList) -> NdnResult<ChunkList> {
    ChunkList::from_chunk_list(chunk_list.body.clone())
}

pub(crate) fn verify_chunk_bytes(chunk_id: &ChunkId, chunk_bytes: &[u8]) -> NdnResult<()> {
    let hasher = ChunkHasher::new_with_hash_method(chunk_id.chunk_type.to_hash_method()?)?;
    let calc_chunk_id = if chunk_id.chunk_type.is_mix() {
        hasher.calc_mix_chunk_id_from_bytes(chunk_bytes)?
    } else {
        hasher.calc_chunk_id_from_bytes(chunk_bytes)
    };
    if calc_chunk_id != *chunk_id {
        return Err(NdnError::VerifyError(format!(
            "chunk verify failed, expect:{} actual:{}",
            chunk_id.to_string(),
            calc_chunk_id.to_string()
        )));
    }
    Ok(())
}

// Kept for source compatibility; the transport uses HeaderMap natively.
#[allow(dead_code)]
fn header_name(name: &str) -> NdnResult<HeaderName> {
    HeaderName::try_from(name)
        .map_err(|e| NdnError::Internal(format!("invalid header name {}: {}", name, e)))
}

#[allow(dead_code)]
fn header_value(value: &str) -> NdnResult<HeaderValue> {
    HeaderValue::from_str(value)
        .map_err(|e| NdnError::Internal(format!("invalid header value: {}", e)))
}
