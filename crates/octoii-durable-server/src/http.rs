//! Real HTTP/1.1, Resumable SSE (`Last-Event-ID`), Manifest, and MCP transport over `hyper`.

use crate::mcp::{McpServerInfo, handle_mcp_request};
use crate::{RawEventReceiver, Router};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use octoii_durable_contract::{AuthContext, ContractError, Cursor};
use serde_json::{Map, Value};
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::net::TcpListener;

/// Pluggable HTTP authentication extractor populating [`AuthContext`] from request headers.
pub trait AuthExtractor: Send + Sync + 'static {
    fn extract(&self, headers: &HeaderMap) -> AuthContext;
}

/// Default [`AuthExtractor`] returning [`AuthContext::anonymous`].
#[derive(Debug, Default, Clone, Copy)]
pub struct AnonymousAuthExtractor;

impl AuthExtractor for AnonymousAuthExtractor {
    fn extract(&self, _headers: &HeaderMap) -> AuthContext {
        AuthContext::anonymous()
    }
}

/// Configuration for the HTTP / SSE / MCP server.
#[derive(Clone)]
pub struct ServerConfig {
    pub manifest_path: String,
    pub mcp_path: String,
    pub server_info: McpServerInfo,
    pub auth: Arc<dyn AuthExtractor>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            manifest_path: "/.well-known/octoii-manifest.json".to_owned(),
            mcp_path: "/mcp".to_owned(),
            server_info: McpServerInfo::default(),
            auth: Arc::new(AnonymousAuthExtractor),
        }
    }
}

/// Streaming or buffered HTTP response body.
pub enum ServerBody {
    Full(Full<Bytes>),
    Sse(SseBody),
}

impl Body for ServerBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            Self::Full(full) => Pin::new(full).poll_frame(cx),
            Self::Sse(sse) => Pin::new(sse).poll_frame(cx),
        }
    }
}

/// Resumable Server-Sent Events body emitting `id: <cursor>\ndata: <json>\n\n` frames.
pub struct SseBody {
    rx: RawEventReceiver,
}

impl Body for SseBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(frame)) => {
                let data = serde_json::to_string(&frame.event).unwrap_or_else(|_| "null".to_owned());
                let chunk = format!("id: {}\ndata: {data}\n\n", frame.cursor.0);
                Poll::Ready(Some(Ok(Frame::data(Bytes::from(chunk)))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Serve a [`Router`] over HTTP/1.1 on the given [`TcpListener`].
pub async fn serve<S: Send + Sync + 'static>(
    listener: TcpListener,
    router: Arc<Router<S>>,
    state: Arc<S>,
    config: ServerConfig,
) -> std::io::Result<()> {
    let config = Arc::new(config);
    loop {
        let (stream, _) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let router = Arc::clone(&router);
        let state = Arc::clone(&state);
        let config = Arc::clone(&config);

        tokio::spawn(async move {
            let service = service_fn(move |req: Request<Incoming>| {
                let router = Arc::clone(&router);
                let state = Arc::clone(&state);
                let config = Arc::clone(&config);
                async move {
                    Ok::<_, Infallible>(handle_http_request(router, state, config, req).await)
                }
            });
            let _ = http1::Builder::new().serve_connection(io, service).await;
        });
    }
}

/// Handle one incoming `hyper` HTTP request against a [`Router`].
pub async fn handle_http_request<S: Send + Sync + 'static>(
    router: Arc<Router<S>>,
    state: Arc<S>,
    config: Arc<ServerConfig>,
    req: Request<Incoming>,
) -> Response<ServerBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let query = req.uri().query().map(ToOwned::to_owned);
    let headers = req.headers().clone();
    let auth = config.auth.extract(&headers);

    if method == Method::GET && path == config.manifest_path {
        return json_response(StatusCode::OK, serde_json::to_value(router.manifest()).unwrap_or(Value::Null));
    }

    if method == Method::POST && path == config.mcp_path {
        let body_bytes = match req.into_body().collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(err) => {
                return error_response(ContractError::bad_request(format!(
                    "failed to read request body: {err}"
                )));
            }
        };
        let payload: Value = match serde_json::from_slice(&body_bytes) {
            Ok(v) => v,
            Err(err) => {
                return error_response(ContractError::bad_request(format!(
                    "invalid JSON-RPC body: {err}"
                )));
            }
        };
        let reply = handle_mcp_request(&router, state, payload, &auth, &config.server_info).await;
        return json_response(StatusCode::OK, reply);
    }

    if method == Method::GET && router.has_stream(&path) {
        let since = parse_resume_cursor(&headers, query.as_deref());
        let params = parse_query_params(query.as_deref(), true);
        return match router
            .dispatch_raw_stream(state, &path, params, since, &auth)
            .await
        {
            Ok(rx) => sse_response(rx),
            Err(err) => error_response(err),
        };
    }

    if method == Method::GET && router.has_query(&path) {
        let input = parse_query_params(query.as_deref(), false);
        return match router.dispatch_raw_query(state, &path, input, &auth).await {
            Ok(val) => json_response(StatusCode::OK, val),
            Err(err) => error_response(err),
        };
    }

    if method == Method::POST && router.has_action(&path) {
        let body_bytes = match req.into_body().collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(err) => {
                return error_response(ContractError::bad_request(format!(
                    "failed to read request body: {err}"
                )));
            }
        };
        let input: Value = if body_bytes.is_empty() {
            Value::Object(Map::new())
        } else {
            match serde_json::from_slice(&body_bytes) {
                Ok(v) => v,
                Err(err) => {
                    return error_response(ContractError::bad_request(format!(
                        "invalid JSON body: {err}"
                    )));
                }
            }
        };
        return match router.dispatch_raw_action(state, &path, input, &auth).await {
            Ok(val) => json_response(StatusCode::OK, val),
            Err(err) => error_response(err),
        };
    }

    if method == Method::GET {
        return match router.dispatch_page_with_auth(state, &path, auth).await {
            Ok(doc) => html_response(doc.status, &doc.cache_control, doc.html),
            Err(err) => error_response(err),
        };
    }

    error_response(ContractError::not_found(format!(
        "no route matches {method} `{path}`"
    )))
}

fn parse_resume_cursor(headers: &HeaderMap, query: Option<&str>) -> Cursor {
    if let Some(raw) = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
    {
        return Cursor(raw);
    }
    if let Some(q) = query {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && k == "since"
                && let Ok(n) = v.parse::<u64>()
            {
                return Cursor(n);
            }
        }
    }
    Cursor::ZERO
}

fn parse_query_params(query: Option<&str>, skip_since: bool) -> Value {
    let Some(q) = query else {
        return Value::Object(Map::new());
    };
    let mut map = Map::new();
    for pair in q.split('&').filter(|s| !s.is_empty()) {
        let (raw_k, raw_v) = pair.split_once('=').unwrap_or((pair, ""));
        let key = percent_decode(raw_k);
        if skip_since && key == "since" {
            continue;
        }
        let val = percent_decode(raw_v);
        if matches!(key.as_str(), "input" | "params")
            && let Ok(parsed) = serde_json::from_str::<Value>(&val)
        {
            return parsed;
        }
        map.insert(key, Value::String(val));
    }
    Value::Object(map)
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
                    && let Ok(byte) = u8::from_str_radix(hex, 16)
                {
                    out.push(byte);
                    i += 3;
                    continue;
                }
                out.push(b'%');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn html_response(status: u16, cache_control: &str, html: String) -> Response<ServerBody> {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    let mut resp = Response::new(ServerBody::Full(Full::new(Bytes::from(html))));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    if let Ok(val) = HeaderValue::from_str(cache_control) {
        resp.headers_mut().insert(header::CACHE_CONTROL, val);
    }
    resp
}

fn json_response(status: StatusCode, value: Value) -> Response<ServerBody> {
    let body = serde_json::to_vec(&value).unwrap_or_else(|_| b"null".to_vec());
    let mut resp = Response::new(ServerBody::Full(Full::new(Bytes::from(body))));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    resp
}

fn sse_response(rx: RawEventReceiver) -> Response<ServerBody> {
    let mut resp = Response::new(ServerBody::Sse(SseBody { rx }));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    resp
}

fn error_response(err: ContractError) -> Response<ServerBody> {
    let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let val = serde_json::to_value(&err).unwrap_or(Value::Null);
    json_response(status, val)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Head, Layout, LayoutOutput, Page, PageOutput, RequestCtx, event_channel};
    use octoii_durable_contract::{
        Action, CachePolicy, EffectLevel, EventStream, IslandSpec, ObjectId, render_island_slot,
    };
    use octoii_durable_object::{
        DurableObject, MemoryStore, ObjectError, ObjectNamespace, ObjectState, ObjectTx,
    };
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    #[derive(Debug, Serialize, Deserialize)]
    enum RoomCmd {
        Post(String),
        Snapshot,
    }

    struct RoomObject {
        messages: Vec<String>,
    }

    impl DurableObject for RoomObject {
        const NAMESPACE: &'static str = "room";
        type Command = RoomCmd;
        type Reply = Vec<String>;
        type Event = String;

        fn on_start(_id: ObjectId, state: &ObjectState) -> Result<Self, ObjectError> {
            Ok(Self {
                messages: state.get("messages")?.unwrap_or_default(),
            })
        }

        fn on_command(
            &mut self,
            cmd: Self::Command,
            tx: &mut ObjectTx<'_, Self::Event>,
        ) -> Result<Self::Reply, ObjectError> {
            match cmd {
                RoomCmd::Post(msg) => {
                    self.messages.push(msg.clone());
                    tx.put("messages", &self.messages)?;
                    tx.emit(msg)?;
                    Ok(self.messages.clone())
                }
                RoomCmd::Snapshot => Ok(self.messages.clone()),
            }
        }
    }

    struct AppState {
        rooms: ObjectNamespace<RoomObject>,
    }

    #[derive(Serialize, Deserialize)]
    struct PostReq {
        room_id: String,
        body: String,
    }

    struct PostMsg;
    impl Action for PostMsg {
        const PATH: &'static str = "/api/rooms/post";
        const DESCRIPTION: &'static str = "Post a message into a room";
        const EFFECT_LEVEL: EffectLevel = EffectLevel::Mutating;
        type Input = PostReq;
        type Output = Vec<String>;
    }

    struct PurgeRoom;
    impl Action for PurgeRoom {
        const PATH: &'static str = "/api/rooms/purge";
        const DESCRIPTION: &'static str = "Purge a room";
        const EFFECT_LEVEL: EffectLevel = EffectLevel::RequiresApproval;
        type Input = Value;
        type Output = bool;
    }

    #[derive(Serialize, Deserialize)]
    struct RoomStreamParams {
        room_id: String,
    }

    struct RoomEvents;
    impl EventStream for RoomEvents {
        const PATH: &'static str = "/events/rooms";
        const DESCRIPTION: &'static str = "Live resumable room events";
        type Params = RoomStreamParams;
        type Event = String;
    }

    #[derive(Serialize, Deserialize)]
    struct RoomProps {
        room_id: String,
    }

    struct RoomPanel;
    impl IslandSpec for RoomPanel {
        const NAME: &'static str = "room-panel";
        type Props = RoomProps;
    }

    struct RootLayout;
    impl Layout<AppState> for RootLayout {
        type Data = ();

        async fn load(&self, _ctx: &RequestCtx<AppState>) -> Result<(), ContractError> {
            Ok(())
        }

        fn render(&self, _: (), children_html: String) -> LayoutOutput {
            LayoutOutput::new(format!("<main>{children_html}</main>"))
        }
    }

    struct RoomPage;
    impl Page<AppState> for RoomPage {
        type Data = String;

        async fn load(&self, ctx: &RequestCtx<AppState>) -> Result<String, ContractError> {
            Ok(ctx.params.require("id")?.to_owned())
        }

        fn render(&self, id: String) -> PageOutput {
            let slot = render_island_slot::<RoomPanel>(&RoomProps { room_id: id.clone() }, "")
                .unwrap();
            PageOutput::ok(format!("<h1>{id}</h1>{slot}"))
                .head(Head::with_title(format!("Room {id}")))
                .cache(CachePolicy::NoStore)
        }
    }

    async fn send_http(addr: std::net::SocketAddr, raw: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[tokio::test]
    async fn real_http_mcp_and_resumable_sse_end_to_end() {
        let store = Arc::new(MemoryStore::new());
        let state = Arc::new(AppState {
            rooms: ObjectNamespace::new(store),
        });

        let router = Arc::new(
            Router::new()
                .layout(RootLayout)
                .island::<RoomPanel>()
                .object_namespace(RoomObject::NAMESPACE, "Collaborative rooms")
                .scope("/rooms", |s| s.page("/{id}", RoomPage))
                .action::<PostMsg, _, _>(|state, req| async move {
                    let stub = state
                        .rooms
                        .get(&req.room_id)
                        .await
                        .map_err(|e| ContractError::internal(e.to_string()))?;
                    stub.call(RoomCmd::Post(req.body))
                        .await
                        .map_err(|e| ContractError::internal(e.to_string()))
                })
                .action::<PurgeRoom, _, _>(|_state, _| async move { Ok(true) })
                .stream::<RoomEvents, _, _>(|state, params, since| async move {
                    let stub = state
                        .rooms
                        .get(&params.room_id)
                        .await
                        .map_err(|e| ContractError::internal(e.to_string()))?;
                    let mut sub = stub
                        .subscribe(since)
                        .await
                        .map_err(|e| ContractError::internal(e.to_string()))?;
                    let (tx, rx) = event_channel(16);
                    tokio::spawn(async move {
                        while let Some(frame) = sub.next().await {
                            if tx.send(frame).await.is_err() {
                                break;
                            }
                        }
                    });
                    Ok(rx)
                }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(serve(
            listener,
            Arc::clone(&router),
            Arc::clone(&state),
            ServerConfig::default(),
        ));

        // 1. Human SSR page over real HTTP.
        let page_resp = send_http(
            addr,
            "GET /rooms/alpha HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(page_resp.starts_with("HTTP/1.1 200 OK"));
        assert!(page_resp.contains("cache-control: no-store"));
        assert!(page_resp.contains("<title>Room alpha</title>"));
        assert!(page_resp.contains("data-octoii-island=\"room-panel\""));

        // 2. Machine manifest discovery.
        let manifest_resp = send_http(
            addr,
            "GET /.well-known/octoii-manifest.json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(manifest_resp.starts_with("HTTP/1.1 200 OK"));
        assert!(manifest_resp.contains("\"room-panel\""));
        assert!(manifest_resp.contains("\"/api/rooms/post\""));

        // 3. MCP tools/list & tools/call posting two messages into the Durable Object.
        for (req_id, msg) in [(1, "first"), (2, "second")] {
            let body = serde_json::to_string(&json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "tools/call",
                "params": {
                    "name": "api_rooms_post",
                    "arguments": { "room_id": "alpha", "body": msg }
                }
            }))
            .unwrap();
            let raw = format!(
                "POST /mcp HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let resp = send_http(addr, &raw).await;
            assert!(resp.starts_with("HTTP/1.1 200 OK"));
            assert!(resp.contains("\"isError\":false"));
            assert!(resp.contains(msg));
        }

        // 4. MCP enforces RequiresApproval for agent callers on PurgeRoom.
        let purge_body = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "api_rooms_purge", "arguments": {} }
        }))
        .unwrap();
        let purge_raw = format!(
            "POST /mcp HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            purge_body.len(),
            purge_body
        );
        let purge_resp = send_http(addr, &purge_raw).await;
        assert!(purge_resp.contains("\"isError\":true"));
        assert!(purge_resp.contains("APPROVAL_REQUIRED"));

        // 5. Resumable SSE with Last-Event-ID: 1 skips cursor 1 and streams cursor 2.
        let mut sse_stream = TcpStream::connect(addr).await.unwrap();
        sse_stream
            .write_all(
                b"GET /events/rooms?room_id=alpha HTTP/1.1\r\nHost: localhost\r\nLast-Event-ID: 1\r\n\r\n",
            )
            .await
            .unwrap();
        let mut collected = String::new();
        let mut chunk = [0u8; 1024];
        for _ in 0..8 {
            let n = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                sse_stream.read(&mut chunk),
            )
            .await
            .unwrap()
            .unwrap();
            collected.push_str(&String::from_utf8_lossy(&chunk[..n]));
            if collected.contains("id: 2\ndata: \"second\"") {
                break;
            }
        }
        assert!(collected.contains("content-type: text/event-stream"));
        assert!(!collected.contains("id: 1\n"));
        assert!(collected.contains("id: 2\ndata: \"second\"\n\n"));

        server_task.abort();
    }
}
