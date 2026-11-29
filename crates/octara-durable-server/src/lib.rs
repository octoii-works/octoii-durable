//! Explicit nested routing, parallel layout/page loading, document assembly, and in-process testing.

use octara_durable_contract::{
    Action, CachePolicy, CapabilityManifest, ContractError, EndpointDescriptor, EndpointKind,
    IslandSpec, Query, escape_html_attr, unescape_html_attr,
};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Boxed future helper for type-erased route handlers.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Extracted path parameters (e.g. `id` from `/projects/{id}`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PathParams {
    values: HashMap<String, String>,
}

impl PathParams {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }

    pub fn require(&self, key: &str) -> Result<&str, ContractError> {
        self.get(key)
            .ok_or_else(|| ContractError::bad_request(format!("missing path parameter `{key}`")))
    }
}

/// Request context passed to page/layout loaders and typed handlers.
pub struct RequestCtx<S> {
    pub state: Arc<S>,
    pub path: String,
    pub params: PathParams,
}

/// Document `<head>` metadata merged deterministically from outer layout to inner page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Head {
    pub title: Option<String>,
    pub description: Option<String>,
    pub extra_html: Vec<String>,
}

impl Head {
    pub fn with_title(title: impl Into<String>) -> Self {
        Self {
            title: Some(title.into()),
            ..Self::default()
        }
    }

    pub fn merge_child(&mut self, child: Head) {
        if child.title.is_some() {
            self.title = child.title;
        }
        if child.description.is_some() {
            self.description = child.description;
        }
        self.extra_html.extend(child.extra_html);
    }

    fn render_html(&self) -> String {
        let mut out = String::new();
        if let Some(title) = &self.title {
            out.push_str("<title>");
            out.push_str(&escape_html_attr(title));
            out.push_str("</title>");
        }
        if let Some(desc) = &self.description {
            out.push_str("<meta name=\"description\" content=\"");
            out.push_str(&escape_html_attr(desc));
            out.push_str("\">");
        }
        for snippet in &self.extra_html {
            out.push_str(snippet);
        }
        out
    }
}

/// Output produced by a [`Page`] render.
#[derive(Debug, Clone)]
pub struct PageOutput {
    pub status: u16,
    pub head: Head,
    pub body_html: String,
    pub cache: CachePolicy,
}

impl PageOutput {
    pub fn ok(body_html: impl Into<String>) -> Self {
        Self {
            status: 200,
            head: Head::default(),
            body_html: body_html.into(),
            cache: CachePolicy::NoStore,
        }
    }

    pub fn head(mut self, head: Head) -> Self {
        self.head = head;
        self
    }

    pub fn cache(mut self, cache: CachePolicy) -> Self {
        self.cache = cache;
        self
    }
}

/// Output produced by a [`Layout`] render wrapping inner child HTML.
#[derive(Debug, Clone)]
pub struct LayoutOutput {
    pub head: Head,
    pub html: String,
}

impl LayoutOutput {
    pub fn new(html: impl Into<String>) -> Self {
        Self {
            head: Head::default(),
            html: html.into(),
        }
    }

    pub fn head(mut self, head: Head) -> Self {
        self.head = head;
        self
    }
}

/// Explicit nested layout trait.
///
/// Multiple layouts along a matched route load in parallel with the target [`Page`],
/// avoiding request waterfalls while remaining 100% explicit.
pub trait Layout<S: Send + Sync + 'static>: Send + Sync + 'static {
    type Data: Send + 'static;

    fn load<'a>(
        &'a self,
        ctx: &'a RequestCtx<S>,
    ) -> impl Future<Output = Result<Self::Data, ContractError>> + Send + 'a;

    fn render(&self, data: Self::Data, children_html: String) -> LayoutOutput;
}

/// Explicit page trait.
pub trait Page<S: Send + Sync + 'static>: Send + Sync + 'static {
    type Data: Send + 'static;

    fn load<'a>(
        &'a self,
        ctx: &'a RequestCtx<S>,
    ) -> impl Future<Output = Result<Self::Data, ContractError>> + Send + 'a;

    fn render(&self, data: Self::Data) -> PageOutput;
}

type ErasedLayoutFn<S> = Arc<
    dyn Fn(Arc<RequestCtx<S>>) -> BoxFuture<'static, Result<Box<dyn FnOnce(String) -> LayoutOutput + Send>, ContractError>>
        + Send
        + Sync,
>;

type ErasedPageFn<S> =
    Arc<dyn Fn(Arc<RequestCtx<S>>) -> BoxFuture<'static, Result<PageOutput, ContractError>> + Send + Sync>;

type ErasedRpcFn<S> = Arc<
    dyn Fn(Arc<S>, serde_json::Value) -> BoxFuture<'static, Result<serde_json::Value, ContractError>>
        + Send
        + Sync,
>;

#[derive(Clone)]
struct CompiledPattern {
    segments: Vec<Segment>,
}

#[derive(Clone)]
enum Segment {
    Literal(String),
    Param(String),
}

impl CompiledPattern {
    fn parse(path: &str) -> Self {
        let normalized = normalize_path(path);
        let segments = normalized
            .split('/')
            .filter(|s| !s.is_empty())
            .map(|seg| {
                if let Some(name) = seg.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                    Segment::Param(name.to_owned())
                } else {
                    Segment::Literal(seg.to_owned())
                }
            })
            .collect();
        Self { segments }
    }

    fn matches(&self, path: &str) -> Option<PathParams> {
        let normalized = normalize_path(path);
        let actual: Vec<&str> = normalized.split('/').filter(|s| !s.is_empty()).collect();
        if actual.len() != self.segments.len() {
            return None;
        }
        let mut params = PathParams::default();
        for (expected, got) in self.segments.iter().zip(actual.iter()) {
            match expected {
                Segment::Literal(lit) if lit == got => {}
                Segment::Literal(_) => return None,
                Segment::Param(name) => {
                    params.values.insert(name.clone(), (*got).to_owned());
                }
            }
        }
        Some(params)
    }
}

fn normalize_path(path: &str) -> String {
    let trimmed = path.trim();
    if trimmed.is_empty() || trimmed == "/" {
        return "/".to_owned();
    }
    let parts: Vec<&str> = trimmed.split('/').filter(|s| !s.is_empty()).collect();
    format!("/{}", parts.join("/"))
}

fn join_paths(prefix: &str, suffix: &str) -> String {
    let p = normalize_path(prefix);
    let s = normalize_path(suffix);
    if p == "/" {
        s
    } else if s == "/" {
        p
    } else {
        format!("{p}{s}")
    }
}

struct PageRoute<S> {
    pattern: CompiledPattern,
    layouts: Vec<ErasedLayoutFn<S>>,
    page: ErasedPageFn<S>,
}

/// Explicit nested full-stack router.
pub struct Router<S: Send + Sync + 'static> {
    prefix: String,
    layouts: Vec<ErasedLayoutFn<S>>,
    pages: Vec<PageRoute<S>>,
    queries: HashMap<String, ErasedRpcFn<S>>,
    actions: HashMap<String, ErasedRpcFn<S>>,
    manifest: CapabilityManifest,
}

impl<S: Send + Sync + 'static> Default for Router<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Send + Sync + 'static> Router<S> {
    pub fn new() -> Self {
        Self {
            prefix: "/".to_owned(),
            layouts: Vec::new(),
            pages: Vec::new(),
            queries: HashMap::new(),
            actions: HashMap::new(),
            manifest: CapabilityManifest::default(),
        }
    }

    /// Attach a layout wrapping all pages registered afterward in this scope.
    pub fn layout<L: Layout<S>>(mut self, layout: L) -> Self {
        let layout = Arc::new(layout);
        let erased: ErasedLayoutFn<S> = Arc::new(move |ctx| {
            let layout = Arc::clone(&layout);
            Box::pin(async move {
                let data = layout.load(&ctx).await?;
                let render_layout = Arc::clone(&layout);
                let wrapper: Box<dyn FnOnce(String) -> LayoutOutput + Send> =
                    Box::new(move |children_html| render_layout.render(data, children_html));
                Ok(wrapper)
            })
        });
        self.layouts.push(erased);
        self
    }

    /// Create a nested route scope inheriting all outer layouts and path prefix.
    pub fn scope<F>(mut self, prefix: &str, configure: F) -> Self
    where
        F: FnOnce(Router<S>) -> Router<S>,
    {
        let child = Router {
            prefix: join_paths(&self.prefix, prefix),
            layouts: self.layouts.clone(),
            pages: Vec::new(),
            queries: HashMap::new(),
            actions: HashMap::new(),
            manifest: CapabilityManifest::default(),
        };
        let built = configure(child);
        self.pages.extend(built.pages);
        self.queries.extend(built.queries);
        self.actions.extend(built.actions);
        self.manifest.endpoints.extend(built.manifest.endpoints);
        self.manifest.objects.extend(built.manifest.objects);
        self
    }

    /// Register a page route at `path` (relative to the current scope prefix).
    pub fn page<P: Page<S>>(mut self, path: &str, page: P) -> Self {
        let full_path = join_paths(&self.prefix, path);
        let page = Arc::new(page);
        let erased: ErasedPageFn<S> = Arc::new(move |ctx| {
            let page = Arc::clone(&page);
            Box::pin(async move {
                let data = page.load(&ctx).await?;
                Ok(page.render(data))
            })
        });
        self.manifest.endpoints.push(EndpointDescriptor {
            kind: EndpointKind::Page,
            path: full_path.clone(),
            name: std::any::type_name::<P>().to_owned(),
        });
        self.pages.push(PageRoute {
            pattern: CompiledPattern::parse(&full_path),
            layouts: self.layouts.clone(),
            page: erased,
        });
        self
    }

    /// Register a typed [`Query`] handler.
    pub fn query<Q, F, Fut>(mut self, handler: F) -> Self
    where
        Q: Query,
        F: Fn(Arc<S>, Q::Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Q::Output, ContractError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedRpcFn<S> = Arc::new(move |state, raw_input| {
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                let input: Q::Input = serde_json::from_value(raw_input)
                    .map_err(|err| ContractError::bad_request(err.to_string()))?;
                let output = handler(state, input).await?;
                serde_json::to_value(output).map_err(|err| ContractError::internal(err.to_string()))
            })
        });
        let path = normalize_path(Q::PATH);
        self.manifest.endpoints.push(EndpointDescriptor {
            kind: EndpointKind::Query,
            path: path.clone(),
            name: std::any::type_name::<Q>().to_owned(),
        });
        self.queries.insert(path, erased);
        self
    }

    /// Register a typed [`Action`] handler.
    pub fn action<A, F, Fut>(mut self, handler: F) -> Self
    where
        A: Action,
        F: Fn(Arc<S>, A::Input) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<A::Output, ContractError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let erased: ErasedRpcFn<S> = Arc::new(move |state, raw_input| {
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                let input: A::Input = serde_json::from_value(raw_input)
                    .map_err(|err| ContractError::bad_request(err.to_string()))?;
                let output = handler(state, input).await?;
                serde_json::to_value(output).map_err(|err| ContractError::internal(err.to_string()))
            })
        });
        let path = normalize_path(A::PATH);
        self.manifest.endpoints.push(EndpointDescriptor {
            kind: EndpointKind::Action,
            path: path.clone(),
            name: std::any::type_name::<A>().to_owned(),
        });
        self.actions.insert(path, erased);
        self
    }

    /// Return the introspectable [`CapabilityManifest`] for this router.
    pub fn manifest(&self) -> &CapabilityManifest {
        &self.manifest
    }

    /// Dispatch a page GET request, executing all matched layouts and the page loader in parallel.
    pub async fn dispatch_page(
        &self,
        state: Arc<S>,
        path: &str,
    ) -> Result<DocumentResponse, ContractError> {
        let Some((route, params)) = self
            .pages
            .iter()
            .find_map(|r| r.pattern.matches(path).map(|p| (r, p)))
        else {
            return Err(ContractError::not_found(format!("no page matches `{path}`")));
        };

        let ctx = Arc::new(RequestCtx {
            state,
            path: normalize_path(path),
            params,
        });

        // Execute all matched layouts and the leaf page loader concurrently.
        let layout_futs: Vec<_> = route.layouts.iter().map(|l| l(Arc::clone(&ctx))).collect();
        let page_fut = (route.page)(Arc::clone(&ctx));

        let (layout_results, page_result) = tokio::join!(join_all_boxed(layout_futs), page_fut);
        let page_out = page_result?;
        let mut wrappers = Vec::with_capacity(layout_results.len());
        for res in layout_results {
            wrappers.push(res?);
        }

        // Compose from innermost page outward through each layout, while merging Head outer-to-inner.
        let mut body = page_out.body_html;
        let mut layout_heads = Vec::with_capacity(wrappers.len());
        for wrapper in wrappers.into_iter().rev() {
            let out = wrapper(body);
            layout_heads.push(out.head);
            body = out.html;
        }

        let mut merged_head = Head::default();
        for head in layout_heads.into_iter().rev() {
            merged_head.merge_child(head);
        }
        merged_head.merge_child(page_out.head);

        let html = format!(
            "<!DOCTYPE html><html><head><meta charset=\"utf-8\">{}</head><body>{}</body></html>",
            merged_head.render_html(),
            body
        );

        Ok(DocumentResponse {
            status: page_out.status,
            cache_control: page_out.cache.to_header_value(),
            html,
        })
    }

    /// Dispatch a typed [`Query`] by contract.
    pub async fn dispatch_query<Q: Query>(
        &self,
        state: Arc<S>,
        input: Q::Input,
    ) -> Result<Q::Output, ContractError> {
        let path = normalize_path(Q::PATH);
        let handler = self
            .queries
            .get(&path)
            .ok_or_else(|| ContractError::not_found(format!("no query registered at `{path}`")))?;
        let raw_in =
            serde_json::to_value(input).map_err(|err| ContractError::bad_request(err.to_string()))?;
        let raw_out = handler(state, raw_in).await?;
        serde_json::from_value(raw_out).map_err(|err| ContractError::internal(err.to_string()))
    }

    /// Dispatch a typed [`Action`] by contract.
    pub async fn dispatch_action<A: Action>(
        &self,
        state: Arc<S>,
        input: A::Input,
    ) -> Result<A::Output, ContractError> {
        let path = normalize_path(A::PATH);
        let handler = self
            .actions
            .get(&path)
            .ok_or_else(|| ContractError::not_found(format!("no action registered at `{path}`")))?;
        let raw_in =
            serde_json::to_value(input).map_err(|err| ContractError::bad_request(err.to_string()))?;
        let raw_out = handler(state, raw_in).await?;
        serde_json::from_value(raw_out).map_err(|err| ContractError::internal(err.to_string()))
    }
}

async fn join_all_boxed<T: Send + 'static>(futs: Vec<BoxFuture<'static, T>>) -> Vec<T> {
    let mut handles = Vec::with_capacity(futs.len());
    for fut in futs {
        handles.push(tokio::spawn(fut));
    }
    let mut results = Vec::with_capacity(handles.len());
    for handle in handles {
        results.push(handle.await.expect("layout loader task panicked"));
    }
    results
}

/// Rendered HTML document returned by a page dispatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentResponse {
    pub status: u16,
    pub cache_control: String,
    pub html: String,
}

impl DocumentResponse {
    /// Extract and deserialize typed props for the first matching [`IslandSpec`] in this document.
    pub fn extract_island_props<I: IslandSpec>(&self) -> Result<I::Props, ContractError> {
        let island_marker = format!("data-octara-island=\"{}\"", escape_html_attr(I::NAME));
        let start = self.html.find(&island_marker).ok_or_else(|| {
            ContractError::not_found(format!("island `{}` not found in document", I::NAME))
        })?;
        let props_marker = "data-octara-props=\"";
        let props_start = self.html[start..]
            .find(props_marker)
            .map(|offset| start + offset + props_marker.len())
            .ok_or_else(|| {
                ContractError::bad_request(format!("island `{}` missing props attribute", I::NAME))
            })?;
        let props_end = self.html[props_start..]
            .find('"')
            .map(|offset| props_start + offset)
            .ok_or_else(|| ContractError::bad_request("unterminated island props attribute"))?;

        let raw_json = unescape_html_attr(&self.html[props_start..props_end]);
        serde_json::from_str(&raw_json)
            .map_err(|err| ContractError::bad_request(format!("invalid island props JSON: {err}")))
    }
}

/// Zero-port, zero-browser in-process test harness for deterministic full-stack verification.
pub struct TestApp<S: Send + Sync + 'static> {
    router: Router<S>,
    state: Arc<S>,
}

impl<S: Send + Sync + 'static> TestApp<S> {
    pub fn new(router: Router<S>, state: S) -> Self {
        Self {
            router,
            state: Arc::new(state),
        }
    }

    pub fn manifest(&self) -> &CapabilityManifest {
        self.router.manifest()
    }

    pub async fn get(&self, path: &str) -> Result<DocumentResponse, ContractError> {
        self.router.dispatch_page(Arc::clone(&self.state), path).await
    }

    pub async fn query<Q: Query>(&self, input: Q::Input) -> Result<Q::Output, ContractError> {
        self.router
            .dispatch_query::<Q>(Arc::clone(&self.state), input)
            .await
    }

    pub async fn action<A: Action>(&self, input: A::Input) -> Result<A::Output, ContractError> {
        self.router
            .dispatch_action::<A>(Arc::clone(&self.state), input)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use octara_durable_contract::{Cursor, ObjectId, render_island_slot};
    use octara_durable_object::{
        DurableObject, MemoryStorage, ObjectCtx, ObjectError, ObjectNamespace, ScopedStorage,
    };
    use serde::{Deserialize, Serialize};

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

        async fn on_start(_id: ObjectId, storage: ScopedStorage) -> Result<Self, ObjectError> {
            let messages = storage.get("messages").await?.unwrap_or_default();
            Ok(Self { messages })
        }

        async fn on_command(
            &mut self,
            cmd: Self::Command,
            ctx: &mut ObjectCtx<Self::Event>,
        ) -> Result<Self::Reply, ObjectError> {
            match cmd {
                RoomCmd::Post(msg) => {
                    self.messages.push(msg.clone());
                    ctx.storage().put("messages", &self.messages).await?;
                    ctx.emit(msg);
                    Ok(self.messages.clone())
                }
                RoomCmd::Snapshot => Ok(self.messages.clone()),
            }
        }
    }

    struct AppState {
        rooms: ObjectNamespace<RoomObject>,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct RoomIslandProps {
        room_id: String,
        count: usize,
    }

    struct RoomIsland;
    impl IslandSpec for RoomIsland {
        const NAME: &'static str = "room-panel";
        type Props = RoomIslandProps;
    }

    #[derive(Serialize, Deserialize)]
    struct PostMessageReq {
        room_id: String,
        body: String,
    }

    struct PostMessage;
    impl Action for PostMessage {
        const PATH: &'static str = "/api/rooms/post";
        type Input = PostMessageReq;
        type Output = Vec<String>;
    }

    struct RootLayout;
    impl Layout<AppState> for RootLayout {
        type Data = &'static str;

        async fn load(&self, _ctx: &RequestCtx<AppState>) -> Result<Self::Data, ContractError> {
            Ok("Octara Durable")
        }

        fn render(&self, brand: Self::Data, children_html: String) -> LayoutOutput {
            LayoutOutput::new(format!("<main data-brand=\"{brand}\">{children_html}</main>"))
                .head(Head::with_title("Default Title"))
        }
    }

    struct RoomPage;
    impl Page<AppState> for RoomPage {
        type Data = (String, Vec<String>);

        async fn load(&self, ctx: &RequestCtx<AppState>) -> Result<Self::Data, ContractError> {
            let id = ctx.params.require("id")?.to_owned();
            let stub = ctx
                .state
                .rooms
                .get(&id)
                .await
                .map_err(|e| ContractError::internal(e.to_string()))?;
            let msgs = stub
                .call(RoomCmd::Snapshot)
                .await
                .map_err(|e| ContractError::internal(e.to_string()))?;
            Ok((id, msgs))
        }

        fn render(&self, (id, msgs): Self::Data) -> PageOutput {
            let island = render_island_slot::<RoomIsland>(
                &RoomIslandProps {
                    room_id: id.clone(),
                    count: msgs.len(),
                },
                "<p>Loading room...</p>",
            )
            .unwrap();
            PageOutput::ok(format!("<section><h1>Room {id}</h1>{island}</section>"))
                .head(Head::with_title(format!("Room {id}")))
                .cache(CachePolicy::NoStore)
        }
    }

    #[tokio::test]
    async fn nested_layout_island_action_and_durable_object_end_to_end() {
        let storage = Arc::new(MemoryStorage::new());
        let state = AppState {
            rooms: ObjectNamespace::new(storage),
        };

        let router = Router::new()
            .layout(RootLayout)
            .scope("/rooms", |s| s.page("/{id}", RoomPage))
            .action::<PostMessage, _, _>(|state, req| async move {
                let stub = state
                    .rooms
                    .get(&req.room_id)
                    .await
                    .map_err(|e| ContractError::internal(e.to_string()))?;
                stub.call(RoomCmd::Post(req.body))
                    .await
                    .map_err(|e| ContractError::internal(e.to_string()))
            });

        let app = TestApp::new(router, state);
        assert_eq!(app.manifest().endpoints.len(), 2);

        // Post a message via typed Action into the Durable Object.
        let msgs = app
            .action::<PostMessage>(PostMessageReq {
                room_id: "alpha".to_owned(),
                body: "hello durable".to_owned(),
            })
            .await
            .unwrap();
        assert_eq!(msgs, vec!["hello durable"]);

        // Render nested layout + page and verify head merge, cache header, and island props.
        let doc = app.get("/rooms/alpha").await.unwrap();
        assert_eq!(doc.status, 200);
        assert_eq!(doc.cache_control, "no-store");
        assert!(doc.html.contains("<title>Room alpha</title>"));
        assert!(doc.html.contains("data-brand=\"Octara Durable\""));
        let props = doc.extract_island_props::<RoomIsland>().unwrap();
        assert_eq!(
            props,
            RoomIslandProps {
                room_id: "alpha".to_owned(),
                count: 1
            }
        );

        // Verify resumable event replay directly from the underlying Durable Object.
        let stub = app.state.rooms.get("alpha").await.unwrap();
        let mut sub = stub.subscribe(Cursor::ZERO).await.unwrap();
        let frame = sub.next().await.unwrap();
        assert_eq!(frame.cursor, Cursor(1));
        assert_eq!(frame.event, "hello durable");
    }
}
