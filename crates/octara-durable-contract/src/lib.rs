//! Target-agnostic contracts shared between server, native clients, and WebAssembly islands.

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::fmt;

/// Side-effect and approval classification for a capability.
///
/// Both human UIs and automated agents (MCP, A2A, OpenAPI, CLI) inspect this level
/// to decide whether an operation is safe to invoke automatically or requires human approval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum EffectLevel {
    ReadOnly,
    Idempotent,
    #[default]
    Mutating,
    RequiresApproval,
}

/// Caller-supplied idempotency key for safe action retries.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IdempotencyKey(pub String);

impl IdempotencyKey {
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Classification of the caller invoking a route, query, action, or stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ActorKind {
    #[default]
    Anonymous,
    Human,
    Agent,
    Service,
}

/// Pluggable authentication and authorization context carried across Dual-Surface requests.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthContext {
    pub subject: Option<String>,
    pub actor: ActorKind,
    pub scopes: Vec<String>,
}

impl AuthContext {
    pub fn anonymous() -> Self {
        Self::default()
    }

    pub fn human(subject: impl Into<String>) -> Self {
        Self {
            subject: Some(subject.into()),
            actor: ActorKind::Human,
            scopes: Vec::new(),
        }
    }

    pub fn agent(subject: impl Into<String>) -> Self {
        Self {
            subject: Some(subject.into()),
            actor: ActorKind::Agent,
            scopes: Vec::new(),
        }
    }

    pub fn service(subject: impl Into<String>) -> Self {
        Self {
            subject: Some(subject.into()),
            actor: ActorKind::Service,
            scopes: Vec::new(),
        }
    }

    pub fn with_scopes<I, S>(mut self, scopes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.scopes = scopes.into_iter().map(Into::into).collect();
        self
    }

    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|s| s == scope)
    }
}

/// Decision returned by a pluggable capability guard before executing a capability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CapabilityDecision {
    Allow,
    Deny { reason: String },
    RequireApproval { reason: String },
}

/// Typed read-only endpoint contract (`GET`).
pub trait Query: 'static {
    const PATH: &'static str;
    const DESCRIPTION: &'static str = "";
    const REQUIRED_SCOPES: &'static [&'static str] = &[];
    type Input: Serialize + DeserializeOwned + Send + Sync + 'static;
    type Output: Serialize + DeserializeOwned + Send + Sync + 'static;

    fn input_schema() -> Option<serde_json::Value> {
        None
    }

    fn output_schema() -> Option<serde_json::Value> {
        None
    }
}

/// Typed mutation endpoint contract (`POST`).
pub trait Action: 'static {
    const PATH: &'static str;
    const DESCRIPTION: &'static str = "";
    const EFFECT_LEVEL: EffectLevel = EffectLevel::Mutating;
    const REQUIRED_SCOPES: &'static [&'static str] = &[];
    type Input: Serialize + DeserializeOwned + Send + Sync + 'static;
    type Output: Serialize + DeserializeOwned + Send + Sync + 'static;

    fn input_schema() -> Option<serde_json::Value> {
        None
    }

    fn output_schema() -> Option<serde_json::Value> {
        None
    }
}

/// Typed server-pushed event stream contract (`SSE` / `WebSocket`).
pub trait EventStream: 'static {
    const PATH: &'static str;
    const DESCRIPTION: &'static str = "";
    const REQUIRED_SCOPES: &'static [&'static str] = &[];
    type Params: Serialize + DeserializeOwned + Send + Sync + 'static;
    type Event: Serialize + DeserializeOwned + Clone + Send + Sync + 'static;
}

/// Named interactive island contract serialized by SSR and mounted by a client host (e.g. `octara-host-web`).
pub trait IslandSpec: 'static {
    const NAME: &'static str;
    const DESCRIPTION: &'static str = "";
    type Props: Serialize + DeserializeOwned + Send + Sync + 'static;

    fn props_schema() -> Option<serde_json::Value> {
        None
    }
}

/// Monotonic cursor for resumable event streams (`Last-Event-ID`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct Cursor(pub u64);

impl Cursor {
    pub const ZERO: Self = Self(0);

    pub fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

/// A sequenced event envelope for resumable stream delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamFrame<E> {
    pub cursor: Cursor,
    pub event: E,
}

/// Explicit HTTP cache policy. Nothing in `octara-durable` is cached implicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum CachePolicy {
    #[default]
    NoStore,
    Public {
        max_age_secs: u64,
        stale_while_revalidate_secs: Option<u64>,
    },
    Private {
        max_age_secs: u64,
    },
}

impl CachePolicy {
    pub fn to_header_value(self) -> String {
        match self {
            Self::NoStore => "no-store".to_owned(),
            Self::Public {
                max_age_secs,
                stale_while_revalidate_secs: Some(swr),
            } => format!("public, max-age={max_age_secs}, stale-while-revalidate={swr}"),
            Self::Public {
                max_age_secs,
                stale_while_revalidate_secs: None,
            } => format!("public, max-age={max_age_secs}"),
            Self::Private { max_age_secs } => format!("private, max-age={max_age_secs}"),
        }
    }
}

/// Globally addressable identifier for a Durable Object instance.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectId {
    pub namespace: String,
    pub key: String,
}

impl ObjectId {
    pub fn new(namespace: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            key: key.into(),
        }
    }
}

impl fmt::Display for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.namespace, self.key)
    }
}

/// Structured, machine-readable contract error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractError {
    pub code: String,
    pub message: String,
    pub status: u16,
}

impl ContractError {
    pub fn new(status: u16, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            status,
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(400, "BAD_REQUEST", message)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(401, "UNAUTHORIZED", message)
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(403, "FORBIDDEN", message)
    }

    pub fn approval_required(message: impl Into<String>) -> Self {
        Self::new(403, "APPROVAL_REQUIRED", message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(404, "NOT_FOUND", message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(500, "INTERNAL_ERROR", message)
    }
}

impl fmt::Display for ContractError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{} {}] {}", self.status, self.code, self.message)
    }
}

impl std::error::Error for ContractError {}

/// Render a UI-agnostic HTML mount slot for a typed island.
pub fn render_island_slot<I: IslandSpec>(
    props: &I::Props,
    fallback_html: &str,
) -> Result<String, serde_json::Error> {
    let props_json = serde_json::to_string(props)?;
    let escaped_props = escape_html_attr(&props_json);
    let escaped_name = escape_html_attr(I::NAME);
    Ok(format!(
        "<div data-octara-island=\"{escaped_name}\" data-octara-props=\"{escaped_props}\">{fallback_html}</div>"
    ))
}

/// Escape characters that could break an HTML double-quoted attribute.
pub fn escape_html_attr(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '"' => out.push_str("&quot;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Unescape an HTML attribute encoded by [`escape_html_attr`].
pub fn unescape_html_attr(input: &str) -> String {
    input
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

/// Endpoint kind in a [`CapabilityManifest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EndpointKind {
    Page,
    Query,
    Action,
    EventStream,
}

/// Descriptor for a registered route or contract endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointDescriptor {
    pub kind: EndpointKind,
    pub path: String,
    pub name: String,
    pub description: String,
    pub effect_level: EffectLevel,
    pub required_scopes: Vec<String>,
    pub input_schema: Option<serde_json::Value>,
    pub output_schema: Option<serde_json::Value>,
}

/// Descriptor for a registered Durable Object namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectDescriptor {
    pub namespace: String,
    pub description: String,
}

/// Descriptor for a registered interactive [`IslandSpec`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IslandDescriptor {
    pub name: String,
    pub description: String,
    pub props_schema: Option<serde_json::Value>,
}

/// Introspectable manifest of all capabilities exposed by a server instance.
///
/// Upper-layer adapters (OpenAPI, MCP, A2A / Agent Mesh, CLI) project from this single
/// manifest without duplicating route, island, or durable-object registrations.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityManifest {
    pub endpoints: Vec<EndpointDescriptor>,
    pub objects: Vec<ObjectDescriptor>,
    pub islands: Vec<IslandDescriptor>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct CounterProps {
        room: String,
        initial: i64,
    }

    struct CounterIsland;
    impl IslandSpec for CounterIsland {
        const NAME: &'static str = "counter-box";
        const DESCRIPTION: &'static str = "Interactive counter widget";
        type Props = CounterProps;
    }

    #[test]
    fn cache_policy_formats_explicit_headers() {
        assert_eq!(CachePolicy::NoStore.to_header_value(), "no-store");
        assert_eq!(
            CachePolicy::Public {
                max_age_secs: 60,
                stale_while_revalidate_secs: Some(300),
            }
            .to_header_value(),
            "public, max-age=60, stale-while-revalidate=300"
        );
        assert_eq!(
            CachePolicy::Private { max_age_secs: 30 }.to_header_value(),
            "private, max-age=30"
        );
    }

    #[test]
    fn island_slot_escapes_and_roundtrips_json() {
        let props = CounterProps {
            room: "a\"&<b>".to_owned(),
            initial: 7,
        };
        let html = render_island_slot::<CounterIsland>(&props, "<span>7</span>").unwrap();
        assert!(html.contains("data-octara-island=\"counter-box\""));
        assert!(html.contains("<span>7</span>"));

        let marker = "data-octara-props=\"";
        let start = html.find(marker).unwrap() + marker.len();
        let end = html[start..].find('"').unwrap() + start;
        let raw_json = unescape_html_attr(&html[start..end]);
        let decoded: CounterProps = serde_json::from_str(&raw_json).unwrap();
        assert_eq!(decoded, props);
    }

    #[test]
    fn auth_context_tracks_actor_and_scopes() {
        let agent = AuthContext::agent("agent-1").with_scopes(["rooms:read", "rooms:write"]);
        assert_eq!(agent.actor, ActorKind::Agent);
        assert_eq!(agent.subject.as_deref(), Some("agent-1"));
        assert!(agent.has_scope("rooms:write"));
        assert!(!agent.has_scope("admin"));
    }
}
