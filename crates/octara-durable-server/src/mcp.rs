//! Thin Model Context Protocol (MCP) JSON-RPC 2.0 projection over [`Router`].
//!
//! Projects every registered [`Query`](octara_durable_contract::Query) and
//! [`Action`](octara_durable_contract::Action) in [`CapabilityManifest`] into MCP tools,
//! sharing the exact same handlers and [`CapabilityGuard`](crate::CapabilityGuard) as human HTTP calls.

use crate::Router;
use octara_durable_contract::{
    ActorKind, AuthContext, EffectLevel, EndpointDescriptor, EndpointKind,
};
use serde_json::{Value, json};
use std::sync::Arc;

/// Metadata reported in the MCP `initialize` response.
#[derive(Debug, Clone)]
pub struct McpServerInfo {
    pub name: String,
    pub version: String,
}

impl Default for McpServerInfo {
    fn default() -> Self {
        Self {
            name: "octara-durable".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
        }
    }
}

/// Derive a stable MCP tool name from an endpoint path (e.g. `/api/rooms/post` -> `api_rooms_post`).
pub fn tool_name_for_path(path: &str) -> String {
    let trimmed = path.trim().trim_matches('/');
    if trimmed.is_empty() {
        return "root".to_owned();
    }
    trimmed
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

/// Handle a single MCP JSON-RPC 2.0 request against a [`Router`].
pub async fn handle_mcp_request<S: Send + Sync + 'static>(
    router: &Router<S>,
    state: Arc<S>,
    request: Value,
    auth: &AuthContext,
    info: &McpServerInfo,
) -> Value {
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = request.get("method").and_then(Value::as_str) else {
        return jsonrpc_error(id, -32600, "invalid JSON-RPC request: missing method");
    };
    let params = request
        .get("params")
        .cloned()
        .unwrap_or_else(|| json!({}));

    match method {
        "initialize" => jsonrpc_ok(
            id,
            json!({
                "protocolVersion": "2025-03-26",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": info.name,
                    "version": info.version,
                }
            }),
        ),
        "notifications/initialized" => jsonrpc_ok(id, json!({})),
        "tools/list" => {
            let tools: Vec<Value> = router
                .manifest()
                .endpoints
                .iter()
                .filter(|ep| matches!(ep.kind, EndpointKind::Query | EndpointKind::Action))
                .map(endpoint_to_mcp_tool)
                .collect();
            jsonrpc_ok(id, json!({ "tools": tools }))
        }
        "tools/call" => handle_tool_call(router, state, id, params, auth).await,
        other => jsonrpc_error(id, -32601, format!("method not found: `{other}`")),
    }
}

fn endpoint_to_mcp_tool(ep: &EndpointDescriptor) -> Value {
    let input_schema = ep
        .input_schema
        .clone()
        .unwrap_or_else(|| json!({ "type": "object" }));
    let read_only = ep.effect_level == EffectLevel::ReadOnly;
    let idempotent = matches!(ep.effect_level, EffectLevel::ReadOnly | EffectLevel::Idempotent);
    let requires_approval = ep.effect_level == EffectLevel::RequiresApproval;

    json!({
        "name": tool_name_for_path(&ep.path),
        "description": ep.description,
        "inputSchema": input_schema,
        "annotations": {
            "readOnlyHint": read_only,
            "idempotentHint": idempotent,
            "destructiveHint": requires_approval,
            "requiresApproval": requires_approval,
            "path": ep.path,
        }
    })
}

async fn handle_tool_call<S: Send + Sync + 'static>(
    router: &Router<S>,
    state: Arc<S>,
    id: Value,
    params: Value,
    auth: &AuthContext,
) -> Value {
    let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
        return jsonrpc_error(id, -32602, "missing tool `name` in tools/call params");
    };
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));

    let Some(endpoint) = router.manifest().endpoints.iter().find(|ep| {
        matches!(ep.kind, EndpointKind::Query | EndpointKind::Action)
            && (tool_name_for_path(&ep.path) == tool_name || ep.path == tool_name)
    }) else {
        return jsonrpc_error(id, -32602, format!("unknown MCP tool `{tool_name}`"));
    };

    // Treat unauthenticated MCP callers as automated agents by default so approval guards apply.
    let effective_auth = if auth.actor == ActorKind::Anonymous {
        AuthContext {
            subject: auth.subject.clone(),
            actor: ActorKind::Agent,
            scopes: auth.scopes.clone(),
        }
    } else {
        auth.clone()
    };

    let result = match endpoint.kind {
        EndpointKind::Query => {
            router
                .dispatch_raw_query(state, &endpoint.path, arguments, &effective_auth)
                .await
        }
        EndpointKind::Action => {
            router
                .dispatch_raw_action(state, &endpoint.path, arguments, &effective_auth)
                .await
        }
        EndpointKind::Page | EndpointKind::EventStream => {
            return jsonrpc_error(id, -32602, format!("tool `{tool_name}` is not callable"));
        }
    };

    match result {
        Ok(value) => {
            let text = serde_json::to_string(&value).unwrap_or_else(|_| "null".to_owned());
            jsonrpc_ok(
                id,
                json!({
                    "content": [{ "type": "text", "text": text }],
                    "structuredContent": value,
                    "isError": false,
                }),
            )
        }
        Err(err) => jsonrpc_ok(
            id,
            json!({
                "content": [{ "type": "text", "text": err.to_string() }],
                "error": err,
                "isError": true,
            }),
        ),
    }
}

fn jsonrpc_ok(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn jsonrpc_error(id: Value, code: i32, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        }
    })
}
