//! WebSocket agent chat handler.
//!
//! Approval summaries are operator-facing strings produced by the runtime's
//! key-name redaction heuristic. Approval decisions bind to `request_id`; this
//! transport forwards the summary without rebuilding it from raw arguments.

use super::{
    AppState, GW_SESSION_PREFIX, gateway_cancel_key, register_cancel_token,
    remove_cancel_token_if_current,
};
use crate::ws_approval::{
    AskResolution, PendingApprovals, PendingAsks, WsApprovalChannel, WsChannelEvent,
    new_pending_asks, resolve_ask_response,
};
use axum::{
    Extension,
    extract::{
        ConnectInfo, Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, header},
    response::IntoResponse,
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use zeroclaw_api::channel::ChannelApprovalResponse;
use zeroclaw_api::ingress::{IngressContext, SourceClass, Transport, TrustClass, TurnOrigin};
use zeroclaw_channels::orchestrator::consolidation::build_consolidation_model as ws_consolidation_model;
#[cfg(test)]
use zeroclaw_providers::turn_accounting::resolve_done_context_limits;
pub(crate) use zeroclaw_providers::turn_accounting::{
    ContextDisplay, ProviderUsageEntry, SafeguardFallbackDisplay, UsageFold,
    done_frame_context_limits,
};
use zeroclaw_runtime::agent::SteeringInput;
use zeroclaw_runtime::sop::approval::{
    ApprovalDecision as SopApprovalDecision, ApprovalPrincipal as SopApprovalPrincipal,
};

/// Default wall-clock budget for the operator to answer an
/// `approval_request` frame before the channel auto-denies. Deliberately more
/// generous than the channel-side default on
/// `TelegramConfig::approval_timeout_secs`: MCP-heavy WS sessions often queue
/// several tools before the operator notices the banner in the web UI.
const WS_APPROVAL_TIMEOUT_SECS: u64 = 300;

/// Connect-frame capability of a client that shows questions and messages.
const ASK_USER_CAPABILITY: &str = "ask_user";

/// Single ingress identity for gateway WebSocket turns.
///
/// This name is used in three places that MUST agree:
///   1. `Agent.channel_name` — observer/attribution events for the turn
///   2. the turn span's `channel` field — tracing/log correlation
///   3. the interactive back-channel registration key — how `ask_user`,
///      `poll`, and `escalate_to_human` find this conversation
///
/// If (3) diverges from (1) and (2), one turn is split across two channel
/// names in observability while interactive tools still route correctly —
/// or, worse, tools route to an arbitrary seeded channel.
const WS_CHANNEL_KEY: &str = "wss";

/// Write the latest effective context trim into a WebSocket done frame.
pub(crate) fn add_trim_to_done(display: &ContextDisplay, done: &mut serde_json::Value) {
    if let Some((input, source)) = display.trimmed_input() {
        done["context_input_tokens"] = input.into();
        if let Some(source) = source {
            done["context_input_tokens_source"] = source.into();
        }
    }
}

/// The `approval_request` frame. `arguments` is present only when the
/// approval channel attached redacted arguments; clients that predate it
/// read `arguments_summary` as before. Clients must render `arguments` as
/// text, never as markup: the values can hold untrusted content the model
/// copied in.
pub(crate) fn approval_request_frame(
    request_id: &str,
    tool_name: &str,
    arguments_summary: &str,
    arguments: Option<serde_json::Value>,
    timeout_secs: u64,
) -> serde_json::Value {
    let mut frame = serde_json::json!({
        "type": "approval_request",
        "request_id": request_id,
        "tool": tool_name,
        "arguments_summary": arguments_summary,
        "timeout_secs": timeout_secs,
    });
    if let (Some(arguments), Some(map)) = (arguments, frame.as_object_mut()) {
        map.insert("arguments".to_string(), arguments);
    }
    frame
}

fn gateway_steering_input(content: String) -> SteeringInput {
    SteeringInput::new(content).with_ingress(IngressContext {
        message_id: None,
        source_class: SourceClass::External,
        sender: None,
        transport: Transport::Gateway,
        trust: TrustClass::Untrusted,
        origin: TurnOrigin::Interactive,
        internal_principal: None,
    })
}

#[derive(Debug, Deserialize)]
pub(crate) struct ConnectParams {
    #[serde(rename = "type")]
    pub(crate) msg_type: String,
    /// Client-chosen session ID for memory persistence
    #[serde(default)]
    session_id: Option<String>,
    /// Device name for device registry tracking
    #[serde(default)]
    device_name: Option<String>,
    /// Client capabilities
    #[serde(default)]
    capabilities: Vec<String>,
    /// Project root / working directory for this session.
    #[serde(default, alias = "workspaceDir", alias = "workspace_dir")]
    pub(crate) cwd: Option<String>,
}

/// The sub-protocol we support for the chat WebSocket.
pub(crate) const WS_PROTOCOL: &str = "zeroclaw.v1";

/// Prefix used in `Sec-WebSocket-Protocol` to carry a bearer token.
const BEARER_SUBPROTO_PREFIX: &str = "bearer.";

#[derive(Deserialize)]
pub struct WsQuery {
    pub token: Option<String>,
    pub session_id: Option<String>,
    /// Optional human-readable name for the session.
    pub name: Option<String>,
    /// Configured agent alias to run as. Required — every WebSocket
    /// session is bound to an explicit agent (no default agent exists).
    #[serde(default, alias = "agentAlias", alias = "agent")]
    pub agent_alias: Option<String>,
    /// Project root / working directory for this session.
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default, alias = "workspaceDir", alias = "workspace_dir")]
    pub workspace_dir: Option<String>,
    /// `?adopt=true`: explicitly re-attribute an existing session to the
    /// connecting agent instead of refusing when the stored agent alias
    /// differs. Never overrides the device-scoping guard.
    #[serde(default)]
    pub adopt: Option<bool>,
}

fn extract_ws_token<'a>(headers: &'a HeaderMap, query_token: Option<&'a str>) -> Option<&'a str> {
    // 1. Authorization header
    if let Some(t) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|auth| auth.strip_prefix("Bearer "))
        && !t.is_empty()
    {
        return Some(t);
    }

    // 2. Sec-WebSocket-Protocol: bearer.<token>
    if let Some(t) = headers
        .get("sec-websocket-protocol")
        .and_then(|v| v.to_str().ok())
        .and_then(|protos| {
            protos
                .split(',')
                .map(|p| p.trim())
                .find_map(|p| p.strip_prefix(BEARER_SUBPROTO_PREFIX))
        })
        && !t.is_empty()
    {
        return Some(t);
    }

    // 3. ?token= query parameter
    if let Some(t) = query_token
        && !t.is_empty()
    {
        return Some(t);
    }

    None
}

/// True for a loopback peer presenting this run's admin token, the gate `/admin/*` uses.
fn is_local_admin(
    state: &AppState,
    peer: Option<&Extension<ConnectInfo<SocketAddr>>>,
    headers: &HeaderMap,
) -> bool {
    peer.is_some_and(|Extension(ConnectInfo(peer))| crate::require_localhost(peer).is_ok())
        && crate::require_gateway_admin_token(state, headers).is_ok()
}

/// Echo `Sec-WebSocket-Protocol` when the client asks for ours.
fn with_chat_protocol(ws: WebSocketUpgrade, headers: &HeaderMap) -> WebSocketUpgrade {
    if headers
        .get("sec-websocket-protocol")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|protos| protos.split(',').any(|p| p.trim() == WS_PROTOCOL))
    {
        ws.protocols([WS_PROTOCOL])
    } else {
        ws
    }
}

/// GET /ws/chat — WebSocket upgrade for agent chat
pub async fn handle_ws_chat(
    State(state): State<AppState>,
    dashboard: Option<Extension<Arc<crate::dashboard_session::DashboardAuth>>>,
    core: Option<Extension<crate::core_rpc::CoreRpc>>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    Query(params): Query<WsQuery>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    // Loopback peer with the admin token: a resume-only socket on the session's stored agent.
    if is_local_admin(&state, peer.as_ref(), &headers) {
        let requested = params.session_id.unwrap_or_default();
        return with_chat_protocol(ws, &headers)
            .on_upgrade(move |socket| handle_local_admin_socket(socket, state, requested))
            .into_response();
    }
    // A scoped dashboard session chats through the core, as its own
    // principal, whenever this gateway runs inside the daemon: the core
    // applies the account's grants and keeps the conversation as its own.
    // The socket closes when the session ends or no longer admits it. An
    // administrator session keeps the in-process chat below.
    if state.pairing.require_pairing()
        && extract_ws_token(&headers, params.token.as_deref()).is_none()
        && let Some(caller) = crate::dashboard_core::core_caller(
            &state,
            &headers,
            core,
            dashboard.clone(),
            crate::dashboard_core::Reach::ScopedOnly,
        )
    {
        let dashboard = dashboard.map(|Extension(auth)| auth);
        return crate::chat_core::ws_chat_through_core(
            caller, state, params, &headers, ws, dashboard,
        )
        .await;
    }
    // A signed-in dashboard session presents no token; the session layer
    // classified it for this upgrade, the dashboard's own origin included.
    // The in-process chat runs as the operator, so only an administrator
    // session may open it, and the socket closes when that stops holding.
    let mut session_watch = None;
    if state.pairing.require_pairing()
        && extract_ws_token(&headers, params.token.as_deref()).is_none()
        && let Some(caller) = crate::dashboard_session::current_caller()
    {
        if let Err(denied) = caller.admit_operator() {
            return denied.into_response();
        }
        use crate::dashboard_session::{DashboardCaller, SessionWatch};
        if let (DashboardCaller::Session(session), Some(Extension(auth))) = (caller, dashboard) {
            session_watch = Some(SessionWatch::new(auth, session, true, &state));
        }
    }

    // Auth: check header, subprotocol, then query param (precedence order). On
    // success derive a STABLE transport-authenticated subject (the paired-token
    // hash) so a required-group approval policy can be satisfied over WS; an
    // operator grants approval rights to this paired device via a `ws:<token-hash>`
    // group member. `None` when pairing is not required (no auth identity), and
    // for a dashboard session, which grants no such membership.
    let auth_subject = if session_watch.is_some() {
        None
    } else if state.pairing.require_pairing() {
        let token = extract_ws_token(&headers, params.token.as_deref()).unwrap_or("");
        match state.pairing.authenticate_and_hash(token) {
            Some(hash) => Some(hash),
            None => {
                return (
                    axum::http::StatusCode::UNAUTHORIZED,
                    "Unauthorized: provide Authorization header, Sec-WebSocket-Protocol bearer, or ?token= query param",
                )
                    .into_response();
            }
        }
    } else {
        None
    };

    let ws = with_chat_protocol(ws, &headers);

    // Reject the upgrade up-front when the client didn't pick an agent.
    // No default — every WS session is bound to an explicit agent.
    let Some(agent_alias) = params.agent_alias.filter(|s| !s.trim().is_empty()) else {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            "Missing required `agent` query parameter — pass `?agent=<alias>` matching a configured [agents.<alias>] entry.",
        )
            .into_response();
    };
    {
        let cfg = state.config.read();
        match cfg.agent(&agent_alias) {
            None => {
                return (
                    axum::http::StatusCode::BAD_REQUEST,
                    format!(
                        "Unknown agent `{agent_alias}` — no [agents.{agent_alias}] entry configured."
                    ),
                )
                    .into_response();
            }
            Some(agent) if !agent.is_dispatchable() => {
                return (
                    axum::http::StatusCode::BAD_REQUEST,
                    format!("Agent `{agent_alias}` is not enabled for dispatch"),
                )
                    .into_response();
            }
            Some(_) => {}
        }
    }

    let session_id = params.session_id;
    let session_name = params.name;
    let session_cwd = params.cwd.or(params.workspace_dir);
    let adopt = params.adopt.unwrap_or(false);
    if let Some(watch) = &session_watch {
        ::zeroclaw_log::record!(
            INFO,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Connect).with_attrs(
                ::serde_json::json!({
                    "principal_id": watch.principal_id(),
                    "agent": agent_alias,
                })
            ),
            "dashboard chat opened by a signed-in administrator"
        );
    }
    let caller = SocketCaller {
        approval_subject: auth_subject,
        session: session_watch,
        local_admin: false,
    };
    ws.on_upgrade(move |socket| {
        handle_socket(
            socket,
            state,
            agent_alias,
            session_id,
            session_name,
            session_cwd,
            caller,
            adopt,
        )
    })
    .into_response()
}

fn live_agent_takes_turns(state: &AppState, alias: &str) -> bool {
    state
        .config
        .read()
        .agent(alias)
        .is_some_and(zeroclaw_config::schema::AliasedAgentConfig::is_dispatchable)
}

fn agent_not_dispatchable_frame(alias: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "error",
        "message": format!("Agent `{alias}` is not enabled for dispatch"),
        "code": "AGENT_NOT_DISPATCHABLE",
    })
}

pub(crate) fn websocket_ping_interval(
    config: &zeroclaw_config::schema::Config,
) -> Option<tokio::time::Interval> {
    let seconds = config.gateway.websocket_ping_interval_secs;
    if seconds == 0 {
        return None;
    }

    let period = Duration::from_secs(seconds);
    let start = tokio::time::Instant::now().checked_add(period)?;
    let mut interval = tokio::time::interval_at(start, period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    Some(interval)
}

/// Close code for "this endpoint is going away" (RFC 6455, 1001): the peer
/// did nothing wrong and should connect again.
const WS_CLOSE_GOING_AWAY: u16 = 1001;

/// How long a closing socket waits for the peer's own close frame.
const WS_CLOSE_HANDSHAKE_GRACE: Duration = Duration::from_secs(2);

/// End a chat socket that can no longer run a turn, so the client connects
/// again. A socket is admitted under one gateway instance and one agent
/// lifecycle generation; once either is retired it could only answer every
/// message with a refusal, and clients reconnect on a close, not on an error
/// frame. The peer's close is awaited briefly: dropping the socket straight
/// after sending can reset the connection and lose the frame.
pub(crate) async fn close_for_reconnect<S, R>(
    sender: &mut S,
    receiver: &mut R,
    reason: &'static str,
) where
    S: futures_util::Sink<Message> + Unpin,
    R: futures_util::Stream<Item = Result<Message, axum::Error>> + Unpin,
{
    close_with(sender, receiver, WS_CLOSE_GOING_AWAY, reason).await;
}

/// Close a socket with `code`, waiting briefly for the peer's close.
pub(crate) async fn close_with<S, R>(
    sender: &mut S,
    receiver: &mut R,
    code: u16,
    reason: &'static str,
) where
    S: futures_util::Sink<Message> + Unpin,
    R: futures_util::Stream<Item = Result<Message, axum::Error>> + Unpin,
{
    let close = Message::Close(Some(axum::extract::ws::CloseFrame {
        code,
        reason: axum::extract::ws::Utf8Bytes::from_static(reason),
    }));
    // A peer that stopped reading holds up neither the close frame nor
    // what follows it.
    match tokio::time::timeout(WS_CLOSE_HANDSHAKE_GRACE, sender.send(close)).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) | Err(_) => return,
    }
    let _ = tokio::time::timeout(WS_CLOSE_HANDSHAKE_GRACE, async {
        while let Some(Ok(frame)) = receiver.next().await {
            if matches!(frame, Message::Close(_)) {
                break;
            }
        }
    })
    .await;
}

/// What became of a frame sent while the socket's dashboard session may end.
enum Sent {
    Delivered,
    PeerGone,
    /// The session ended first, with this close code; the frame was not sent.
    SessionLost(u16),
}

/// Send `message` unless the session behind the socket ends first. A peer
/// that stops reading stalls the send on the transport, and the session
/// ending must not wait for it.
async fn send_unless_lost(
    sender: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    message: Message,
    session: &mut Option<crate::dashboard_session::SessionWatch>,
    state: &AppState,
) -> Sent {
    tokio::select! {
        biased;
        code = crate::dashboard_session::session_lost(session, state) => Sent::SessionLost(code),
        sent = sender.send(message) => {
            if sent.is_ok() {
                Sent::Delivered
            } else {
                Sent::PeerGone
            }
        }
    }
}

/// Answer a turn the agent lifecycle did not admit. Returns `true` when the
/// socket is finished: a retired or replaced generation never admits this
/// socket again, so it is closed, and a refusal that could not be delivered
/// means the peer is already gone. A delete in progress may still be refused,
/// so that case keeps the socket and returns `false`.
async fn refuse_unadmitted_turn<S, R>(
    sender: &mut S,
    receiver: &mut R,
    error: &zeroclaw_runtime::live_config_authority::AgentAdmissionError,
) -> bool
where
    S: futures_util::Sink<Message> + Unpin,
    R: futures_util::Stream<Item = Result<Message, axum::Error>> + Unpin,
{
    use zeroclaw_runtime::live_config_authority::AgentAdmissionError;

    let err = serde_json::json!({
        "type": "error",
        "message": error.to_string(),
        "code": "AGENT_LIFECYCLE_UNAVAILABLE"
    });
    if sender
        .send(Message::Text(err.to_string().into()))
        .await
        .is_err()
    {
        return true;
    }
    if matches!(error, AgentAdmissionError::Deleting { .. }) {
        return false;
    }
    close_for_reconnect(sender, receiver, "agent lifecycle changed").await;
    true
}

/// Resolves when this gateway instance is told to stop. Like the listener, it
/// waits for a new signal rather than reading the current value: the channel
/// outlives one gateway instance, so a value left by an earlier stop says
/// nothing about this one. Never resolves if the signal can no longer arrive.
pub(crate) async fn gateway_stop_signal(stopping: &mut tokio::sync::watch::Receiver<bool>) {
    if stopping.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

pub(crate) async fn tick_websocket_ping(interval: &mut Option<tokio::time::Interval>) {
    if let Some(interval) = interval.as_mut() {
        interval.tick().await;
    } else {
        std::future::pending::<()>().await;
    }
}

async fn resolve_ws_memory_handle(
    config: &zeroclaw_config::schema::Config,
    agent_alias: &str,
) -> anyhow::Result<Option<Arc<dyn zeroclaw_memory::Memory>>> {
    if config.agent(agent_alias).is_some_and(|agent| {
        matches!(
            agent.memory.backend,
            zeroclaw_config::multi_agent::MemoryBackendKind::None
        )
    }) {
        return Ok(None);
    }

    let api_key = config
        .resolved_model_provider_for_agent(agent_alias)
        .and_then(|(_, _, cfg)| cfg.api_key.clone());
    zeroclaw_memory::create_memory_for_agent(config, agent_alias, api_key.as_deref())
        .await
        .map(Some)
}

async fn handle_ws_sop_frame<S>(
    parsed: &serde_json::Value,
    state: &AppState,
    session_id: &str,
    auth_subject: Option<&str>,
    sender: &mut S,
) -> bool
where
    S: SinkExt<Message> + Unpin,
{
    if parsed["kind"].as_str() != Some("sop") {
        return false;
    }
    let run_id = parsed["run_id"].as_str().unwrap_or("").to_string();
    let decision = match parsed["decision"].as_str().unwrap_or("") {
        "approve" => Some(SopApprovalDecision::Approve),
        // Thread the optional reason through, like the HTTP/CLI deny surfaces, so
        // the ledger records it.
        "deny" => Some(SopApprovalDecision::Deny {
            reason: parsed["reason"].as_str().map(str::to_string),
        }),
        _ => None,
    };
    // run_id + a valid decision are both required; the let-else avoids an expect
    // on the downstream resolve (codebase rule: no expect/unwrap in production).
    let Some(decision) = decision.filter(|_| !run_id.is_empty()) else {
        let err = serde_json::json!({
            "type": "error",
            "message": zeroclaw_runtime::i18n::get_required_cli_string(
                "cli-sop-ws-invalid-approval"
            ),
            "code": "INVALID_APPROVAL_RESPONSE"
        });
        let _ = sender.send(Message::Text(err.to_string().into())).await;
        return true;
    };
    let frame = if let Some(engine) = state.sop_engine.as_ref() {
        let principal =
            SopApprovalPrincipal::ws(session_id.to_string(), auth_subject.map(str::to_string));
        // Route through the broker (membership + quorum).
        let resolved = match engine.lock() {
            Ok(mut g) => Some(g.resolve_via_broker_deferred(&run_id, decision, principal)),
            Err(_) => None,
        };
        match resolved {
            Some(Ok(outcome)) => {
                let config = state.config.read().clone();
                zeroclaw_runtime::sop::drive_resumed_broker_action_with_capability(
                    &config,
                    std::sync::Arc::clone(engine),
                    state.sop_audit.clone(),
                    state.sop_driver_handles.as_ref(),
                    &outcome,
                    Some(zeroclaw_runtime::live_config_authority::AgentExecutionCapability::from_parts(
                        state.config.clone(),
                        state.agent_lifecycle.clone(),
                    )),
                );
                serde_json::json!({
                    "type": "sop_approval_result",
                    "run_id": run_id,
                    "outcome": outcome.label(),
                })
            }
            Some(Err(e)) => serde_json::json!({
                "type": "error",
                "message": zeroclaw_runtime::i18n::get_required_cli_string_with_args(
                    "cli-sop-ws-resolve-failed",
                    &[("error", &e.to_string())],
                ),
                "code": "SOP_RESOLVE_FAILED"
            }),
            None => serde_json::json!({
                "type": "error",
                "message": zeroclaw_runtime::i18n::get_required_cli_string(
                    "cli-sop-ws-engine-lock-poisoned"
                ),
                "code": "SOP_LOCK_POISONED"
            }),
        }
    } else {
        serde_json::json!({
            "type": "error",
            "message": zeroclaw_runtime::i18n::get_required_cli_string(
                "cli-sop-ws-subsystem-disabled"
            ),
            "code": "SOP_DISABLED"
        })
    };
    let _ = sender.send(Message::Text(frame.to_string().into())).await;
    true
}

/// Apply an `ask_response` frame. Returns the error frame to send back when it
/// is invalid. Logs the request id only, never the answer.
fn handle_ws_ask_response(
    parsed: &serde_json::Value,
    pending_asks: &PendingAsks,
) -> Option<serde_json::Value> {
    match resolve_ask_response(pending_asks, parsed) {
        AskResolution::Resolved => None,
        AskResolution::Unknown => {
            ::zeroclaw_log::record!(
                DEBUG,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                    .with_attrs(::serde_json::json!({"request_id": parsed["request_id"].as_str()})),
                "ask_response with no matching pending question"
            );
            None
        }
        AskResolution::Invalid => Some(serde_json::json!({
            "type": "error",
            "message": zeroclaw_runtime::i18n::get_required_cli_string(
                "cli-ws-invalid-ask-response"
            ),
            "code": "INVALID_ASK_RESPONSE"
        })),
    }
}

/// Who opened a chat socket.
struct SocketCaller {
    // The transport-authenticated approval subject (paired-token hash), if the
    // connection was authenticated. Threaded to SOP approval frames so a policied
    // gate can be satisfied by an identified WS caller.
    approval_subject: Option<String>,
    /// The dashboard session that opened the socket, if one did. The socket
    /// closes when the session stops admitting it.
    session: Option<crate::dashboard_session::SessionWatch>,
    /// Opened by a loopback peer with this run's admin token: resume-only, nothing stamped.
    local_admin: bool,
}

const WS_CLOSE_NORMAL: u16 = 1000;

/// The error frame a local-admin socket gets when its session does not exist.
fn session_not_found_frame(session_key: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "error",
        "code": "SESSION_NOT_FOUND",
        "message": format!("no session {session_key}; a local admin socket only resumes an existing session"),
    })
}

fn restore_unavailable_frame() -> serde_json::Value {
    serde_json::json!({
        "type": "error",
        "message": "session restore unavailable; retry the connection",
        "code": "SESSION_RESTORE_UNAVAILABLE"
    })
}

/// The refusal for a local-admin socket whose session is gone or unreadable; `None` while it exists.
fn local_admin_session_refusal(
    backend: &dyn zeroclaw_infra::session_backend::SessionBackend,
    session_key: &str,
) -> Option<(serde_json::Value, &'static str)> {
    match backend.get_session_agent_alias(session_key) {
        Ok(Some(_)) => None,
        Ok(None) if backend.session_exists(session_key) => None,
        Ok(None) => Some((session_not_found_frame(session_key), "session not found")),
        Err(_) => Some((restore_unavailable_frame(), "session restore unavailable")),
    }
}

/// Bare session id and stored agent alias of the session a local admin asked for, or the refusal frame.
fn local_admin_target(
    state: &AppState,
    requested: &str,
) -> Result<(String, String), (serde_json::Value, &'static str)> {
    let session_id = requested
        .strip_prefix(GW_SESSION_PREFIX)
        .unwrap_or(requested)
        .to_string();
    let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
    let not_found = || (session_not_found_frame(&session_key), "session not found");
    let Some(backend) = state.session_backend.as_deref() else {
        return Err(not_found());
    };
    if session_id.is_empty() {
        return Err(not_found());
    }
    let stored = match backend.get_session_agent_alias(&session_key) {
        Ok(stored) => stored,
        Err(_) => return Err((restore_unavailable_frame(), "session restore unavailable")),
    };
    let Some(alias) = stored else {
        if backend.session_exists(&session_key) {
            return Err((
                serde_json::json!({
                    "type": "error",
                    "code": "SESSION_AGENT_UNKNOWN",
                    "message": format!("session {session_key} has no stored agent"),
                }),
                "session agent unknown",
            ));
        }
        return Err(not_found());
    };
    if state.config.read().agent(&alias).is_none() {
        return Err((
            serde_json::json!({
                "type": "error",
                "code": "SESSION_AGENT_UNKNOWN",
                "message": format!("session {session_key} belongs to agent `{alias}`, which is not configured"),
            }),
            "session agent unknown",
        ));
    }
    Ok((session_id, alias))
}

/// Local-admin `/ws/chat`: refuse an unknown session, else run as a resumed socket of its stored agent.
async fn handle_local_admin_socket(socket: WebSocket, state: AppState, requested: String) {
    match local_admin_target(&state, &requested) {
        Ok((session_id, agent_alias)) => {
            let caller = SocketCaller {
                approval_subject: None,
                session: None,
                local_admin: true,
            };
            handle_socket(
                socket,
                state,
                agent_alias,
                Some(session_id),
                None,
                None,
                caller,
                false,
            )
            .await;
        }
        Err((frame, reason)) => {
            let (mut sender, mut receiver) = socket.split();
            if sender
                .send(Message::Text(frame.to_string().into()))
                .await
                .is_ok()
            {
                close_with(&mut sender, &mut receiver, WS_CLOSE_NORMAL, reason).await;
            }
        }
    }
}

async fn handle_socket(
    socket: WebSocket,
    state: AppState,
    agent_alias: String,
    session_id: Option<String>,
    session_name: Option<String>,
    session_cwd: Option<String>,
    caller: SocketCaller,
    // `?adopt=true`: explicit re-attribution of an agent-owned session.
    adopt: bool,
) {
    let SocketCaller {
        approval_subject: auth_subject,
        session: mut session_watch,
        local_admin,
    } = caller;
    let (mut sender, mut receiver) = socket.split();
    // An upgraded socket outlives the listener it arrived on, so a reload or
    // stop of this gateway instance has to end it here. Subscribed before any
    // setup awaits so a stop during setup is still seen.
    let mut gateway_stopping = state.shutdown_tx.subscribe();

    // Resolve session ID: use provided or generate a new UUID
    let session_id = session_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    // Transcript identity keeps the raw display id (`gw_{session_id}`) so
    // existing persisted histories and metadata rows stay resumable across
    // reconnects.
    let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
    // Match the sanitized form persisted by memory backend migrations.
    let mut memory_session_id = zeroclaw_api::session_keys::sanitize_session_key(&session_id);

    // Hydrate session metadata from persistence (if available). Agent
    // construction is deferred until after the optional `connect` frame so the
    // client can provide a per-session cwd for the security sandbox root.
    let config = state.config.read().clone();
    let ws_memory = match resolve_ws_memory_handle(&config, &agent_alias).await {
        Ok(memory) => memory,
        Err(e) => {
            ::zeroclaw_log::record!(
                WARN,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                    .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                    .with_attrs(::serde_json::json!({
                        "agent": &agent_alias,
                        "error": format!("{e:#}"),
                    })),
                "WS per-agent memory resolution failed; consolidation disabled for connection"
            );
            None
        }
    };
    // Per-session turn hub. Pending approvals live here (not per socket) so a
    // socket that resumes a running turn can answer a prompt the turn is parked
    // on, and the turn's frames are mirrored here for reconnect replay.
    let hub = crate::ws_hub::hub_for(&session_key);
    // How much of the persisted transcript this connection's history reflects.
    // Read the generation before the load so a write landing in between shows
    // up as a changed generation on the next turn, which is the safe direction.
    let connect_generation = state.session_queue.generation(&session_key);
    // Device identity of an authenticated caller: checked by the resume guard
    // below and stamped as the session's origin principal once admitted.
    let caller_principal = auth_subject.as_deref().map(|hash| format!("device:{hash}"));
    let mut resumed = false;
    let mut message_count: usize = 0;
    let mut effective_name: Option<String> = None;
    let mut stored_messages = Vec::new();
    if let Some(ref backend) = state.session_backend {
        // Fail closed: an unreadable transcript must not become an empty
        // history that a later turn authoritatively persists over the
        // existing durable session. Terminate this connection instead.
        let chat_rows = match backend.try_load(&session_key) {
            Ok(messages) => messages.len(),
            Err(e) => {
                ::zeroclaw_log::record!(
                    WARN,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                        .with_attrs(::serde_json::json!({
                            "session_key": session_key,
                            "error": format!("{}", e),
                        })),
                    "Failed to load WS session transcript; refusing to open with unverified history"
                );
                let err = serde_json::json!({
                    "type": "error",
                    "message": "session restore unavailable; retry the connection",
                    "code": "SESSION_RESTORE_UNAVAILABLE"
                });
                let _ = sender.send(Message::Text(err.to_string().into())).await;
                return;
            }
        };
        if chat_rows > 0 {
            // Seed from the chat rows plus the tool context stored after them;
            // the count clients see stays the number of chat rows.
            message_count = chat_rows;
            stored_messages = backend.load_conversation(&session_key);
            resumed = true;
        }

        // ── Resume guards ─────────────────────────────────────────
        // Refuse before touching the row (naming, stamping) so a refused
        // connect cannot mutate a session it does not own.
        let existing_meta = backend.get_session_metadata(&session_key);
        if local_admin {
            if let Some((frame, reason)) =
                local_admin_session_refusal(backend.as_ref(), &session_key)
            {
                let _ = sender.send(Message::Text(frame.to_string().into())).await;
                close_with(&mut sender, &mut receiver, WS_CLOSE_NORMAL, reason).await;
                return;
            }
            resumed = true;
        }
        let existing_alias = existing_meta
            .as_ref()
            .and_then(|m| m.agent_alias.as_deref());
        if let Some(refusal) = resume_refusal_frame(
            existing_alias,
            &agent_alias,
            adopt,
            config.gateway.scope_sessions_to_device,
            existing_meta
                .as_ref()
                .and_then(|m| m.origin_principal.as_deref()),
            caller_principal.as_deref(),
        ) {
            let _ = sender.send(Message::Text(refusal.to_string().into())).await;
            return;
        }
        if adopt && existing_alias.is_some_and(|existing| existing != agent_alias) {
            ::zeroclaw_log::record!(
                INFO,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                    .with_attrs(::serde_json::json!({
                        "session_key": &session_key,
                        "previous_agent": existing_alias,
                        "new_agent": &agent_alias,
                    })),
                "session re-attributed via adopt=true"
            );
        }

        // Resolve the requested/stored name for the initial frame. Publishing
        // metadata waits until agent construction is lifecycle-admitted below.
        if let Some(ref name) = session_name
            && !name.is_empty()
        {
            effective_name = Some(name.clone());
        }
        // If no name was provided via query param, load the stored name
        if effective_name.is_none() {
            effective_name = backend.get_session_name(&session_key).unwrap_or(None);
        }
    }

    // Send session_start message to client
    let mut session_start = serde_json::json!({
        "type": "session_start",
        "session_id": session_id,
        "resumed": resumed,
        "message_count": message_count,
    });
    if let Some(ref name) = effective_name {
        session_start["name"] = serde_json::Value::String(name.clone());
    }
    let _ = sender
        .send(Message::Text(session_start.to_string().into()))
        .await;

    let mut first_msg_fallback: Option<String> = None;
    let mut ask_capable = false;
    let mut requested_cwd = session_cwd;
    let mut ping_interval = websocket_ping_interval(&config);

    loop {
        let first = tokio::select! {
            // A frame that has already arrived is answered before the socket
            // is closed for a stop.
            biased;
            first = receiver.next() => first,
            _ = gateway_stop_signal(&mut gateway_stopping) => {
                close_for_reconnect(&mut sender, &mut receiver, "gateway restarting").await;
                return;
            }
            code = crate::dashboard_session::session_lost(&mut session_watch, &state) => {
                close_with(&mut sender, &mut receiver, code, "dashboard session ended").await;
                return;
            }
            _ = tick_websocket_ping(&mut ping_interval) => {
                if sender.send(Message::Ping(Vec::new().into())).await.is_err() {
                    return;
                }
                continue;
            }
        };

        match first {
            Some(Ok(Message::Text(text))) => {
                if let Ok(cp) = serde_json::from_str::<ConnectParams>(&text) {
                    if cp.msg_type == "connect" {
                        ::zeroclaw_log::record!(DEBUG, ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(::serde_json::json!({"session_id": cp.session_id, "device_name": cp.device_name, "capabilities": cp.capabilities, "cwd": cp.cwd})), "WebSocket connect params received");
                        if let Some(sid) = &cp.session_id {
                            memory_session_id =
                                zeroclaw_api::session_keys::sanitize_session_key(sid);
                            ::zeroclaw_log::record!(
                                DEBUG,
                                ::zeroclaw_log::Event::new(
                                    module_path!(),
                                    ::zeroclaw_log::Action::Note
                                )
                                .with_attrs(::serde_json::json!({"session_id": sid})),
                                "WebSocket connect session override received"
                            );
                        }
                        if cp.cwd.is_some() {
                            requested_cwd = cp.cwd;
                        }
                        ask_capable = cp.capabilities.iter().any(|c| c == ASK_USER_CAPABILITY);
                        let ack = serde_json::json!({
                            "type": "connected",
                            "message": "Connection established"
                        });
                        let _ = sender.send(Message::Text(ack.to_string().into())).await;
                    } else {
                        // Not a connect message — fall through to normal processing
                        first_msg_fallback = Some(text.to_string());
                    }
                } else {
                    // Not parseable as ConnectParams — fall through
                    first_msg_fallback = Some(text.to_string());
                }
                break;
            }
            Some(Ok(Message::Ping(payload))) => {
                if sender.send(Message::Pong(payload)).await.is_err() {
                    return;
                }
            }
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
            Some(Ok(_)) => {}
        }
    }

    let construction_reservation =
        match state.agent_lifecycle.reserve_admission(agent_alias.clone()) {
            Ok(reservation) => reservation,
            Err(error) => {
                // Without an admitted agent there is nothing for this socket
                // to wait on, whichever way the lifecycle refused it.
                if !refuse_unadmitted_turn(&mut sender, &mut receiver, &error).await {
                    close_for_reconnect(&mut sender, &mut receiver, "agent lifecycle changed")
                        .await;
                }
                return;
            }
        };
    let turn_generation = state.agent_lifecycle.alias_generation(&agent_alias);
    let config = state.config.read().clone();
    if let Some(ref backend) = state.session_backend {
        if local_admin
            && let Some((frame, reason)) =
                local_admin_session_refusal(backend.as_ref(), &session_key)
        {
            let _ = sender.send(Message::Text(frame.to_string().into())).await;
            close_with(&mut sender, &mut receiver, WS_CLOSE_NORMAL, reason).await;
            return;
        }
        if let Some(ref name) = session_name
            && !name.is_empty()
        {
            let _ = backend.set_session_name(&session_key, name);
        }
        // Stamp attribution only while the same alias generation is admitted.
        if !local_admin {
            let _ = backend.set_session_agent_alias(&session_key, &agent_alias);
        }

        // Bump last_activity on resume so a just-resumed thread is never
        // near the TTL cutoff — connect re-stamps name/alias/principal but
        // none of those refresh the activity timestamp the sweep keys off.
        if resumed {
            let _ = backend.touch_session(&session_key);
        }

        // Stamp the origin principal (first-writer wins in the backend) so
        // opt-in device scoping can attribute the session to this device.
        // Skipped when pairing is disabled: there is no token identity.
        if let Some(ref principal) = caller_principal {
            let _ = backend.set_session_origin_principal(&session_key, principal);
        }

        // Announce the session on the public event bus: resuming an existing
        // transcript is an update, a fresh key is a creation.
        let kind = if resumed {
            crate::session_events::SessionEventKind::Update
        } else {
            crate::session_events::SessionEventKind::Created
        };
        crate::session_events::emit_session_event(
            &state,
            kind,
            &session_key,
            crate::session_events::SessionEventFields {
                agent_alias: Some(agent_alias.clone()),
                name: effective_name.clone(),
                message_count: Some(u64::try_from(message_count).unwrap_or(u64::MAX)),
                state: None,
            },
        );
    }

    let session_cwd = match resolve_ws_session_cwd(requested_cwd.as_deref(), &config, &agent_alias)
    {
        Ok(cwd) => cwd,
        Err(e) => {
            let err = serde_json::json!({
                "type": "error",
                "message": e.to_string(),
                "code": "INVALID_CWD"
            });
            let _ = sender.send(Message::Text(err.to_string().into())).await;
            return;
        }
    };

    if let Some(err) = needs_onboarding_ws_error(&config) {
        let _ = sender.send(Message::Text(err.to_string().into())).await;
        return;
    }

    let execution_capability = zeroclaw_runtime::AgentExecutionCapability::from_parts(
        state.config.clone(),
        state.agent_lifecycle.clone(),
    );
    let mut agent =
        match zeroclaw_runtime::agent::Agent::from_live_config_with_session_cwd_and_mcp_backchannel_with_capability(
            state.config.clone(),
            &agent_alias,
            Some(&session_cwd),
            true,
            false,
            // The gateway WebSocket turn does not transport ACP file attachments.
            false,
            state.sop_engine.clone(),
            state.sop_audit.clone(),
            Some(state.canvas_store.clone()),
            Some(execution_capability),
        )
        .await
        {
            Ok(a) => a,
            Err(e) => {
                ::zeroclaw_log::record!(
                    ERROR,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                        .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                        .with_attrs(::serde_json::json!({"error": format!("{}", e)})),
                    "Agent initialization failed"
                );
                let err = serde_json::json!({
                    "type": "error",
                    "message": format!("Failed to initialise agent: {e}"),
                    "code": "AGENT_INIT_FAILED"
                });
                let _ = sender.send(Message::Text(err.to_string().into())).await;
                let _ = sender
                    .send(Message::Close(Some(axum::extract::ws::CloseFrame {
                        code: 1011,
                        reason: axum::extract::ws::Utf8Bytes::from_static(
                            "Agent initialization failed",
                        ),
                    })))
                    .await;
                return;
            }
        };
    // Keep ONE ingress identity for the WebSocket turn: the turn span records
    // `channel = "wss"`, and observer events derive from `Agent.channel_name`,
    // so this must stay `wss` or a single turn is split across two names.
    // The back-channel is registered under the same `wss` key below, which is
    // what lets ask_user/poll/escalate_to_human default to this conversation.
    agent.set_channel_name(WS_CHANNEL_KEY.to_string());
    agent.set_memory_session_id(Some(memory_session_id));
    // Seed from the store: every chat row plus the tool context of the newest
    // `keep_tool_context_turns` turns, trimmed to the cap as the live history is.
    let restore_trim_event = match restore_agent_history(
        state.session_backend.as_deref(),
        &mut agent,
        &session_key,
        stored_messages,
        config.effective_keep_tool_context_turns(&agent_alias),
    ) {
        Ok(trim_event) => trim_event,
        Err(()) => {
            let err = serde_json::json!({
                "type": "error",
                "message": "session restore unavailable; retry the connection",
                "code": "SESSION_RESTORE_UNAVAILABLE"
            });
            let _ = sender.send(Message::Text(err.to_string().into())).await;
            return;
        }
    };
    // The generation was read before the transcript was loaded; the length is
    // the chat rows that load covered (the count `refresh_history_if_advanced`
    // compares against).
    let mut persisted_watermark = PersistedWatermark {
        generation: connect_generation,
        len: message_count,
    };
    let mut title_settled = false;

    let (approval_event_tx, mut approval_event_rx) =
        tokio::sync::mpsc::channel::<WsChannelEvent>(8);
    // Approvals park on the session hub so a socket that resumes mid-turn can
    // answer them; questions belong to this socket (see `detach_mid_turn`).
    let pending_approvals: PendingApprovals = hub.pending_approvals.clone();
    let pending_asks: PendingAsks = new_pending_asks();
    // Steering channel of the turns this socket runs; every send goes through `TurnHub::steer`.
    let (steering_tx, mut steering_rx) = tokio::sync::mpsc::channel::<String>(32);
    let approval_channel = Arc::new(WsApprovalChannel::new(
        approval_event_tx.clone(),
        pending_approvals.clone(),
        pending_asks.clone(),
        Duration::from_secs(WS_APPROVAL_TIMEOUT_SECS),
        ask_capable,
    ));
    agent
        .channel_handles()
        .register_channel(WS_CHANNEL_KEY, approval_channel.clone());

    let ch = agent.channel_handles();
    let channel_names = zeroclaw_channels::orchestrator::register_channels_for_tools(
        &config,
        &ch.ask_user,
        &ch.channel_room,
        &Some(ch.reaction.clone()),
        &ch.poll,
        &ch.escalate,
    );
    if !channel_names.is_empty() {
        ::zeroclaw_log::record!(
            INFO,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(
                ::serde_json::json!({"channels": channel_names, "session": session_key})
            ),
            "Seeded {} channel(s) into dashboard agent session",
        );
    }
    // Construction is complete. Keep only the generation token for future
    // turns so an idle socket does not block agent deletion.
    drop(construction_reservation);

    // Seeding happens before the connection's agent setup is complete. Forward
    // its one-shot trim outcome only after channels are registered, so restore
    // notifications cannot race setup or be emitted twice.
    if let Some(frame) = restore_trim_event.and_then(history_trimmed_frame_for) {
        let _ = sender.send(Message::Text(frame.to_string().into())).await;
    }

    // If a turn is already streaming for this session, this socket is a
    // reconnect: replay the turn so far and stream the rest live, then fall
    // through to normal operation once it ends. A first message that arrived on
    // the reconnect is steering for the running turn, not a new turn.
    let mut first_content = None;
    if hub.running() {
        let mut unread = Vec::new();
        if let Some(content) = first_msg_fallback
            .as_deref()
            .and_then(first_chat_message_content)
        {
            first_msg_fallback = None;
            if session_watch.is_some() {
                unread.push(content);
            } else {
                steer_from_resumed_socket(&hub, &mut sender, content, &mut unread).await;
            }
        }
        let Some(observed) = observe_running_turn(
            &hub,
            &mut sender,
            &mut receiver,
            &pending_approvals,
            &mut ping_interval,
            &state,
            &session_id,
            auth_subject.as_deref(),
            &mut session_watch,
        )
        .await
        else {
            return;
        };
        unread.extend(observed);
        // Messages the session stopped taking as steering run as this socket's first turn.
        first_content = (!unread.is_empty()).then(|| unread.join("\n\n"));
    }

    // Process the first message if it was not a connect frame
    if let Some(ref text) = first_msg_fallback {
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(text) {
            if parsed["type"].as_str() == Some("message") {
                first_content = first_content.or_else(|| first_chat_message_content(text));
            } else {
                let unknown_type = parsed["type"].as_str().unwrap_or("unknown");
                let err = serde_json::json!({
                    "type": "error",
                    "message": format!(
                        "Unsupported message type \"{unknown_type}\". Send {{\"type\":\"message\",\"content\":\"your text\"}}"
                    )
                });
                let _ = sender.send(Message::Text(err.to_string().into())).await;
            }
        } else {
            let err = serde_json::json!({
                "type": "error",
                "message": "Invalid JSON. Send {\"type\":\"message\",\"content\":\"your text\"}"
            });
            let _ = sender.send(Message::Text(err.to_string().into())).await;
        }
    }
    // An agent that cannot dispatch refuses the turn; the socket stays for a retry.
    if first_content.is_some() && !live_agent_takes_turns(&state, &agent_alias) {
        let _ = sender
            .send(Message::Text(
                agent_not_dispatchable_frame(&agent_alias)
                    .to_string()
                    .into(),
            ))
            .await;
        first_content = None;
    }
    if let Some(content) = first_content {
        let turn_lease = match state.reserve_agent_turn_at(agent_alias.clone(), turn_generation) {
            Ok(lease) => Some(lease),
            Err(error) => {
                if refuse_unadmitted_turn(&mut sender, &mut receiver, &error).await {
                    return;
                }
                None
            }
        };
        if let Some(_turn_lease) = turn_lease {
            let acquired = match acquire_turn_permit(&state, &session_key, &mut session_watch).await
            {
                Ok(acquired) => acquired,
                Err(code) => {
                    close_with(&mut sender, &mut receiver, code, "dashboard session ended").await;
                    return;
                }
            };
            let _session_guard = match acquired {
                Ok(guard) => guard,
                Err(e) => {
                    let err = serde_json::json!({
                        "type": "error",
                        "message": e.to_string(),
                        "code": session_queue_ws_error_code(&e)
                    });
                    let _ = sender.send(Message::Text(err.to_string().into())).await;
                    return;
                }
            };
            // The wait for the permit is unbounded, so the agent can be
            // disabled while this prompt is parked. Judge it again now, with
            // nothing awaited in between.
            if !live_agent_takes_turns(&state, &agent_alias) {
                let _ = sender
                    .send(Message::Text(
                        agent_not_dispatchable_frame(&agent_alias)
                            .to_string()
                            .into(),
                    ))
                    .await;
                return;
            }
            // Steering a turn left unread runs as the next turn, under the same
            // lease and session permit.
            let mut client_gone = false;
            let mut next = Some(content);
            let mut chained = false;
            while let Some(content) = next.take() {
                next = process_chat_message(
                    &state,
                    &mut agent,
                    &mut sender,
                    &mut receiver,
                    &mut approval_event_rx,
                    &pending_approvals,
                    &pending_asks,
                    ask_capable,
                    &mut ping_interval,
                    &ws_memory,
                    &mut persisted_watermark,
                    &mut title_settled,
                    &content,
                    &session_key,
                    &session_id,
                    auth_subject.as_deref(),
                    &hub,
                    &steering_tx,
                    &mut steering_rx,
                    &mut client_gone,
                    &mut session_watch,
                    local_admin,
                    chained,
                )
                .await;
                chained = true;
            }
            if client_gone {
                return;
            }
        }
    }

    // Subscribe to the shared broadcast channel so cron/heartbeat events
    // are forwarded to this WebSocket client.
    let mut broadcast_rx = state.event_tx.subscribe();

    loop {
        tokio::select! {
            // Polled in order: a client frame that has already arrived is
            // answered before the stop arm can close the socket. One still on
            // the wire when the close goes out is not, and the client finds
            // that out by reconnecting.
            biased;

            // ── Keepalive ─────────────────────────────────────────────
            _ = tick_websocket_ping(&mut ping_interval) => {
                match send_unless_lost(&mut sender, Message::Ping(Vec::new().into()), &mut session_watch, &state).await {
                    Sent::Delivered => {}
                    Sent::PeerGone => break,
                    Sent::SessionLost(code) => {
                        close_with(&mut sender, &mut receiver, code, "dashboard session ended").await;
                        break;
                    }
                }
            }

            // ── Client message ────────────────────────────────────────
            client_msg = receiver.next() => {
                let Some(msg) = client_msg else { break };
                let msg = match msg {
                    Ok(Message::Text(text)) => text,
                    Ok(Message::Ping(payload)) => {
                        if sender.send(Message::Pong(payload)).await.is_err() { break; }
                        continue;
                    }
                    Ok(Message::Pong(_)) => continue,
                    Ok(Message::Close(_)) | Err(_) => break,
                    _ => continue,
                };

                // Checked before anything the socket sent is acted on, so
                // input buffered after the session ended starts no turn and
                // answers no approval.
                if let Err(code) =
                    crate::dashboard_session::session_admits_now(&mut session_watch, &state).await
                {
                    close_with(&mut sender, &mut receiver, code, "dashboard session ended").await;
                    break;
                }

                // Parse incoming message
                let parsed: serde_json::Value = match serde_json::from_str(&msg) {
                    Ok(v) => v,
                    Err(e) => {
                        let err = serde_json::json!({
                            "type": "error",
                            "message": format!("Invalid JSON: {}", e),
                            "code": "INVALID_JSON"
                        });
                        let _ = sender.send(Message::Text(err.to_string().into())).await;
                        continue;
                    }
                };

                let msg_type = parsed["type"].as_str().unwrap_or("");

                // ── approval_response (operator answered a tool prompt) ──
                if msg_type == "approval_response" {
                    // A SOP-kind frame resolves a SOP gate via the shared
                    // engine (keyed by run_id), NOT the tool-prompt
                    // pending_approvals map (keyed by request_id). The principal is
                    // transport-derived (ws + session id), never from the frame.
                    if handle_ws_sop_frame(
                        &parsed,
                        &state,
                        &session_id,
                        auth_subject.as_deref(),
                        &mut sender,
                    )
                    .await
                    {
                        continue;
                    }
                    let request_id = parsed["request_id"].as_str().unwrap_or("");
                    let decision_str = parsed["decision"].as_str().unwrap_or("");
                    let decision = match decision_str {
                        "approve" => Some(ChannelApprovalResponse::Approve),
                        "always" => Some(ChannelApprovalResponse::AlwaysApprove),
                        "deny" => Some(ChannelApprovalResponse::Deny),
                        _ => None,
                    };
                    if request_id.is_empty() || decision.is_none() {
                        let err = serde_json::json!({
                            "type": "error",
                            "message": "approval_response requires request_id and decision in {approve,deny,always}",
                            "code": "INVALID_APPROVAL_RESPONSE"
                        });
                        let _ = sender.send(Message::Text(err.to_string().into())).await;
                        continue;
                    }
                    if let Some(tx) = pending_approvals.lock().remove(request_id) {
                        let _ = tx.send(decision.expect("checked above"));
                    } else {
                        ::zeroclaw_log::record!(DEBUG, ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(::serde_json::json!({"request_id": request_id})), "approval_response with no matching pending request");
                    }
                    continue;
                }

                // Only an `ask_user` client has this frame type; for others
                // it stays unknown.
                if msg_type == "ask_response" && ask_capable {
                    if let Some(err) = handle_ws_ask_response(&parsed, &pending_asks) {
                        let _ = sender.send(Message::Text(err.to_string().into())).await;
                    }
                    continue;
                }

                if msg_type != "message" {
                    let err = serde_json::json!({
                        "type": "error",
                        "message": format!(
                            "Unsupported message type \"{msg_type}\". Send {{\"type\":\"message\",\"content\":\"your text\"}}"
                        ),
                        "code": "UNKNOWN_MESSAGE_TYPE"
                    });
                    let _ = sender.send(Message::Text(err.to_string().into())).await;
                    continue;
                }

                let content = parsed["content"].as_str().unwrap_or("").to_string();
                if content.is_empty() {
                    let err = serde_json::json!({
                        "type": "error",
                        "message": "Message content cannot be empty",
                        "code": "EMPTY_CONTENT"
                    });
                    let _ = sender.send(Message::Text(err.to_string().into())).await;
                    continue;
                }

                if !live_agent_takes_turns(&state, &agent_alias) {
                    let _ = sender
                        .send(Message::Text(
                            agent_not_dispatchable_frame(&agent_alias).to_string().into(),
                        ))
                        .await;
                    continue;
                }

                let _turn_lease = match state
                    .reserve_agent_turn_at(agent_alias.clone(), turn_generation)
                {
                    Ok(lease) => lease,
                    Err(error) => {
                        if refuse_unadmitted_turn(&mut sender, &mut receiver, &error).await {
                            break;
                        }
                        continue;
                    }
                };

                // Acquire session lock to serialize concurrent turns
                let acquired =
                    match acquire_turn_permit(&state, &session_key, &mut session_watch).await {
                        Ok(acquired) => acquired,
                        Err(code) => {
                            close_with(&mut sender, &mut receiver, code, "dashboard session ended")
                                .await;
                            break;
                        }
                    };
                let _session_guard = match acquired {
                    Ok(guard) => guard,
                    Err(e) => {
                        let err = serde_json::json!({
                            "type": "error",
                            "message": e.to_string(),
                            "code": session_queue_ws_error_code(&e)
                        });
                        let _ = sender.send(Message::Text(err.to_string().into())).await;
                        continue;
                    }
                };

                // The wait for the permit is unbounded, so the agent can be
                // disabled while this prompt is parked. Judge it again now,
                // with nothing awaited in between.
                if !live_agent_takes_turns(&state, &agent_alias) {
                    let _ = sender
                        .send(Message::Text(
                            agent_not_dispatchable_frame(&agent_alias)
                                .to_string()
                                .into(),
                        ))
                        .await;
                    continue;
                }

                // Steering a turn left unread runs as the next turn, under the
                // same lease and session permit.
                let mut client_gone = false;
                let mut next = Some(content);
                let mut chained = false;
                while let Some(content) = next.take() {
                    next = process_chat_message(
                        &state,
                        &mut agent,
                        &mut sender,
                        &mut receiver,
                        &mut approval_event_rx,
                        &pending_approvals,
                        &pending_asks,
                        ask_capable,
                        &mut ping_interval,
                        &ws_memory,
                        &mut persisted_watermark,
                        &mut title_settled,
                        &content,
                        &session_key,
                        &session_id,
                        auth_subject.as_deref(),
                        &hub,
                        &steering_tx,
                        &mut steering_rx,
                        &mut client_gone,
                        &mut session_watch,
                        local_admin,
                        chained,
                    )
                    .await;
                    chained = true;
                }
                if client_gone {
                    break;
                }
            }

            // ── Gateway instance stopping ─────────────────────────────
            // Reached only between turns: a running turn is awaited inside
            // the client-message arm and finishes first. Ahead of the shared
            // event arms, whose traffic is not this socket's and must not be
            // able to hold the close back.
            _ = gateway_stop_signal(&mut gateway_stopping) => {
                close_for_reconnect(&mut sender, &mut receiver, "gateway restarting").await;
                break;
            }

            // ── Dashboard session ended or lost its access ────────────
            // Between turns, like the stop arm, and with a code the client
            // must not answer by reconnecting.
            code = crate::dashboard_session::session_lost(&mut session_watch, &state) => {
                close_with(&mut sender, &mut receiver, code, "dashboard session ended").await;
                break;
            }

            // ── Broadcast event (cron/heartbeat results) ──────────────
            event = broadcast_rx.recv() => {
                // Session lifecycle frames (`source == "sessions"`) are
                // dashboard metadata for the SSE stream; forwarding them here
                // would interleave non-chat frame types into the chat
                // protocol, so they are excluded like observability
                // telemetry.
                if let Ok(event) = event
                    && event_matches_session(&event, &session_id)
                    && !is_observability_telemetry(&event)
                    && !is_session_lifecycle_event(&event)
                    && let Sent::SessionLost(code) = send_unless_lost(
                        &mut sender,
                        Message::Text(event.to_string().into()),
                        &mut session_watch,
                        &state,
                    )
                    .await
                {
                    close_with(&mut sender, &mut receiver, code, "dashboard session ended").await;
                    break;
                }
            }

            channel_event = approval_event_rx.recv() => {
                let Some(event) = channel_event else { break };
                // Forward the runtime-produced summary and redacted arguments as
                // built by the approval channel; nothing is reconstructed here
                // from the raw argument object.
                let frame = event.frame();
                match send_unless_lost(
                    &mut sender,
                    Message::Text(frame.to_string().into()),
                    &mut session_watch,
                    &state,
                )
                .await
                {
                    Sent::Delivered => event.delivered(),
                    unsent => {
                        // A question or message fails now; an approval prompt
                        // keeps its own timeout.
                        if !matches!(event, WsChannelEvent::Approval { .. }) {
                            event.discard(&pending_approvals, &pending_asks);
                        }
                        if let Sent::SessionLost(code) = unsent {
                            close_with(&mut sender, &mut receiver, code, "dashboard session ended")
                                .await;
                            break;
                        }
                    }
                }
            }

        }
    }
}

/// Wait for the permit that serializes a session's turns, for as long as the
/// dashboard session behind the socket still admits it, then check it once
/// more: the wait can outlast the session or its access. `Err` carries the
/// code to close the socket with.
async fn acquire_turn_permit(
    state: &AppState,
    session_key: &str,
    session_watch: &mut Option<crate::dashboard_session::SessionWatch>,
) -> Result<Result<crate::session_queue::SessionGuard, crate::session_queue::SessionQueueError>, u16>
{
    let acquired = tokio::select! {
        biased;
        code = crate::dashboard_session::session_lost(&mut *session_watch, state) => {
            return Err(code);
        }
        acquired = state.session_queue.acquire(session_key) => acquired,
    };
    if acquired.is_ok() {
        crate::dashboard_session::session_admits_now(session_watch, state).await?;
    }
    Ok(acquired)
}

fn resolve_session_cwd(
    requested_cwd: Option<&str>,
    default_workspace: &Path,
) -> anyhow::Result<PathBuf> {
    let cwd = requested_cwd
        .map(PathBuf::from)
        .unwrap_or_else(|| default_workspace.to_path_buf());
    std::fs::canonicalize(&cwd).map_err(|e| {
        ::zeroclaw_log::record!(
            WARN,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Reject)
                .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                .with_attrs(::serde_json::json!({
                    "cwd": cwd.display().to_string(),
                    "error": format!("{}", e),
                })),
            "ws session cwd rejected"
        );
        anyhow::Error::msg(format!(
            "cwd is not a usable directory ({}): {e}",
            cwd.display()
        ))
    })
}

fn resolve_ws_session_cwd(
    requested_cwd: Option<&str>,
    config: &zeroclaw_config::schema::Config,
    agent_alias: &str,
) -> anyhow::Result<PathBuf> {
    let agent_workspace = config.agent_workspace_dir(agent_alias);
    if requested_cwd.is_none() {
        std::fs::create_dir_all(&agent_workspace).map_err(|e| {
            ::zeroclaw_log::record!(
                WARN,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Reject)
                    .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                    .with_attrs(::serde_json::json!({
                        "agent": agent_alias,
                        "cwd": agent_workspace.display().to_string(),
                        "error": format!("{}", e),
                    })),
                "ws agent workspace cwd rejected"
            );
            anyhow::Error::msg(format!(
                "cwd is not a usable directory ({}): {e}",
                agent_workspace.display()
            ))
        })?;
    }
    resolve_session_cwd(requested_cwd, &agent_workspace)
}

fn session_queue_ws_error_code(error: &crate::session_queue::SessionQueueError) -> &'static str {
    match error {
        crate::session_queue::SessionQueueError::QueueFull { .. } => "SESSION_QUEUE_FULL",
        crate::session_queue::SessionQueueError::Timeout { .. } => "SESSION_QUEUE_TIMEOUT",
    }
}

/// Store a turn: its chat messages as the session transcript, and its tool calls
/// and results as tool context a later socket is seeded with, bounded by
/// `limits` (see `session_tool_context`). Returns the chat rows appended.
fn persist_conversation_messages(
    backend: &dyn zeroclaw_infra::session_backend::SessionBackend,
    session_key: &str,
    messages: &[zeroclaw_providers::ConversationMessage],
    limits: crate::session_tool_context::ToolContextLimits,
) -> usize {
    persist_turn(backend, session_key, messages, "", limits)
}

/// [`persist_conversation_messages`] that also stores the thinking streamed after the turn's last tool call.
///
/// The gateway appends each turn (chat rows plus tool context) instead of
/// rewriting the transcript as the agent's retained history: a rewrite
/// re-keys every chat row and drops the session's stored tool context, which
/// is what a reconnecting socket is seeded with. Returns the chat rows
/// appended, `0` when nothing was written.
fn persist_turn(
    backend: &dyn zeroclaw_infra::session_backend::SessionBackend,
    session_key: &str,
    messages: &[zeroclaw_providers::ConversationMessage],
    final_reasoning: &str,
    limits: crate::session_tool_context::ToolContextLimits,
) -> usize {
    // if the user deleted the session between the turn starting and
    // the post-turn persistence, don't resurrect it. The `aborted` / `done`
    // / `error` frames are still sent to the client; we just refuse to
    // re-create the row that `DELETE /api/sessions/{id}` just wiped.
    // `append_turn` checks again inside its own write, for the chat rows and
    // the tool context alike.
    if !backend.session_exists(session_key) {
        return 0;
    }
    let turn = crate::session_tool_context::storable_turn(messages, limits);
    let turn = crate::session_tool_context::with_final_reasoning(turn, final_reasoning, limits);
    let chat_rows = turn
        .iter()
        .filter(|message| matches!(message, zeroclaw_providers::ConversationMessage::Chat(_)))
        .count();
    if let Err(e) = backend.append_turn(session_key, &turn) {
        ::zeroclaw_log::record!(
            WARN,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                .with_attrs(::serde_json::json!({
                    "session_key": session_key,
                    "error": format!("{}", e),
                })),
            "Failed to persist post-turn conversation"
        );
        return 0;
    }
    let _ = backend.retain_tool_context_turns(session_key, limits.stored_turns());
    chat_rows
}

/// What a connection's execution history reflects: the session's transcript
/// generation when it last synced, and how many persisted chat rows it covers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PersistedWatermark {
    generation: u64,
    len: usize,
}

/// Record that this connection just appended `appended` chat rows to the
/// session's transcript, and return the watermark that write leaves behind.
/// Advancing the generation is what tells every other connection on the
/// session (a socket that resumed this turn mid-stream included) to rebuild
/// its history before its next turn.
fn note_own_transcript_write(
    queue: &crate::session_queue::SessionActorQueue,
    session_key: &str,
    watermark: PersistedWatermark,
    appended: usize,
) -> PersistedWatermark {
    PersistedWatermark {
        generation: queue.advance_generation(session_key),
        len: watermark.len + appended,
    }
}

/// Seed `agent` from a persisted conversation the way a fresh connection does:
/// every chat row, plus the tool calls and results of the newest
/// `keep_tool_context_turns` turns, trimmed to the message cap exactly as the
/// live history is. Returns the trim notice seeding produced. `Err` means the
/// history cannot be trusted and the caller must not run on it; the reason has
/// already been logged.
///
/// A seed-time trim is not written back: the store keeps the whole transcript
/// with its tool context (see `persist_turn`), so a trim here only bounds this
/// connection's history.
fn restore_agent_history(
    backend: Option<&dyn zeroclaw_infra::session_backend::SessionBackend>,
    agent: &mut zeroclaw_runtime::agent::Agent,
    session_key: &str,
    messages: Vec<zeroclaw_providers::ConversationMessage>,
    keep_tool_context_turns: usize,
) -> Result<Option<zeroclaw_api::agent::TurnEvent>, ()> {
    if messages.is_empty() {
        return Ok(None);
    }
    // Breadcrumb provenance is the backend's own canonical record alongside
    // the transcript, never inferred from message text: a genuine first user
    // turn that happens to equal the localized breadcrumb string must keep its
    // turn-boundary role, and a crumb persisted under another locale must stay
    // classified as synthetic. Sessions from before this was tracked (`None`)
    // restore as `false`, matching the fallback for backends that don't
    // support it. Ownership must be set BEFORE seeding: seeding trims
    // immediately if the restored transcript is over the structured cap, and
    // that seed-time trim reads the agent's current breadcrumb flag to decide
    // whether a leading synthetic marker counts as a real turn.
    match backend.map(|backend| backend.get_session_trim_breadcrumb(session_key)) {
        Some(Err(e)) => {
            ::zeroclaw_log::record!(
                WARN,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                    .with_outcome(::zeroclaw_log::EventOutcome::Unknown)
                    .with_attrs(::serde_json::json!({
                        "session_key": session_key,
                        "error": format!("{}", e),
                    })),
                "Failed to read trim breadcrumb provenance for WS restore; refusing to open with unverified history"
            );
            return Err(());
        }
        Some(Ok(opt)) => agent.set_history_has_trim_breadcrumb(opt.unwrap_or(false)),
        None => agent.set_history_has_trim_breadcrumb(false),
    }
    Ok(agent.seed_conversation_history_with_event(
        crate::session_tool_context::retain_recent_tool_context(messages, keep_tool_context_turns),
    ))
}

/// Rebuild a connection's execution history from the persisted transcript
/// when another writer advanced it since this connection last synced:
/// typically a turn this socket only watched (a detached turn it queued
/// behind, or one it resumed mid-stream), another socket's turn on the
/// session, or a delete and recreation under the same key. Runs while holding
/// the session permit, which every gateway transcript writer takes, so the
/// transcript cannot move again before the turn that follows. Clears before
/// re-seeding so nothing is duplicated; returns the trim notice re-seeding may
/// produce.
fn refresh_history_if_advanced(
    backend: &dyn zeroclaw_infra::session_backend::SessionBackend,
    queue: &crate::session_queue::SessionActorQueue,
    agent: &mut zeroclaw_runtime::agent::Agent,
    session_key: &str,
    keep_tool_context_turns: usize,
    persisted_watermark: &mut PersistedWatermark,
) -> Result<Option<zeroclaw_api::agent::TurnEvent>, ()> {
    let generation = queue.generation(session_key);
    let current = PersistedWatermark {
        generation,
        len: backend.load(session_key).len(),
    };
    if current == *persisted_watermark {
        return Ok(None);
    }
    ::zeroclaw_log::record!(
        INFO,
        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(
            ::serde_json::json!({
                "session_key": session_key,
                "known_generation": persisted_watermark.generation,
                "known_messages": persisted_watermark.len,
                "current_generation": current.generation,
                "persisted_messages": current.len,
            })
        ),
        "session transcript moved since this connection synced; rebuilding execution history"
    );
    agent.clear_history();
    let trim_event = restore_agent_history(
        Some(backend),
        agent,
        session_key,
        backend.load_conversation(session_key),
        keep_tool_context_turns,
    )?;
    *persisted_watermark = current;
    Ok(trim_event)
}

/// The `history_trimmed` frame for a trim notice, or `None` for any other event.
fn history_trimmed_frame_for(event: zeroclaw_api::agent::TurnEvent) -> Option<serde_json::Value> {
    let zeroclaw_api::agent::TurnEvent::HistoryTrimmed {
        dropped_messages,
        dropped_turns,
        kept_turns,
        reason,
        token_budget,
        tokens_before,
        tokens_after,
        tokens_before_source,
        tokens_after_source,
        unsatisfiable_floor,
        retained_context: _,
    } = event
    else {
        return None;
    };
    Some(history_trimmed_ws_frame(
        dropped_messages,
        dropped_turns,
        kept_turns,
        &reason,
        token_budget,
        tokens_before,
        tokens_after,
        tokens_before_source.map(|s| s.as_str()),
        tokens_after_source.map(|s| s.as_str()),
        unsatisfiable_floor,
    ))
}

/// One frame from the client socket, as seen by the mid-turn forward loop.
enum ClientFrame {
    Text(axum::extract::ws::Utf8Bytes),
    Ping(axum::body::Bytes),
    /// Pong or binary: nothing to do.
    Ignore,
    /// Close frame, transport error, or end of stream: the viewer is gone.
    /// This does not cancel the turn; see `process_chat_message`.
    Gone,
}

fn classify_client_frame(frame: Option<Result<Message, axum::Error>>) -> ClientFrame {
    match frame {
        Some(Ok(Message::Text(text))) => ClientFrame::Text(text),
        Some(Ok(Message::Ping(payload))) => ClientFrame::Ping(payload),
        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => ClientFrame::Gone,
        Some(Ok(Message::Pong(_) | Message::Binary(_))) => ClientFrame::Ignore,
    }
}

/// The viewer went away mid-turn. Log it; the turn keeps running and keeps
/// mirroring its frames into the session's [`crate::ws_hub::TurnHub`].
///
/// Parked approval prompts are deliberately kept, not dropped as an
/// unreachable-operator deny: they live on the session's hub, so a socket that
/// reconnects mid-turn replays them in `turn_resume` and can still answer them
/// (until `WS_APPROVAL_TIMEOUT_SECS`). Cancelling the turn still drains them.
///
/// Parked `ask_user` questions are failed now instead: they belong to this
/// socket's connection, so no resumed socket could answer them, and the tool
/// should not wait out its timeout for nobody.
fn detach_mid_turn(
    session_key: &str,
    turn_id: &str,
    pending_approvals: &PendingApprovals,
    pending_asks: &PendingAsks,
) {
    let parked = pending_approvals.lock().len();
    let failed_asks: Vec<_> = pending_asks.lock().drain().collect();
    ::zeroclaw_log::record!(
        INFO,
        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(
            ::serde_json::json!({
                "session_key": session_key,
                "trace_id": turn_id,
                "parked_approvals": parked,
                "failed_asks": failed_asks.len(),
            })
        ),
        "WebSocket client detached mid-turn; turn continues unattended, approvals stay parked for a resumed socket"
    );
    drop(failed_asks);
}

/// The viewer's signed-in session ended mid-turn: its parked approvals resolve
/// as a deny and its questions fail now; the turn keeps running.
fn end_session_mid_turn(
    session_key: &str,
    turn_id: &str,
    pending_approvals: &PendingApprovals,
    pending_asks: &PendingAsks,
) {
    let parked: Vec<_> = pending_approvals.lock().drain().collect();
    let parked_asks: Vec<_> = pending_asks.lock().drain().collect();
    ::zeroclaw_log::record!(
        INFO,
        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(
            ::serde_json::json!({
                "session_key": session_key,
                "trace_id": turn_id,
                "denied_approvals": parked.len(),
                "failed_asks": parked_asks.len(),
            })
        ),
        "Dashboard session ended mid-turn; turn continues unattended, parked approvals denied"
    );
    drop(parked);
}

fn has_assistant_chat_message(messages: &[zeroclaw_providers::ConversationMessage]) -> bool {
    messages.iter().any(|message| {
        matches!(
            message,
            zeroclaw_providers::ConversationMessage::Chat(message)
                if message.role == "assistant"
        )
    })
}

pub(crate) fn history_trimmed_ws_frame(
    dropped_messages: usize,
    dropped_turns: usize,
    kept_turns: usize,
    reason: &str,
    token_budget: Option<u64>,
    tokens_before: Option<u64>,
    tokens_after: Option<u64>,
    tokens_before_source: Option<&str>,
    tokens_after_source: Option<&str>,
    unsatisfiable_floor: Option<bool>,
) -> serde_json::Value {
    let mut frame = serde_json::json!({
        "type": "history_trimmed",
        "dropped_messages": dropped_messages,
        "dropped_turns": dropped_turns,
        "kept_turns": kept_turns,
        "reason": reason,
    });
    if let Some(token_budget) = token_budget {
        frame["token_budget"] = token_budget.into();
    }
    if let Some(tokens_before) = tokens_before {
        frame["tokens_before"] = tokens_before.into();
    }
    if let Some(tokens_after) = tokens_after {
        frame["tokens_after"] = tokens_after.into();
    }
    if let Some(tokens_before_source) = tokens_before_source {
        frame["tokens_before_source"] = tokens_before_source.into();
    }
    if let Some(tokens_after_source) = tokens_after_source {
        frame["tokens_after_source"] = tokens_after_source.into();
    }
    if let Some(unsatisfiable_floor) = unsatisfiable_floor {
        frame["unsatisfiable_floor"] = unsatisfiable_floor.into();
    }
    frame
}

/// Build the display-only `safeguard_fallback` WS frame from a drained
/// [`zeroclaw_providers::SafeguardFallbackNotice`], or `None` when no notice
/// was recorded this turn (so "no notice → no frame" is enforced here).
///
/// Privacy contract: only the requested/served model names and the fallback
/// layer (`server`/`client`) cross the wire. The classifier `category` (and any
/// refusal explanation) are logs-only and MUST NEVER reach the browser — this
/// helper deliberately never reads `notice.category`.
fn safeguard_fallback_ws_frame(
    notice: Option<&zeroclaw_providers::SafeguardFallbackNotice>,
) -> Option<serde_json::Value> {
    let display = SafeguardFallbackDisplay::from_notice(notice)?;
    Some(serde_json::json!({
        "type": "safeguard_fallback",
        "fallback_kind": display.fallback_kind.as_str(),
        "requested_model": display.requested_model,
        "served_model": display.served_model,
    }))
}

fn success_terminal_ws_frames(
    safeguard_notice: Option<&zeroclaw_providers::SafeguardFallbackNotice>,
    done: serde_json::Value,
) -> Vec<serde_json::Value> {
    safeguard_fallback_ws_frame(safeguard_notice)
        .into_iter()
        .chain(std::iter::once(done))
        .collect()
}

fn needs_onboarding_ws_error(
    config: &zeroclaw_config::schema::Config,
) -> Option<serde_json::Value> {
    let model = config.resolve_default_model().unwrap_or_default();
    crate::needs_quickstart_for(&model)?;
    Some(serde_json::json!({
        "type": "error",
        "error": "needs_onboarding",
        "code": "NEEDS_ONBOARDING",
        "message": crate::needs_quickstart_channel_reply(),
        "url": "/onboard",
    }))
}

/// Decide whether a WS connect may resume / claim an existing session.
/// Returns the error frame to send before closing when the resume must be
/// refused; `None` when the connect may proceed (fresh sessions included).
fn resume_refusal_frame(
    existing_alias: Option<&str>,
    requested_alias: &str,
    adopt: bool,
    scope_to_device: bool,
    existing_principal: Option<&str>,
    caller_principal: Option<&str>,
) -> Option<serde_json::Value> {
    // Device scoping (opt-in): a session stamped by another device can never
    // be resumed here — `adopt` does not override the device boundary.
    if scope_to_device
        && let Some(owner) = existing_principal
        && caller_principal != Some(owner)
    {
        return Some(serde_json::json!({
            "type": "error",
            "error": "session_owned_by_other_device",
        }));
    }
    // Agent ownership (always on): refuse silent re-attribution unless the
    // client explicitly asked for it with `?adopt=true`.
    if let Some(existing) = existing_alias
        && existing != requested_alias
        && !adopt
    {
        return Some(serde_json::json!({
            "type": "error",
            "error": "session_owned_by_other_agent",
            "owning_agent": existing,
        }));
    }
    None
}

pub(crate) fn first_chat_message_content(text: &str) -> Option<String> {
    let parsed = serde_json::from_str::<serde_json::Value>(text).ok()?;
    (parsed["type"].as_str() == Some("message"))
        .then(|| parsed["content"].as_str().unwrap_or("").to_string())
        .filter(|content| !content.is_empty())
}

fn event_matches_session(event: &serde_json::Value, session_id: &str) -> bool {
    match event.get("session_id").and_then(|value| value.as_str()) {
        Some(event_session_id) => event_session_id == session_id,
        None => is_global_chat_event(event),
    }
}

fn is_global_chat_event(event: &serde_json::Value) -> bool {
    matches!(
        event.get("type").and_then(serde_json::Value::as_str),
        Some("cron_result")
    )
}

fn is_observability_telemetry(event: &serde_json::Value) -> bool {
    event.get("source").and_then(serde_json::Value::as_str) == Some("observability")
}

fn is_session_lifecycle_event(event: &serde_json::Value) -> bool {
    event.get("source").and_then(serde_json::Value::as_str) == Some("sessions")
}

/// A failed or stalled phone transport detaches delivery, not the running turn.
/// Returns `true` when this write is the one that detached the client.
async fn send_turn_frame<S>(sender: &mut S, client_gone: &mut bool, message: Message) -> bool
where
    S: futures_util::Sink<Message> + Unpin,
{
    if *client_gone {
        return false;
    }
    if !matches!(
        tokio::time::timeout(Duration::from_secs(5), sender.send(message)).await,
        Ok(Ok(()))
    ) {
        *client_gone = true;
        return true;
    }
    false
}

/// Rejoin a turn that is already streaming for this session, for a socket that
/// connected mid-turn (a reconnect). Sends the running turn so far as one
/// `turn_resume` frame, then streams the rest live off the hub's broadcast,
/// until the session's last frame or the socket closes.
///
/// The turn itself is driven by whichever socket started it and is unaffected
/// by this observer: a failed write here detaches only this socket. Inbound
/// `approval_response` and `message` frames are routed to the shared hub, so a
/// resumed socket can answer a parked approval or steer the running turn.
/// Returns the messages the session stopped taking as steering, plus a signed-in socket's queued ones; `None` once its session ended.
async fn observe_running_turn(
    hub: &Arc<crate::ws_hub::TurnHub>,
    sender: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    receiver: &mut futures_util::stream::SplitStream<WebSocket>,
    pending_approvals: &PendingApprovals,
    ping_interval: &mut Option<tokio::time::Interval>,
    state: &AppState,
    session_id: &str,
    auth_subject: Option<&str>,
    session: &mut Option<crate::dashboard_session::SessionWatch>,
) -> Option<Vec<String>> {
    use futures_util::StreamExt as _;

    // Snapshot the turn so far and subscribe to the rest, atomically. `None`
    // means the turn ended between the caller's check and here — nothing to do.
    let Some((mut live_rx, frames)) = hub.attach() else {
        return Some(Vec::new());
    };
    let mut unread = Vec::new();
    // Sends unless the signed-in session ends first, which closes the socket.
    macro_rules! send_or_leave {
        ($message:expr) => {
            match send_unless_lost(&mut *sender, $message, &mut *session, state).await {
                Sent::Delivered => {}
                Sent::PeerGone => return Some(unread),
                Sent::SessionLost(code) => {
                    *session = None;
                    close_with(
                        &mut *sender,
                        &mut *receiver,
                        code,
                        "dashboard session ended",
                    )
                    .await;
                    return None;
                }
            }
        };
    }
    let resume = serde_json::json!({ "type": "turn_resume", "frames": frames });
    send_or_leave!(Message::Text(resume.to_string().into()));

    loop {
        tokio::select! {
            biased;
            code = crate::dashboard_session::session_lost(&mut *session, state) => {
                *session = None;
                close_with(&mut *sender, &mut *receiver, code, "dashboard session ended").await;
                return None;
            }
            frame = live_rx.recv() => {
                match frame {
                    Ok(frame) => {
                        send_or_leave!(Message::Text(frame.text.into()));
                        if frame.last {
                            return Some(unread);
                        }
                    }
                    // Fell too far behind the live turn: detach and let the app
                    // re-sync from history rather than stalling the turn.
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => return Some(unread),
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return Some(unread),
                }
            }
            _ = tick_websocket_ping(ping_interval) => {
                send_or_leave!(Message::Ping(Vec::new().into()));
            }
            client_msg = receiver.next() => {
                let Some(msg) = client_msg else { return Some(unread) };
                let text = match msg {
                    Ok(Message::Text(text)) => text,
                    Ok(Message::Ping(payload)) => {
                        send_or_leave!(Message::Pong(payload));
                        continue;
                    }
                    Ok(Message::Pong(_)) => continue,
                    Ok(Message::Close(_)) | Err(_) => return Some(unread),
                    _ => continue,
                };
                if let Err(code) = crate::dashboard_session::session_admits_now(&mut *session, state).await {
                    *session = None;
                    close_with(&mut *sender, &mut *receiver, code, "dashboard session ended").await;
                    return None;
                }
                let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&text) else {
                    continue;
                };
                match parsed["type"].as_str() {
                    Some("approval_response") => {
                        if handle_ws_sop_frame(&parsed, state, session_id, auth_subject, &mut *sender)
                            .await
                        {
                            continue;
                        }
                        let request_id = parsed["request_id"].as_str().unwrap_or("");
                        let decision = match parsed["decision"].as_str().unwrap_or("") {
                            "approve" => Some(ChannelApprovalResponse::Approve),
                            "always" => Some(ChannelApprovalResponse::AlwaysApprove),
                            "deny" => Some(ChannelApprovalResponse::Deny),
                            _ => None,
                        };
                        if !request_id.is_empty()
                            && let Some(decision) = decision
                            && let Some(tx) = pending_approvals.lock().remove(request_id)
                        {
                            let _ = tx.send(decision);
                        }
                    }
                    Some("message") => {
                        if let Some(content) = parsed["content"].as_str()
                            && !content.is_empty()
                        {
                            if session.is_some() {
                                unread.push(content.to_string());
                            } else {
                                steer_from_resumed_socket(hub, &mut *sender, content.to_string(), &mut unread)
                                    .await;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

/// Steer the running turn from a resumed socket, keeping a message the session no longer takes in `unread`.
async fn steer_from_resumed_socket<S>(
    hub: &crate::ws_hub::TurnHub,
    sender: &mut S,
    content: String,
    unread: &mut Vec<String>,
) where
    S: futures_util::Sink<Message> + Unpin,
{
    match hub.steer(content) {
        Ok(()) => {}
        Err(tokio::sync::mpsc::error::TrySendError::Closed(content)) => unread.push(content),
        Err(refused) => {
            let err = steering_refused_frame(&refused);
            let _ = sender.send(Message::Text(err.to_string().into())).await;
        }
    }
}

/// Error frame refusing a steering message the running turn cannot take.
fn steering_refused_frame(
    refused: &tokio::sync::mpsc::error::TrySendError<String>,
) -> serde_json::Value {
    match refused {
        tokio::sync::mpsc::error::TrySendError::Full(_) => serde_json::json!({
            "type": "error",
            "message": "Steering queue is full for the running turn",
            "code": "STEERING_QUEUE_FULL"
        }),
        tokio::sync::mpsc::error::TrySendError::Closed(_) => serde_json::json!({
            "type": "error",
            "message": "Running turn is no longer accepting steering messages",
            "code": "STEERING_CLOSED"
        }),
    }
}

/// Error frame refusing a steering message the turn ended without reading.
fn unread_steering_frame(content: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "error",
        "message": "The turn ended before it read this message; it was not processed",
        "code": "STEERING_CLOSED",
        "content": content,
    })
}

/// Refuse on this socket and on every resumed one each steering message the
/// turn left unread: `unread` (what reached the turn's own steering channel
/// but was never read), then whatever is still queued on the hub.
async fn refuse_unread_steering<S>(
    hub: &crate::ws_hub::TurnHub,
    sender: &mut S,
    client_gone: &mut bool,
    steering_rx: &mut tokio::sync::mpsc::Receiver<String>,
    mut unread: Vec<String>,
) where
    S: futures_util::Sink<Message> + Unpin,
{
    unread.extend(hub.take_unread_steering(steering_rx, false));
    for content in unread {
        let frame = unread_steering_frame(&content);
        send_turn_frame(sender, client_gone, Message::Text(frame.to_string().into())).await;
        hub.announce(&frame);
    }
}

/// End the turn on the hub; steering it left unread — `unread` first, then
/// what is still queued on the hub — comes back joined in arrival order to run
/// as the next turn.
fn finish_or_chain(
    hub: &crate::ws_hub::TurnHub,
    terminal: &serde_json::Value,
    steering_rx: &mut tokio::sync::mpsc::Receiver<String>,
    mut unread: Vec<String>,
) -> Option<String> {
    unread.extend(hub.take_unread_steering(steering_rx, true));
    if unread.is_empty() {
        hub.finish(terminal);
        return None;
    }
    hub.finish_chained(terminal);
    Some(unread.join("\n\n"))
}

/// Answers a turn refused before it began with `frame`; a chained turn also refuses its steering and ends the hub's run.
async fn refuse_turn<S>(
    hub: &crate::ws_hub::TurnHub,
    sender: &mut S,
    client_gone: &mut bool,
    steering_rx: &mut tokio::sync::mpsc::Receiver<String>,
    content: &str,
    chained: bool,
    frame: &serde_json::Value,
) where
    S: futures_util::Sink<Message> + Unpin,
{
    if chained {
        refuse_unread_steering(
            hub,
            sender,
            client_gone,
            steering_rx,
            vec![content.to_string()],
        )
        .await;
    }
    send_turn_frame(sender, client_gone, Message::Text(frame.to_string().into())).await;
    if chained {
        hub.finish(frame);
    }
}

/// [`finish_or_chain`] for a socket still admitted to run turns; otherwise the unread steering is refused.
async fn finish_or_chain_admitted(
    hub: &crate::ws_hub::TurnHub,
    terminal: &serde_json::Value,
    steering_rx: &mut tokio::sync::mpsc::Receiver<String>,
    unread: Vec<String>,
    signed_in: bool,
    client_gone: &mut bool,
    session: &mut Option<crate::dashboard_session::SessionWatch>,
    state: &AppState,
    sender: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    receiver: &mut futures_util::stream::SplitStream<WebSocket>,
) -> Option<String> {
    let refusal = if !signed_in {
        None
    } else if *client_gone || session.is_none() {
        Some(None)
    } else {
        crate::dashboard_session::session_admits_now(session, state)
            .await
            .err()
            .map(Some)
    };
    let Some(close_code) = refusal else {
        return finish_or_chain(hub, terminal, steering_rx, unread);
    };
    if let Some(code) = close_code {
        *session = None;
        close_with(
            &mut *sender,
            &mut *receiver,
            code,
            "dashboard session ended",
        )
        .await;
        *client_gone = true;
    }
    refuse_unread_steering(hub, sender, client_gone, steering_rx, unread).await;
    hub.finish(terminal);
    None
}

/// Steering messages the turn's agent never read, in arrival order: those
/// pumped into its own channel (closed when the turn body exited, but still
/// drainable), then those the pump got back once that channel had closed.
fn unread_turn_steering(
    turn_steering_rx: &mut tokio::sync::mpsc::Receiver<SteeringInput>,
    returned: Vec<String>,
) -> Vec<String> {
    let mut unread = Vec::new();
    while let Ok(input) = turn_steering_rx.try_recv() {
        unread.push(input.into_text());
    }
    unread.extend(returned);
    unread
}

/// Scalar inputs to build a done-frame JSON.
/// `usage_by_provider` is kept as a separate arg (different concern).
/// `cost_usd` is derived as the sum of `usage_by_provider[*].cost_usd`,
/// which includes ALL billable attempts (accepted + rejected).
#[derive(Debug, Clone)]
struct DoneFrameMeta<'a> {
    full_response: &'a str,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    tokens_used: Option<u64>,
    cost_usd: Option<f64>,
    model: &'a str,
    provider: &'a str,
    provider_ref: &'a str,
    max_context_tokens: u64,
    model_context_window: Option<u64>,
    last_input_tokens: Option<u64>,
    last_serving_provider_ref: Option<&'a str>,
    last_serving_model: Option<&'a str>,
}

/// Build the `done`-frame JSON.
/// `provider` carries the full configured `<type>.<alias>` ref, matching the
/// long-standing wire semantic; `provider_ref` carries the serving identity
/// resolved from usage events (falling back to the turn-start provider).
fn build_done_frame_json(
    meta: &DoneFrameMeta,
    usage_by_provider: &[ProviderUsageEntry],
) -> serde_json::Value {
    let mut done = serde_json::json!({
        "type": "done",
        "full_response": meta.full_response,
        "input_tokens": meta.input_tokens,
        "output_tokens": meta.output_tokens,
        "tokens_used": meta.tokens_used,
        "cost_usd": meta.cost_usd,
        "model": meta.model,
        "provider": meta.provider,
        "provider_ref": meta.provider_ref,
        "max_context_tokens": meta.max_context_tokens,
        "last_input_tokens": meta.last_input_tokens,
        "last_serving_provider_ref": meta.last_serving_provider_ref,
        "last_serving_model": meta.last_serving_model,
        "usage_by_provider": usage_by_provider.iter().map(|e| serde_json::json!({
            "provider_ref": e.provider_ref,
            "model": e.model,
            "input_tokens": e.input_tokens,
            "output_tokens": e.output_tokens,
            "cached_input_tokens": e.cached_input_tokens,
            "cost_usd": e.cost_usd,
        })).collect::<Vec<_>>(),
    });
    if let Some(window) = meta.model_context_window {
        done["model_context_window"] = serde_json::Value::from(window);
    }
    done
}

/// After a completed turn, ask for a generated title for an unnamed, untitled
/// session, in the background, so the conversation picker can say what it is
/// about. `served` is the provider reference and model that served the
/// turn's final call; an agent's `summary_provider` takes precedence.
fn request_session_title(
    state: &AppState,
    agent: &zeroclaw_runtime::agent::Agent,
    session_id: &str,
    session_key: &str,
    agent_alias: &str,
    served: (&str, &str),
    title_settled: &mut bool,
) {
    let (served_provider_ref, served_model) = served;
    let (titles_enabled, route) = {
        let config = state.config.read();
        (
            config.gateway.session_titles,
            crate::session_title::TitleRoute::for_turn(
                &config,
                agent_alias,
                served_provider_ref,
                served_model,
            ),
        )
    };
    // The durable transcript's user turns, read in place. A trimmed history
    // opens with a synthetic breadcrumb, not the user's words.
    let user_messages = agent
        .history()
        .iter()
        .filter_map(|message| match message {
            zeroclaw_providers::ConversationMessage::Chat(chat) if chat.role != "system" => {
                Some(chat)
            }
            _ => None,
        })
        .skip(usize::from(agent.history_has_trim_breadcrumb()))
        .filter(|chat| chat.role == "user")
        .map(|chat| chat.content.as_str());
    let plan = crate::session_title::plan_title(
        titles_enabled,
        state.session_backend.as_ref(),
        session_key,
        session_id,
        user_messages,
        route,
    );
    match plan {
        crate::session_title::TitlePlan::Request(request) => {
            *title_settled = true;
            let live_config = state.config.clone();
            let events = state.event_tx.clone();
            zeroclaw_spawn::spawn!(async move {
                let config = live_config.read().clone();
                request.run(&config, &events).await;
            });
        }
        crate::session_title::TitlePlan::Done => *title_settled = true,
        crate::session_title::TitlePlan::NotYet => {}
    }
}

/// Process a single chat message through the agent and send the response.
/// Uses [`Agent::turn_streamed`] so that intermediate text chunks, tool calls,
/// and tool results are forwarded to the WebSocket client in real time.
///
/// Every frame is also mirrored into the session's [`crate::ws_hub::TurnHub`],
/// so a socket that reconnects mid-turn replays the turn so far and streams
/// the rest. The socket is a viewer of the turn, not its owner: once the client
/// goes away `client_gone` is set, the turn still runs to completion and is
/// persisted, and the caller should stop servicing the socket after the turns
/// it is chaining.
///
/// Returns the steering the turn left unread, joined, to run as the next turn.
#[expect(
    clippy::too_many_arguments,
    reason = "socket halves, approvals, hub, steering, ping timer and watermark are separate borrows"
)]
async fn process_chat_message(
    state: &AppState,
    agent: &mut zeroclaw_runtime::agent::Agent,
    sender: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    receiver: &mut futures_util::stream::SplitStream<WebSocket>,
    approval_event_rx: &mut tokio::sync::mpsc::Receiver<WsChannelEvent>,
    pending_approvals: &PendingApprovals,
    pending_asks: &PendingAsks,
    ask_capable: bool,
    ping_interval: &mut Option<tokio::time::Interval>,
    ws_memory: &Option<Arc<dyn zeroclaw_memory::Memory>>,
    // Transcript generation and length this connection's history reflects;
    // refreshed under the session permit before the turn, advanced by its writes.
    persisted_watermark: &mut PersistedWatermark,
    // Set once this connection has asked for the session's generated title,
    // or found it named or titled already, so each socket asks at most once.
    title_settled: &mut bool,
    content: &str,
    session_key: &str,
    session_id: &str,
    // Transport-authenticated approval subject (paired-token hash), threaded so a
    // mid-turn SOP approval frame carries the same identity as the top-level path.
    auth_subject: Option<&str>,
    // Per-session turn hub: every frame is mirrored here so a socket that
    // reconnects mid-turn can replay it and stream the rest live.
    hub: &Arc<crate::ws_hub::TurnHub>,
    // The session's steering channel for the turns this socket runs. Every
    // steer, this socket's or a resumed socket's, goes through `TurnHub::steer`.
    steering_tx: &tokio::sync::mpsc::Sender<String>,
    steering_rx: &mut tokio::sync::mpsc::Receiver<String>,
    // Set once the client has gone away (close frame, transport error, end of
    // stream, or a failed or stalled write); carried across chained turns.
    client_gone: &mut bool,
    // The dashboard session that opened the socket, if one did.
    session: &mut Option<crate::dashboard_session::SessionWatch>,
    // The socket is a local admin's: resume-only, and its alert turns carry their files.
    local_admin: bool,
    // `content` is steering an earlier turn left unread, chained behind it on the hub.
    chained: bool,
) -> Option<String> {
    use futures_util::StreamExt as _;
    use zeroclaw_runtime::agent::TurnEvent;

    let signed_in = session.is_some();

    // A local admin never runs a turn that would recreate a deleted session.
    if local_admin
        && let Some(ref backend) = state.session_backend
        && let Some((frame, _)) = local_admin_session_refusal(backend.as_ref(), session_key)
    {
        refuse_turn(
            hub,
            sender,
            client_gone,
            steering_rx,
            content,
            chained,
            &frame,
        )
        .await;
        return None;
    }

    // The callers judge a socket's own prompt before it runs; steering chained
    // behind a turn is judged here, so a message that steered a turn before the
    // agent was disabled is refused rather than run as the next turn.
    {
        let (alias, _, _) = agent.attribution_fields();
        if !live_agent_takes_turns(state, &alias) {
            let frame = agent_not_dispatchable_frame(&alias);
            refuse_turn(
                hub,
                sender,
                client_gone,
                steering_rx,
                content,
                chained,
                &frame,
            )
            .await;
            return None;
        }
    }

    // The caller holds the session permit, which every gateway transcript
    // writer takes. A socket that connected while a detached turn was still
    // running, that watched another socket's turn, or whose session was
    // deleted and recreated since, seeded its history from a transcript that
    // has since moved; rebuild from the persisted transcript (with its tool
    // context) before running on the stale snapshot.
    if let Some(ref backend) = state.session_backend {
        let keep_tool_context_turns = {
            let (agent_alias, _, _) = agent.attribution_fields();
            state
                .config
                .read()
                .effective_keep_tool_context_turns(&agent_alias)
        };
        match refresh_history_if_advanced(
            backend.as_ref(),
            &state.session_queue,
            agent,
            session_key,
            keep_tool_context_turns,
            persisted_watermark,
        ) {
            Ok(trim_event) => {
                if let Some(frame) = trim_event.and_then(history_trimmed_frame_for) {
                    send_turn_frame(sender, client_gone, Message::Text(frame.to_string().into()))
                        .await;
                }
            }
            Err(()) => {
                let err = restore_unavailable_frame();
                refuse_turn(
                    hub,
                    sender,
                    client_gone,
                    steering_rx,
                    content,
                    chained,
                    &err,
                )
                .await;
                return None;
            }
        }
    }

    let (turn_alias, turn_provider, turn_model) = agent.attribution_fields();
    let provider_label = turn_provider.clone();
    let cost_tracking_context = state.cost_tracker.as_ref().map(|tracker| {
        let config = state.config.read();
        let pricing = zeroclaw_runtime::agent::cost::build_model_provider_pricing(&config);
        zeroclaw_runtime::agent::cost::ToolLoopCostTrackingContext::new(
            tracker.clone(),
            Arc::new(pricing),
        )
        .with_agent_alias(&turn_alias)
    });
    let turn_usage = state.cost_tracker.as_ref().map(|_| {
        Arc::new(parking_lot::Mutex::new(
            zeroclaw_runtime::agent::cost::TurnUsage::default(),
        ))
    });

    // Broadcast agent_start event
    let _ = state.event_tx.send(serde_json::json!({
        "type": "agent_start",
        "model_provider": provider_label,
        "model": turn_model,
    }));

    // Set session state to running
    let turn_id = uuid::Uuid::new_v4().to_string();
    // Sends to the viewer unless its signed-in session ends first; a failed or stalled write detaches it.
    macro_rules! send_to_viewer {
        ($message:expr) => {
            if !*client_gone {
                match tokio::time::timeout(
                    Duration::from_secs(5),
                    send_unless_lost(&mut *sender, $message, &mut *session, state),
                )
                .await
                {
                    Ok(Sent::Delivered) => {}
                    Ok(Sent::SessionLost(code)) => {
                        end_session_mid_turn(
                            session_key,
                            &turn_id,
                            pending_approvals,
                            pending_asks,
                        );
                        *session = None;
                        close_with(
                            &mut *sender,
                            &mut *receiver,
                            code,
                            "dashboard session ended",
                        )
                        .await;
                        *client_gone = true;
                    }
                    Ok(Sent::PeerGone) | Err(_) => {
                        detach_mid_turn(session_key, &turn_id, pending_approvals, pending_asks);
                        *session = None;
                        *client_gone = true;
                    }
                }
            }
        };
    }
    // Windows the post-turn render lookup (`render_delivery`) to receipts begun
    // during this turn; unix seconds because that is what the receipts carry.
    let turn_started_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if let Some(ref backend) = state.session_backend {
        let _ = backend.set_session_state(session_key, "running", Some(&turn_id));
    }

    // ── Cancellation token lifecycle ─────────────────────────────
    // Create a token before the turn starts so the abort endpoint
    // can cancel it. Remove it after the turn completes regardless
    // of outcome (normal, error, or cancelled). Registration uses the
    // process-local cancellation key shared with the webhook SSE transport,
    // while persistence stays on the raw transcript key.
    let cancel_token = Arc::new(tokio_util::sync::CancellationToken::new());
    register_cancel_token(
        &state.cancel_tokens,
        &gateway_cancel_key(session_id),
        Arc::clone(&cancel_token),
    );

    // Channel for streaming turn events from the agent.
    let (event_tx, mut event_rx) = tokio::sync::mpsc::channel::<TurnEvent>(64);

    // Open this turn on the session hub: reset the replay buffer, mark running,
    // and expose the steering channel so a resumed socket can steer too.
    hub.begin(steering_tx.clone());
    // The agent reads `SteeringInput` from a channel of its own for this turn
    // and closes it when its turn body exits, so nothing is accepted after its
    // last read. Steering still arrives on the hub's channel: the forward loop
    // below pumps it across, stamped with the gateway's ingress facts, and what
    // the agent never read is recovered after the turn
    // (`unread_turn_steering`), so it runs as the next turn or is refused.
    let (turn_steering_tx, mut turn_steering_rx) = tokio::sync::mpsc::channel::<SteeringInput>(32);
    let mut returned_steering: Vec<String> = Vec::new();
    let mut steering_pump_open = true;

    let content_owned = content.to_string();
    let session_key_owned = session_key.to_string();
    // The shared Agent turn boundary owns safeguard attribution and returns it
    // alongside the undecorated transcript. This transport only renders the
    // typed result as a standalone WS frame.
    let turn_fut = Box::pin(async {
        use ::zeroclaw_log::Instrument as _;
        let span = ::zeroclaw_log::info_span!(
            target: "zeroclaw_log_internal_scope",
            "zeroclaw_scope",
            session_key = %session_key_owned,
            agent_alias = %turn_alias,
            model_provider = %turn_provider,
            model = %turn_model,
            channel = WS_CHANNEL_KEY,
        );
        zeroclaw_runtime::agent::loop_::scope_session_key(
            Some(session_key_owned.clone()),
            zeroclaw_runtime::agent::cost::TOOL_LOOP_TURN_USAGE.scope(
                turn_usage.clone(),
                zeroclaw_runtime::agent::cost::TOOL_LOOP_COST_TRACKING_CONTEXT.scope(
                    cost_tracking_context.clone(),
                    agent
                        .turn_streamed_with_steering_state(
                            &content_owned,
                            event_tx,
                            Some(cancel_token.as_ref().clone()),
                            Some(&mut turn_steering_rx),
                        )
                        .instrument(span),
                ),
            ),
        )
        .await
    });

    // Drive both futures concurrently: the agent turn produces events
    // and we relay them over WebSocket. Track streamed chunks so we
    // can reconstruct partial content on cancellation.
    let mut accumulated_text = String::new();
    // Thinking streamed since the turn's last tool call.
    let mut final_thinking = String::new();

    // Aggregate token usage across all LLM calls in this turn.
    // The agent emits TurnEvent::Usage once per LLM call when the provider
    // surfaces usage; we sum to produce a single done-frame total.
    // `UsageFold` holds both the billing aggregation (every billable attempt,
    // including rejected ones) and the accepted-serving snapshot (accepted
    // events only) that the done/cancel frames render.
    let mut usage_fold = UsageFold::default();
    let mut context_display = ContextDisplay::default();

    // The socket is a viewer of the turn, not its owner. Once the client is
    // gone (close frame, transport error, end of stream, or a failed or
    // stalled write) this loop stops touching the socket but keeps draining
    // `event_rx`, and keeps mirroring every frame into the hub, so the agent
    // runs to completion, persists its real response, and a reconnecting
    // socket can resume it. Only the explicit abort path (`cancel_token`,
    // reached through `POST /api/sessions/{id}/abort`) cancels a turn. The
    // socket arms are disabled once the client is gone rather than
    // `continue`d, because re-polling a closed receiver hot-loops the select
    // and starves the abort endpoint (#6514).
    let forward_fut = async {
        let mut cancel_drained = false;
        loop {
            tokio::select! {
                biased;
                _ = cancel_token.cancelled(), if !cancel_drained => {
                    let drained: Vec<_> = pending_approvals.lock().drain().collect();
                    drop(drained);
                    pending_asks.lock().clear();
                    cancel_drained = true;
                    // Fall through; the agent loop will now wake from the
                    // approval await, see the cancel token, and propagate
                    // a ToolLoopCancelled error which closes event_rx and
                    // breaks this loop on the `event_rx.recv()` arm below.
                }
                // The signed-in dashboard session behind this socket ended or lost its access.
                code = crate::dashboard_session::session_lost(&mut *session, state), if !*client_gone => {
                    end_session_mid_turn(session_key, &turn_id, pending_approvals, pending_asks);
                    *session = None;
                    close_with(&mut *sender, &mut *receiver, code, "dashboard session ended").await;
                    *client_gone = true;
                }
                // Outbound approval prompts must win races against both streamed
                // agent events and inbound WebSocket frames. Previously
                // `receiver.next()` was listed first in this biased select; any
                // ready activity on the socket (including control frames that
                // complete without yielding) could repeatedly preempt
                // `approval_event_rx`, so clients saw many `tool_call` frames but
                // never received `approval_request`. See gateway WS handler docs.
                channel_event = approval_event_rx.recv() => {
                    let Some(event) = channel_event else { continue };
                    match event {
                        WsChannelEvent::Approval { .. } => {
                            let frame = event.frame();
                            send_to_viewer!(Message::Text(frame.to_string().into()));
                            // Mirror to the session hub even if this socket is gone:
                            // the prompt stays parked there, so a reconnecting socket
                            // replays it and can still answer it.
                            hub.push(&frame);
                        }
                        // A question or message only this socket can answer or
                        // read. Nobody can: no viewer, or a question queued by a
                        // turn that is being aborted. Fail it now, not at the
                        // timeout.
                        _ if *client_gone
                            || (cancel_drained && matches!(event, WsChannelEvent::Ask { .. })) =>
                        {
                            event.discard(pending_approvals, pending_asks);
                        }
                        _ => {
                            let frame = event.frame();
                            send_to_viewer!(Message::Text(frame.to_string().into()));
                            if *client_gone {
                                event.discard(pending_approvals, pending_asks);
                            } else {
                                event.delivered();
                            }
                        }
                    }
                }
                _ = tick_websocket_ping(ping_interval), if !*client_gone => {
                    send_to_viewer!(Message::Ping(Vec::new().into()));
                }
                event_opt = event_rx.recv() => {
                    let Some(event) = event_opt else { break };
                    context_display.observe(&event);
                    let ws_msg = match event {
                        usage_event @ TurnEvent::Usage { .. } => {
                            // The fold below is the production event path under
                            // test (see UsageFold regression tests): billing
                            // aggregates every billable attempt while the
                            // accepted-serving snapshot advances on accepted
                            // events only.
                            usage_fold.apply(usage_event);
                            continue;
                        }
                        TurnEvent::Chunk { ref delta } => {
                            accumulated_text.push_str(delta);
                            serde_json::json!({ "type": "chunk", "content": delta })
                        }
                        TurnEvent::Thinking { delta } => {
                            final_thinking.push_str(&delta);
                            serde_json::json!({ "type": "thinking", "content": delta })
                        }
                        TurnEvent::ToolCall { id, name, args } => {
                            final_thinking.clear();
                            serde_json::json!({ "type": "tool_call", "id": id, "name": name, "args": args })
                        }
                        TurnEvent::ToolResult {
                            id, name, output, ..
                        } => {
                            serde_json::json!({ "type": "tool_result", "id": id, "name": name, "output": output })
                        }
                        TurnEvent::ApprovalRequest {
                            request_id,
                            tool_name,
                            arguments_summary,
                            arguments,
                            timeout_secs,
                        } => approval_request_frame(
                            &request_id,
                            &tool_name,
                            &arguments_summary,
                            arguments,
                            timeout_secs,
                        ),
                        TurnEvent::HistoryTrimmed {
                            dropped_messages,
                            dropped_turns,
                            kept_turns,
                            reason,
                            token_budget,
                            tokens_before,
                            tokens_after,
                            tokens_before_source,
                            tokens_after_source,
                            unsatisfiable_floor,
                            retained_context: _,
                        } => history_trimmed_ws_frame(
                            dropped_messages,
                            dropped_turns,
                            kept_turns,
                            &reason,
                            token_budget,
                            tokens_before,
                            tokens_after,
                            tokens_before_source.map(|s| s.as_str()),
                            tokens_after_source.map(|s| s.as_str()),
                            unsatisfiable_floor,
                        ),
                        TurnEvent::Plan { entries } => serde_json::json!({
                            "type": "plan",
                            "entries": entries,
                        }),
                        _ => continue,
                    };
                    send_to_viewer!(Message::Text(ws_msg.to_string().into()));
                    // Mirror to the session hub regardless of this socket's
                    // liveness, so the full turn is available for reconnect
                    // replay. push() ignores non-replayable frame types.
                    hub.push(&ws_msg);
                }
                steer = steering_rx.recv(), if steering_pump_open && turn_steering_tx.capacity() > 0 => {
                    // `steering_tx` outlives the turn, so the hub's channel does
                    // not end here; stop pumping if it ever does.
                    let Some(content) = steer else {
                        steering_pump_open = false;
                        continue;
                    };
                    if let Err(refused) = turn_steering_tx.try_send(gateway_steering_input(content)) {
                        // The agent closed its steering when its turn body exited.
                        // Keep this message for the post-turn drain and leave
                        // anything queued after it on the hub, in order.
                        returned_steering.push(refused.into_inner().into_text());
                        steering_pump_open = false;
                    }
                }
                client_msg = receiver.next(), if !*client_gone => {
                    let text = match classify_client_frame(client_msg) {
                        ClientFrame::Text(text) => text,
                        // Keepalive: answer a client ping mid-turn so the
                        // socket is not torn down while a long turn runs.
                        ClientFrame::Ping(payload) => {
                            send_to_viewer!(Message::Pong(payload));
                            continue;
                        }
                        // Pong/binary resolve without any await; yield so a
                        // chatty client cannot spin this loop and starve the
                        // approval/event branches above.
                        ClientFrame::Ignore => {
                            tokio::task::yield_now().await;
                            continue;
                        }
                        ClientFrame::Gone => {
                            // Let the turn finish and be stored; the next
                            // connection backfills it, or resumes it through
                            // the hub while it is still running.
                            *client_gone = true;
                            *session = None;
                            detach_mid_turn(session_key, &turn_id, pending_approvals, pending_asks);
                            continue;
                        }
                    };
                    if let Err(code) = crate::dashboard_session::session_admits_now(&mut *session, state).await {
                        end_session_mid_turn(session_key, &turn_id, pending_approvals, pending_asks);
                        *session = None;
                        close_with(&mut *sender, &mut *receiver, code, "dashboard session ended").await;
                        *client_gone = true;
                        continue;
                    }
                    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&text) else {
                        let err = serde_json::json!({
                            "type": "error",
                            "message": "Invalid JSON. Send {\"type\":\"message\",\"content\":\"your text\"}",
                            "code": "INVALID_JSON"
                        });
                        send_to_viewer!(Message::Text(err.to_string().into()));
                        continue;
                    };
                    match parsed["type"].as_str() {
                        // Only an `ask_user` client has this frame type; for
                        // others it falls through to the ignored kinds.
                        Some("ask_response") if ask_capable => {
                            if let Some(err) = handle_ws_ask_response(&parsed, pending_asks) {
                                send_to_viewer!(Message::Text(err.to_string().into()));
                            }
                        }
                        Some("approval_response") => {
                            // A SOP-kind frame is a gate resolution (keyed by run_id),
                            // not a tool-prompt response (keyed by request_id). Resolve
                            // it here too so it is answered mid-turn instead of being
                            // silently dropped on the request_id path below.
                            if handle_ws_sop_frame(
                                &parsed,
                                state,
                                session_id,
                                auth_subject,
                                &mut *sender,
                            )
                            .await
                            {
                                continue;
                            }
                            let request_id = parsed["request_id"].as_str().unwrap_or("");
                            let decision = match parsed["decision"].as_str().unwrap_or("") {
                                "approve" => Some(ChannelApprovalResponse::Approve),
                                "always" => Some(ChannelApprovalResponse::AlwaysApprove),
                                "deny" => Some(ChannelApprovalResponse::Deny),
                                _ => None,
                            };
                            if request_id.is_empty() || decision.is_none() {
                                tokio::task::yield_now().await;
                                continue;
                            }
                            if let Some(tx) = pending_approvals.lock().remove(request_id) {
                                let _ = tx.send(decision.expect("checked above"));
                            } else {
                                ::zeroclaw_log::record!(DEBUG, ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note).with_attrs(::serde_json::json!({"request_id": request_id})), "approval_response with no matching pending request (mid-turn)");
                            }
                        }
                        Some("message") => {
                            let content = parsed["content"].as_str().unwrap_or("").to_string();
                            if content.is_empty() {
                                let err = serde_json::json!({
                                    "type": "error",
                                    "message": "Message content cannot be empty",
                                    "code": "EMPTY_CONTENT"
                                });
                                send_to_viewer!(Message::Text(err.to_string().into()));
                                continue;
                            }
                            if let Err(refused) = hub.steer(content) {
                                let err = steering_refused_frame(&refused);
                                send_to_viewer!(Message::Text(err.to_string().into()));
                            }
                        }
                        // Ignored mid-turn frame kinds resolve without an await;
                        // yield so we never spin tightly on them while approval
                        // events are waiting on the branches above.
                        _ => {
                            tokio::task::yield_now().await;
                        }
                    }
                }
            }
        }
    };

    let (result, ()) = tokio::join!(turn_fut, forward_fut);
    // Resolved from live config when the turn is stored, like every runtime knob.
    let tool_context_limits = || {
        crate::session_tool_context::ToolContextLimits::for_agent(&state.config.read(), &turn_alias)
    };

    // ── Remove cancel token (turn finished) ──────────────────────
    remove_cancel_token_if_current(
        &state.cancel_tokens,
        &gateway_cancel_key(session_id),
        &cancel_token,
    );

    // Steering that reached this turn's own channel but was never read; what
    // is still queued on the hub is drained under its lock when the turn ends.
    let unread_steering = unread_turn_steering(&mut turn_steering_rx, returned_steering);

    // Check if this turn was cancelled. `turn_streamed` propagates
    // `ToolLoopCancelled` through anyhow, so we detect it here.
    let was_cancelled = match &result {
        Err(e) => zeroclaw_runtime::agent::loop_::is_tool_loop_cancelled(&e.error),
        Ok(_) => false,
    };

    if was_cancelled {
        if let Some(ref backend) = state.session_backend
            && backend.session_exists(session_key)
        {
            // Store what the turn got through: its finished messages and tool
            // context, then the partial reply with the interrupted marker when
            // the turn produced no assistant message of its own.
            let mut appended = 0;
            let needs_marker = match &result {
                Err(error) if !error.new_messages.is_empty() => {
                    appended += persist_conversation_messages(
                        backend.as_ref(),
                        session_key,
                        &error.new_messages,
                        tool_context_limits(),
                    );
                    !has_assistant_chat_message(&error.new_messages)
                }
                _ => true,
            };
            if needs_marker {
                let marker =
                    zeroclaw_runtime::i18n::get_required_cli_string("turn-interrupted-by-user");
                let truncated = if accumulated_text.is_empty() {
                    marker
                } else {
                    format!("{accumulated_text}\n\n{marker}")
                };
                let assistant_msg = zeroclaw_providers::ChatMessage::assistant(&truncated);
                // Re-check before the raw append — the user can delete the
                // session between the outer check and here;
                // `persist_conversation_messages` already re-checks internally.
                if backend.session_exists(session_key)
                    && backend.append(session_key, &assistant_msg).is_ok()
                {
                    appended += 1;
                }
            }
            *persisted_watermark = note_own_transcript_write(
                &state.session_queue,
                session_key,
                *persisted_watermark,
                appended,
            );
        }

        // Refuse the steering this turn never read, here and on every resumed
        // socket, then inform the client the turn was aborted.
        let aborted = serde_json::json!({ "type": "aborted" });
        refuse_unread_steering(hub, sender, client_gone, steering_rx, unread_steering).await;
        send_turn_frame(
            sender,
            client_gone,
            Message::Text(aborted.to_string().into()),
        )
        .await;
        // End the turn on the hub: fan the terminal frame out to any resumed
        // socket and clear the replay buffer.
        hub.finish(&aborted);

        if let Some(ref backend) = state.session_backend
            && backend.session_exists(session_key)
        {
            let _ = backend.set_session_state(session_key, "idle", None);
            crate::session_events::emit_session_event_from_backend(
                state,
                crate::session_events::SessionEventKind::Update,
                session_key,
            );
        }

        // Broadcast agent_end event
        let cancel_model = usage_fold.last_model.as_deref().unwrap_or(&turn_model);
        let cancel_provider_ref = usage_fold
            .last_provider_ref
            .as_deref()
            .unwrap_or(&provider_label);
        let _ = state.event_tx.send(serde_json::json!({
            "type": "agent_end",
            "model_provider": &provider_label,
            "model": cancel_model,
            "provider_ref": cancel_provider_ref,
        }));

        // Trace the cancelled turn so the doctor / replay tool sees it
        // alongside successful turns.follow-through.
        ::zeroclaw_log::record!(
            INFO,
            ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Cancel)
                .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                .with_attrs(::serde_json::json!({
                    "model_provider": &provider_label,
                    "model": cancel_model,
                    "provider_ref": cancel_provider_ref,
                    "session_key": session_key,
                    "reason": "interrupted by user",
                    "cancelled": true,
                    "trace_id": turn_id,
                })),
            "gateway_ws_turn"
        );

        return None;
    }

    match result {
        Ok(mut outcome) => {
            let alerted = if local_admin && !chained && crate::render_alert::is_alert(content) {
                let roots = crate::render_alert::delivery_roots(
                    &state.config.read(),
                    &turn_alias,
                    session_key,
                );
                crate::render_alert::alerted_files(content, &roots)
            } else {
                crate::render_alert::AlertFiles::default()
            };
            let protected: Vec<String> = alerted.files.iter().map(|f| f.path.clone()).collect();
            // The receipts, not the model, decide which render files this reply
            // attaches — before it is persisted and before `done` carries it.
            crate::render_delivery::reconcile(
                session_key,
                turn_started_unix,
                &mut outcome.response,
                &mut outcome.new_messages,
                &protected,
            )
            .await;
            let added = crate::render_alert::ensure_markers(
                &alerted.files,
                &mut outcome.response,
                &mut outcome.new_messages,
            );
            if !added.is_empty() || !alerted.refused.is_empty() {
                ::zeroclaw_log::record!(
                    INFO,
                    ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note)
                        .with_attrs(::serde_json::json!({
                            "session_key": session_key,
                            "added": added,
                            "refused": alerted.refused,
                        })),
                    "render alert markers ensured"
                );
            }
            if let Some(ref backend) = state.session_backend {
                let appended = persist_turn(
                    backend.as_ref(),
                    session_key,
                    &outcome.new_messages,
                    &final_thinking,
                    tool_context_limits(),
                );
                *persisted_watermark = note_own_transcript_write(
                    &state.session_queue,
                    session_key,
                    *persisted_watermark,
                    appended,
                );
            }

            // Fire-and-forget memory consolidation so facts from WS sessions
            // are extracted to long-term memory (Daily + Core categories).
            if state.auto_save {
                if let Some(mem) = ws_memory.clone() {
                    // Read the live provider/model AFTER the turn: a
                    // mid-session model switch replaces the agent's active
                    // provider and model together (without touching the
                    // agent's configured default), and consolidation must
                    // follow the pair that actually finished the turn — the
                    // same pairing the channel orchestrator hands to its
                    // consolidation, instead of the gateway-wide boot
                    // default.
                    let (live_provider_ref, live_model) = {
                        let (_, provider_ref, model) = agent.attribution_fields();
                        (provider_ref, model)
                    };
                    let memory_config = state.config.read().memory.clone();
                    let user_msg = content.to_string();
                    let assistant_resp = outcome.response.clone();
                    let live_config = state.config.clone();
                    zeroclaw_spawn::spawn!(async move {
                        let config = live_config.read().clone();
                        let Some((model_provider, model, temperature)) =
                            ws_consolidation_model(&config, &live_provider_ref, &live_model)
                        else {
                            ::zeroclaw_log::record!(
                                DEBUG,
                                ::zeroclaw_log::Event::new(
                                    module_path!(),
                                    ::zeroclaw_log::Action::Note
                                ),
                                "WS memory consolidation skipped"
                            );
                            return;
                        };
                        if let Err(e) = zeroclaw_memory::consolidation::consolidate_turn(
                            model_provider.as_ref(),
                            &model,
                            temperature,
                            mem.as_ref(),
                            &memory_config,
                            &user_msg,
                            &assistant_resp,
                        )
                        .await
                        {
                            ::zeroclaw_log::record!(
                                DEBUG,
                                ::zeroclaw_log::Event::new(
                                    module_path!(),
                                    ::zeroclaw_log::Action::Note
                                )
                                .with_attrs(::serde_json::json!({"error": format!("{}", e)})),
                                "WS memory consolidation skipped"
                            );
                        }
                    });
                } else {
                    ::zeroclaw_log::record!(
                        DEBUG,
                        ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Note),
                        "WS memory consolidation skipped"
                    );
                }
            }

            let total_tokens = usage_fold.total_tokens();
            // Deterministic ordering: sort by (provider_ref, model) so the wire
            // format is stable (avoids flaky assertions in tests). cost_usd is
            // summed over this sorted vector — never over the HashMap directly —
            // so float accumulation order (and the emitted total) is stable.
            let usage_by_provider_vec = usage_fold.take_sorted_entries();
            // cost_usd is the sum of all billable attempts' cost_usd from
            // usage_by_provider (which now includes rejected attempts). This makes
            // the breakdown the single source of truth.
            let cost_usd = UsageFold::total_cost_usd(&usage_by_provider_vec);

            let active_provider = outcome.provider_name.clone();
            let active_model = outcome.model.clone();
            // The route that actually served the FINAL call is authoritative for
            // the terminal frame (see `done_frame_context_limits`). Resolve from
            // the final route only when no call was served (e.g. a cache hit).
            let fallback_limits = outcome
                .final_context_limits
                .is_none()
                .then(|| agent.context_limits_for_route(&active_provider, &active_model));
            let (max_context_tokens, model_context_window) = done_frame_context_limits(
                outcome.final_context_limits,
                usage_fold.last_context_token_budget,
                usage_fold.last_model_context_window,
                fallback_limits,
            );
            let effective_model = usage_fold.last_model.as_deref().unwrap_or(&active_model);
            let provider_ref_full = usage_fold
                .last_provider_ref
                .as_deref()
                .unwrap_or(&active_provider);
            let meta = DoneFrameMeta {
                full_response: &outcome.response,
                input_tokens: usage_fold.total_input_tokens,
                output_tokens: usage_fold.total_output_tokens,
                tokens_used: total_tokens,
                cost_usd,
                model: effective_model,
                provider: &provider_label,
                provider_ref: provider_ref_full,
                max_context_tokens,
                model_context_window,
                last_input_tokens: usage_fold.last_input_tokens,
                last_serving_provider_ref: usage_fold.last_provider_ref.as_deref(),
                last_serving_model: usage_fold.last_model.as_deref(),
            };
            // Surface an at-most-one safety-safeguard downgrade notice just
            // before the terminal `done` frame, so the web chat shows the
            // silent model switch the same way the messaging channels append a
            // footer. Display-only: emitted as its own frame, never added to
            // `outcome.new_messages`, so it is not persisted into the session
            // transcript. Privacy: only the model names cross the wire — the
            // classifier `category` (and any refusal explanation) never do.
            let safeguard_notice = outcome.safeguard_fallback.as_ref();
            let mut done = build_done_frame_json(&meta, &usage_by_provider_vec);
            add_trim_to_done(&context_display, &mut done);
            for frame in success_terminal_ws_frames(safeguard_notice, done.clone()) {
                send_to_viewer!(Message::Text(frame.to_string().into()));
                // The display-only notice reaches resumed sockets live too;
                // `done` itself ends (or chains) the turn on the hub below.
                if frame["type"] != "done" {
                    hub.announce(&frame);
                }
            }
            // End the turn on the hub: any resumed socket sees `done` and the
            // replay buffer is cleared.
            let next = finish_or_chain_admitted(
                hub,
                &done,
                steering_rx,
                unread_steering,
                signed_in,
                client_gone,
                session,
                state,
                sender,
                receiver,
            )
            .await;

            if !*title_settled {
                request_session_title(
                    state,
                    agent,
                    session_id,
                    session_key,
                    &turn_alias,
                    (provider_ref_full, effective_model),
                    title_settled,
                );
            }

            // Set session state to idle
            if let Some(ref backend) = state.session_backend {
                let _ = backend.set_session_state(session_key, "idle", None);
                // Post-persist metadata refresh for the dashboard: the frame
                // re-reads message_count so it reflects this turn's appends.
                crate::session_events::emit_session_event_from_backend(
                    state,
                    crate::session_events::SessionEventKind::Update,
                    session_key,
                );
            }

            // Broadcast agent_end event
            let _ = state.event_tx.send(serde_json::json!({
                "type": "agent_end",
                "model_provider": &provider_label,
                "model": effective_model,
                "provider_ref": provider_ref_full,
            }));

            // Append a runtime-trace.jsonl record so a `zeroclaw doctor`
            // sweep sees gateway WS turns alongside channel and CLI turns.
            ::zeroclaw_log::record!(
                INFO,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Complete)
                    .with_outcome(::zeroclaw_log::EventOutcome::Success)
                    .with_attrs(::serde_json::json!({
                        "model_provider": &provider_label,
                        "model": effective_model,
                        "provider_ref": provider_ref_full,
                        "session_key": session_key,
                        "input_tokens": usage_fold.total_input_tokens,
                        "output_tokens": usage_fold.total_output_tokens,
                        "tokens_used": total_tokens,
                        "cost_usd": cost_usd,
                        "last_input_tokens": usage_fold.last_input_tokens,
                        "trace_id": turn_id,
                    })),
                "gateway_ws_turn"
            );
            next
        }
        Err(e) => {
            if let Some(ref backend) = state.session_backend
                && !e.new_messages.is_empty()
            {
                let appended = persist_conversation_messages(
                    backend.as_ref(),
                    session_key,
                    &e.new_messages,
                    tool_context_limits(),
                );
                *persisted_watermark = note_own_transcript_write(
                    &state.session_queue,
                    session_key,
                    *persisted_watermark,
                    appended,
                );
            }

            // Set session state to error
            if let Some(ref backend) = state.session_backend {
                let _ = backend.set_session_state(session_key, "error", Some(&turn_id));
            }

            ::zeroclaw_log::record!(
                ERROR,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                    .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                    .with_attrs(::serde_json::json!({"error": format!("{}", e.error)})),
                "Agent turn failed"
            );
            let user_message =
                zeroclaw_runtime::agent::terminal_completion_error_message(&e.error, None);
            let err = if *client_gone {
                ws_turn_failure_frame(
                    &e.error.to_string(),
                    user_message.as_deref(),
                    user_message.is_some(),
                )
            } else {
                send_ws_turn_failure(sender, &e.error, user_message.as_deref()).await
            };
            // End the turn on the hub with the same error frame the socket got.
            let next = finish_or_chain_admitted(
                hub,
                &err,
                steering_rx,
                unread_steering,
                signed_in,
                client_gone,
                session,
                state,
                sender,
                receiver,
            )
            .await;

            // Broadcast error event
            let _ = state.event_tx.send(serde_json::json!({
                "type": "error",
                "component": "ws_chat",
                "message": err["message"],
            }));

            // Trace the failed turn so the doctor / replay tool sees the
            // failure mode and the turn_id can be cross-referenced with
            // costs.jsonl.follow-through.
            ::zeroclaw_log::record!(
                WARN,
                ::zeroclaw_log::Event::new(module_path!(), ::zeroclaw_log::Action::Fail)
                    .with_outcome(::zeroclaw_log::EventOutcome::Failure)
                    .with_attrs(::serde_json::json!({
                        "model_provider": provider_label,
                        "model": turn_model,
                        "session_key": session_key,
                        "error": zeroclaw_providers::sanitize_api_error(&e.error.to_string()),
                        "error_code": err["code"],
                        "trace_id": turn_id,
                    })),
                "gateway_ws_turn"
            );
            next
        }
    }
}

/// Serialize a failed turn for the WebSocket boundary without letting a
/// localized user message alter the stable diagnostic used for classification.
fn ws_turn_failure_frame(
    diagnostic: &str,
    user_message: Option<&str>,
    is_terminal_provider_failure: bool,
) -> serde_json::Value {
    let sanitized = zeroclaw_providers::sanitize_api_error(diagnostic);
    let error_code = if is_terminal_provider_failure {
        "PROVIDER_ERROR"
    } else if sanitized.to_lowercase().contains("api key")
        || sanitized.to_lowercase().contains("authentication")
        || sanitized.to_lowercase().contains("unauthorized")
    {
        "AUTH_ERROR"
    } else if sanitized.to_lowercase().contains("model_provider")
        || sanitized.to_lowercase().contains("model")
    {
        "PROVIDER_ERROR"
    } else {
        "AGENT_ERROR"
    };
    serde_json::json!({
        "type": "error",
        "message": user_message.unwrap_or(&sanitized),
        "code": error_code,
    })
}

async fn send_ws_turn_failure<S>(
    sender: &mut S,
    error: &anyhow::Error,
    user_message: Option<&str>,
) -> serde_json::Value
where
    S: futures_util::Sink<Message> + Unpin,
{
    let frame = ws_turn_failure_frame(&error.to_string(), user_message, user_message.is_some());
    let _ = sender.send(Message::Text(frame.to_string().into())).await;
    frame
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        http::{HeaderMap, header},
        routing::{get, post},
    };
    use tokio_tungstenite::{connect_async, tungstenite::Message as ClientMessage};

    #[test]
    fn approval_request_frame_adds_arguments_only_when_present() {
        let with = approval_request_frame(
            "r1",
            "outbound__site_change",
            "steps: …",
            Some(serde_json::json!({"steps": ["a", "b"]})),
            30,
        );
        assert_eq!(with["type"], "approval_request");
        assert_eq!(with["arguments_summary"], "steps: …");
        assert_eq!(with["arguments"]["steps"], serde_json::json!(["a", "b"]));

        let without = approval_request_frame("r2", "file_write", "path: a", None, 30);
        assert!(without.get("arguments").is_none());
        assert_eq!(without["tool"], "file_write");
        assert_eq!(without["timeout_secs"], 30);
    }

    #[test]
    fn ws_terminal_failure_uses_localized_message_without_reclassifying_diagnostic() {
        let diagnostic = "provider completed without final text or tool calls";
        let localized = "Réponse terminale invalide.";

        let frame = ws_turn_failure_frame(diagnostic, Some(localized), true);

        assert_eq!(frame["type"], "error");
        assert_eq!(frame["message"], "Réponse terminale invalide.");
        assert_eq!(frame["code"], "PROVIDER_ERROR");
        assert!(
            !frame["message"]
                .as_str()
                .unwrap_or_default()
                .contains(diagnostic),
            "WebSocket delivery must not fall back to the diagnostic when Fluent supplies text"
        );
    }

    #[test]
    fn done_context_limits_prefer_active_usage_route() {
        let stale_startup_limits = zeroclaw_config::schema::ResolvedContextLimits {
            model_context_window: 200_000,
            context_token_budget: 180_000,
            model_context_window_source:
                zeroclaw_config::schema::ModelContextWindowSource::Configured,
        };
        assert_eq!(
            resolve_done_context_limits(Some(7_200), Some(8_000), stale_startup_limits),
            (7_200, Some(8_000)),
            "the done frame must report the route that produced the usage event"
        );
    }

    #[test]
    fn done_context_limits_fall_back_to_agent_active_route_without_usage() {
        let active_limits = zeroclaw_config::schema::ResolvedContextLimits {
            model_context_window: 8_000,
            context_token_budget: 0,
            model_context_window_source:
                zeroclaw_config::schema::ModelContextWindowSource::Configured,
        };
        assert_eq!(
            resolve_done_context_limits(None, None, active_limits),
            (0, Some(8_000)),
        );
    }

    #[test]
    fn done_context_limits_omit_unknown_compatibility_capacity() {
        let active_limits = zeroclaw_config::schema::ResolvedContextLimits {
            model_context_window: zeroclaw_config::schema::UNCONFIGURED_CONTEXT_WINDOW_FALLBACK,
            context_token_budget: 16_000,
            model_context_window_source:
                zeroclaw_config::schema::ModelContextWindowSource::CompatibilityFallback,
        };
        assert_eq!(
            resolve_done_context_limits(None, None, active_limits),
            (16_000, None),
        );
    }

    // B4: the final served route overrides stale usage values in the terminal
    // frame. A route switch after an earlier usage-bearing call (a no-usage
    // vision reply) must report the FINAL route, not the earlier one.
    #[test]
    fn done_frame_prefers_final_served_route_over_stale_usage() {
        let final_vision = zeroclaw_config::schema::ResolvedContextLimits {
            model_context_window: 8_000,
            context_token_budget: 7_200,
            model_context_window_source:
                zeroclaw_config::schema::ModelContextWindowSource::Configured,
        };
        // Earlier usage-bearing text route left 180k/200k on the wire trackers.
        assert_eq!(
            done_frame_context_limits(Some(final_vision), Some(180_000), Some(200_000), None),
            (7_200, Some(8_000)),
            "a final no-usage vision route must override the earlier text route's usage numbers"
        );
    }

    // B4: with no served call (cache hit), the frame falls back to usage values,
    // then to the resolved fallback route — preserving legacy behavior.
    #[test]
    fn done_frame_falls_back_when_no_call_served() {
        let fallback = zeroclaw_config::schema::ResolvedContextLimits {
            model_context_window: 200_000,
            context_token_budget: 180_000,
            model_context_window_source:
                zeroclaw_config::schema::ModelContextWindowSource::Configured,
        };
        // No final route, no usage: fall back to the resolved route.
        assert_eq!(
            done_frame_context_limits(None, None, None, Some(fallback)),
            (180_000, Some(200_000)),
        );
        // No final route but usage present: usage wins (legacy path).
        assert_eq!(
            done_frame_context_limits(None, Some(7_200), Some(8_000), Some(fallback)),
            (7_200, Some(8_000)),
        );
    }

    fn context_trim(dropped_messages: usize, after: Option<u64>) -> zeroclaw_api::agent::TurnEvent {
        zeroclaw_api::agent::TurnEvent::HistoryTrimmed {
            dropped_messages,
            dropped_turns: usize::from(dropped_messages > 0),
            kept_turns: 1,
            reason: "context token budget exceeded".into(),
            token_budget: Some(128_000),
            tokens_before: Some(180_000),
            tokens_after: after,
            tokens_before_source: Some(zeroclaw_api::agent::TokenCountSource::Provider),
            tokens_after_source: Some(zeroclaw_api::agent::TokenCountSource::Calibrated),
            unsatisfiable_floor: Some(true),
            retained_context: None,
        }
    }

    #[test]
    fn history_trim_updates_display_without_rewriting_measured_usage() {
        let mut fold = UsageFold::default();
        let mut display = ContextDisplay::default();
        let usage = usage_event(
            "openai.default",
            "model-a",
            Some(180_000),
            None,
            Some(64),
            Some(0.5),
            true,
        );
        display.observe(&usage);
        fold.apply(usage);
        let trim = context_trim(4, Some(90_000));
        display.observe(&trim);
        fold.apply(trim);

        // A real trim may remain at a floor: its count is useful even though
        // the notice must not claim the request fits the configured budget.
        assert_eq!(display.trimmed_input(), Some((90_000, Some("calibrated"))));
        assert_eq!(fold.last_input_tokens, Some(180_000));
        assert_eq!(fold.last_context_token_budget, None);
        assert_eq!(fold.total_input_tokens, Some(180_000));
        assert_eq!(fold.total_output_tokens, Some(64));
        let entries = fold.take_sorted_entries();
        assert_eq!(entries[0].input_tokens, 180_000);
        assert_eq!(UsageFold::total_cost_usd(&entries), Some(0.5));
    }

    #[test]
    fn context_display_ignores_zero_drop_and_message_only_trims() {
        let mut display = ContextDisplay::default();
        display.observe(&context_trim(0, Some(80_000)));
        display.observe(&context_trim(2, None));
        assert_eq!(display.trimmed_input(), None);
        let mut done = serde_json::json!({"type": "done", "last_input_tokens": null});
        add_trim_to_done(&display, &mut done);
        assert!(done.get("context_input_tokens").is_none());
        assert!(done.get("context_input_tokens_source").is_none());

        display.observe(&context_trim(4, Some(90_000)));
        display.observe(&context_trim(0, Some(10_000)));
        display.observe(&context_trim(2, None));
        assert_eq!(display.trimmed_input(), Some((90_000, Some("calibrated"))));
        display.observe(&context_trim(2, Some(70_000)));
        add_trim_to_done(&display, &mut done);
        assert_eq!(done["context_input_tokens"], 70_000);
        assert_eq!(done["context_input_tokens_source"], "calibrated");
        assert!(done["last_input_tokens"].is_null());
    }

    #[test]
    fn context_display_is_cleared_by_every_accepted_usage_but_not_rejected_usage() {
        for input in [Some(70_000), None] {
            let mut display = ContextDisplay::default();
            display.observe(&context_trim(4, Some(90_000)));
            display.observe(&usage_event(
                "rejected.route",
                "rejected",
                Some(500),
                None,
                Some(20),
                Some(0.1),
                false,
            ));
            assert_eq!(display.trimmed_input(), Some((90_000, Some("calibrated"))));
            // Includes an accepted cached-only response with no input count.
            display.observe(&usage_event(
                "accepted.route",
                "next",
                input,
                Some(100),
                None,
                None,
                true,
            ));
            assert_eq!(display.trimmed_input(), None);
            let mut done = serde_json::json!({"type": "done"});
            add_trim_to_done(&display, &mut done);
            assert!(done.get("context_input_tokens").is_none());
            assert!(done.get("context_input_tokens_source").is_none());
        }
    }

    #[test]
    fn usage_less_final_route_clears_the_previous_context_fill() {
        let mut fold = UsageFold::default();
        fold.apply(usage_event(
            "openai.default",
            "model-a",
            Some(1_024),
            None,
            Some(64),
            None,
            true,
        ));
        fold.apply(usage_event(
            "openai.default",
            "model-a",
            None,
            None,
            Some(32),
            None,
            true,
        ));

        assert_eq!(fold.total_input_tokens, Some(1_024));
        assert_eq!(fold.total_output_tokens, Some(96));
        assert_eq!(fold.last_input_tokens, None);
    }

    #[test]
    fn websocket_handler_projects_anthropic_empty_terminal_stream_as_user_error() {
        // This production-shaped fixture exceeds the Linux test harness's
        // default stack; isolate only this test instead of weakening CI-wide
        // stack limits or dropping the real WebSocket boundary coverage.
        std::thread::Builder::new()
            .name("ws-empty-terminal-regression".to_string())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("test runtime")
                    .block_on(websocket_handler_projects_anthropic_empty_terminal_stream_as_user_error_inner());
            })
            .expect("spawn WebSocket regression thread")
            .join()
            .expect("WebSocket regression thread must not panic");
    }

    async fn websocket_handler_projects_anthropic_empty_terminal_stream_as_user_error_inner() {
        // This is a real WebSocket upgrade and a real agent built from live
        // config. The local Anthropic-shaped server completes an empty SSE
        // response, then returns an empty non-stream fallback, exercising the
        // production path through `process_chat_message` to the client.
        let mock_app = Router::new().route(
            "/v1/messages",
            post(|Json(request): Json<serde_json::Value>| async move {
                if request["stream"].as_bool() == Some(true) {
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        "event: message_start\n\
data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_test\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-test\",\"usage\":{\"input_tokens\":1}}}\n\n\
event: message_delta\n\
data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n\
event: message_stop\n\
data: {\"type\":\"message_stop\"}\n\n",
                    )
                        .into_response()
                } else {
                    Json(serde_json::json!({
                        "id": "msg_test",
                        "type": "message",
                        "role": "assistant",
                        "model": "claude-test",
                        "content": [],
                        "stop_reason": "end_turn",
                        "usage": {"input_tokens": 1, "output_tokens": 1}
                    }))
                    .into_response()
                }
            }),
        );
        let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local Anthropic fixture");
        let mock_addr = mock_listener.local_addr().expect("fixture address");
        let mock_server = zeroclaw_spawn::spawn!(async move {
            axum::serve(mock_listener, mock_app)
                .await
                .expect("local Anthropic fixture serves");
        });

        let tmp = tempfile::tempdir().expect("temporary gateway workspace");
        let workspace = tmp.path().join("workspace");
        std::fs::create_dir_all(&workspace).expect("gateway workspace");
        let mut config = zeroclaw_config::schema::Config {
            data_dir: workspace.clone(),
            config_path: tmp.path().join("config.toml"),
            ..Default::default()
        };
        config.memory.backend = "none".to_string();
        config.reliability.provider_retries = 0;
        config.providers.models.anthropic.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::AnthropicModelProviderConfig {
                base: zeroclaw_config::schema::ModelProviderConfig {
                    api_key: Some("test-key".to_string()),
                    uri: Some(format!("http://{mock_addr}")),
                    model: Some("claude-test".to_string()),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        config.risk_profiles.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::RiskProfileConfig::default(),
        );
        config.runtime_profiles.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::RuntimeProfileConfig::default(),
        );
        config.agents.insert(
            "web".to_string(),
            zeroclaw_config::schema::AliasedAgentConfig {
                model_provider: "anthropic.fixture".into(),
                risk_profile: "fixture".into(),
                runtime_profile: "fixture".into(),
                workspace: zeroclaw_config::multi_agent::AgentWorkspaceConfig {
                    path: Some(workspace),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        let state = crate::api::tests::test_state(config);
        let gateway_app = Router::new()
            .route("/ws/chat", get(handle_ws_chat))
            .with_state(state);
        let gateway_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local WebSocket gateway");
        let gateway_addr = gateway_listener.local_addr().expect("gateway address");
        let gateway_server = zeroclaw_spawn::spawn!(async move {
            axum::serve(gateway_listener, gateway_app)
                .await
                .expect("local WebSocket gateway serves");
        });

        let (mut client, _) = connect_async(format!("ws://{gateway_addr}/ws/chat?agent=web")) // nosemgrep: javascript.lang.security.detect-insecure-websocket.detect-insecure-websocket
            .await
            .expect("WebSocket upgrade");
        let first = client
            .next()
            .await
            .expect("session_start frame")
            .expect("session_start");
        assert!(
            first
                .into_text()
                .expect("text session_start")
                .contains("session_start")
        );
        client
            .send(ClientMessage::Text(r#"{"type":"connect"}"#.into()))
            .await
            .expect("connect frame");
        let connected = client
            .next()
            .await
            .expect("connected frame")
            .expect("connected");
        assert!(
            connected
                .into_text()
                .expect("text connected")
                .contains("connected")
        );
        client
            .send(ClientMessage::Text(
                r#"{"type":"message","content":"test"}"#.into(),
            ))
            .await
            .expect("chat message");

        let mut terminal_error = None;
        for _ in 0..8 {
            let frame = tokio::time::timeout(Duration::from_secs(3), client.next())
                .await
                .expect("gateway response deadline")
                .expect("gateway stays connected")
                .expect("gateway frame");
            let text = frame.into_text().expect("text gateway frame");
            let json: serde_json::Value = serde_json::from_str(&text).expect("JSON gateway frame");
            if json["type"] == "error" {
                terminal_error = Some(json);
                break;
            }
        }

        let error = terminal_error.expect("empty terminal response reaches WebSocket client");
        assert_eq!(error["code"], "PROVIDER_ERROR");
        assert_eq!(
            error["message"],
            zeroclaw_runtime::agent::semantic_empty_terminal_completion_message(None),
        );
        assert_ne!(
            error["message"], "provider completed without final text or tool calls",
            "stable diagnostic must not leak into the user-facing WebSocket frame"
        );

        gateway_server.abort();
        mock_server.abort();
    }

    #[test]
    fn websocket_connect_trims_a_restored_history_without_rewriting_the_store() {
        // An over-cap restored transcript trims in memory as soon as the
        // socket seeds it, and the client is told. This gateway appends each
        // turn with its tool context instead of rewriting the transcript as
        // the agent's retained history (a rewrite would drop the tool context
        // a reconnect is seeded with), so the store keeps the whole transcript
        // and its breadcrumb flag. Runs on a larger-stack thread for the same
        // reason as the sibling WebSocket regression above: real agent
        // construction exceeds the default test harness stack.
        std::thread::Builder::new()
            .name("ws-restore-trim-regression".to_string())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("test runtime")
                    .block_on(
                        websocket_connect_trims_a_restored_history_without_rewriting_the_store_inner(),
                    );
            })
            .expect("spawn WebSocket regression thread")
            .join()
            .expect("WebSocket regression thread must not panic");
    }

    async fn websocket_connect_trims_a_restored_history_without_rewriting_the_store_inner() {
        use zeroclaw_infra::session_backend::SessionBackend;

        let tmp = tempfile::tempdir().expect("temporary gateway workspace");
        let workspace = tmp.path().join("workspace");
        std::fs::create_dir_all(&workspace).expect("gateway workspace");
        let mut config = zeroclaw_config::schema::Config {
            data_dir: workspace.clone(),
            config_path: tmp.path().join("config.toml"),
            ..Default::default()
        };
        config.memory.backend = "none".to_string();
        // A deliberately unreachable provider: no chat turn is ever issued
        // by this test, so agent construction must succeed without a live
        // network round trip.
        config.providers.models.anthropic.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::AnthropicModelProviderConfig {
                base: zeroclaw_config::schema::ModelProviderConfig {
                    api_key: Some("test-key".to_string()),
                    uri: Some("http://127.0.0.1:1".to_string()),
                    model: Some("claude-test".to_string()),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        config.risk_profiles.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::RiskProfileConfig::default(),
        );
        config.runtime_profiles.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::RuntimeProfileConfig {
                max_history_messages: Some(2),
                ..Default::default()
            },
        );
        config.agents.insert(
            "web".to_string(),
            zeroclaw_config::schema::AliasedAgentConfig {
                model_provider: "anthropic.fixture".into(),
                risk_profile: "fixture".into(),
                runtime_profile: "fixture".into(),
                workspace: zeroclaw_config::multi_agent::AgentWorkspaceConfig {
                    path: Some(workspace),
                    ..Default::default()
                },
                ..Default::default()
            },
        );

        let backend: Arc<dyn SessionBackend> =
            Arc::new(zeroclaw_infra::session_store::SessionStore::new(tmp.path()).unwrap());
        let session_id = "restore-trim-session";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let over_cap = vec![
            zeroclaw_providers::ChatMessage::user("turn one request"),
            zeroclaw_providers::ChatMessage::assistant("turn one answer"),
            zeroclaw_providers::ChatMessage::user("turn two request"),
            zeroclaw_providers::ChatMessage::assistant("turn two answer"),
            zeroclaw_providers::ChatMessage::user("turn three request"),
            zeroclaw_providers::ChatMessage::assistant("turn three answer"),
        ];
        backend
            .replace_conversation_state(&session_key, &over_cap, false)
            .unwrap();

        let mut state = crate::api::tests::test_state(config);
        state.session_backend = Some(backend.clone());
        let gateway_app = Router::new()
            .route("/ws/chat", get(handle_ws_chat))
            .with_state(state);
        let gateway_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local WebSocket gateway");
        let gateway_addr = gateway_listener.local_addr().expect("gateway address");
        let gateway_server = zeroclaw_spawn::spawn!(async move {
            axum::serve(gateway_listener, gateway_app)
                .await
                .expect("local WebSocket gateway serves");
        });

        let (mut client, _) = connect_async(format!(
            // This URL connects only to the test's loopback listener.
            "ws://{gateway_addr}/ws/chat?agent=web&session_id={session_id}" // nosemgrep: javascript.lang.security.detect-insecure-websocket.detect-insecure-websocket
        ))
        .await
        .expect("WebSocket upgrade");
        let first = client
            .next()
            .await
            .expect("session_start frame")
            .expect("session_start");
        assert!(
            first
                .into_text()
                .expect("text session_start")
                .contains("session_start")
        );

        // The handler seeds and restore-trims the agent only after it
        // receives its first frame (a `connect` control frame or the
        // fallback path below), so send exactly that and nothing else: no
        // `message` chat frame ever follows, mirroring a reconnect that
        // never issues another prompt.
        client
            .send(ClientMessage::Text(r#"{"type":"connect"}"#.into()))
            .await
            .expect("connect frame");
        let connected = client
            .next()
            .await
            .expect("connected frame")
            .expect("connected");
        assert!(
            connected
                .into_text()
                .expect("text connected")
                .contains("connected")
        );
        let trimmed = client
            .next()
            .await
            .expect("history_trimmed frame")
            .expect("history_trimmed");
        let trimmed: serde_json::Value =
            serde_json::from_str(&trimmed.into_text().expect("text history_trimmed"))
                .expect("JSON history_trimmed");
        assert_eq!(
            trimmed["type"], "history_trimmed",
            "the restore-time trim is reported to the client: {trimmed}"
        );
        drop(client);

        // Give the server task a moment, in case anything were written back.
        tokio::time::sleep(Duration::from_millis(200)).await;

        let stored = backend.load(&session_key);
        assert_eq!(
            stored.len(),
            over_cap.len(),
            "the restore-time trim bounds this connection only; the stored \
             transcript is not rewritten: {stored:?}"
        );
        assert!(
            stored
                .iter()
                .any(|message| message.content == "turn one request"),
            "the oldest turn stays in the durable transcript: {stored:?}"
        );
        assert_eq!(
            backend.get_session_trim_breadcrumb(&session_key).unwrap(),
            Some(false),
            "the stored breadcrumb flag is left as it was"
        );

        gateway_server.abort();
    }

    /// Production-shaped WebSocket fixtures exceed the Linux test harness's
    /// default thread stack; run them on a dedicated 8 MiB thread with a
    /// current-thread runtime instead of weakening CI-wide stack limits.
    fn run_ws_regression<Fut>(name: &'static str, test: impl FnOnce() -> Fut + Send + 'static)
    where
        Fut: std::future::Future<Output = ()>,
    {
        std::thread::Builder::new()
            .name(name.to_string())
            .stack_size(8 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("test runtime")
                    .block_on(test());
            })
            .expect("spawn WebSocket regression thread")
            .join()
            .expect("WebSocket regression thread must not panic");
    }

    /// The title the parked provider fixture gives a conversation.
    const FIXTURE_TITLE: &str = "Staged deployment plan";

    /// Text the parked provider fixture finishes with once released.
    const PARKED_TURN_RESPONSE: &str = "finished while nobody was watching";

    /// Anthropic-shaped SSE prefix. The fixture sends this immediately so the
    /// gateway turn is provably in flight, then parks until released.
    const PARKED_STREAM_HEAD: &str = "event: message_start\n\
data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_test\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-test\",\"usage\":{\"input_tokens\":1}}}\n\n\
event: content_block_start\n\
data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n";

    fn parked_stream_tail() -> String {
        format!(
            "event: content_block_delta\n\
data: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":\"{PARKED_TURN_RESPONSE}\"}}}}\n\n\
event: content_block_stop\n\
data: {{\"type\":\"content_block_stop\",\"index\":0}}\n\n\
event: message_delta\n\
data: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":1}}}}\n\n\
event: message_stop\n\
data: {{\"type\":\"message_stop\"}}\n\n"
        )
    }

    type ScriptedTails = Arc<parking_lot::Mutex<std::collections::HashMap<usize, String>>>;

    /// A reply that ends the head's empty text block and calls `tool` with
    /// `input`.
    fn tool_call_stream_tail(tool: &str, input: &serde_json::Value) -> String {
        let start = serde_json::json!({
            "type": "content_block_start",
            "index": 1,
            "content_block": {"type": "tool_use", "id": "toolu_fixture", "name": tool, "input": {}},
        });
        let delta = serde_json::json!({
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": input.to_string()},
        });
        format!(
            "event: content_block_stop\n\
data: {{\"type\":\"content_block_stop\",\"index\":0}}\n\n\
event: content_block_start\n\
data: {start}\n\n\
event: content_block_delta\n\
data: {delta}\n\n\
event: content_block_stop\n\
data: {{\"type\":\"content_block_stop\",\"index\":1}}\n\n\
event: message_delta\n\
data: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"tool_use\"}},\"usage\":{{\"output_tokens\":1}}}}\n\n\
event: message_stop\n\
data: {{\"type\":\"message_stop\"}}\n\n"
        )
    }

    type WsClient = tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >;

    /// A real gateway whose `web` agent talks to a local Anthropic-shaped
    /// fixture that parks every streaming completion until the test releases
    /// it, so a turn can be held in flight while the client goes away.
    struct ParkedTurnFixture {
        state: AppState,
        backend: Arc<dyn zeroclaw_infra::session_backend::SessionBackend>,
        gateway_addr: std::net::SocketAddr,
        /// The body of every streaming request the provider fixture receives,
        /// in arrival order.
        request_seen: tokio::sync::mpsc::UnboundedReceiver<serde_json::Value>,
        /// How many parked completions may finish; the n-th request finishes
        /// once this reaches n.
        released: tokio::sync::watch::Sender<usize>,
        /// Replies scripted for particular requests (1-based), sent in place
        /// of the parked text reply once that request is released.
        scripted_tails: ScriptedTails,
        servers: Vec<tokio::task::JoinHandle<()>>,
        /// Present when the gateway serves dashboard sign-in.
        signed_in: Option<SignedInParts>,
        /// This run's admin token, when the gateway requires pairing and serves connect info.
        admin_token: Option<String>,
        _tmp: tempfile::TempDir,
    }

    /// The sign-in half of a signed-in fixture: the session authority, and
    /// the inbound authority shared with it, so a test can publish a policy
    /// change the open sockets must see.
    struct SignedInParts {
        dashboard: Arc<crate::dashboard_session::DashboardAuth>,
        rpc_auth: Arc<zeroclaw_runtime::rpc::auth::RpcInboundAuth>,
        config: zeroclaw_config::schema::Config,
    }

    impl ParkedTurnFixture {
        async fn spawn() -> Self {
            Self::spawn_with(None, None, |_| {}).await
        }

        async fn spawn_with_context(context: Option<(u64, usize, usize)>) -> Self {
            Self::spawn_with(None, context, |_| {}).await
        }

        /// The same gateway with dashboard sign-in offering `corp` at
        /// `issuer`, under the session layer, with `/auth/sign-out` served.
        async fn spawn_signed_in(issuer: &str) -> Self {
            Self::spawn_with(Some(issuer), None, |_| {}).await
        }

        /// A signed-in fixture whose config `adjust` changes before the
        /// gateway starts.
        async fn spawn_signed_in_with(
            issuer: &str,
            adjust: impl FnOnce(&mut zeroclaw_config::schema::Config),
        ) -> Self {
            Self::spawn_with(Some(issuer), None, adjust).await
        }

        async fn spawn_with(
            sign_in: Option<&str>,
            context: Option<(u64, usize, usize)>,
            adjust: impl FnOnce(&mut zeroclaw_config::schema::Config),
        ) -> Self {
            Self::spawn_inner(sign_in, false, context, adjust).await
        }

        /// A gateway that requires pairing, serves the peer address and has an admin token.
        async fn spawn_local_admin() -> Self {
            Self::spawn_inner(None, true, None, |_| {}).await
        }

        async fn spawn_inner(
            sign_in: Option<&str>,
            local_admin: bool,
            context: Option<(u64, usize, usize)>,
            adjust: impl FnOnce(&mut zeroclaw_config::schema::Config),
        ) -> Self {
            let (request_seen_tx, request_seen) =
                tokio::sync::mpsc::unbounded_channel::<serde_json::Value>();
            let (released, released_rx) = tokio::sync::watch::channel(0usize);
            let arrivals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let scripted_tails = ScriptedTails::default();
            let mock_tails = Arc::clone(&scripted_tails);
            let mock_app = Router::new().route(
                "/v1/messages",
                post(move |Json(request): Json<serde_json::Value>| {
                    let request_seen_tx = request_seen_tx.clone();
                    let mut released_rx = released_rx.clone();
                    let arrivals = Arc::clone(&arrivals);
                    let mock_tails = Arc::clone(&mock_tails);
                    async move {
                        if request["stream"].as_bool() != Some(true) {
                            let system = request["system"].to_string();
                            if system.contains("You label conversations") {
                                return Json(serde_json::json!({
                                    "model": "claude-test",
                                    "stop_reason": "end_turn",
                                    "content": [{"type": "text", "text": FIXTURE_TITLE}]
                                }))
                                .into_response();
                            }
                            assert!(system.contains("memory consolidation engine"));
                            return Json(serde_json::json!({
                                "model": "claude-test",
                                "stop_reason": "end_turn",
                                "content": [{"type": "text", "text":
                                    serde_json::json!({
                                        "history_entry": "Discussed local deployment.",
                                        "memory_update": "Prefer staged releases.",
                                        "kind": "preference",
                                        "facts": ["The test cache stores JSON."]
                                    }).to_string()
                                }]
                            }))
                            .into_response();
                        }
                        let index = arrivals.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        let tail_text = mock_tails
                            .lock()
                            .remove(&index)
                            .unwrap_or_else(parked_stream_tail);
                        let head = futures_util::stream::once(async move {
                            let _ = request_seen_tx.send(request);
                            let head = match context {
                                Some((reported, _, _)) if index == 1 => PARKED_STREAM_HEAD.replace(
                                    "\"input_tokens\":1",
                                    &format!("\"input_tokens\":{reported}"),
                                ),
                                _ => PARKED_STREAM_HEAD.to_string(),
                            };
                            Ok::<_, std::io::Error>(axum::body::Bytes::from(head))
                        });
                        let tail = futures_util::stream::once(async move {
                            let _ = released_rx.wait_for(|released| *released >= index).await;
                            Ok::<_, std::io::Error>(axum::body::Bytes::from(tail_text))
                        });
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            axum::body::Body::from_stream(head.chain(tail)),
                        )
                            .into_response()
                    }
                }),
            );
            let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind parked provider fixture");
            let mock_addr = mock_listener.local_addr().expect("fixture address");
            let mock_server = zeroclaw_spawn::spawn!(async move {
                axum::serve(mock_listener, mock_app)
                    .await
                    .expect("parked provider fixture serves");
            });

            let tmp = tempfile::tempdir().expect("temporary gateway workspace");
            let workspace = tmp.path().join("workspace");
            std::fs::create_dir_all(&workspace).expect("gateway workspace");
            let mut config = zeroclaw_config::schema::Config {
                data_dir: workspace.clone(),
                config_path: tmp.path().join("config.toml"),
                ..Default::default()
            };
            config.memory.backend = "none".to_string();
            config.memory.auto_save = false;
            // Off unless a test turns it on: a stored title sends its own
            // frame, which the frame-order assertions do not expect.
            config.gateway.session_titles = false;
            config.reliability.provider_retries = 0;
            config.providers.models.anthropic.insert(
                "fixture".to_string(),
                zeroclaw_config::schema::AnthropicModelProviderConfig {
                    base: zeroclaw_config::schema::ModelProviderConfig {
                        api_key: Some("test-key".to_string()),
                        uri: Some(format!("http://{mock_addr}")),
                        model: Some("claude-test".to_string()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            );
            config.risk_profiles.insert(
                "fixture".to_string(),
                zeroclaw_config::schema::RiskProfileConfig::default(),
            );
            config.runtime_profiles.insert(
                "fixture".to_string(),
                zeroclaw_config::schema::RuntimeProfileConfig::default(),
            );
            config.agents.insert(
                "web".to_string(),
                zeroclaw_config::schema::AliasedAgentConfig {
                    model_provider: "anthropic.fixture".into(),
                    risk_profile: "fixture".into(),
                    runtime_profile: "fixture".into(),
                    workspace: zeroclaw_config::multi_agent::AgentWorkspaceConfig {
                        path: Some(workspace.clone()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            );

            if let Some((_, budget, window)) = context {
                config
                    .runtime_profiles
                    .get_mut("fixture")
                    .expect("fixture runtime")
                    .max_context_tokens = Some(budget);
                config
                    .providers
                    .models
                    .anthropic
                    .get_mut("fixture")
                    .expect("fixture provider")
                    .base
                    .context_window = Some(window);
            }
            if let Some(issuer) = sign_in {
                crate::dashboard_session::test_support::add_sign_in(&mut config, issuer);
            }
            adjust(&mut config);

            let backend = zeroclaw_infra::make_session_backend(&workspace, "sqlite")
                .expect("sqlite session backend");
            if sign_in.is_none() {
                let mut state = AppState {
                    auto_save: config.memory.auto_save,
                    session_backend: Some(backend.clone()),
                    ..crate::api::tests::test_state(config)
                };
                let mut admin_token = None;
                if local_admin {
                    state.pairing = Arc::new(zeroclaw_config::pairing::PairingGuard::new(
                        true,
                        &[],
                        zeroclaw_config::pairing::PairingCodePolicy::default(),
                    ));
                    admin_token = Some(
                        state
                            .pairing
                            .rotate_admin_token(tmp.path())
                            .expect("admin token"),
                    );
                }
                let gateway_app = Router::new()
                    .route("/ws/chat", get(handle_ws_chat))
                    .with_state(state.clone());
                let gateway_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind local WebSocket gateway");
                let gateway_addr = gateway_listener.local_addr().expect("gateway address");
                let gateway_server = zeroclaw_spawn::spawn!(async move {
                    if local_admin {
                        axum::serve(
                            gateway_listener,
                            gateway_app.into_make_service_with_connect_info::<SocketAddr>(),
                        )
                        .await
                        .expect("local WebSocket gateway serves");
                    } else {
                        axum::serve(gateway_listener, gateway_app)
                            .await
                            .expect("local WebSocket gateway serves");
                    }
                });
                return Self {
                    state,
                    backend,
                    gateway_addr,
                    request_seen,
                    released,
                    scripted_tails: Arc::clone(&scripted_tails),
                    servers: vec![mock_server, gateway_server],
                    signed_in: None,
                    admin_token,
                    _tmp: tmp,
                };
            }

            let pairing = Arc::new(zeroclaw_config::pairing::PairingGuard::new(
                config.gateway.require_pairing,
                &config.gateway.paired_tokens,
                zeroclaw_config::pairing::PairingCodePolicy::default(),
            ));
            let rpc_auth = Arc::new(
                zeroclaw_runtime::rpc::auth::RpcInboundAuth::from_config(
                    &config,
                    Arc::clone(&pairing),
                )
                .expect("inbound auth builds"),
            );
            let state = AppState {
                session_backend: Some(backend.clone()),
                pairing,
                ..crate::api::tests::test_state(config.clone())
            };
            let dashboard = Arc::new(
                crate::dashboard_session::DashboardAuth::new(
                    Arc::new(crate::dashboard_session::DashboardSessions::default()),
                    Arc::new(crate::principal_gate::GatewayInboundAuth::from_shared(
                        Arc::clone(&rpc_auth),
                    )),
                )
                .for_generation(&state),
            );
            let gateway_app = Router::new()
                .route("/ws/chat", get(handle_ws_chat))
                .merge(crate::api_oidc::routes())
                .with_state(state.clone())
                .layer(axum::middleware::from_fn_with_state(
                    crate::dashboard_session::DashboardLayer {
                        state: state.clone(),
                        auth: Arc::clone(&dashboard),
                    },
                    crate::dashboard_session::layer,
                ));
            let (gateway_addr, gateway_server) =
                crate::dashboard_session::test_support::serve(gateway_app).await;
            Self {
                state,
                backend,
                gateway_addr,
                request_seen,
                released,
                scripted_tails: Arc::clone(&scripted_tails),
                servers: vec![mock_server, gateway_server],
                signed_in: Some(SignedInParts {
                    dashboard,
                    rpc_auth,
                    config,
                }),
                admin_token: None,
                _tmp: tmp,
            }
        }

        fn signed_in(&self) -> &SignedInParts {
            self.signed_in
                .as_ref()
                .expect("a fixture spawned with spawn_signed_in")
        }

        /// Sign `alice` in through the configured provider; the cookie header
        /// and the session's CSRF token.
        async fn sign_in(&self, lifetime_secs: u64) -> (String, String) {
            let parts = self.signed_in();
            let (cookie, session) = parts
                .dashboard
                .sign_in(
                    "corp",
                    crate::dashboard_session::ProviderPin::of(&parts.config.oidc["corp"]),
                    "at-alice".to_string(),
                    lifetime_secs,
                )
                .await
                .expect("alice signs in");
            (
                format!("{}={cookie}", crate::dashboard_session::SESSION_COOKIE),
                session.csrf.clone(),
            )
        }

        /// Open a chat socket on `session_id` with the session cookie, from
        /// the gateway's own origin; the socket and its `session_start`.
        async fn connect_signed_in(
            &self,
            session_id: &str,
            cookie: &str,
        ) -> (WsClient, serde_json::Value) {
            let mut client = crate::dashboard_session::test_support::connect(
                self.gateway_addr,
                &format!("/ws/chat?agent=web&session_id={session_id}"),
                cookie,
            )
            .await
            .expect("a signed-in administrator opens the chat");
            let session_start = next_text_frame(&mut client).await;
            assert_eq!(session_start["type"], "session_start");
            (client, session_start)
        }

        /// Answer the `index`-th provider request (1-based) with a text reply
        /// of about `bytes`, in 64 KiB pieces, instead of the parked one.
        fn script_long_reply(&self, index: usize, bytes: usize) {
            let piece = "x".repeat(64 * 1024);
            let mut tail = String::new();
            for _ in 0..bytes.div_ceil(piece.len()) {
                tail.push_str(&format!(
                    "event: content_block_delta\n\
data: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":\"{piece}\"}}}}\n\n"
                ));
            }
            tail.push_str(
                "event: content_block_stop\n\
data: {\"type\":\"content_block_stop\",\"index\":0}\n\n\
event: message_delta\n\
data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n\
event: message_stop\n\
data: {\"type\":\"message_stop\"}\n\n",
            );
            self.scripted_tails.lock().insert(index, tail);
        }

        /// Answer the `index`-th provider request (1-based) with a call to
        /// `tool`, instead of the parked text reply.
        fn script_tool_call(&self, index: usize, tool: &str, input: serde_json::Value) {
            self.scripted_tails
                .lock()
                .insert(index, tool_call_stream_tail(tool, &input));
        }

        /// Publish the same policy with the `admins` group no longer mapped.
        fn revoke_admin(&self) {
            let parts = self.signed_in();
            let revoked =
                crate::dashboard_session::test_support::without_admin_mapping(&parts.config);
            parts
                .rpc_auth
                .publish_accepted(&revoked, parts.rpc_auth.accepted_revision() + 1)
                .expect("the revoked policy is accepted");
        }

        /// Open a chat socket on `session_id` and return it with the
        /// `session_start` frame the gateway greets it with.
        async fn connect(&self, session_id: &str) -> (WsClient, serde_json::Value) {
            let (mut client, _) = connect_async(format!(
                // This URL connects only to the test's loopback listener.
                "ws://{}/ws/chat?agent=web&session_id={session_id}", // nosemgrep: javascript.lang.security.detect-insecure-websocket.detect-insecure-websocket
                self.gateway_addr
            ))
            .await
            .expect("WebSocket upgrade");
            let session_start = next_text_frame(&mut client).await;
            assert_eq!(session_start["type"], "session_start");
            (client, session_start)
        }

        /// Send a chat message and block until the provider fixture holds the
        /// turn's streaming request, i.e. the turn is provably in flight.
        /// Returns that request body.
        async fn start_parked_turn(
            &mut self,
            client: &mut WsClient,
            content: &str,
        ) -> serde_json::Value {
            send_chat(client, content).await;
            self.next_provider_request().await
        }

        /// The next streaming request the provider fixture receives.
        async fn next_provider_request(&mut self) -> serde_json::Value {
            tokio::time::timeout(Duration::from_secs(10), self.request_seen.recv())
                .await
                .expect("provider request deadline")
                .expect("provider fixture observes the turn's request")
        }

        /// A live turn holds its abort token for the session for its whole
        /// duration; that is what `POST /api/sessions/{id}/abort` cancels.
        fn has_live_turn(&self, session_key: &str) -> bool {
            self.state
                .cancel_tokens
                .lock()
                .expect("cancel_tokens lock")
                .contains_key(session_key)
        }

        fn session_state(&self, session_key: &str) -> Option<String> {
            self.backend
                .get_session_state(session_key)
                .expect("session state")
                .map(|state| state.state)
        }

        /// Let the next parked completion finish with `PARKED_TURN_RESPONSE`.
        fn release_next(&self) {
            self.released.send_modify(|released| *released += 1);
        }

        /// Wait until the gateway has finished the turn: the abort token is
        /// gone and the persisted session state has settled back to `idle`.
        async fn wait_for_turn_to_settle(&self, session_key: &str) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while self.has_live_turn(session_key)
                    || self.session_state(session_key).as_deref() != Some("idle")
                {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("turn settles within the deadline");
        }

        fn shutdown(self) {
            for server in self.servers {
                server.abort();
            }
        }
    }

    async fn send_chat(client: &mut WsClient, content: &str) {
        client
            .send(ClientMessage::Text(
                serde_json::json!({"type": "message", "content": content})
                    .to_string()
                    .into(),
            ))
            .await
            .expect("chat message");
    }

    /// `(role, text)` per message of an Anthropic-shaped request body, with
    /// block-array content flattened to its concatenated text.
    fn provider_messages(request: &serde_json::Value) -> Vec<(String, String)> {
        request["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|message| {
                let role = message["role"].as_str().unwrap_or_default().to_string();
                let text = match &message["content"] {
                    serde_json::Value::String(text) => text.clone(),
                    serde_json::Value::Array(blocks) => blocks
                        .iter()
                        .filter_map(|block| block["text"].as_str())
                        .collect::<Vec<_>>()
                        .join(""),
                    _ => String::new(),
                };
                (role, text)
            })
            .collect()
    }

    async fn next_text_frame(client: &mut WsClient) -> serde_json::Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let frame = client
                    .next()
                    .await
                    .expect("gateway frame")
                    .expect("gateway transport");
                if let ClientMessage::Text(text) = frame {
                    break serde_json::from_str::<serde_json::Value>(&text)
                        .expect("JSON gateway frame");
                }
            }
        })
        .await
        .expect("gateway frame deadline")
    }

    fn operator_chat_config(
        tmp: &tempfile::TempDir,
        adjust: impl FnOnce(&mut zeroclaw_config::schema::AliasedAgentConfig),
    ) -> zeroclaw_config::schema::Config {
        let workspace = tmp.path().join("workspace");
        std::fs::create_dir_all(&workspace).expect("gateway workspace");
        let mut config = zeroclaw_config::schema::Config {
            data_dir: workspace.clone(),
            config_path: tmp.path().join("config.toml"),
            ..Default::default()
        };
        config.memory.backend = "none".to_string();
        config.risk_profiles.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::RiskProfileConfig::default(),
        );
        let mut agent = zeroclaw_config::schema::AliasedAgentConfig {
            enabled: true,
            model_provider: "anthropic.fixture".into(),
            risk_profile: "fixture".into(),
            workspace: zeroclaw_config::multi_agent::AgentWorkspaceConfig {
                path: Some(workspace),
                ..Default::default()
            },
            ..Default::default()
        };
        adjust(&mut agent);
        config.agents.insert("web".to_string(), agent);
        config
    }

    async fn refuse_operator_chat_upgrade(config: zeroclaw_config::schema::Config) -> String {
        let state = crate::api::tests::test_state(config);
        let gateway_app = Router::new()
            .route("/ws/chat", get(handle_ws_chat))
            .with_state(state);
        let gateway_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local WebSocket gateway");
        let gateway_addr = gateway_listener.local_addr().expect("gateway address");
        let gateway_server = zeroclaw_spawn::spawn!(async move {
            axum::serve(gateway_listener, gateway_app)
                .await
                .expect("local WebSocket gateway serves");
        });
        let result = connect_async(format!("ws://{gateway_addr}/ws/chat?agent=web")) // nosemgrep: javascript.lang.security.detect-insecure-websocket.detect-insecure-websocket
            .await;
        gateway_server.abort();
        match result {
            Ok(_) => panic!("the upgrade must be refused"),
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
                response
                    .body()
                    .as_ref()
                    .map(|body| String::from_utf8_lossy(body).into_owned())
                    .unwrap_or_default()
            }
            Err(error) => panic!("expected an HTTP refusal, got {error}"),
        }
    }

    #[tokio::test]
    async fn operator_chat_refuses_upgrade_when_the_agent_is_disabled() {
        let tmp = tempfile::tempdir().expect("temporary gateway workspace");
        let config = operator_chat_config(&tmp, |agent| agent.enabled = false);
        let body = refuse_operator_chat_upgrade(config).await;
        assert!(
            body.contains("not enabled for dispatch"),
            "disabled-agent refusal, got: {body}"
        );
    }

    #[tokio::test]
    async fn operator_chat_refuses_upgrade_when_the_agent_has_no_model_provider() {
        let tmp = tempfile::tempdir().expect("temporary gateway workspace");
        let config = operator_chat_config(&tmp, |agent| agent.model_provider = Default::default());
        let body = refuse_operator_chat_upgrade(config).await;
        assert!(
            body.contains("not enabled for dispatch"),
            "unbound-agent refusal, got: {body}"
        );
    }

    #[tokio::test]
    async fn operator_chat_refuses_a_prompt_after_the_agent_is_disabled() {
        let mut fixture = ParkedTurnFixture::spawn().await;
        let (mut client, _) = fixture.connect("ws-disabled-after-open").await;

        let mut disabled = fixture.state.config.snapshot();
        disabled
            .agents
            .get_mut("web")
            .expect("the fixture agent")
            .enabled = false;
        fixture.state.config_authority.publish_for_test(disabled);

        send_chat(&mut client, "this turn must not run").await;
        let err = next_text_frame(&mut client).await;
        assert_eq!(err["type"], "error", "{err}");
        assert_eq!(err["code"], "AGENT_NOT_DISPATCHABLE", "{err}");
        assert!(
            err["message"]
                .as_str()
                .unwrap_or_default()
                .contains("not enabled for dispatch"),
            "{err}"
        );
        assert!(
            fixture.request_seen.try_recv().is_err(),
            "a refused prompt must never reach the provider"
        );

        let mut enabled = fixture.state.config.snapshot();
        enabled
            .agents
            .get_mut("web")
            .expect("the fixture agent")
            .enabled = true;
        fixture.state.config_authority.publish_for_test(enabled);

        let _ = fixture
            .start_parked_turn(&mut client, "runs once the agent is enabled again")
            .await;
        fixture.shutdown();
    }

    /// Detach the viewer mid-turn: close handshake, drop the socket, then give
    /// the gateway a moment to observe it. Under the old contract this is the
    /// point where the turn was cancelled — its abort token vanished within
    /// milliseconds and the transcript ended with the interruption marker.
    async fn disconnect_viewer(client: WsClient) {
        let mut client = client;
        client.close(None).await.expect("client close frame");
        drop(client);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    // ── Dashboard sign-in: a session that ends takes the socket with it ──
    //
    // Each socket below belongs to a signed-in administrator, and each test
    // ends that authority while the socket is open: by sign-out over HTTP,
    // by expiry, or by a policy that no longer grants it. The socket must
    // close with the session's code, and nothing it sends afterwards may be
    // acted on. The admitted turn itself is not cancelled; it finishes
    // unattended, as when a viewer detaches.

    /// Read frames until one of type `kind` arrives.
    async fn next_frame_of(client: &mut WsClient, kind: &str) -> serde_json::Value {
        loop {
            let frame = next_text_frame(client).await;
            if frame["type"] == kind {
                break frame;
            }
        }
    }

    #[test]
    fn websocket_consolidation_persists_agent_attributed_typed_memory() {
        use zeroclaw_api::memory_traits::{MemoryCategory, MemoryKind, SemanticSubtype};
        use zeroclaw_config::multi_agent::MemoryBackendKind;

        run_ws_regression("ws-typed-memory", || async {
            let mut fixture = ParkedTurnFixture::spawn_with(None, None, |config| {
                config.memory.backend = "sqlite.default".into();
                config.memory.auto_save = true;
                config.memory.types.enabled = true;
                config.memory.consolidation_extract_facts = true;
                config.agents.get_mut("web").unwrap().memory.backend = MemoryBackendKind::Sqlite;
            })
            .await;
            let (mut client, _) = fixture.connect("typed-memory-session").await;
            fixture
                .start_parked_turn(&mut client, "What did we decide about deploying?")
                .await;
            fixture.release_next();
            next_frame_of(&mut client, "done").await;

            let config = fixture.state.config.read().clone();
            let memory = resolve_ws_memory_handle(&config, "web")
                .await
                .unwrap()
                .unwrap();
            for (category, content, kind) in [
                (
                    MemoryCategory::Daily,
                    "Discussed local deployment.",
                    MemoryKind::Episodic,
                ),
                (
                    MemoryCategory::Core,
                    "Prefer staged releases.",
                    MemoryKind::Semantic(SemanticSubtype::Preference),
                ),
                (
                    MemoryCategory::Core,
                    "The test cache stores JSON.",
                    MemoryKind::Semantic(SemanticSubtype::Fact),
                ),
            ] {
                // Consolidation happens in a detached task after the chat completes.
                let entry = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        if let Some(entry) = memory
                            .list(Some(&category), None)
                            .await
                            .unwrap()
                            .into_iter()
                            .find(|entry| entry.content == content)
                        {
                            return entry;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("missing consolidated memory: {content}"));
                assert_eq!(entry.kind, Some(kind));
                assert_eq!(entry.agent_alias.as_deref(), Some("web"));
            }
            fixture.shutdown();
        });
    }

    #[test]
    fn websocket_turn_titles_its_session_and_tells_the_socket() {
        run_ws_regression("ws-session-title", || async {
            let mut fixture = ParkedTurnFixture::spawn_with(None, None, |config| {
                config.gateway.session_titles = true;
            })
            .await;
            let (mut client, _) = fixture.connect("titled-session").await;
            fixture
                .start_parked_turn(&mut client, "What did we decide about deploying?")
                .await;
            fixture.release_next();
            next_frame_of(&mut client, "done").await;

            let frame = tokio::time::timeout(
                Duration::from_secs(5),
                next_frame_of(&mut client, "session_title"),
            )
            .await
            .expect("the session's socket hears its title was stored");
            assert_eq!(
                frame,
                serde_json::json!({"type": "session_title", "session_id": "titled-session"})
            );
            let meta = fixture
                .backend
                .get_session_metadata("gw_titled-session")
                .expect("the session row");
            assert_eq!(meta.title.as_deref(), Some(FIXTURE_TITLE));
            assert_eq!(meta.name, None);
            fixture.shutdown();
        });
    }

    #[test]
    fn websocket_turn_leaves_a_named_session_untitled() {
        run_ws_regression("ws-session-named", || async {
            let mut fixture = ParkedTurnFixture::spawn_with(None, None, |config| {
                config.gateway.session_titles = true;
            })
            .await;
            let (mut client, _) = fixture.connect("named-session").await;
            fixture
                .start_parked_turn(&mut client, "What did we decide about deploying?")
                .await;
            fixture
                .backend
                .set_session_name("gw_named-session", "Release notes")
                .expect("rename");
            fixture.release_next();
            next_frame_of(&mut client, "done").await;

            // A second turn proves the first one's background work has had
            // time to run; no title frame may arrive in between.
            send_chat(&mut client, "And the rollback plan?").await;
            fixture.next_provider_request().await;
            fixture.release_next();
            let mut seen = Vec::new();
            loop {
                let frame = next_text_frame(&mut client).await;
                let done = frame["type"] == "done";
                seen.push(frame);
                if done {
                    break;
                }
            }
            assert!(
                seen.iter().all(|frame| frame["type"] != "session_title"),
                "{seen:?}"
            );
            let meta = fixture
                .backend
                .get_session_metadata("gw_named-session")
                .expect("the session row");
            assert_eq!(meta.name.as_deref(), Some("Release notes"));
            assert_eq!(meta.title, None);
            fixture.shutdown();
        });
    }

    async fn send_raw(client: &mut WsClient, frame: serde_json::Value) {
        // The server may already be closing; a failed send is not the point.
        let _ = client
            .send(ClientMessage::Text(frame.to_string().into()))
            .await;
    }

    #[test]
    fn a_signed_in_chat_socket_closes_on_sign_out_mid_turn() {
        run_ws_regression(
            "ws-signin-signout-mid-turn",
            a_signed_in_chat_socket_closes_on_sign_out_mid_turn_inner,
        );
    }

    async fn a_signed_in_chat_socket_closes_on_sign_out_mid_turn_inner() {
        let idp = crate::dashboard_session::test_support::idp(&["admins"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in(&idp.uri()).await;
        let (cookie, csrf) = fixture.sign_in(3600).await;
        let session_id = "signin-signout-mid-turn";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect_signed_in(session_id, &cookie).await;
        fixture
            .start_parked_turn(&mut client, "hold this turn")
            .await;
        assert!(fixture.has_live_turn(&session_key), "the turn is in flight");

        let status = crate::dashboard_session::test_support::sign_out_over_http(
            fixture.gateway_addr,
            &cookie,
            &csrf,
        )
        .await;
        assert_eq!(status, 204, "sign-out succeeds");
        // What the old socket sends after sign-out must not be acted on.
        send_raw(
            &mut client,
            serde_json::json!({"type": "approval_response", "request_id": "r-1", "decision": "approve"}),
        )
        .await;
        send_raw(
            &mut client,
            serde_json::json!({"type": "message", "content": "steer after sign-out"}),
        )
        .await;

        let (code, _) = crate::dashboard_session::test_support::until_closed(
            &mut client,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(
            code,
            Some(4401),
            "the socket closes as soon as the session ends"
        );
        assert!(
            fixture.has_live_turn(&session_key),
            "closing the socket does not cancel the admitted turn"
        );
        fixture.release_next();
        fixture.wait_for_turn_to_settle(&session_key).await;
        let followed_up = fixture.request_seen.try_recv().is_ok();
        assert!(
            !followed_up,
            "nothing sent after sign-out reached the model"
        );
        fixture.shutdown();
    }

    #[test]
    fn a_signed_in_chat_socket_closes_when_its_session_expires_mid_turn() {
        run_ws_regression(
            "ws-signin-expiry-mid-turn",
            a_signed_in_chat_socket_closes_when_its_session_expires_mid_turn_inner,
        );
    }

    async fn a_signed_in_chat_socket_closes_when_its_session_expires_mid_turn_inner() {
        let idp = crate::dashboard_session::test_support::idp(&["admins"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in(&idp.uri()).await;
        let (cookie, _) = fixture.sign_in(2).await;
        let session_id = "signin-expiry-mid-turn";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect_signed_in(session_id, &cookie).await;
        fixture
            .start_parked_turn(&mut client, "hold this turn")
            .await;

        let (code, _) = crate::dashboard_session::test_support::until_closed(
            &mut client,
            Duration::from_secs(8),
        )
        .await;
        assert_eq!(
            code,
            Some(4401),
            "the socket closes when the session expires, mid-turn"
        );
        assert!(fixture.has_live_turn(&session_key));
        fixture.release_next();
        fixture.wait_for_turn_to_settle(&session_key).await;
        fixture.shutdown();
    }

    #[test]
    fn a_signed_in_chat_socket_closes_when_the_account_loses_admin_mid_turn() {
        run_ws_regression(
            "ws-signin-admin-removed-mid-turn",
            a_signed_in_chat_socket_closes_when_the_account_loses_admin_mid_turn_inner,
        );
    }

    async fn a_signed_in_chat_socket_closes_when_the_account_loses_admin_mid_turn_inner() {
        // In both groups: losing the admin mapping leaves a valid session
        // that may no longer use the in-process chat.
        let idp = crate::dashboard_session::test_support::idp(&["admins", "ops"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in(&idp.uri()).await;
        let (cookie, _) = fixture.sign_in(3600).await;
        let session_id = "signin-admin-removed-mid-turn";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect_signed_in(session_id, &cookie).await;
        fixture
            .start_parked_turn(&mut client, "hold this turn")
            .await;

        fixture.revoke_admin();
        send_raw(
            &mut client,
            serde_json::json!({"type": "message", "content": "steer after revocation"}),
        )
        .await;
        let (code, _) = crate::dashboard_session::test_support::until_closed(
            &mut client,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(
            code,
            Some(4403),
            "the socket closes once its account loses the access it needs"
        );
        fixture.release_next();
        fixture.wait_for_turn_to_settle(&session_key).await;
        let followed_up = fixture.request_seen.try_recv().is_ok();
        assert!(
            !followed_up,
            "the steering sent after revocation never reached the model"
        );
        fixture.shutdown();
    }

    #[test]
    fn input_buffered_after_sign_out_between_turns_starts_no_turn() {
        run_ws_regression(
            "ws-signin-buffered-after-signout",
            input_buffered_after_sign_out_between_turns_starts_no_turn_inner,
        );
    }

    async fn input_buffered_after_sign_out_between_turns_starts_no_turn_inner() {
        let idp = crate::dashboard_session::test_support::idp(&["admins"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in(&idp.uri()).await;
        let (cookie, csrf) = fixture.sign_in(3600).await;
        let (mut client, _) = fixture.connect_signed_in("signin-buffered", &cookie).await;

        let status = crate::dashboard_session::test_support::sign_out_over_http(
            fixture.gateway_addr,
            &cookie,
            &csrf,
        )
        .await;
        assert_eq!(status, 204);
        for n in 0..5 {
            send_raw(
                &mut client,
                serde_json::json!({"type": "message", "content": format!("message {n} after sign-out")}),
            )
            .await;
        }
        let (code, _) = crate::dashboard_session::test_support::until_closed(
            &mut client,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(code, Some(4401));
        let started = tokio::time::timeout(Duration::from_millis(500), fixture.request_seen.recv())
            .await
            .is_ok();
        assert!(!started, "a message buffered after sign-out started a turn");
        fixture.shutdown();
    }

    /// What the fixture file holds: it reaches the model only if a file-read
    /// approval was honored.
    const APPROVED_READ: &str = "contents only an honored approval reveals";

    #[test]
    fn an_approval_sent_after_sign_out_resolves_nothing() {
        run_ws_regression(
            "ws-signin-approval-after-signout",
            an_approval_sent_after_sign_out_resolves_nothing_inner,
        );
    }

    async fn an_approval_sent_after_sign_out_resolves_nothing_inner() {
        let idp = crate::dashboard_session::test_support::idp(&["admins"], "gw").await;
        // Every file read asks first, and the turn's first reply reads one.
        let mut fixture = ParkedTurnFixture::spawn_signed_in_with(&idp.uri(), |config| {
            config
                .risk_profiles
                .get_mut("fixture")
                .expect("the fixture's risk profile")
                .always_ask = vec!["file_read".to_string()];
            std::fs::write(config.data_dir.join("note.txt"), APPROVED_READ).expect("fixture file");
        })
        .await;
        fixture.script_tool_call(1, "file_read", serde_json::json!({"path": "note.txt"}));
        let (cookie, csrf) = fixture.sign_in(3600).await;
        let session_id = "signin-approval-after-signout";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect_signed_in(session_id, &cookie).await;
        fixture
            .start_parked_turn(&mut client, "read the note")
            .await;
        fixture.release_next();
        let prompt = next_frame_of(&mut client, "approval_request").await;
        let request_id = prompt["request_id"]
            .as_str()
            .expect("the prompt names its request")
            .to_string();

        let status = crate::dashboard_session::test_support::sign_out_over_http(
            fixture.gateway_addr,
            &cookie,
            &csrf,
        )
        .await;
        assert_eq!(status, 204, "sign-out succeeds");
        send_raw(
            &mut client,
            serde_json::json!({"type": "approval_response", "request_id": request_id, "decision": "approve"}),
        )
        .await;
        send_raw(
            &mut client,
            serde_json::json!({"type": "message", "content": "steer after sign-out"}),
        )
        .await;
        let (code, _) = crate::dashboard_session::test_support::until_closed(
            &mut client,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(
            code,
            Some(4401),
            "the socket closes as soon as the session ends"
        );

        // The turn runs on unattended, and its prompt resolves as a refusal.
        let follow_up = fixture.next_provider_request().await.to_string();
        fixture.release_next();
        fixture.wait_for_turn_to_settle(&session_key).await;
        assert!(
            !follow_up.contains(APPROVED_READ),
            "an approval sent after sign-out was honored"
        );
        assert!(
            !follow_up.contains("steer after sign-out"),
            "steering sent after sign-out reached the model"
        );
        fixture.shutdown();
    }

    #[test]
    fn a_message_waiting_for_the_session_permit_starts_no_turn_after_sign_out() {
        run_ws_regression(
            "ws-signin-permit-wait-after-signout",
            a_message_waiting_for_the_session_permit_starts_no_turn_after_sign_out_inner,
        );
    }

    async fn a_message_waiting_for_the_session_permit_starts_no_turn_after_sign_out_inner() {
        let idp = crate::dashboard_session::test_support::idp(&["admins"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in(&idp.uri()).await;
        let (cookie, csrf) = fixture.sign_in(3600).await;
        let session_id = "signin-permit-wait";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        // A first viewer's turn holds the session's permit and runs on after
        // the viewer leaves.
        let (mut first, _) = fixture.connect_signed_in(session_id, &cookie).await;
        fixture
            .start_parked_turn(&mut first, "hold the permit")
            .await;
        disconnect_viewer(first).await;
        // A second socket's message, sent while still signed in, waits for it.
        let (mut second, _) = fixture.connect_signed_in(session_id, &cookie).await;
        send_chat(&mut second, "queued before sign-out").await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let status = crate::dashboard_session::test_support::sign_out_over_http(
            fixture.gateway_addr,
            &cookie,
            &csrf,
        )
        .await;
        assert_eq!(status, 204, "sign-out succeeds");
        let (code, _) = crate::dashboard_session::test_support::until_closed(
            &mut second,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(
            code,
            Some(4401),
            "a socket waiting for the permit closes when the session ends"
        );
        fixture.release_next();
        fixture.wait_for_turn_to_settle(&session_key).await;
        let started = tokio::time::timeout(Duration::from_millis(500), fixture.request_seen.recv())
            .await
            .is_ok();
        assert!(!started, "the queued message started a turn after sign-out");
        fixture.shutdown();
    }

    #[test]
    fn a_message_after_the_account_loses_admin_between_turns_starts_no_turn() {
        run_ws_regression(
            "ws-signin-admin-removed-between-turns",
            a_message_after_the_account_loses_admin_between_turns_starts_no_turn_inner,
        );
    }

    async fn a_message_after_the_account_loses_admin_between_turns_starts_no_turn_inner() {
        // Still signed in afterwards (`ops`), so the socket must close for the
        // lost access (4403), not for an ended session.
        let idp = crate::dashboard_session::test_support::idp(&["admins", "ops"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in(&idp.uri()).await;
        let (cookie, _) = fixture.sign_in(3600).await;
        // One socket past its connect frame, one whose message is its first.
        let (mut connected, _) = fixture
            .connect_signed_in("signin-revoked-connected", &cookie)
            .await;
        send_raw(&mut connected, serde_json::json!({"type": "connect"})).await;
        assert_eq!(
            next_frame_of(&mut connected, "connected").await["type"],
            "connected"
        );
        let (mut fresh, _) = fixture
            .connect_signed_in("signin-revoked-fresh", &cookie)
            .await;

        fixture.revoke_admin();
        // Past its connect frame, a frame that takes no turn permit (an
        // approval) is checked on its own; a first message, through the permit.
        send_raw(
            &mut connected,
            serde_json::json!({"type": "approval_response", "request_id": "r-1", "decision": "approve"}),
        )
        .await;
        send_chat(&mut fresh, "sent after the account lost admin").await;
        for client in [&mut connected, &mut fresh] {
            let (code, _) = crate::dashboard_session::test_support::until_closed(
                client,
                Duration::from_secs(5),
            )
            .await;
            assert_eq!(code, Some(4403), "the socket closes for the access it lost");
        }
        let started = tokio::time::timeout(Duration::from_millis(500), fixture.request_seen.recv())
            .await
            .is_ok();
        assert!(
            !started,
            "a message sent after the account lost admin started a turn"
        );
        fixture.shutdown();
    }

    // ── Dashboard sign-in: a check that outlasts its session ──────────

    #[derive(Clone, Copy, Debug)]
    enum SlowCheckEnd {
        /// The session's hard expiry passes during the check.
        Expiry,
        /// The socket's gateway generation stops during the check.
        GenerationStop,
    }

    /// A real approval prompt is answered while the frame's check has to
    /// verify the session again and the provider is slow; meanwhile the
    /// session's hard expiry passes, or its generation stops. The socket
    /// closes with the matching code, the approval resolves nothing, and the
    /// steering sent with it never reaches the model.
    async fn an_approval_answered_during_a_slow_check(end: SlowCheckEnd) {
        let idp = crate::dashboard_session::test_support::idp(&["admins"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in_with(&idp.uri(), |config| {
            config
                .risk_profiles
                .get_mut("fixture")
                .expect("the fixture's risk profile")
                .always_ask = vec!["file_read".to_string()];
            std::fs::write(config.data_dir.join("note.txt"), APPROVED_READ).expect("fixture file");
            crate::dashboard_session::test_support::revalidate_after(config, 2);
        })
        .await;
        fixture.script_tool_call(1, "file_read", serde_json::json!({"path": "note.txt"}));
        let lifetime = match end {
            SlowCheckEnd::Expiry => 12,
            SlowCheckEnd::GenerationStop => 3600,
        };
        let (cookie, _) = fixture.sign_in(lifetime).await;
        let session_id = match end {
            SlowCheckEnd::Expiry => "signin-slow-check-expiry",
            SlowCheckEnd::GenerationStop => "signin-slow-check-stop",
        };
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect_signed_in(session_id, &cookie).await;
        fixture
            .start_parked_turn(&mut client, "read the note")
            .await;
        fixture.release_next();
        let prompt = next_frame_of(&mut client, "approval_request").await;
        let request_id = prompt["request_id"]
            .as_str()
            .expect("the prompt names its request")
            .to_string();

        // The approval's check is due to verify again, and the provider is
        // now slower than what is left of the session.
        tokio::time::sleep(crate::dashboard_session::test_support::UNTIL_DUE).await;
        crate::dashboard_session::test_support::slow_introspection(
            &idp,
            &["admins"],
            "gw",
            Duration::from_secs(16),
        )
        .await;
        send_raw(
            &mut client,
            serde_json::json!({"type": "approval_response", "request_id": request_id, "decision": "approve"}),
        )
        .await;
        send_raw(
            &mut client,
            serde_json::json!({"type": "message", "content": "steer after the end"}),
        )
        .await;
        let expected = match end {
            SlowCheckEnd::Expiry => 4401,
            SlowCheckEnd::GenerationStop => {
                tokio::time::sleep(Duration::from_millis(300)).await;
                fixture.state.shutdown_tx.send_replace(true);
                1001
            }
        };
        let (code, _) = crate::dashboard_session::test_support::until_closed(
            &mut client,
            Duration::from_secs(12),
        )
        .await;
        assert_eq!(
            code,
            Some(expected),
            "{end:?}: the socket closes at the end"
        );

        let follow_up = fixture.next_provider_request().await.to_string();
        fixture.release_next();
        fixture.wait_for_turn_to_settle(&session_key).await;
        assert!(
            !follow_up.contains(APPROVED_READ),
            "{end:?}: an approval checked past the end was honored"
        );
        assert!(
            !follow_up.contains("steer after the end"),
            "{end:?}: steering checked past the end reached the model"
        );
        fixture.shutdown();
    }

    #[test]
    fn an_approval_checked_past_the_sessions_hard_expiry_resolves_nothing() {
        run_ws_regression(
            "ws-signin-slow-check-expiry",
            an_approval_checked_past_the_sessions_hard_expiry_resolves_nothing_inner,
        );
    }

    async fn an_approval_checked_past_the_sessions_hard_expiry_resolves_nothing_inner() {
        an_approval_answered_during_a_slow_check(SlowCheckEnd::Expiry).await;
    }

    #[test]
    fn an_approval_checked_across_a_generation_stop_resolves_nothing() {
        run_ws_regression(
            "ws-signin-slow-check-stop",
            an_approval_checked_across_a_generation_stop_resolves_nothing_inner,
        );
    }

    async fn an_approval_checked_across_a_generation_stop_resolves_nothing_inner() {
        an_approval_answered_during_a_slow_check(SlowCheckEnd::GenerationStop).await;
    }

    #[test]
    fn a_chat_socket_closed_mid_turn_releases_its_session_watch() {
        run_ws_regression(
            "ws-signin-release-watch",
            a_chat_socket_closed_mid_turn_releases_its_session_watch_inner,
        );
    }

    /// Once a signed-in chat socket closes mid-turn, the turn that runs on
    /// unattended holds nothing of the session: not its watch, nor any
    /// recheck (and token copy) the watch had in flight.
    async fn a_chat_socket_closed_mid_turn_releases_its_session_watch_inner() {
        let idp = crate::dashboard_session::test_support::idp(&["admins"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in(&idp.uri()).await;
        let (cookie, csrf) = fixture.sign_in(3600).await;
        let dashboard = Arc::clone(&fixture.signed_in().dashboard);
        let baseline = Arc::strong_count(&dashboard);
        let session_id = "signin-release-watch";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect_signed_in(session_id, &cookie).await;
        fixture
            .start_parked_turn(&mut client, "hold this turn")
            .await;
        assert!(
            Arc::strong_count(&dashboard) > baseline,
            "the open socket holds its session watch"
        );

        let status = crate::dashboard_session::test_support::sign_out_over_http(
            fixture.gateway_addr,
            &cookie,
            &csrf,
        )
        .await;
        assert_eq!(status, 204, "sign-out succeeds");
        let (code, _) = crate::dashboard_session::test_support::until_closed(
            &mut client,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(code, Some(4401));
        let released = tokio::time::timeout(Duration::from_secs(3), async {
            while Arc::strong_count(&dashboard) > baseline {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .is_ok();
        assert!(
            fixture.has_live_turn(&session_key),
            "the turn is still running unattended"
        );
        assert!(
            released,
            "the unattended turn still holds the session watch ({} > {baseline})",
            Arc::strong_count(&dashboard)
        );
        fixture.release_next();
        fixture.wait_for_turn_to_settle(&session_key).await;
        fixture.shutdown();
    }

    #[test]
    fn a_stalled_viewer_does_not_hold_an_ended_sessions_watch() {
        run_ws_regression(
            "ws-signin-stalled-viewer",
            a_stalled_viewer_does_not_hold_an_ended_sessions_watch_inner,
        );
    }

    /// A viewer that stops reading stalls the socket's writes. Ending the
    /// session must still release the socket's session watch, without the
    /// viewer reading anything and while the turn is still running.
    async fn a_stalled_viewer_does_not_hold_an_ended_sessions_watch_inner() {
        let idp = crate::dashboard_session::test_support::idp(&["admins"], "gw").await;
        let mut fixture = ParkedTurnFixture::spawn_signed_in(&idp.uri()).await;
        // Far more than the socket buffers hold, so the gateway's writes stall.
        fixture.script_long_reply(1, 48 * 1024 * 1024);
        let (cookie, csrf) = fixture.sign_in(3600).await;
        let dashboard = Arc::clone(&fixture.signed_in().dashboard);
        let baseline = Arc::strong_count(&dashboard);
        let session_id = "signin-stalled-viewer";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect_signed_in(session_id, &cookie).await;
        fixture.start_parked_turn(&mut client, "write a lot").await;
        // From here on the viewer reads nothing.
        fixture.release_next();
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(
            Arc::strong_count(&dashboard) > baseline,
            "the open socket holds its session watch"
        );

        let status = crate::dashboard_session::test_support::sign_out_over_http(
            fixture.gateway_addr,
            &cookie,
            &csrf,
        )
        .await;
        assert_eq!(status, 204, "sign-out succeeds");
        let released = tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&dashboard) > baseline {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .is_ok();
        assert!(
            fixture.has_live_turn(&session_key),
            "the turn is still running"
        );
        assert!(
            released,
            "a stalled write kept the ended session's watch ({} > {baseline})",
            Arc::strong_count(&dashboard)
        );
        drop(client);
        fixture.shutdown();
    }

    #[test]
    fn websocket_terminal_trim_survives_done_without_changing_usage_or_next_turn() {
        run_ws_regression("ws-terminal-context-trim", || async {
            // The initial estimate fits. A deliberately larger measured usage
            // calibrates the terminal retained-history trim after the reply.
            let mut fixture =
                ParkedTurnFixture::spawn_with_context(Some((180_000, 100_000, 200_000))).await;
            let session_id = "terminal-context-trim";
            let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
            fixture
                .backend
                .replace_conversation_state(
                    &session_key,
                    &[
                        zeroclaw_providers::ChatMessage::user("old request ".repeat(2_000)),
                        zeroclaw_providers::ChatMessage::assistant("old reply ".repeat(2_000)),
                    ],
                    false,
                )
                .expect("seed prior turn");
            let (mut client, _) = fixture.connect(session_id).await;
            let request = fixture
                .start_parked_turn(&mut client, "give a short final answer")
                .await;
            assert!(
                provider_messages(&request)
                    .iter()
                    .any(|(_, text)| text.contains("old request")),
                "old turn must reach the provider before the terminal trim"
            );
            fixture.release_next();
            let mut trims = Vec::new();
            let done = loop {
                let frame = next_text_frame(&mut client).await;
                match frame["type"].as_str() {
                    Some("history_trimmed") => trims.push(frame),
                    Some("done") => break frame,
                    Some("error") => panic!("unexpected turn error: {frame}"),
                    _ => {}
                }
            };
            let trim = trims.last().expect("real terminal trim reaches socket");
            assert!(trim["dropped_messages"].as_u64().expect("dropped count") > 0);
            assert_eq!(trim["tokens_after_source"], "calibrated");
            assert_eq!(done["context_input_tokens"], trim["tokens_after"]);
            assert_eq!(done["context_input_tokens_source"], "calibrated");
            assert_eq!(done["last_input_tokens"], 180_000);
            assert_eq!(done["input_tokens"], 180_000);
            assert_eq!(done["usage_by_provider"][0]["input_tokens"], 180_000);
            assert_eq!(done["max_context_tokens"], 100_000);
            assert_eq!(done["model_context_window"], 200_000);
            assert_ne!(done["context_input_tokens"], done["last_input_tokens"]);
            // Optional validation artifact for replay through the actual web
            // page. No production setting or default test-side file write.
            if let Some(path) = std::env::var_os("ZEROCLAW_CONTEXT_METER_TEST_FRAMES_PATH") {
                trims.push(done.clone());
                std::fs::write(
                    path,
                    serde_json::to_vec_pretty(&trims).expect("serialize WS capture"),
                )
                .expect("write WS capture");
            }
            fixture.wait_for_turn_to_settle(&session_key).await;

            // A fresh turn on the same socket must not inherit the override.
            fixture
                .start_parked_turn(&mut client, "one more short answer")
                .await;
            fixture.release_next();
            let next_done = loop {
                let frame = next_text_frame(&mut client).await;
                match frame["type"].as_str() {
                    Some("done") => break frame,
                    Some("history_trimmed" | "error") => {
                        panic!("unexpected next-turn frame: {frame}")
                    }
                    _ => {}
                }
            };
            assert_eq!(next_done["last_input_tokens"], 1);
            assert!(next_done.get("context_input_tokens").is_none());
            assert!(next_done.get("context_input_tokens_source").is_none());
            fixture.wait_for_turn_to_settle(&session_key).await;
            fixture.shutdown();
        });
    }

    #[test]
    fn websocket_client_disconnect_mid_turn_lets_the_turn_finish_and_persist() {
        run_ws_regression(
            "ws-detach-survives",
            websocket_client_disconnect_mid_turn_lets_the_turn_finish_and_persist_inner,
        );
    }

    async fn websocket_client_disconnect_mid_turn_lets_the_turn_finish_and_persist_inner() {
        // Regression: navigating away, closing the tab, or a dropped
        // connection must not cancel a running agent turn. The turn
        // finishes unattended, persists its real response, and a later socket
        // on the same session resumes the completed transcript.
        let mut fixture = ParkedTurnFixture::spawn().await;
        let session_id = "detach-regression";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, session_start) = fixture.connect(session_id).await;
        assert_eq!(session_start["resumed"], false);

        let prompt = "keep working while I am away";
        fixture.start_parked_turn(&mut client, prompt).await;
        assert!(
            fixture.has_live_turn(&session_key),
            "an in-flight turn registers its abort token"
        );

        disconnect_viewer(client).await;
        assert!(
            fixture.has_live_turn(&session_key),
            "a client disconnect must not cancel the running turn"
        );
        assert_eq!(
            fixture.session_state(&session_key).as_deref(),
            Some("running"),
            "the detached turn is still reported as running"
        );

        // Nobody is attached; let the provider finish the turn.
        fixture.release_next();
        fixture.wait_for_turn_to_settle(&session_key).await;

        let transcript = fixture.backend.load(&session_key);
        let turns: Vec<(&str, &str)> = transcript
            .iter()
            .map(|message| (message.role.as_str(), message.content.as_str()))
            .collect();
        // The runtime prefixes the persisted user turn with its date stamp;
        // the prompt itself is what must survive.
        assert!(
            matches!(turns.as_slice(), [("user", user), ("assistant", PARKED_TURN_RESPONSE)] if user.ends_with(prompt)),
            "the detached turn persists its real response, not an interruption marker: {turns:?}"
        );
        let interrupted =
            zeroclaw_runtime::i18n::get_required_cli_string("turn-interrupted-by-user");
        assert!(
            !transcript
                .iter()
                .any(|message| message.content.contains(&interrupted)),
            "no message carries the interruption marker: {turns:?}"
        );

        // Reattach: a new socket on the same session resumes the finished turn.
        let (client, session_start) = fixture.connect(session_id).await;
        assert_eq!(session_start["resumed"], true);
        assert_eq!(session_start["message_count"], transcript.len());
        drop(client);
        fixture.shutdown();
    }

    #[test]
    fn reconnect_during_detached_turn_refreshes_history_before_the_follow_up() {
        run_ws_regression(
            "ws-detach-reconnect-history",
            reconnect_during_detached_turn_refreshes_history_before_the_follow_up_inner,
        );
    }

    async fn reconnect_during_detached_turn_refreshes_history_before_the_follow_up_inner() {
        // A socket that reconnects while the detached turn is still running
        // seeds its agent from the transcript as persisted at that moment. Its
        // follow-up waits for that turn on the session permit and must then
        // run on the transcript the turn persisted, not on the stale snapshot.
        let mut fixture = ParkedTurnFixture::spawn().await;
        let session_id = "detach-reconnect";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let first_prompt = "start the long task";
        let follow_up = "now continue from where that left off";

        let (mut first, _) = fixture.connect(session_id).await;
        let first_request = fixture.start_parked_turn(&mut first, first_prompt).await;
        let first_messages = provider_messages(&first_request);
        assert!(
            matches!(first_messages.last(), Some((role, text)) if role == "user" && text.ends_with(first_prompt)),
            "the first turn carries its own prompt: {first_messages:?}"
        );
        disconnect_viewer(first).await;
        assert!(fixture.has_live_turn(&session_key));

        // Reconnect before the detached turn finishes: nothing is persisted
        // yet, so this socket's history snapshot is empty.
        let (mut second, session_start) = fixture.connect(session_id).await;
        assert_eq!(session_start["resumed"], false);
        assert_eq!(session_start["message_count"], 0);

        // The follow-up queues behind the running turn on the session permit;
        // it must not start a concurrent turn.
        send_chat(&mut second, follow_up).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            fixture.has_live_turn(&session_key),
            "the detached turn is still the live turn"
        );
        assert!(
            fixture.request_seen.try_recv().is_err(),
            "the follow-up waits for the permit instead of reaching the provider"
        );

        // Let the first turn finish. The queued follow-up then runs, and its
        // provider request must include what the first turn persisted.
        fixture.release_next();
        let second_request = fixture.next_provider_request().await;
        let messages = provider_messages(&second_request);
        let tail: Vec<(&str, &str)> = messages
            .iter()
            .rev()
            .take(3)
            .rev()
            .map(|(role, text)| (role.as_str(), text.as_str()))
            .collect();
        assert!(
            matches!(
                tail.as_slice(),
                [("user", earlier), ("assistant", PARKED_TURN_RESPONSE), ("user", latest)]
                    if earlier.ends_with(first_prompt) && latest.ends_with(follow_up)
            ),
            "the follow-up runs on the transcript the detached turn persisted: {messages:?}"
        );

        // The follow-up completes on the attached socket with its own response.
        fixture.release_next();
        let done = loop {
            let frame = next_text_frame(&mut second).await;
            match frame["type"].as_str() {
                Some("done") => break frame,
                Some("error") => panic!("follow-up turn failed: {frame}"),
                _ => {}
            }
        };
        // Fork: the turn hub makes the reconnected socket an observer of the
        // detached turn, so its follow-up arrives as steering and the turn
        // continues past its first answer instead of queuing a second turn.
        // The `done` frame covers the whole steered turn and ends with the
        // follow-up's reply (upstream would report the follow-up turn alone).
        let full_response = done["full_response"].as_str().unwrap_or_default();
        assert!(
            full_response.ends_with(PARKED_TURN_RESPONSE),
            "the steered turn ends with the follow-up's reply: {done}"
        );
        fixture.wait_for_turn_to_settle(&session_key).await;

        let transcript = fixture.backend.load(&session_key);
        let turns: Vec<(&str, &str)> = transcript
            .iter()
            .map(|message| (message.role.as_str(), message.content.as_str()))
            .collect();
        assert!(
            matches!(
                turns.as_slice(),
                [
                    ("user", earlier),
                    ("assistant", PARKED_TURN_RESPONSE),
                    ("user", latest),
                    ("assistant", PARKED_TURN_RESPONSE),
                ] if earlier.ends_with(first_prompt) && latest.ends_with(follow_up)
            ),
            "both turns persist in order without duplication: {turns:?}"
        );
        drop(second);
        fixture.shutdown();
    }

    /// The next frame, expected to be the server's close frame.
    async fn next_close_frame(client: &mut WsClient) -> (u16, String) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match client.next().await {
                    Some(Ok(ClientMessage::Close(Some(frame)))) => {
                        break (u16::from(frame.code), frame.reason.to_string());
                    }
                    Some(Ok(ClientMessage::Close(None))) => {
                        panic!("the gateway must say why it closes the socket")
                    }
                    Some(Ok(_)) => {}
                    other => panic!("socket ended without a close frame: {other:?}"),
                }
            }
        })
        .await
        .expect("close frame deadline")
    }

    /// Run one turn on `client` to its `done` frame.
    async fn run_turn_to_done(
        fixture: &mut ParkedTurnFixture,
        client: &mut WsClient,
        content: &str,
    ) {
        fixture.start_parked_turn(client, content).await;
        fixture.release_next();
        loop {
            if next_text_frame(client).await["type"] == "done" {
                break;
            }
        }
    }

    #[test]
    fn idle_sockets_are_closed_for_reconnect_when_the_gateway_instance_stops() {
        run_ws_regression(
            "ws-stop-closes-idle",
            idle_sockets_are_closed_for_reconnect_when_the_gateway_instance_stops_inner,
        );
    }

    async fn idle_sockets_are_closed_for_reconnect_when_the_gateway_instance_stops_inner() {
        let mut fixture = ParkedTurnFixture::spawn().await;

        // One socket that has never sent a frame, and one that has finished a
        // turn and is waiting for the next message. A reload leaves both
        // attached to an instance that will never run another turn.
        let (mut unused, _) = fixture.connect("stop-unused").await;
        let (mut used, _) = fixture.connect("stop-used").await;
        run_turn_to_done(&mut fixture, &mut used, "hello").await;

        fixture
            .state
            .shutdown_tx
            .send(true)
            .expect("the chat sockets watch the stop signal");

        for client in [&mut unused, &mut used] {
            let (code, reason) = next_close_frame(client).await;
            assert_eq!(code, WS_CLOSE_GOING_AWAY);
            assert_eq!(reason, "gateway restarting");
        }
        fixture.shutdown();
    }

    #[test]
    fn a_socket_that_cannot_be_admitted_at_setup_is_refused_and_closed() {
        run_ws_regression(
            "ws-setup-refused",
            a_socket_that_cannot_be_admitted_at_setup_is_refused_and_closed_inner,
        );
    }

    async fn a_socket_that_cannot_be_admitted_at_setup_is_refused_and_closed_inner() {
        let fixture = ParkedTurnFixture::spawn().await;
        let _deleting = fixture
            .state
            .agent_lifecycle
            .begin_delete("web")
            .expect("nothing blocks the delete");

        // The agent is built on the first frame; with a delete in progress it
        // cannot be, so there is no socket to keep for a retry.
        let (mut client, _) = fixture.connect("setup-refused").await;
        send_chat(&mut client, "hello").await;

        let refusal = next_text_frame(&mut client).await;
        assert_eq!(refusal["code"], "AGENT_LIFECYCLE_UNAVAILABLE");
        let (code, reason) = next_close_frame(&mut client).await;
        assert_eq!(code, WS_CLOSE_GOING_AWAY);
        assert_eq!(reason, "agent lifecycle changed");
        fixture.shutdown();
    }

    #[test]
    fn a_stop_signal_lets_a_running_turn_finish_before_the_socket_closes() {
        run_ws_regression(
            "ws-stop-spares-turn",
            a_stop_signal_lets_a_running_turn_finish_before_the_socket_closes_inner,
        );
    }

    async fn a_stop_signal_lets_a_running_turn_finish_before_the_socket_closes_inner() {
        let mut fixture = ParkedTurnFixture::spawn().await;
        let (mut client, _) = fixture.connect("stop-mid-turn").await;
        fixture.start_parked_turn(&mut client, "hello").await;

        fixture
            .state
            .shutdown_tx
            .send(true)
            .expect("the chat socket watches the stop signal");

        // While the turn is parked the socket must stay open.
        let early = tokio::time::timeout(Duration::from_millis(400), async {
            loop {
                if let Some(Ok(ClientMessage::Close(_))) | None = client.next().await {
                    break;
                }
            }
        })
        .await;
        assert!(
            early.is_err(),
            "the socket closed while its turn was running"
        );

        fixture.release_next();
        loop {
            if next_text_frame(&mut client).await["type"] == "done" {
                break;
            }
        }
        let (code, reason) = next_close_frame(&mut client).await;
        assert_eq!(code, WS_CLOSE_GOING_AWAY);
        assert_eq!(reason, "gateway restarting");
        fixture.shutdown();
    }

    #[test]
    fn a_stop_signal_from_before_the_connection_does_not_close_it() {
        run_ws_regression(
            "ws-stale-stop-signal",
            a_stop_signal_from_before_the_connection_does_not_close_it_inner,
        );
    }

    async fn a_stop_signal_from_before_the_connection_does_not_close_it_inner() {
        let mut fixture = ParkedTurnFixture::spawn().await;
        // The signal's channel outlives one gateway instance: a supervisor
        // that restarts the gateway hands the next instance a channel whose
        // value is still `true`.
        fixture.state.shutdown_tx.send_replace(true);

        let (mut client, _) = fixture.connect("after-stale-stop").await;
        run_turn_to_done(&mut fixture, &mut client, "hello").await;
        run_turn_to_done(&mut fixture, &mut client, "and again").await;
        fixture.shutdown();
    }

    #[test]
    fn a_socket_whose_lifecycle_generation_closed_is_refused_once_then_closed() {
        run_ws_regression(
            "ws-generation-closed",
            a_socket_whose_lifecycle_generation_closed_is_refused_once_then_closed_inner,
        );
    }

    async fn a_socket_whose_lifecycle_generation_closed_is_refused_once_then_closed_inner() {
        let mut fixture = ParkedTurnFixture::spawn().await;
        let (mut client, _) = fixture.connect("generation-closed").await;
        run_turn_to_done(&mut fixture, &mut client, "hello").await;

        // The generation is retired without the stop signal reaching the
        // socket, so the refusal path is the one under test.
        fixture.state.agent_lifecycle.close_generation();
        send_chat(&mut client, "are you still there").await;

        let refusal = next_text_frame(&mut client).await;
        assert_eq!(refusal["code"], "AGENT_LIFECYCLE_UNAVAILABLE");
        let (code, reason) = next_close_frame(&mut client).await;
        assert_eq!(code, WS_CLOSE_GOING_AWAY);
        assert_eq!(reason, "agent lifecycle changed");
        fixture.shutdown();
    }

    #[test]
    fn a_delete_in_progress_refuses_the_turn_but_keeps_the_socket() {
        run_ws_regression(
            "ws-delete-in-progress",
            a_delete_in_progress_refuses_the_turn_but_keeps_the_socket_inner,
        );
    }

    async fn a_delete_in_progress_refuses_the_turn_but_keeps_the_socket_inner() {
        let mut fixture = ParkedTurnFixture::spawn().await;
        let (mut client, _) = fixture.connect("delete-in-progress").await;
        run_turn_to_done(&mut fixture, &mut client, "hello").await;

        let deleting = fixture
            .state
            .agent_lifecycle
            .begin_delete("web")
            .expect("an idle socket does not block a delete");
        send_chat(&mut client, "during the delete").await;
        let refusal = next_text_frame(&mut client).await;
        assert_eq!(refusal["code"], "AGENT_LIFECYCLE_UNAVAILABLE");

        // The delete was not committed, so the same socket runs the next turn.
        drop(deleting);
        run_turn_to_done(&mut fixture, &mut client, "after the delete was abandoned").await;
        fixture.shutdown();
    }

    #[test]
    fn stale_socket_rebuilds_after_delete_and_equal_length_recreate() {
        run_ws_regression(
            "ws-delete-recreate",
            stale_socket_rebuilds_after_delete_and_equal_length_recreate_inner,
        );
    }

    async fn stale_socket_rebuilds_after_delete_and_equal_length_recreate_inner() {
        // An idle socket keeps the history it loaded. If its session is
        // deleted and recreated under the same id with a transcript of the
        // same length, its next turn must run on the new transcript, not send
        // the deleted conversation to the provider.
        let mut fixture = ParkedTurnFixture::spawn().await;
        let session_id = "delete-recreate";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");

        let (mut old, _) = fixture.connect(session_id).await;
        fixture
            .start_parked_turn(&mut old, "deleted conversation prompt")
            .await;
        fixture.release_next();
        while next_text_frame(&mut old).await["type"] != "done" {}
        fixture.wait_for_turn_to_settle(&session_key).await;
        let old_len = fixture.backend.load(&session_key).len();

        let response = crate::api::handle_api_session_delete(
            axum::extract::State(fixture.state.clone()),
            HeaderMap::new(),
            axum::extract::Path(session_id.to_string()),
        )
        .await
        .into_response();
        assert!(
            response.status().is_success(),
            "delete: {}",
            response.status()
        );

        let (mut new, _) = fixture.connect(session_id).await;
        fixture
            .start_parked_turn(&mut new, "recreated conversation prompt")
            .await;
        fixture.release_next();
        while next_text_frame(&mut new).await["type"] != "done" {}
        fixture.wait_for_turn_to_settle(&session_key).await;
        assert_eq!(
            fixture.backend.load(&session_key).len(),
            old_len,
            "the recreated transcript has the same length the old socket saw"
        );

        send_chat(&mut old, "follow-up on the old socket").await;
        let request = fixture.next_provider_request().await;
        let texts: Vec<String> = provider_messages(&request)
            .into_iter()
            .map(|(_, text)| text)
            .collect();
        assert!(
            !texts
                .iter()
                .any(|text| text.contains("deleted conversation prompt")),
            "the old socket must not send the deleted conversation: {texts:?}"
        );
        assert!(
            texts
                .iter()
                .any(|text| text.contains("recreated conversation prompt")),
            "the old socket runs on the recreated transcript: {texts:?}"
        );
        fixture.release_next();
        drop(old);
        drop(new);
        fixture.shutdown();
    }

    #[test]
    fn delete_waits_for_a_running_turn_before_removing_its_transcript() {
        run_ws_regression(
            "ws-delete-serialized",
            delete_waits_for_a_running_turn_before_removing_its_transcript_inner,
        );
    }

    async fn delete_waits_for_a_running_turn_before_removing_its_transcript_inner() {
        // Deletion takes the session permit after cancelling the running
        // turn, so the turn unwinds before its transcript is removed and
        // nothing it persists can outlive the delete.
        let mut fixture = ParkedTurnFixture::spawn().await;
        let session_id = "delete-serialized";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect(session_id).await;
        fixture
            .start_parked_turn(&mut client, "work in progress")
            .await;
        let before = fixture.state.session_queue.generation(&session_key);

        let response = crate::api::handle_api_session_delete(
            axum::extract::State(fixture.state.clone()),
            HeaderMap::new(),
            axum::extract::Path(session_id.to_string()),
        )
        .await
        .into_response();

        assert!(
            response.status().is_success(),
            "delete: {}",
            response.status()
        );
        assert!(
            !fixture.has_live_turn(&session_key),
            "delete returned only after the cancelled turn released the session"
        );
        assert!(
            fixture.backend.load(&session_key).is_empty(),
            "nothing the turn persisted outlived the delete"
        );
        assert!(fixture.state.session_queue.generation(&session_key) > before);
        fixture.release_next();
        drop(client);
        fixture.shutdown();
    }

    #[test]
    fn session_abort_still_cancels_a_detached_turn() {
        run_ws_regression(
            "ws-detach-abort",
            session_abort_still_cancels_a_detached_turn_inner,
        );
    }

    async fn session_abort_still_cancels_a_detached_turn_inner() {
        // The explicit abort endpoint remains the one thing that cancels a
        // turn, and it keeps working after the viewer has gone: the detached
        // turn neither hot-loops nor outlives an abort.
        let mut fixture = ParkedTurnFixture::spawn().await;
        let session_id = "detach-then-abort";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let (mut client, _) = fixture.connect(session_id).await;
        fixture
            .start_parked_turn(&mut client, "keep working until I say stop")
            .await;

        disconnect_viewer(client).await;
        assert!(fixture.has_live_turn(&session_key));

        let response = crate::api::handle_api_session_abort(
            axum::extract::State(fixture.state.clone()),
            HeaderMap::new(),
            axum::extract::Path(session_id.to_string()),
        )
        .await
        .into_response();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        fixture.wait_for_turn_to_settle(&session_key).await;

        let transcript = fixture.backend.load(&session_key);
        let interrupted =
            zeroclaw_runtime::i18n::get_required_cli_string("turn-interrupted-by-user");
        assert!(
            transcript.iter().any(
                |message| message.role == "assistant" && message.content.contains(&interrupted)
            ),
            "an explicit abort persists the interruption marker: {transcript:?}"
        );
        assert!(
            !transcript
                .iter()
                .any(|message| message.content.contains(PARKED_TURN_RESPONSE)),
            "the aborted turn never received the provider's response"
        );
        fixture.release_next();
        fixture.shutdown();
    }

    #[tokio::test]
    async fn websocket_ping_interval_skips_missed_ticks() {
        let mut config = zeroclaw_config::schema::Config::default();
        config.gateway.websocket_ping_interval_secs = 1;

        let interval = websocket_ping_interval(&config).expect("enabled ping interval");

        assert_eq!(
            interval.missed_tick_behavior(),
            tokio::time::MissedTickBehavior::Skip
        );
    }

    #[test]
    fn websocket_ping_interval_handles_unvalidated_overflow_without_panicking() {
        let mut config = zeroclaw_config::schema::Config::default();
        config.gateway.websocket_ping_interval_secs = u64::MAX;

        assert!(websocket_ping_interval(&config).is_none());
    }

    #[tokio::test]
    async fn idle_chat_route_pings_before_and_preserves_the_first_client_message() {
        use axum::{Router, routing::get};
        use tokio_tungstenite::{connect_async, tungstenite::Message as ClientMessage};
        use zeroclaw_config::{
            multi_agent::MemoryBackendKind,
            schema::{AliasedAgentConfig, Config},
        };

        let tmp = tempfile::TempDir::new().expect("temporary config root");
        let mut config = Config {
            data_dir: tmp.path().join("data"),
            config_path: tmp.path().join("config.toml"),
            ..Config::default()
        };
        std::fs::create_dir_all(&config.data_dir).expect("test data directory");
        config.gateway.websocket_ping_interval_secs = 1;
        let mut agent = AliasedAgentConfig::default();
        agent.memory.backend = MemoryBackendKind::None;
        // The upgrade now refuses agents that cannot take a turn; this test
        // is about idle pings and onboarding, so keep the fixture dispatchable
        // without configuring a real provider (NEEDS_ONBOARDING still applies).
        agent.model_provider = "dummy".into();
        agent.risk_profile = "fixture".into();
        config.agents.insert("web".to_string(), agent);

        let app = Router::new()
            .route("/ws/chat", get(handle_ws_chat))
            .with_state(crate::api::test_state(config));
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("test listener");
        let address = listener.local_addr().expect("test listener address");
        let server = zeroclaw_spawn::spawn!(async move {
            axum::serve(listener, app)
                .await
                .expect("test gateway server");
        });

        let (mut socket, _) = connect_async(format!(
            // This URL connects only to the test's loopback listener.
            "ws://{address}/ws/chat?agent=web&session_id=idle-test" // nosemgrep: javascript.lang.security.detect-insecure-websocket.detect-insecure-websocket
        ))
        .await
        .expect("chat WebSocket upgrade");

        let session_start = tokio::time::timeout(Duration::from_secs(1), socket.next())
            .await
            .expect("session_start timeout")
            .expect("session_start frame")
            .expect("session_start transport");
        assert!(matches!(session_start, ClientMessage::Text(_)));

        let ping = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .expect("idle ping timeout")
            .expect("idle ping frame")
            .expect("idle ping transport");
        assert!(matches!(ping, ClientMessage::Ping(_)));

        socket
            .send(ClientMessage::Text(
                serde_json::json!({"type": "message", "content": "hello"})
                    .to_string()
                    .into(),
            ))
            .await
            .expect("first chat message after idle ping");

        let response = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let frame = socket
                    .next()
                    .await
                    .expect("response frame")
                    .expect("response transport");
                if let ClientMessage::Text(text) = frame {
                    break serde_json::from_str::<serde_json::Value>(&text)
                        .expect("JSON response frame");
                }
            }
        })
        .await
        .expect("first chat response timeout");

        assert_eq!(response["code"], "NEEDS_ONBOARDING");
        server.abort();
    }

    #[test]
    fn first_chat_message_content_preserves_the_message_for_dispatch() {
        let text = serde_json::json!({
            "type": "message",
            "content": "hello after an idle keepalive"
        })
        .to_string();

        assert_eq!(
            first_chat_message_content(&text).as_deref(),
            Some("hello after an idle keepalive")
        );
    }

    // ── Resume guards ─────────────────────────────────────────────

    #[test]
    fn resume_guard_allows_fresh_and_same_agent_sessions() {
        // Fresh session (no stored alias) and matching alias both proceed,
        // with and without device scoping.
        for scoped in [false, true] {
            assert!(resume_refusal_frame(None, "a", false, scoped, None, None).is_none());
            assert!(resume_refusal_frame(Some("a"), "a", false, scoped, None, None).is_none());
        }
    }

    #[test]
    fn resume_guard_refuses_agent_mismatch_without_adopt() {
        let frame = resume_refusal_frame(Some("owner"), "intruder", false, false, None, None)
            .expect("mismatched alias must refuse");
        assert_eq!(frame["type"], "error");
        assert_eq!(frame["error"], "session_owned_by_other_agent");
        assert_eq!(frame["owning_agent"], "owner");
    }

    #[test]
    fn resume_guard_allows_agent_mismatch_with_adopt() {
        assert!(
            resume_refusal_frame(Some("owner"), "new-owner", true, false, None, None).is_none(),
            "?adopt=true must permit explicit re-attribution"
        );
    }

    #[test]
    fn resume_guard_refuses_other_device_when_scoped_even_with_adopt() {
        let frame = resume_refusal_frame(
            Some("a"),
            "a",
            true,
            true,
            Some("device:owner-hash"),
            Some("device:caller-hash"),
        )
        .expect("device mismatch must refuse under scoping");
        assert_eq!(frame["error"], "session_owned_by_other_device");
        assert!(
            frame.get("owning_agent").is_none(),
            "device refusal must not leak the owner principal"
        );

        // No caller identity (pairing disabled) also fails closed.
        let frame = resume_refusal_frame(None, "a", false, true, Some("device:owner-hash"), None)
            .expect("anonymous caller cannot resume a stamped session");
        assert_eq!(frame["error"], "session_owned_by_other_device");
    }

    #[test]
    fn resume_guard_ignores_device_principal_when_scoping_disabled() {
        // Default behavior preserved: mismatched principals do not matter
        // unless gateway.scope_sessions_to_device is enabled.
        assert!(
            resume_refusal_frame(
                Some("a"),
                "a",
                false,
                false,
                Some("device:owner-hash"),
                Some("device:caller-hash"),
            )
            .is_none()
        );
    }

    #[test]
    fn resume_guard_allows_matching_device_when_scoped() {
        assert!(
            resume_refusal_frame(
                Some("a"),
                "a",
                false,
                true,
                Some("device:same-hash"),
                Some("device:same-hash"),
            )
            .is_none()
        );
    }

    #[test]
    fn ws_turn_has_a_single_channel_identity() {
        // Regression: `Agent.channel_name` was set to "ws" to match the
        // back-channel registration key while the turn span still recorded
        // `channel = "wss"`, so one turn was attributed to two channel names.
        // All three uses now derive from WS_CHANNEL_KEY; this pins the value
        // to the historical ingress name so observability stays stable and
        // interactive-tool lookups still resolve.
        assert_eq!(
            WS_CHANNEL_KEY, "wss",
            "WS ingress identity must stay `wss` — it is the name already used by \
             the turn span and SSE `channel` field; changing it splits attribution"
        );
    }

    #[tokio::test]
    async fn ws_back_channel_registers_under_the_ingress_identity() {
        // The interactive tools (`ask_user`, `poll`, `escalate_to_human`) look
        // the channel up by the agent's channel name. If the registration key
        // and WS_CHANNEL_KEY ever diverge, that lookup misses and the tools
        // silently fall back to an arbitrary seeded channel — the original bug.
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let pending = crate::ws_approval::new_pending_approvals();
        let approval_channel = Arc::new(WsApprovalChannel::new(
            tx,
            pending,
            new_pending_asks(),
            Duration::from_secs(WS_APPROVAL_TIMEOUT_SECS),
            false,
        ));

        let handle: zeroclaw_runtime::tools::PerToolChannelHandle =
            Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new()));
        handle.write().insert(
            WS_CHANNEL_KEY.to_string(),
            approval_channel as Arc<dyn zeroclaw_api::channel::Channel>,
        );

        // Interactive tools resolve the back-channel by the agent's channel
        // name; this is the lookup `ask_user` / `poll` / `escalate_to_human`
        // perform against their shared channel map.
        let resolved = handle.read().get(WS_CHANNEL_KEY).cloned();
        assert!(
            resolved.is_some(),
            "back-channel must be resolvable by the same key the agent reports \
             as its channel name ({WS_CHANNEL_KEY})"
        );
        assert!(
            !resolved.unwrap().supports_outbound_send(),
            "WS approval channel must declare that `send` does not deliver, so \
             poll/escalate_to_human fail honestly instead of reporting false success"
        );
    }

    #[test]
    fn restore_trim_uses_live_history_trimmed_frame_shape() {
        let frame = history_trimmed_frame_for(zeroclaw_api::agent::TurnEvent::HistoryTrimmed {
            dropped_messages: 12,
            dropped_turns: 4,
            kept_turns: 3,
            reason: "message limit".into(),
            token_budget: None,
            tokens_before: None,
            tokens_after: None,
            tokens_before_source: None,
            tokens_after_source: None,
            unsatisfiable_floor: None,
            retained_context: None,
        })
        .expect("history trim event should produce a frame");

        assert_eq!(
            frame,
            serde_json::json!({
                "type": "history_trimmed",
                "dropped_messages": 12,
                "dropped_turns": 4,
                "kept_turns": 3,
                "reason": "message limit",
            })
        );
    }

    #[test]
    fn safeguard_fallback_frame_carries_models_and_kind_without_category() {
        use zeroclaw_providers::{SafeguardFallbackKind, SafeguardFallbackNotice};
        // A client-side notice with a non-empty classifier category — the
        // category must be dropped on the way to the browser.
        let notice = SafeguardFallbackNotice {
            kind: SafeguardFallbackKind::ClientSide,
            requested_model: "claude-fable-5".to_string(),
            served_model: "claude-opus-4-8".to_string(),
            category: Some("classifier-token".to_string()),
        };

        let frame = safeguard_fallback_ws_frame(Some(&notice))
            .expect("a recorded notice must produce a WS frame");

        assert_eq!(frame["type"], "safeguard_fallback");
        assert_eq!(frame["fallback_kind"], "client");
        assert_eq!(frame["requested_model"], "claude-fable-5");
        assert_eq!(frame["served_model"], "claude-opus-4-8");
        // Privacy contract: the classifier category (and any refusal
        // explanation) must NEVER cross the wire to the browser.
        assert!(
            frame.get("category").is_none(),
            "category key must not be serialized into the frame: {frame}"
        );
        assert!(
            !frame.to_string().contains("classifier-token"),
            "category value leaked into the safeguard frame: {frame}"
        );
    }

    #[test]
    fn safeguard_fallback_frame_maps_server_side_kind() {
        use zeroclaw_providers::{SafeguardFallbackKind, SafeguardFallbackNotice};
        let notice = SafeguardFallbackNotice {
            kind: SafeguardFallbackKind::ServerSide,
            requested_model: "claude-fable-5".to_string(),
            served_model: "claude-opus-4-8".to_string(),
            category: None,
        };

        let frame = safeguard_fallback_ws_frame(Some(&notice))
            .expect("a recorded notice must produce a WS frame");

        assert_eq!(frame["fallback_kind"], "server");
        assert_eq!(frame["type"], "safeguard_fallback");
    }

    #[test]
    fn safeguard_fallback_frame_preserves_composed_recovery() {
        use zeroclaw_providers::{SafeguardFallbackKind, SafeguardFallbackNotice};
        let notice = SafeguardFallbackNotice {
            kind: SafeguardFallbackKind::ClientAndServer,
            requested_model: "model-a".to_string(),
            served_model: "model-c".to_string(),
            category: Some("private-category".to_string()),
        };

        let frame = safeguard_fallback_ws_frame(Some(&notice)).expect("composed frame");
        assert_eq!(frame["fallback_kind"], "client_server");
        assert_eq!(frame["requested_model"], "model-a");
        assert_eq!(frame["served_model"], "model-c");
        assert!(!frame.to_string().contains("private-category"));
    }

    #[test]
    fn safeguard_success_sequence_emits_exactly_one_notice_before_done() {
        use zeroclaw_providers::{SafeguardFallbackKind, SafeguardFallbackNotice};
        let notice = SafeguardFallbackNotice {
            kind: SafeguardFallbackKind::ClientAndServer,
            requested_model: "model-a".to_string(),
            served_model: "model-c".to_string(),
            category: Some("private-category".to_string()),
        };

        let frames = success_terminal_ws_frames(
            Some(&notice),
            serde_json::json!({"type": "done", "full_response": "accepted"}),
        );
        let frame_types: Vec<_> = frames
            .iter()
            .filter_map(|frame| frame["type"].as_str())
            .collect();

        assert_eq!(frame_types, ["safeguard_fallback", "done"]);
        assert_eq!(
            frame_types
                .iter()
                .filter(|kind| **kind == "safeguard_fallback")
                .count(),
            1
        );
        assert!(!frames[0].to_string().contains("private-category"));
        assert_eq!(frames[1]["full_response"], "accepted");
    }

    #[test]
    fn no_safeguard_notice_yields_no_frame() {
        // No notice drained this turn → no `safeguard_fallback` frame is sent.
        assert!(safeguard_fallback_ws_frame(None).is_none());
    }

    #[test]
    fn history_trimmed_frame_carries_token_accounting_when_present() {
        let frame = history_trimmed_ws_frame(
            12,
            4,
            3,
            "context token budget exceeded",
            Some(500_000),
            Some(612_000),
            Some(117_000),
            Some("provider"),
            Some("calibrated"),
            None,
        );

        assert_eq!(frame["type"], "history_trimmed");
        assert_eq!(frame["dropped_turns"], 4);
        assert_eq!(frame["token_budget"], 500_000);
        assert_eq!(frame["tokens_before"], 612_000);
        assert_eq!(frame["tokens_after"], 117_000);
        assert_eq!(frame["tokens_before_source"], "provider");
        assert_eq!(frame["tokens_after_source"], "calibrated");
    }

    #[test]
    fn sop_ws_error_frames_resolve_via_fluent() {
        // The SOP WebSocket error frames are UI-surfaced and route through the
        // embedded en/cli.ftl. A renamed/typo'd key would silently ship the
        // missing-key fallback `{cli-sop-ws-...}` to the browser; guard against it.
        for key in [
            "cli-sop-ws-invalid-approval",
            "cli-sop-ws-engine-lock-poisoned",
            "cli-sop-ws-subsystem-disabled",
        ] {
            let s = zeroclaw_runtime::i18n::get_required_cli_string(key);
            assert!(
                !s.starts_with('{') || !s.ends_with('}'),
                "fluent missing-key fallback leaked for {key}: {s:?}"
            );
        }
        let resolved = zeroclaw_runtime::i18n::get_required_cli_string_with_args(
            "cli-sop-ws-resolve-failed",
            &[("error", "boom")],
        );
        assert!(
            resolved.contains("boom"),
            "the resolve-failed frame must interpolate the error: {resolved:?}"
        );
    }

    #[test]
    fn extract_ws_token_from_authorization_header() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer zc_test123".parse().unwrap());
        assert_eq!(extract_ws_token(&headers, None), Some("zc_test123"));
    }

    #[test]
    fn extract_ws_token_from_subprotocol() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "sec-websocket-protocol",
            "zeroclaw.v1, bearer.zc_sub456".parse().unwrap(),
        );
        assert_eq!(extract_ws_token(&headers, None), Some("zc_sub456"));
    }

    #[test]
    fn extract_ws_token_from_query_param() {
        let headers = HeaderMap::new();
        assert_eq!(
            extract_ws_token(&headers, Some("zc_query789")),
            Some("zc_query789")
        );
    }

    #[test]
    fn extract_ws_token_precedence_header_over_subprotocol() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer zc_header".parse().unwrap());
        headers.insert("sec-websocket-protocol", "bearer.zc_sub".parse().unwrap());
        assert_eq!(
            extract_ws_token(&headers, Some("zc_query")),
            Some("zc_header")
        );
    }

    #[test]
    fn extract_ws_token_precedence_subprotocol_over_query() {
        let mut headers = HeaderMap::new();
        headers.insert("sec-websocket-protocol", "bearer.zc_sub".parse().unwrap());
        assert_eq!(extract_ws_token(&headers, Some("zc_query")), Some("zc_sub"));
    }

    #[test]
    fn extract_ws_token_returns_none_when_empty() {
        let headers = HeaderMap::new();
        assert_eq!(extract_ws_token(&headers, None), None);
    }

    #[test]
    fn extract_ws_token_skips_empty_header_value() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer ".parse().unwrap());
        assert_eq!(
            extract_ws_token(&headers, Some("zc_fallback")),
            Some("zc_fallback")
        );
    }

    #[test]
    fn extract_ws_token_skips_empty_query_param() {
        let headers = HeaderMap::new();
        assert_eq!(extract_ws_token(&headers, Some("")), None);
    }

    #[test]
    fn extract_ws_token_subprotocol_with_multiple_entries() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "sec-websocket-protocol",
            "zeroclaw.v1, bearer.zc_tok, other".parse().unwrap(),
        );
        assert_eq!(extract_ws_token(&headers, None), Some("zc_tok"));
    }

    #[test]
    fn session_scoped_events_only_match_their_session() {
        let target_event = serde_json::json!({
            "type": "message",
            "session_id": "operator-1",
            "content": "deploy finished"
        });
        let other_event = serde_json::json!({
            "type": "message",
            "session_id": "operator-2",
            "content": "different session"
        });
        // No session_id and not on the global whitelist → dropped.
        let nameless_observability = serde_json::json!({
            "type": "agent_start",
            "source": "observability",
            "model": "gpt-4o"
        });
        // No session_id but on the global whitelist (`cron_result`) → forwarded.
        let cron = serde_json::json!({
            "type": "cron_result",
            "output": "global notification"
        });

        assert!(event_matches_session(&target_event, "operator-1"));
        assert!(!event_matches_session(&other_event, "operator-1"));
        assert!(!event_matches_session(
            &nameless_observability,
            "operator-1"
        ));
        assert!(event_matches_session(&cron, "operator-1"));
    }

    #[test]
    fn event_matches_session_defaults_drops_unwhitelisted_no_session_frames() {
        // The pre-contract was `None => true`, which silently leaked
        // every BroadcastObserver telemetry frame (including `error`) into
        // every chat WebSocket. The fix flips the default; verify each
        // observed-in-the-wild leak shape is now blocked.
        for ty in [
            "agent_start",
            "agent_end",
            "llm_request",
            "tool_call",
            "tool_call_start",
            "error",
        ] {
            let frame = serde_json::json!({
                "type": ty,
                "source": "observability",
                "timestamp": "2026-06-04T00:00:00Z",
            });
            assert!(
                !event_matches_session(&frame, "operator-1"),
                "{ty} observability frame must be dropped from chat WS"
            );
        }
    }

    #[tokio::test]
    async fn ws_memory_resolution_honors_agent_backend_none_over_install_backend() {
        use tempfile::TempDir;
        use zeroclaw_config::multi_agent::MemoryBackendKind;
        use zeroclaw_config::schema::{AliasedAgentConfig, Config};

        let tmp = TempDir::new().unwrap();
        let mut config = Config {
            data_dir: tmp.path().join("data"),
            config_path: tmp.path().join("config.toml"),
            ..Config::default()
        };
        std::fs::create_dir_all(&config.data_dir).unwrap();
        config.memory.backend = "sqlite.default".to_string();

        let mut agent = AliasedAgentConfig::default();
        agent.memory.backend = MemoryBackendKind::None;
        config.agents.insert("web".to_string(), agent);

        let memory = resolve_ws_memory_handle(&config, "web")
            .await
            .expect("WS per-agent memory resolution");

        assert!(
            memory.is_none(),
            "WebSocket consolidation must disable memory when the agent backend is none"
        );
    }

    #[test]
    fn event_matches_session_passes_session_scoped_chat_messages() {
        // /api/sessions/{id}/messages broadcasts a session-scoped assistant
        // injection — that frame must reach the chat for its session.
        let assistant_inject = serde_json::json!({
            "type": "message",
            "session_id": "operator-1",
            "role": "assistant",
            "content": "hello",
        });
        assert!(event_matches_session(&assistant_inject, "operator-1"));
        assert!(!event_matches_session(&assistant_inject, "operator-2"));
    }

    #[test]
    fn observability_tagged_frames_are_filtered() {
        // The defense-in-depth helper: any frame with source="observability"
        // is telemetry, regardless of type or session_id presence.
        let obs = serde_json::json!({
            "type": "tool_call",
            "source": "observability",
            "tool": "shell",
        });
        assert!(is_observability_telemetry(&obs));

        let chat = serde_json::json!({
            "type": "tool_call",
            "id": "call-1",
            "name": "file_write",
            "args": {"path": "/tmp/x"},
        });
        assert!(!is_observability_telemetry(&chat));
    }

    #[test]
    fn observability_telemetry_filter_handles_malformed_source_field() {
        // Edge cases the previous tool-frame discriminator covered: ensure
        // the source-tag check doesn't false-positive on weird `source`
        // values that happen to coexist with chat-shaped frames.
        for source in [
            serde_json::Value::Null,
            serde_json::json!(""),
            serde_json::json!(42),
            serde_json::json!("api"),
            serde_json::json!({"nested": "x"}),
        ] {
            let frame = serde_json::json!({
                "type": "tool_call",
                "id": "call-1",
                "name": "file_write",
                "source": source,
            });
            assert!(
                !is_observability_telemetry(&frame),
                "frame with source={frame:?} must not be flagged as observability telemetry",
            );
        }
    }

    #[test]
    fn chat_tool_frames_pass_through_when_session_scoped() {
        // Real chat tool frames (ws.rs process_chat_message) are streamed
        // over the per-turn channel, not the broadcast bus, but if anything
        // ever rebroadcasts one with the right session_id it must pass.
        let chat_tool_call = serde_json::json!({
            "type": "tool_call",
            "session_id": "operator-1",
            "id": "call-1",
            "name": "file_write",
            "args": {"path": "/tmp/x"},
        });
        assert!(event_matches_session(&chat_tool_call, "operator-1"));
        assert!(!is_observability_telemetry(&chat_tool_call));
    }

    #[test]
    fn resolve_session_cwd_uses_requested_cwd() {
        let requested = tempfile::tempdir().unwrap();
        let fallback = tempfile::tempdir().unwrap();

        let resolved =
            resolve_session_cwd(Some(requested.path().to_str().unwrap()), fallback.path()).unwrap();

        assert_eq!(resolved, requested.path().canonicalize().unwrap());
    }

    #[test]
    fn resolve_session_cwd_uses_default_workspace_without_request() {
        let fallback = tempfile::tempdir().unwrap();

        let resolved = resolve_session_cwd(None, fallback.path()).unwrap();

        assert_eq!(resolved, fallback.path().canonicalize().unwrap());
    }

    #[test]
    fn resolve_ws_session_cwd_defaults_to_agent_workspace_without_request() {
        use tempfile::TempDir;
        use zeroclaw_config::schema::{AliasedAgentConfig, Config};

        let tmp = TempDir::new().unwrap();
        let mut config = Config {
            data_dir: tmp.path().join("data"),
            config_path: tmp.path().join("config.toml"),
            ..Config::default()
        };
        config
            .agents
            .insert("web".to_string(), AliasedAgentConfig::default());
        std::fs::create_dir_all(&config.data_dir).unwrap();
        let agent_workspace = config.agent_workspace_dir("web");
        assert!(!agent_workspace.exists());

        let resolved = resolve_ws_session_cwd(None, &config, "web").unwrap();

        assert!(agent_workspace.exists());
        assert_eq!(resolved, agent_workspace.canonicalize().unwrap());
        assert_ne!(resolved, config.data_dir.canonicalize().unwrap());
    }

    #[test]
    fn resolve_ws_session_cwd_keeps_requested_cwd_strict() {
        use tempfile::TempDir;
        use zeroclaw_config::schema::{AliasedAgentConfig, Config};

        let tmp = TempDir::new().unwrap();
        let mut config = Config {
            data_dir: tmp.path().join("data"),
            config_path: tmp.path().join("config.toml"),
            ..Config::default()
        };
        config
            .agents
            .insert("web".to_string(), AliasedAgentConfig::default());
        let agent_workspace = config.agent_workspace_dir("web");
        let missing_requested = tmp.path().join("missing");

        let err = resolve_ws_session_cwd(Some(missing_requested.to_str().unwrap()), &config, "web")
            .expect_err("explicit missing cwd should be rejected");

        assert!(!agent_workspace.exists());
        assert!(err.to_string().contains("cwd is not a usable directory"));
    }

    #[test]
    fn resolve_session_cwd_rejects_missing_directory() {
        let fallback = tempfile::tempdir().unwrap();
        let missing = fallback.path().join("missing");

        let err = resolve_session_cwd(Some(missing.to_str().unwrap()), fallback.path())
            .expect_err("missing cwd should be rejected");

        assert!(err.to_string().contains("cwd is not a usable directory"));
    }

    #[test]
    fn ws_consolidation_model_pairs_the_active_provider_with_its_model() {
        use zeroclaw_api::attribution::{ModelProviderKind, ProviderKind, Role};
        use zeroclaw_config::schema::{
            AliasedAgentConfig, ModelProviderConfig, OllamaModelProviderConfig,
            OpenAIModelProviderConfig,
        };

        let mut config = zeroclaw_config::schema::Config::default();
        // The install-wide first configured model (the openai slot precedes
        // ollama in slot order) is also the agent's CONFIGURED default; a
        // session can still switch to the ollama entry mid-conversation.
        config.providers.models.openai.insert(
            "install".to_string(),
            OpenAIModelProviderConfig {
                base: ModelProviderConfig {
                    model: Some("install-wide-model".to_string()),
                    temperature: Some(0.9),
                    ..Default::default()
                },
            },
        );
        config.providers.models.ollama.insert(
            "agent".to_string(),
            OllamaModelProviderConfig {
                base: ModelProviderConfig {
                    model: Some("agent-entry-model".to_string()),
                    temperature: Some(0.3),
                    ..Default::default()
                },
                ..OllamaModelProviderConfig::default()
            },
        );
        config.agents.insert(
            "worker".to_string(),
            AliasedAgentConfig {
                model_provider: "openai.install".into(),
                ..Default::default()
            },
        );

        // After a mid-session switch to the ollama entry — on the switching
        // turn and every following one — the post-turn live pair is
        // ("ollama.agent", "llama3"). Consolidation must build the ollama
        // entry's provider (NOT the agent's configured openai default) and
        // carry the switched model plus the switched entry's temperature.
        // The ollama family builds through the OpenAI-compatible provider,
        // so its attribution kind is Plugin; the entry alias is what pins
        // the provider to the live reference.
        let (provider, model, temperature) =
            ws_consolidation_model(&config, "ollama.agent", "llama3")
                .expect("the switched reference must resolve");
        assert_eq!(model, "llama3");
        assert_eq!(
            temperature,
            Some(0.3),
            "consolidation must use the switched entry's temperature"
        );
        assert!(matches!(
            provider.as_ref().role(),
            Role::Provider(ProviderKind::Model(ModelProviderKind::Plugin))
        ));
        assert_eq!(
            provider.as_ref().alias(),
            "agent",
            "the consolidation provider must follow the live reference, not the configured default"
        );

        // Without a live model (empty), the switched entry's own model is used.
        let (provider, model, temperature) = ws_consolidation_model(&config, "ollama.agent", "")
            .expect("the switched reference must resolve");
        assert_eq!(model, "agent-entry-model");
        assert_eq!(temperature, Some(0.3));
        assert!(matches!(
            provider.as_ref().role(),
            Role::Provider(ProviderKind::Model(ModelProviderKind::Plugin))
        ));
        assert_eq!(provider.as_ref().alias(), "agent");

        // The un-switched agent default resolves through the same path and
        // stays paired with its own model and temperature. The openai family
        // builds its dedicated provider, so the attribution kind differs
        // from the switched ollama entry — both must follow their own
        // reference.
        let (provider, model, temperature) =
            ws_consolidation_model(&config, "openai.install", "install-wide-model")
                .expect("the configured reference must resolve");
        assert_eq!(model, "install-wide-model");
        assert_eq!(temperature, Some(0.9));
        assert!(matches!(
            provider.as_ref().role(),
            Role::Provider(ProviderKind::Model(ModelProviderKind::OpenAi))
        ));
        assert_eq!(provider.as_ref().alias(), "install");

        // A reference that no longer resolves — or one that is not a dotted
        // `<family>.<alias>` — skips consolidation instead of falling back
        // to an unrelated entry.
        assert!(ws_consolidation_model(&config, "ollama.gone", "m").is_none());
        assert!(ws_consolidation_model(&config, "not-dotted", "m").is_none());
    }

    #[test]
    fn needs_onboarding_ws_error_points_to_onboard() {
        let config = zeroclaw_config::schema::Config::default();
        let frame = needs_onboarding_ws_error(&config)
            .expect("empty model must produce a WS onboarding error");

        assert_eq!(frame["type"], "error");
        assert_eq!(frame["error"], "needs_onboarding");
        assert_eq!(frame["code"], "NEEDS_ONBOARDING");
        assert_eq!(frame["url"], "/onboard");
        let message = frame["message"]
            .as_str()
            .expect("onboarding WS error must include a message");
        assert!(
            !message.starts_with('{') && !message.ends_with('}'),
            "missing Fluent key fallback leaked into WS error message: {message:?}"
        );
        assert!(
            message.to_lowercase().contains("quickstart"),
            "WS setup-gap message must explain the setup gap: {message:?}"
        );
    }

    #[test]
    fn needs_onboarding_ws_error_uses_current_configured_model() {
        let mut config = zeroclaw_config::schema::Config::default();
        config.providers.models.openai.insert(
            "default".to_string(),
            zeroclaw_config::schema::OpenAIModelProviderConfig {
                base: zeroclaw_config::schema::ModelProviderConfig {
                    model: Some("openai/gpt-4o-mini".to_string()),
                    api_key: Some("sk-test".to_string()),
                    ..Default::default()
                },
            },
        );

        assert!(
            needs_onboarding_ws_error(&config).is_none(),
            "current configured model must allow WebSocket agent construction to continue"
        );
    }

    #[tokio::test]
    async fn stalled_delivery_detaches_within_the_write_deadline() {
        let mut sender = Box::pin(futures_util::sink::unfold((), |(), _: Message| {
            std::future::pending::<Result<(), ()>>()
        }));
        let mut client_gone = false;
        tokio::time::timeout(
            Duration::from_secs(6),
            send_turn_frame(
                &mut sender,
                &mut client_gone,
                Message::Ping(Default::default()),
            ),
        )
        .await
        .expect("bounded socket write");
        assert!(client_gone);
        // Once detached, no further write is attempted against the stalled socket.
        tokio::time::timeout(
            Duration::from_millis(50),
            send_turn_frame(
                &mut sender,
                &mut client_gone,
                Message::Ping(Default::default()),
            ),
        )
        .await
        .expect("detached delivery must not block event draining");
    }

    #[tokio::test]
    async fn failed_delivery_detaches_and_the_turn_still_finishes() {
        use futures_util::sink;
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut sender = Box::pin(sink::unfold((), |(), _: Message| async {
            Err::<(), _>("disconnected")
        }));
        let (events, mut receiver) = tokio::sync::mpsc::channel::<Message>(1);
        let turn = async {
            for _ in 0..100 {
                events
                    .send(Message::Ping(Default::default()))
                    .await
                    .unwrap();
            }
            drop(events);
            assert!(!cancel.is_cancelled());
            "completed"
        };
        let delivery = async {
            let mut client_gone = false;
            while let Some(event) = receiver.recv().await {
                send_turn_frame(&mut sender, &mut client_gone, event).await;
            }
            assert!(client_gone);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(turn, delivery)
        })
        .await
        .unwrap();
        assert_eq!(result, "completed");
    }

    // The mid-turn `client_msg` arm in `forward_fut` must classify stream-end
    // / close / error frames as "client gone" so the arm can be *disabled*: a
    // bare `continue` re-polls the closed receiver and hot-loops the select,
    // starving the abort endpoint. A gone client must not cancel the turn;
    // that contract is proved at the route boundary by
    // `websocket_client_disconnect_mid_turn_lets_the_turn_finish_and_persist`.
    #[test]
    fn mid_turn_client_frames_classify_close_err_and_stream_end_as_gone() {
        assert!(matches!(classify_client_frame(None), ClientFrame::Gone));
        assert!(matches!(
            classify_client_frame(Some(Ok(Message::Close(None)))),
            ClientFrame::Gone
        ));
        assert!(matches!(
            classify_client_frame(Some(Err(axum::Error::new("io")))),
            ClientFrame::Gone
        ));
        assert!(matches!(
            classify_client_frame(Some(Ok(Message::Ping(Default::default())))),
            ClientFrame::Ping(_)
        ));
        assert!(matches!(
            classify_client_frame(Some(Ok(Message::Pong(Default::default())))),
            ClientFrame::Ignore
        ));
        assert!(matches!(
            classify_client_frame(Some(Ok(Message::Binary(Default::default())))),
            ClientFrame::Ignore
        ));
        assert!(matches!(
            classify_client_frame(Some(Ok(Message::Text("{}".into())))),
            ClientFrame::Text(text) if text.as_str() == "{}"
        ));
    }

    // ── Questions and messages for `ask_user` clients ──

    /// A fixture whose `web` agent may ask and escalate without an approval.
    async fn ask_fixture() -> ParkedTurnFixture {
        ParkedTurnFixture::spawn_with(None, None, |config| {
            config
                .risk_profiles
                .get_mut("fixture")
                .expect("the fixture's risk profile")
                .auto_approve = vec!["ask_user".to_string(), "escalate_to_human".to_string()];
        })
        .await
    }

    async fn connect_with_capabilities(
        fixture: &ParkedTurnFixture,
        session_id: &str,
        capabilities: &[&str],
    ) -> WsClient {
        let (mut client, _) = fixture.connect(session_id).await;
        send_raw(
            &mut client,
            serde_json::json!({"type": "connect", "capabilities": capabilities}),
        )
        .await;
        next_frame_of(&mut client, "connected").await;
        client
    }

    /// A turn whose first reply calls `tool`, which then runs.
    async fn start_tool_turn(
        fixture: &mut ParkedTurnFixture,
        client: &mut WsClient,
        tool: &str,
        input: serde_json::Value,
    ) {
        fixture.script_tool_call(1, tool, input);
        fixture.start_parked_turn(client, "go").await;
        fixture.release_next();
    }

    #[test]
    fn a_choice_question_round_trips_over_the_socket() {
        run_ws_regression("ws-ask-choice", || async {
            let mut fixture = ask_fixture().await;
            let mut client = connect_with_capabilities(&fixture, "ask-choice", &["ask_user"]).await;
            start_tool_turn(
                &mut fixture,
                &mut client,
                "ask_user",
                serde_json::json!({"question": "Continue?", "choices": ["Yes", "No"], "timeout_secs": 30}),
            )
            .await;

            let ask = next_frame_of(&mut client, "ask_request").await;
            assert_eq!(ask["question"], "Continue?");
            assert_eq!(ask["choices"], serde_json::json!(["Yes", "No"]));
            assert_eq!(ask["timeout_secs"], 30);

            send_raw(
                &mut client,
                serde_json::json!({"type": "ask_response", "request_id": ask["request_id"], "answer": "Maybe"}),
            )
            .await;
            let error = next_frame_of(&mut client, "error").await;
            assert_eq!(error["code"], "INVALID_ASK_RESPONSE");

            send_raw(
                &mut client,
                serde_json::json!({"type": "ask_response", "request_id": ask["request_id"], "answer": "No"}),
            )
            .await;
            let result = next_frame_of(&mut client, "tool_result").await;
            assert_eq!(result["output"], "No");

            fixture.next_provider_request().await;
            fixture.release_next();
            next_frame_of(&mut client, "done").await;
            fixture.shutdown();
        });
    }

    /// `send` runs inside the turn, which shares a task with the loop that
    /// confirms the write.
    #[test]
    fn an_escalation_message_is_delivered_mid_turn() {
        run_ws_regression("ws-ask-message", || async {
            let mut fixture = ask_fixture().await;
            let mut client =
                connect_with_capabilities(&fixture, "ask-message", &["ask_user"]).await;
            start_tool_turn(
                &mut fixture,
                &mut client,
                "escalate_to_human",
                serde_json::json!({"summary": "Disk almost full"}),
            )
            .await;

            let message = next_frame_of(&mut client, "channel_message").await;
            assert!(
                message["content"]
                    .as_str()
                    .is_some_and(|content| content.contains("Summary: Disk almost full")),
                "{message}"
            );
            let result = next_frame_of(&mut client, "tool_result").await;
            assert!(
                result["output"]
                    .as_str()
                    .is_some_and(|output| output.contains("\"status\":\"escalated\"")),
                "{result}"
            );

            fixture.next_provider_request().await;
            fixture.release_next();
            next_frame_of(&mut client, "done").await;
            fixture.shutdown();
        });
    }

    #[test]
    fn a_viewer_leaving_mid_question_fails_the_tool_at_once() {
        run_ws_regression("ws-ask-detach", || async {
            let mut fixture = ask_fixture().await;
            let session_id = "ask-detach";
            let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
            let mut client = connect_with_capabilities(&fixture, session_id, &["ask_user"]).await;
            start_tool_turn(
                &mut fixture,
                &mut client,
                "ask_user",
                serde_json::json!({"question": "Continue?", "timeout_secs": 300}),
            )
            .await;
            next_frame_of(&mut client, "ask_request").await;

            disconnect_viewer(client).await;

            // Well inside the 300 s question timeout.
            let follow_up = fixture.next_provider_request().await.to_string();
            assert!(follow_up.contains("client disconnected"), "{follow_up}");
            fixture.release_next();
            fixture.wait_for_turn_to_settle(&session_key).await;
            fixture.shutdown();
        });
    }

    #[test]
    fn aborting_a_turn_withdraws_its_question() {
        run_ws_regression("ws-ask-cancel", || async {
            let mut fixture = ask_fixture().await;
            let session_id = "ask-cancel";
            let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
            let mut client = connect_with_capabilities(&fixture, session_id, &["ask_user"]).await;
            start_tool_turn(
                &mut fixture,
                &mut client,
                "ask_user",
                serde_json::json!({"question": "Continue?", "timeout_secs": 300}),
            )
            .await;
            next_frame_of(&mut client, "ask_request").await;

            fixture
                .state
                .cancel_tokens
                .lock()
                .expect("cancel_tokens lock")[&session_key]
                .cancel();

            fixture.wait_for_turn_to_settle(&session_key).await;
            fixture.shutdown();
        });
    }

    #[test]
    fn ask_response_between_turns_is_judged_only_for_ask_clients() {
        run_ws_regression("ws-ask-idle", || async {
            let fixture = ask_fixture().await;

            let mut plain = connect_with_capabilities(&fixture, "ask-idle-plain", &[]).await;
            send_raw(
                &mut plain,
                serde_json::json!({"type": "ask_response", "request_id": "r-1", "answer": "x"}),
            )
            .await;
            let error = next_frame_of(&mut plain, "error").await;
            assert_eq!(error["code"], "UNKNOWN_MESSAGE_TYPE");

            let mut capable =
                connect_with_capabilities(&fixture, "ask-idle-capable", &["ask_user"]).await;
            // An unknown request is ignored, so the next error answers the
            // malformed frame behind it.
            send_raw(
                &mut capable,
                serde_json::json!({"type": "ask_response", "request_id": "r-1", "answer": "x"}),
            )
            .await;
            send_raw(&mut capable, serde_json::json!({"type": "ask_response"})).await;
            let error = next_frame_of(&mut capable, "error").await;
            assert_eq!(error["code"], "INVALID_ASK_RESPONSE");
            send_raw(&mut capable, serde_json::json!({"type": "nonsense"})).await;
            let error = next_frame_of(&mut capable, "error").await;
            assert_eq!(error["code"], "UNKNOWN_MESSAGE_TYPE");
            fixture.shutdown();
        });
    }

    #[test]
    fn detach_mid_turn_keeps_parked_approvals_for_a_resumed_socket() {
        // Fork contract (reconnect replay): a prompt parked while the viewer
        // is gone stays on the session's hub, so a socket that resumes the
        // turn replays it in `turn_resume` and can still answer it, instead
        // of it resolving as an unreachable-operator deny on detach.
        let pending = crate::ws_approval::new_pending_approvals();
        let (tx, mut rx) = tokio::sync::oneshot::channel::<ChannelApprovalResponse>();
        pending.lock().insert("req-1".to_string(), tx);

        detach_mid_turn("gw_detached", "turn-1", &pending, &new_pending_asks());

        assert!(
            pending.lock().contains_key("req-1"),
            "parked approvals survive a detach"
        );
        assert!(
            matches!(
                rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "the parked oneshot is still open for a resumed socket to answer"
        );
    }

    #[test]
    fn session_queue_errors_map_to_explicit_websocket_codes() {
        use crate::session_queue::SessionQueueError;

        assert_eq!(
            session_queue_ws_error_code(&SessionQueueError::QueueFull {
                session_id: "gw_test".into(),
                depth: 2,
            }),
            "SESSION_QUEUE_FULL"
        );
        assert_eq!(
            session_queue_ws_error_code(&SessionQueueError::Timeout {
                session_id: "gw_test".into(),
            }),
            "SESSION_QUEUE_TIMEOUT"
        );
    }

    struct DeletedSessionBackend {
        append_calls: std::sync::Mutex<Vec<String>>,
    }

    impl zeroclaw_infra::session_backend::SessionBackend for DeletedSessionBackend {
        fn load(&self, _session_key: &str) -> Vec<zeroclaw_providers::ChatMessage> {
            Vec::new()
        }
        fn append(
            &self,
            session_key: &str,
            message: &zeroclaw_providers::ChatMessage,
        ) -> std::io::Result<()> {
            self.append_calls.lock().unwrap().push(format!(
                "{}:{}:{}",
                session_key, message.role, message.content
            ));
            Ok(())
        }
        fn remove_last(&self, _session_key: &str) -> std::io::Result<bool> {
            Ok(false)
        }
        fn list_sessions(&self) -> Vec<String> {
            Vec::new()
        }
        fn session_exists(&self, _session_key: &str) -> bool {
            // The user deleted the session between cancel and append.
            false
        }
    }

    #[test]
    fn persist_conversation_messages_skips_deleted_session() {
        use zeroclaw_providers::{ChatMessage, ConversationMessage};
        let backend = DeletedSessionBackend {
            append_calls: std::sync::Mutex::new(Vec::new()),
        };
        let messages = vec![
            ConversationMessage::Chat(ChatMessage::user("hi")),
            ConversationMessage::Chat(ChatMessage::assistant("[interrupted by user]")),
        ];

        let appended = persist_conversation_messages(
            &backend,
            "gw_deleted",
            &messages,
            crate::session_tool_context::ToolContextLimits {
                max_chars: 16_000,
                keep_turns: 50,
            },
        );

        assert!(
            backend.append_calls.lock().unwrap().is_empty(),
            "persist_conversation_messages must not resurrect a session whose \
             session_exists() returned false (see #7126)"
        );
        assert_eq!(appended, 0, "nothing written, nothing counted");
    }

    /// A live session whose durable append always fails, standing in for a
    /// disk or other operational failure at the WebSocket persistence boundary.
    struct FailingAppendBackend;

    impl zeroclaw_infra::session_backend::SessionBackend for FailingAppendBackend {
        fn load(&self, _session_key: &str) -> Vec<zeroclaw_providers::ChatMessage> {
            Vec::new()
        }
        fn append(
            &self,
            _session_key: &str,
            _message: &zeroclaw_providers::ChatMessage,
        ) -> std::io::Result<()> {
            Err(std::io::Error::other("simulated durable append failure"))
        }
        fn remove_last(&self, _session_key: &str) -> std::io::Result<bool> {
            Ok(false)
        }
        fn list_sessions(&self) -> Vec<String> {
            Vec::new()
        }
        fn session_exists(&self, _session_key: &str) -> bool {
            true
        }
    }

    #[test]
    fn persist_turn_reports_a_failed_durable_write_as_nothing_appended() {
        // The connection's watermark counts only rows that reached the store,
        // so a failed write shows up as a moved transcript on the next turn
        // and the history is rebuilt from what was actually stored.
        use zeroclaw_providers::{ChatMessage, ConversationMessage};
        let messages = vec![
            ConversationMessage::Chat(ChatMessage::user("hi")),
            ConversationMessage::Chat(ChatMessage::assistant("hello")),
        ];
        assert_eq!(
            persist_turn(
                &FailingAppendBackend,
                "gw_failing",
                &messages,
                "",
                crate::session_tool_context::ToolContextLimits {
                    max_chars: 16_000,
                    keep_turns: 50,
                },
            ),
            0
        );
    }

    #[test]
    fn an_own_append_advances_the_generation_and_extends_the_watermark() {
        let queue = crate::session_queue::SessionActorQueue::new(8, 30, 600);
        let before = PersistedWatermark {
            generation: queue.generation("gw_mark"),
            len: 4,
        };
        let after = note_own_transcript_write(&queue, "gw_mark", before, 2);
        assert_eq!(after.len, 6);
        assert!(after.generation > before.generation);
        assert_eq!(
            after.generation,
            queue.generation("gw_mark"),
            "other connections see the session's transcript moved"
        );
    }

    /// A `Sink<Message>` that just collects the text frames sent to it, so a handler
    /// smoke can inspect the response without a real WebSocket.
    struct CollectSink(Vec<String>);
    impl futures_util::Sink<Message> for CollectSink {
        type Error = std::convert::Infallible;
        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn start_send(self: std::pin::Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
            if let Message::Text(t) = item {
                self.get_mut().0.push(t.to_string());
            }
            Ok(())
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn ws_sop_frame_enforces_policy_membership_via_auth_subject() {
        use zeroclaw_runtime::security::pairing::PairingGuard;
        // Reuse the HTTP policied-gate harness: a run parked at a `prod` policy whose
        // group is granted to the paired-token subject (bare, any source).
        let (state, run_id) = crate::api_sop::tests::state_with_policied_gate("ws-tok");
        let member = PairingGuard::token_hash("ws-tok");
        let outsider = PairingGuard::token_hash("someone-else");
        let frame = serde_json::json!({
            "kind": "sop",
            "run_id": run_id,
            "decision": "approve",
        });
        let run_status = |st: &AppState| {
            st.sop_engine
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .get_run(&run_id)
                .map(|r| format!("{:?}", r.status))
        };

        // A non-member WS subject is rejected; the gate stays waiting.
        let mut sink = CollectSink(Vec::new());
        assert!(
            handle_ws_sop_frame(&frame, &state, "sess-1", Some(&outsider), &mut sink).await,
            "a sop-kind frame is handled"
        );
        assert!(
            sink.0.iter().any(|m| m.contains("not_authorized")),
            "a non-member WS caller is not authorized: {:?}",
            sink.0
        );
        assert_eq!(
            run_status(&state).as_deref(),
            Some("WaitingApproval"),
            "the gate stays waiting after a non-member WS attempt"
        );

        // The member WS subject clears the policied gate.
        let mut sink = CollectSink(Vec::new());
        handle_ws_sop_frame(&frame, &state, "sess-1", Some(&member), &mut sink).await;
        assert!(
            sink.0.iter().any(|m| m.contains("resumed")),
            "an authenticated member clears the gate over WS: {:?}",
            sink.0
        );
        assert_ne!(
            run_status(&state).as_deref(),
            Some("WaitingApproval"),
            "the gate is cleared once an authorized WS member approves"
        );
    }

    #[tokio::test]
    async fn steering_an_aborted_turn_left_unread_is_refused_here_and_on_resumed_sockets() {
        let hub = crate::ws_hub::hub_for("gw_refuse_unread_steering");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(4);
        hub.begin(tx);
        let (mut resumed, _) = hub.attach().expect("running");
        hub.steer("one".into()).expect("accepted");
        hub.steer("two".into()).expect("accepted");

        let mut sink = CollectSink(Vec::new());
        let mut client_gone = false;
        refuse_unread_steering(&hub, &mut sink, &mut client_gone, &mut rx, Vec::new()).await;

        let refused: Vec<serde_json::Value> = sink
            .0
            .iter()
            .map(|text| serde_json::from_str(text).expect("JSON frame"))
            .collect();
        assert_eq!(refused.len(), 2);
        for (frame, content) in refused.iter().zip(["one", "two"]) {
            assert_eq!(frame["type"], "error");
            assert_eq!(frame["code"], "STEERING_CLOSED");
            assert_eq!(frame["content"], content);
            let live = resumed.recv().await.expect("announced to resumed sockets");
            assert!(!live.last, "a refusal does not detach the observer");
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&live.text).expect("JSON")["content"],
                content
            );
        }
        assert!(
            hub.steer("three".into()).is_err(),
            "steering closes once the unread messages are refused"
        );
        hub.finish(&serde_json::json!({"type": "aborted"}));
    }

    #[tokio::test]
    async fn steering_a_finished_turn_left_unread_comes_back_joined_as_the_next_turn() {
        let hub = crate::ws_hub::hub_for("gw_chain_unread_steering");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(4);
        hub.begin(tx.clone());
        let (mut resumed, _) = hub.attach().expect("running");
        hub.steer("one".into()).expect("accepted");
        hub.steer("two".into()).expect("accepted");

        let done = serde_json::json!({"type": "done", "full_response": "first"});
        assert_eq!(
            finish_or_chain(&hub, &done, &mut rx, Vec::new()).as_deref(),
            Some("one\n\ntwo")
        );
        assert!(!resumed.recv().await.expect("done").last);
        assert!(hub.running(), "the chained turn keeps the session running");

        hub.begin(tx);
        assert_eq!(finish_or_chain(&hub, &done, &mut rx, Vec::new()), None);
        assert!(resumed.recv().await.expect("done").last);
        assert!(!hub.running());
    }

    #[tokio::test]
    async fn steering_the_agent_never_read_chains_in_arrival_order() {
        let hub = crate::ws_hub::hub_for("gw_turn_channel_unread_steering");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(4);
        hub.begin(tx);
        // Pumped into the turn's own channel, which the agent closed unread...
        let (turn_tx, mut turn_rx) = tokio::sync::mpsc::channel::<SteeringInput>(4);
        turn_tx
            .try_send(gateway_steering_input("one".into()))
            .expect("pumped");
        turn_rx.close();
        // ...then handed back by the pump once it had closed, then still queued
        // on the hub when the turn ended.
        let unread = unread_turn_steering(&mut turn_rx, vec!["two".to_string()]);
        hub.steer("three".into()).expect("accepted");

        let done = serde_json::json!({"type": "done", "full_response": "first"});
        assert_eq!(
            finish_or_chain(&hub, &done, &mut rx, unread).as_deref(),
            Some("one\n\ntwo\n\nthree")
        );
        hub.finish(&done);
    }

    const LATE_STEER: &str = "late steer 7f3c";

    /// Session store that steers the running turn through its hub on its first append.
    #[derive(Default)]
    struct LateSteerBackend {
        rows: std::sync::Mutex<Vec<zeroclaw_providers::ChatMessage>>,
        late: std::sync::Mutex<Option<String>>,
    }

    impl zeroclaw_infra::session_backend::SessionBackend for LateSteerBackend {
        fn load(&self, _session_key: &str) -> Vec<zeroclaw_providers::ChatMessage> {
            self.rows.lock().unwrap().clone()
        }
        fn append(
            &self,
            session_key: &str,
            message: &zeroclaw_providers::ChatMessage,
        ) -> std::io::Result<()> {
            self.rows.lock().unwrap().push(message.clone());
            if let Some(content) = self.late.lock().unwrap().take() {
                crate::ws_hub::hub_for(session_key)
                    .steer(content)
                    .expect("the turn still takes steering while it persists");
            }
            Ok(())
        }
        fn remove_last(&self, _session_key: &str) -> std::io::Result<bool> {
            Ok(false)
        }
        fn list_sessions(&self) -> Vec<String> {
            Vec::new()
        }
        fn session_exists(&self, _session_key: &str) -> bool {
            true
        }
    }

    /// Anthropic SSE for a one-delta text reply; without `end` the stream stops before it finishes.
    fn anthropic_text_sse(text: &str, end: bool) -> String {
        let mut events = vec![
            (
                "message_start",
                serde_json::json!({"type": "message_start", "message": {"id": "msg_test", "type": "message", "role": "assistant", "model": "claude-test", "usage": {"input_tokens": 1}}}),
            ),
            (
                "content_block_start",
                serde_json::json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
            ),
            (
                "content_block_delta",
                serde_json::json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}),
            ),
        ];
        if end {
            events.extend([
                (
                    "content_block_stop",
                    serde_json::json!({"type": "content_block_stop", "index": 0}),
                ),
                (
                    "message_delta",
                    serde_json::json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 1}}),
                ),
                ("message_stop", serde_json::json!({"type": "message_stop"})),
            ]);
        }
        events
            .into_iter()
            .map(|(event, data)| format!("event: {event}\ndata: {data}\n\n"))
            .collect()
    }

    fn anthropic_reply(text: &str) -> axum::response::Response {
        (
            [(header::CONTENT_TYPE, "text/event-stream")],
            anthropic_text_sse(text, true),
        )
            .into_response()
    }

    /// A reply that streams `text` and then stalls until the request is dropped.
    fn stalled_anthropic_reply(text: &str) -> axum::response::Response {
        let head =
            futures_util::stream::once(std::future::ready(Ok::<_, std::convert::Infallible>(
                axum::body::Bytes::from(anthropic_text_sse(text, false)),
            )));
        (
            [(header::CONTENT_TYPE, "text/event-stream")],
            axum::body::Body::from_stream(head.chain(futures_util::stream::pending())),
        )
            .into_response()
    }

    /// Holds `gated_anthropic_reply` open until notified.
    static REPLY_GATE: std::sync::LazyLock<tokio::sync::Notify> =
        std::sync::LazyLock::new(tokio::sync::Notify::new);

    /// A reply that streams `text`, then finishes once `REPLY_GATE` is notified.
    fn gated_anthropic_reply(text: &str) -> axum::response::Response {
        let head = anthropic_text_sse(text, false);
        let tail = anthropic_text_sse(text, true)[head.len()..].to_string();
        let body = futures_util::stream::once(std::future::ready(
            Ok::<_, std::convert::Infallible>(axum::body::Bytes::from(head)),
        ))
        .chain(futures_util::stream::once(async move {
            REPLY_GATE.notified().await;
            Ok::<_, std::convert::Infallible>(axum::body::Bytes::from(tail))
        }));
        (
            [(header::CONTENT_TYPE, "text/event-stream")],
            axum::body::Body::from_stream(body),
        )
            .into_response()
    }

    /// Anthropic `/v1/messages` fixture that records each request and answers with `reply`.
    async fn serve_anthropic_fixture(
        requests: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
        reply: fn(&serde_json::Value) -> axum::response::Response,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let app = Router::new().route(
            "/v1/messages",
            post(move |Json(request): Json<serde_json::Value>| {
                let requests = requests.clone();
                async move {
                    let response = reply(&request);
                    requests.lock().unwrap().push(request);
                    response
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local Anthropic fixture");
        let addr = listener.local_addr().expect("fixture address");
        let server = zeroclaw_spawn::spawn!(async move {
            axum::serve(listener, app)
                .await
                .expect("local Anthropic fixture serves");
        });
        (addr, server)
    }

    /// Live config with agent `web` on the Anthropic fixture at `provider`.
    fn anthropic_fixture_config(
        root: &Path,
        provider: std::net::SocketAddr,
    ) -> zeroclaw_config::schema::Config {
        let workspace = root.join("workspace");
        std::fs::create_dir_all(&workspace).expect("gateway workspace");
        let mut config = zeroclaw_config::schema::Config {
            data_dir: workspace.clone(),
            config_path: root.join("config.toml"),
            ..Default::default()
        };
        config.memory.backend = "none".to_string();
        config.reliability.provider_retries = 0;
        // These tests count and script every provider request; a generated
        // session title would be one more.
        config.gateway.session_titles = false;
        config.providers.models.anthropic.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::AnthropicModelProviderConfig {
                base: zeroclaw_config::schema::ModelProviderConfig {
                    api_key: Some("test-key".to_string()),
                    uri: Some(format!("http://{provider}")),
                    model: Some("claude-test".to_string()),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        config.risk_profiles.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::RiskProfileConfig::default(),
        );
        config.runtime_profiles.insert(
            "fixture".to_string(),
            zeroclaw_config::schema::RuntimeProfileConfig::default(),
        );
        config.agents.insert(
            "web".to_string(),
            zeroclaw_config::schema::AliasedAgentConfig {
                model_provider: "anthropic.fixture".into(),
                risk_profile: "fixture".into(),
                runtime_profile: "fixture".into(),
                workspace: zeroclaw_config::multi_agent::AgentWorkspaceConfig {
                    path: Some(workspace),
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        config
    }

    async fn serve_chat(state: AppState) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let app = Router::new()
            .route("/ws/chat", get(handle_ws_chat))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local WebSocket gateway");
        let addr = listener.local_addr().expect("gateway address");
        let server = zeroclaw_spawn::spawn!(async move {
            axum::serve(listener, app)
                .await
                .expect("local WebSocket gateway serves");
        });
        (addr, server)
    }

    /// The next text frame from the gateway as JSON, skipping control frames.
    async fn next_json_frame<S>(client: &mut S) -> serde_json::Value
    where
        S: futures_util::Stream<
                Item = Result<ClientMessage, tokio_tungstenite::tungstenite::Error>,
            > + Unpin,
    {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(10), client.next())
                .await
                .expect("gateway frame deadline")
                .expect("gateway stays connected")
                .expect("gateway frame");
            if let ClientMessage::Text(text) = frame {
                return serde_json::from_str(&text).expect("JSON gateway frame");
            }
        }
    }

    /// Runs a production-shaped WebSocket fixture on a thread with room for its stack.
    fn on_large_stack<F, Fut>(name: &str, test: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()>,
    {
        std::thread::Builder::new()
            .name(name.to_string())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("test runtime")
                    .block_on(test());
            })
            .expect("spawn WebSocket fixture thread")
            .join()
            .expect("WebSocket fixture thread must not panic");
    }

    #[test]
    fn a_steer_accepted_after_the_last_round_runs_as_the_next_turn() {
        on_large_stack("ws-late-steer-chain", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |request| {
                    anthropic_reply(if request.to_string().contains(LATE_STEER) {
                        "two"
                    } else {
                        "one"
                    })
                })
                .await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let backend = Arc::new(LateSteerBackend::default());
            *backend.late.lock().unwrap() = Some(LATE_STEER.to_string());
            let mut state =
                crate::api::tests::test_state(anthropic_fixture_config(tmp.path(), provider));
            state.session_backend = Some(backend.clone());
            let (gateway, gateway_server) = serve_chat(state).await;

            let (mut client, _) = connect_async(format!(
                "ws://{gateway}/ws/chat?agent=web&session_id=late-steer-chain"
            ))
            .await
            .expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut client).await["type"], "session_start");
            client
                .send(ClientMessage::Text(
                    serde_json::json!({"type": "message", "content": "first"})
                        .to_string()
                        .into(),
                ))
                .await
                .expect("chat message");

            let mut replies = Vec::new();
            while replies.len() < 2 {
                let frame = next_json_frame(&mut client).await;
                assert_ne!(frame["type"], "error", "unexpected error frame: {frame}");
                if frame["type"] == "done" {
                    replies.push(frame["full_response"].clone());
                }
            }
            assert_eq!(
                replies,
                ["one", "two"],
                "the late steer ran as the next turn"
            );

            let requests = requests.lock().unwrap().clone();
            assert_eq!(requests.len(), 2, "one provider request per turn");
            assert!(requests[1].to_string().contains(LATE_STEER));
            let rows = backend.rows.lock().unwrap().clone();
            let roles: Vec<&str> = rows.iter().map(|row| row.role.as_str()).collect();
            assert_eq!(roles, ["user", "assistant", "user", "assistant"]);
            assert!(rows[0].content.contains("first"));
            assert!(
                rows[2].content.contains(LATE_STEER),
                "the steer is persisted as the next turn's user message"
            );

            gateway_server.abort();
            provider_server.abort();
        });
    }

    #[test]
    fn a_steer_an_aborted_turn_never_read_is_refused_with_its_content() {
        on_large_stack("ws-late-steer-abort", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |request| {
                    if request.to_string().contains(LATE_STEER) {
                        anthropic_reply("two")
                    } else {
                        stalled_anthropic_reply("partial")
                    }
                })
                .await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let backend = Arc::new(LateSteerBackend::default());
            *backend.late.lock().unwrap() = Some(LATE_STEER.to_string());
            let mut state =
                crate::api::tests::test_state(anthropic_fixture_config(tmp.path(), provider));
            state.session_backend = Some(backend.clone());
            let cancel_tokens = state.cancel_tokens.clone();
            let (gateway, gateway_server) = serve_chat(state).await;

            let (mut client, _) = connect_async(format!(
                "ws://{gateway}/ws/chat?agent=web&session_id=late-steer-abort"
            ))
            .await
            .expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut client).await["type"], "session_start");
            client
                .send(ClientMessage::Text(
                    serde_json::json!({"type": "message", "content": "first"})
                        .to_string()
                        .into(),
                ))
                .await
                .expect("chat message");
            while next_json_frame(&mut client).await["type"] != "chunk" {}
            cancel_tokens
                .lock()
                .unwrap()
                .get("gw_late-steer-abort")
                .expect("the running turn's cancel token")
                .cancel();

            let mut refused = Vec::new();
            loop {
                let frame = next_json_frame(&mut client).await;
                if frame["type"] == "aborted" {
                    break;
                }
                if frame["code"] == "STEERING_CLOSED" {
                    refused.push(frame["content"].clone());
                }
            }
            assert_eq!(
                refused,
                [LATE_STEER],
                "the unread steer is refused, with its text, before `aborted`"
            );
            assert_eq!(
                requests.lock().unwrap().len(),
                1,
                "an aborted turn chains no further turn"
            );

            gateway_server.abort();
            provider_server.abort();
        });
    }

    #[test]
    fn a_socket_that_resumed_mid_turn_answers_with_that_turn_in_its_history() {
        on_large_stack("ws-resume-history", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |request| {
                    if request.to_string().contains("follow-up 5d1e") {
                        anthropic_reply("follow-up reply")
                    } else {
                        gated_anthropic_reply("observed reply 5d1e")
                    }
                })
                .await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let backend = Arc::new(LateSteerBackend::default());
            let mut state =
                crate::api::tests::test_state(anthropic_fixture_config(tmp.path(), provider));
            state.session_backend = Some(backend.clone());
            let (gateway, gateway_server) = serve_chat(state).await;
            let url = format!("ws://{gateway}/ws/chat?agent=web&session_id=resume-history");
            let message = |content: &str| {
                ClientMessage::Text(
                    serde_json::json!({"type": "message", "content": content})
                        .to_string()
                        .into(),
                )
            };

            let (mut driver, _) = connect_async(&url).await.expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut driver).await["type"], "session_start");
            driver
                .send(message("observed ask 5d1e"))
                .await
                .expect("chat message");
            while next_json_frame(&mut driver).await["type"] != "chunk" {}

            let (mut resumed, _) = connect_async(&url).await.expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut resumed).await["type"], "session_start");
            resumed
                .send(ClientMessage::Text(r#"{"type":"connect"}"#.into()))
                .await
                .expect("connect frame");
            assert_eq!(next_json_frame(&mut resumed).await["type"], "connected");
            assert_eq!(
                next_json_frame(&mut resumed).await["type"],
                "turn_resume",
                "the second socket joins the running turn"
            );
            REPLY_GATE.notify_one();
            while next_json_frame(&mut resumed).await["type"] != "done" {}

            resumed
                .send(message("follow-up 5d1e"))
                .await
                .expect("chat message");
            let done = loop {
                let frame = next_json_frame(&mut resumed).await;
                assert_ne!(frame["type"], "error", "unexpected error frame: {frame}");
                if frame["type"] == "done" {
                    break frame;
                }
            };
            assert_eq!(done["full_response"], "follow-up reply");

            let requests = requests.lock().unwrap().clone();
            assert_eq!(requests.len(), 2, "one provider request per turn");
            let follow_up = requests[1].to_string();
            assert!(
                follow_up.contains("observed ask 5d1e")
                    && follow_up.contains("observed reply 5d1e"),
                "the resumed socket's turn must carry the turn it watched: {follow_up}"
            );

            gateway_server.abort();
            provider_server.abort();
        });
    }

    // ── Tool context across reconnects ────────────────────────────

    /// Anthropic SSE for one `tool_use` block.
    fn anthropic_tool_use(
        id: &str,
        name: &str,
        input: &serde_json::Value,
    ) -> axum::response::Response {
        let events = [
            (
                "message_start",
                serde_json::json!({"type": "message_start", "message": {"id": "msg_test", "type": "message", "role": "assistant", "model": "claude-test", "usage": {"input_tokens": 1}}}),
            ),
            (
                "content_block_start",
                serde_json::json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": id, "name": name, "input": {}}}),
            ),
            (
                "content_block_delta",
                serde_json::json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": input.to_string()}}),
            ),
            (
                "content_block_stop",
                serde_json::json!({"type": "content_block_stop", "index": 0}),
            ),
            (
                "message_delta",
                serde_json::json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 1}}),
            ),
            ("message_stop", serde_json::json!({"type": "message_stop"})),
        ];
        let body: String = events
            .into_iter()
            .map(|(event, data)| format!("event: {event}\ndata: {data}\n\n"))
            .collect();
        ([(header::CONTENT_TYPE, "text/event-stream")], body).into_response()
    }

    /// Whether the request shows the model a tool result it has not answered yet.
    fn answers_a_tool_result(request: &serde_json::Value) -> bool {
        request["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .is_some_and(|last| last.to_string().contains("tool_result"))
    }

    fn chat_frame(content: &str) -> ClientMessage {
        ClientMessage::Text(
            serde_json::json!({"type": "message", "content": content})
                .to_string()
                .into(),
        )
    }

    /// Read frames until `done`, failing on any error frame; returns the types seen.
    async fn frames_until_done<S>(client: &mut S) -> Vec<String>
    where
        S: futures_util::Stream<
                Item = Result<ClientMessage, tokio_tungstenite::tungstenite::Error>,
            > + Unpin,
    {
        let mut seen = Vec::new();
        loop {
            let frame = next_json_frame(client).await;
            assert_ne!(frame["type"], "error", "unexpected error frame: {frame}");
            let kind = frame["type"].as_str().unwrap_or_default().to_string();
            let done = kind == "done";
            seen.push(kind);
            if done {
                return seen;
            }
        }
    }

    /// A stored turn with one answered `file_read` round.
    fn stored_tool_turn(n: usize) -> Vec<zeroclaw_providers::ConversationMessage> {
        use zeroclaw_providers::{ChatMessage, ConversationMessage};
        vec![
            ConversationMessage::Chat(ChatMessage::user(format!("ask {n}"))),
            ConversationMessage::AssistantToolCalls {
                text: None,
                tool_calls: vec![zeroclaw_api::model_provider::ToolCall {
                    id: format!("toolu_keep_{n}"),
                    name: "file_read".into(),
                    arguments: r#"{"path":"label.txt"}"#.into(),
                    extra_content: None,
                }],
                reasoning_content: None,
            },
            ConversationMessage::ToolResults(vec![
                zeroclaw_api::model_provider::ToolResultMessage {
                    tool_call_id: format!("toolu_keep_{n}"),
                    content: format!("result {n}"),
                    tool_name: "file_read".into(),
                },
            ]),
            ConversationMessage::Chat(ChatMessage::assistant(format!("reply {n}"))),
        ]
    }

    const STORE_ALL: crate::session_tool_context::ToolContextLimits =
        crate::session_tool_context::ToolContextLimits {
            max_chars: 16_000,
            keep_turns: 50,
        };

    /// The session's transcript as `GET /api/sessions/{id}/messages` returns it.
    async fn api_transcript(state: &AppState, id: &str) -> serde_json::Value {
        let response = crate::api::handle_api_session_messages(
            axum::extract::State(state.clone()),
            HeaderMap::new(),
            axum::extract::Path(id.to_string()),
            axum::extract::Query(crate::api::SessionMessagesQuery::default()),
        )
        .await
        .into_response();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("transcript body");
        serde_json::from_slice(&body).expect("transcript JSON")
    }

    #[test]
    fn a_reconnecting_socket_is_seeded_with_the_previous_turns_tool_calls_and_results() {
        use zeroclaw_infra::session_backend::SessionBackend as _;
        on_large_stack("ws-tool-context-reconnect", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |request| {
                    if answers_a_tool_result(request) {
                        anthropic_reply("read the label")
                    } else if request.to_string().contains("second ask 2e61") {
                        anthropic_reply("second reply")
                    } else {
                        anthropic_tool_use(
                            "toolu_label_4b1d",
                            "file_read",
                            &serde_json::json!({"path": "label.txt"}),
                        )
                    }
                })
                .await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let config = anthropic_fixture_config(tmp.path(), provider);
            std::fs::write(tmp.path().join("workspace/label.txt"), "label 9c4e").expect("label");
            let backend = Arc::new(
                zeroclaw_infra::session_sqlite::SqliteSessionBackend::new(tmp.path())
                    .expect("session store"),
            );
            let mut state = crate::api::tests::test_state(config);
            state.session_backend = Some(backend.clone());
            let (gateway, gateway_server) = serve_chat(state.clone()).await;
            let url = format!("ws://{gateway}/ws/chat?agent=web&session_id=tool-context");

            let (mut first, _) = connect_async(&url).await.expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut first).await["type"], "session_start");
            first
                .send(chat_frame("first ask"))
                .await
                .expect("chat message");
            let seen = frames_until_done(&mut first).await;
            assert!(
                seen.iter().any(|kind| kind == "tool_result"),
                "the first turn ran its tool: {seen:?}"
            );
            first.close(None).await.expect("close the first socket");

            // A new socket builds a new agent, seeded only from the store.
            let (mut second, _) = connect_async(&url).await.expect("WebSocket upgrade");
            let start = next_json_frame(&mut second).await;
            assert_eq!(start["type"], "session_start");
            assert_eq!(start["message_count"], 2, "clients still count chat rows");
            second
                .send(chat_frame("second ask 2e61"))
                .await
                .expect("chat message");
            frames_until_done(&mut second).await;

            let requests = requests.lock().unwrap().clone();
            assert_eq!(requests.len(), 3, "tool call, its answer, the second turn");
            let seeded = requests[2]["messages"].to_string();
            assert!(
                seeded.contains(r#""type":"tool_use""#)
                    && seeded.contains(r#""id":"toolu_label_4b1d""#)
                    && seeded.contains(r#""tool_use_id":"toolu_label_4b1d""#)
                    && seeded.contains("label 9c4e"),
                "the reconnected agent must see the earlier call and its result: {seeded}"
            );

            // What clients read is unchanged: the chat transcript only.
            let transcript = api_transcript(&state, "tool-context").await;
            let rows: Vec<(String, String)> = transcript["messages"]
                .as_array()
                .expect("messages")
                .iter()
                .map(|row| {
                    (
                        row["role"].as_str().unwrap_or_default().to_string(),
                        row["content"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect();
            let roles: Vec<&str> = rows.iter().map(|(role, _)| role.as_str()).collect();
            assert_eq!(roles, ["user", "assistant", "user", "assistant"]);
            assert_eq!(rows[1].1, "read the label");
            assert_eq!(rows[3].1, "second reply");
            assert!(
                !transcript.to_string().contains("label 9c4e")
                    && !transcript.to_string().contains("toolu_label_4b1d"),
                "tool context never reaches the transcript: {transcript}"
            );
            assert_eq!(
                backend
                    .get_session_metadata("gw_tool-context")
                    .expect("session")
                    .message_count,
                4
            );

            gateway_server.abort();
            provider_server.abort();
        });
    }

    #[test]
    fn a_reconnect_seeds_tool_context_only_for_the_newest_keep_tool_context_turns() {
        on_large_stack("ws-tool-context-keep", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |_| anthropic_reply("fourth reply"))
                    .await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let mut config = anthropic_fixture_config(tmp.path(), provider);
            config
                .runtime_profiles
                .get_mut("fixture")
                .expect("fixture profile")
                .keep_tool_context_turns = Some(2);
            let backend = Arc::new(
                zeroclaw_infra::session_sqlite::SqliteSessionBackend::new(tmp.path())
                    .expect("session store"),
            );
            use zeroclaw_infra::session_backend::SessionBackend as _;
            let key = "gw_keep-turns";
            backend.set_session_agent_alias(key, "web").expect("alias");
            // A turn stored before tool context existed, then three with it.
            backend
                .append(key, &zeroclaw_providers::ChatMessage::user("ask 0"))
                .expect("old row");
            backend
                .append(key, &zeroclaw_providers::ChatMessage::assistant("reply 0"))
                .expect("old row");
            for n in 1..=3 {
                persist_conversation_messages(
                    backend.as_ref(),
                    key,
                    &stored_tool_turn(n),
                    STORE_ALL,
                );
            }
            let mut state = crate::api::tests::test_state(config);
            state.session_backend = Some(backend.clone());
            let (gateway, gateway_server) = serve_chat(state).await;

            let (mut client, _) = connect_async(format!(
                "ws://{gateway}/ws/chat?agent=web&session_id=keep-turns"
            ))
            .await
            .expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut client).await["type"], "session_start");
            client
                .send(chat_frame("fourth ask"))
                .await
                .expect("chat message");
            frames_until_done(&mut client).await;

            let seeded = requests.lock().unwrap()[0]["messages"].to_string();
            for n in 0..=3 {
                assert!(
                    seeded.contains(&format!("ask {n}")) && seeded.contains(&format!("reply {n}")),
                    "every turn keeps its chat text: {seeded}"
                );
            }
            assert!(
                seeded.contains("toolu_keep_2") && seeded.contains("toolu_keep_3"),
                "the newest two turns keep their tool context: {seeded}"
            );
            assert!(
                !seeded.contains("toolu_keep_1") && !seeded.contains("result 1"),
                "the oldest turn seeds as chat text only: {seeded}"
            );

            gateway_server.abort();
            provider_server.abort();
        });
    }

    #[test]
    fn seeding_tool_context_trims_to_the_message_cap_like_the_live_history() {
        on_large_stack("ws-tool-context-trim", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |_| anthropic_reply("unused")).await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let mut config = anthropic_fixture_config(tmp.path(), provider);
            let profile = config
                .runtime_profiles
                .get_mut("fixture")
                .expect("fixture profile");
            // Whole turns since #9368: three stored turns against a one-turn cap.
            profile.max_history_messages = Some(1);
            profile.keep_tool_context_turns = Some(50);
            let backend = Arc::new(
                zeroclaw_infra::session_sqlite::SqliteSessionBackend::new(tmp.path())
                    .expect("session store"),
            );
            use zeroclaw_infra::session_backend::SessionBackend as _;
            let key = "gw_trim-turns";
            backend.set_session_agent_alias(key, "web").expect("alias");
            for n in 1..=3 {
                persist_conversation_messages(
                    backend.as_ref(),
                    key,
                    &stored_tool_turn(n),
                    STORE_ALL,
                );
            }
            let mut state = crate::api::tests::test_state(config);
            state.session_backend = Some(backend.clone());
            let (gateway, gateway_server) = serve_chat(state).await;

            let (mut client, _) = connect_async(format!(
                "ws://{gateway}/ws/chat?agent=web&session_id=trim-turns"
            ))
            .await
            .expect("WebSocket upgrade");
            let start = next_json_frame(&mut client).await;
            assert_eq!(start["type"], "session_start");
            assert_eq!(start["message_count"], 6);
            client
                .send(ClientMessage::Text(r#"{"type":"connect"}"#.into()))
                .await
                .expect("connect frame");
            assert_eq!(next_json_frame(&mut client).await["type"], "connected");
            // Twelve seeded messages (six of them tool context) in three whole
            // turns against a one-turn cap: the two oldest whole turns go, tool
            // context included, as they would in a live socket.
            let trimmed = next_json_frame(&mut client).await;
            assert_eq!(trimmed["type"], "history_trimmed", "{trimmed}");
            assert_eq!(trimmed["dropped_messages"], 8);
            assert_eq!(trimmed["dropped_turns"], 2);
            assert_eq!(trimmed["kept_turns"], 1);

            gateway_server.abort();
            provider_server.abort();
        });
    }

    #[test]
    fn an_interrupted_turn_keeps_its_finished_tool_round_for_the_next_socket() {
        on_large_stack("ws-tool-context-interrupted", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |request| {
                    if request.to_string().contains("after ask 91c0") {
                        anthropic_reply("after reply")
                    } else if answers_a_tool_result(request) {
                        stalled_anthropic_reply("partial 8d0f")
                    } else {
                        anthropic_tool_use(
                            "toolu_cut_6a3e",
                            "file_read",
                            &serde_json::json!({"path": "label.txt"}),
                        )
                    }
                })
                .await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let config = anthropic_fixture_config(tmp.path(), provider);
            std::fs::write(tmp.path().join("workspace/label.txt"), "label 9c4e").expect("label");
            let backend = Arc::new(
                zeroclaw_infra::session_sqlite::SqliteSessionBackend::new(tmp.path())
                    .expect("session store"),
            );
            let mut state = crate::api::tests::test_state(config);
            state.session_backend = Some(backend.clone());
            let cancel_tokens = state.cancel_tokens.clone();
            let (gateway, gateway_server) = serve_chat(state.clone()).await;
            let url = format!("ws://{gateway}/ws/chat?agent=web&session_id=cut-turn");

            let (mut first, _) = connect_async(&url).await.expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut first).await["type"], "session_start");
            first
                .send(chat_frame("cut ask"))
                .await
                .expect("chat message");
            while next_json_frame(&mut first).await["type"] != "chunk" {}
            cancel_tokens
                .lock()
                .unwrap()
                .get("gw_cut-turn")
                .expect("the running turn's cancel token")
                .cancel();
            while next_json_frame(&mut first).await["type"] != "aborted" {}
            first.close(None).await.expect("close the first socket");

            let (mut second, _) = connect_async(&url).await.expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut second).await["type"], "session_start");
            second
                .send(chat_frame("after ask 91c0"))
                .await
                .expect("chat message");
            frames_until_done(&mut second).await;

            let requests = requests.lock().unwrap().clone();
            let seeded =
                requests.last().expect("the second turn's request")["messages"].to_string();
            assert!(
                seeded.contains(r#""tool_use_id":"toolu_cut_6a3e""#)
                    && seeded.contains("label 9c4e"),
                "the interrupted turn's finished tool round is seeded: {seeded}"
            );
            let transcript = api_transcript(&state, "cut-turn").await;
            let roles: Vec<&str> = transcript["messages"]
                .as_array()
                .expect("messages")
                .iter()
                .map(|row| row["role"].as_str().unwrap_or_default())
                .collect();
            assert_eq!(roles, ["user", "assistant", "user", "assistant"]);

            gateway_server.abort();
            provider_server.abort();
        });
    }

    #[test]
    fn persisting_into_a_deleted_session_writes_neither_rows_nor_tool_context() {
        use zeroclaw_infra::session_backend::SessionBackend as _;
        let tmp = tempfile::tempdir().expect("temporary store root");
        let backend = zeroclaw_infra::session_sqlite::SqliteSessionBackend::new(tmp.path())
            .expect("session store");
        backend
            .set_session_agent_alias("gw_deleted", "web")
            .expect("alias");
        persist_conversation_messages(&backend, "gw_deleted", &stored_tool_turn(1), STORE_ALL);
        assert_eq!(backend.load_conversation("gw_deleted").len(), 4);

        assert!(backend.delete_session("gw_deleted").expect("delete"));
        persist_conversation_messages(&backend, "gw_deleted", &stored_tool_turn(2), STORE_ALL);

        assert!(!backend.session_exists("gw_deleted"), "not resurrected");
        assert!(backend.load_conversation("gw_deleted").is_empty());
    }

    #[test]
    fn transcript_readers_see_tool_context_and_final_thinking_in_order() {
        use zeroclaw_infra::session_backend::SessionBackend as _;
        let tmp = tempfile::tempdir().expect("temporary store root");
        let backend = zeroclaw_infra::session_sqlite::SqliteSessionBackend::new(tmp.path())
            .expect("session store");
        backend
            .set_session_agent_alias("gw_shown", "web")
            .expect("alias");
        persist_turn(
            &backend,
            "gw_shown",
            &stored_tool_turn(1),
            "wrap up",
            STORE_ALL,
        );

        let rows: Vec<serde_json::Value> = backend
            .load_conversation_with_timestamps("gw_shown")
            .into_iter()
            .flat_map(crate::api::transcript_rows)
            .collect();
        let field = |i: usize, key: &str| rows[i][key].as_str().unwrap_or_default().to_string();
        let envelope = |i: usize| {
            serde_json::from_str::<serde_json::Value>(&field(i, "content")).expect("envelope")
        };
        assert_eq!(rows.len(), 5);
        assert_eq!(
            (field(0, "role"), field(0, "content")),
            ("user".into(), "ask 1".into())
        );
        assert_eq!(envelope(1)["tool_calls"][0]["name"], "file_read");
        assert_eq!(
            (field(2, "role"), envelope(2)["content"].clone()),
            ("tool".into(), "result 1".into())
        );
        assert_eq!(envelope(3)["reasoning_content"], "wrap up");
        assert_eq!(
            (field(4, "role"), field(4, "content")),
            ("assistant".into(), "reply 1".into())
        );
        assert!(rows.iter().all(|row| row["created_at"].is_string()));
        assert_eq!(
            backend.load("gw_shown").len(),
            2,
            "the plain transcript is unchanged"
        );
    }

    /// done-frame model_context_window: present when the provider has an
    /// explicit `context_window`, absent when it does not.
    #[test]
    fn done_frame_model_context_window_presence_tracks_provider_config() {
        use std::collections::HashMap;
        use zeroclaw_config::schema::{AliasedAgentConfig, Config, RuntimeProfileConfig};

        // (provider_alias, context_window, expected_model_window,
        // expected_max_context_tokens)
        let cases: &[(&str, Option<usize>, Option<u64>, u64)] = &[
            // Provider has no context_window — field must be absent.
            ("openrouter.default", None, None, 32_000),
            // Provider sets context_window — field must appear on the wire.
            (
                "openrouter.glm-5.2",
                Some(1_000_000),
                Some(1_000_000),
                800_000,
            ),
        ];

        for &(provider_alias, context_window, expected_window, expected_max_ctx) in cases {
            let mut runtime_profiles = HashMap::new();
            runtime_profiles.insert(
                "coding".to_string(),
                RuntimeProfileConfig {
                    max_context_tokens: Some(expected_max_ctx as usize),
                    ..RuntimeProfileConfig::default()
                },
            );

            let (vendor, model_alias) = provider_alias.split_once('.').unwrap();
            let mut agents = HashMap::new();
            agents.insert(
                "coder".to_string(),
                AliasedAgentConfig {
                    enabled: true,
                    runtime_profile: "coding".into(),
                    model_provider: provider_alias.into(),
                    ..AliasedAgentConfig::default()
                },
            );

            let mut providers = zeroclaw_config::providers::Providers::default();
            let entry = providers
                .models
                .ensure(vendor, model_alias)
                .expect("ensure creates entry");
            entry.model = Some("glm-5.2".to_string());
            if let Some(w) = context_window {
                entry.context_window = Some(w);
            }

            let cfg = Config {
                agents,
                runtime_profiles,
                providers,
                ..Config::default()
            };

            let limits = cfg.resolved_context_limits_for_route("coder", provider_alias, "glm-5.2");
            let max_ctx = limits.context_token_budget as u64;
            let model_ctx_window = limits.configured_model_context_window().map(|v| v as u64);
            assert_eq!(
                model_ctx_window, expected_window,
                "model_provider_context_window_opt({provider_alias}) must return {expected_window:?}"
            );

            let meta = DoneFrameMeta {
                full_response: "ok",
                input_tokens: Some(100),
                output_tokens: Some(50),
                tokens_used: Some(150),
                cost_usd: Some(0.001),
                model: "glm-5.2",
                provider: provider_alias,
                provider_ref: provider_alias,
                max_context_tokens: max_ctx,
                model_context_window: model_ctx_window,
                last_input_tokens: Some(100),
                last_serving_provider_ref: Some(provider_alias),
                last_serving_model: Some("glm-5.2"),
            };
            let done = build_done_frame_json(&meta, &[]);
            let v: serde_json::Value = serde_json::from_str(&done.to_string()).unwrap();

            assert_eq!(v["type"], "done");
            assert_eq!(
                v["max_context_tokens"], expected_max_ctx,
                "profile budget must be emitted"
            );
            // Provider field carries the full configured reference (e.g., "openai.vendor"),
            // matching pre-change gateway behavior. provider_ref carries the serving identity.
            assert_eq!(v["provider"], provider_alias);
            assert_eq!(v["provider_ref"], provider_alias);
            assert_eq!(v["last_serving_provider_ref"], provider_alias);
            assert_eq!(v["last_serving_model"], "glm-5.2");
            assert!(
                v["usage_by_provider"].as_array().unwrap().is_empty(),
                "usage_by_provider must be empty when no Usage events accumulated"
            );
            if let Some(window) = expected_window {
                assert_eq!(
                    v["model_context_window"], window,
                    "done-frame must carry the provider's explicit context_window"
                );
            } else {
                assert!(
                    v.get("model_context_window").is_none(),
                    "model_context_window must be absent when provider has no context_window"
                );
            }
        }
    }

    /// Regression: done-frame model_context_window follows the live provider
    /// after either a session/configure A→B switch or an in-turn model switch,
    /// not the static agent alias. Both paths use the same shared resolver.
    #[test]
    fn done_frame_model_window_follows_live_provider_switch() {
        use std::collections::HashMap;
        use zeroclaw_config::schema::{AliasedAgentConfig, Config, RuntimeProfileConfig};

        // (switched_provider_alias, scenario_label)
        let cases: &[(&str, &str)] = &[
            ("ollama.provider-b", "session/configure switch"),
            ("ollama.llama3", "in-turn model_switch"),
        ];

        for &(live_provider_ref, label) in cases {
            let mut runtime_profiles = HashMap::new();
            runtime_profiles.insert(
                "coding".to_string(),
                RuntimeProfileConfig {
                    max_context_tokens: Some(800_000),
                    ..RuntimeProfileConfig::default()
                },
            );

            let mut agents = HashMap::new();
            agents.insert(
                "coder".to_string(),
                AliasedAgentConfig {
                    enabled: true,
                    runtime_profile: "coding".into(),
                    model_provider: "openrouter.glm-5.2".into(),
                    ..AliasedAgentConfig::default()
                },
            );

            let mut providers = zeroclaw_config::providers::Providers::default();
            // Provider A (static binding) — no context_window.
            providers
                .models
                .ensure("openrouter", "glm-5.2")
                .expect("ensure A");
            // Provider B (switched-to) — has context_window.
            let (b_vendor, b_alias) = live_provider_ref.split_once('.').unwrap();
            let entry_b = providers
                .models
                .ensure(b_vendor, b_alias)
                .expect("ensure B");
            entry_b.context_window = Some(1_000_000);
            entry_b.model = Some("glm-5.2".to_string());

            let cfg = Config {
                agents,
                runtime_profiles,
                providers,
                ..Config::default()
            };

            let limits =
                cfg.resolved_context_limits_for_route("coder", live_provider_ref, "glm-5.2");
            let model_ctx_window = limits.configured_model_context_window().map(|v| v as u64);
            assert_eq!(
                model_ctx_window,
                Some(1_000_000),
                "resolver must return B's window for {label}, not A's"
            );

            let max_ctx = limits.context_token_budget as u64;
            let meta = DoneFrameMeta {
                full_response: "ok",
                input_tokens: Some(100),
                output_tokens: Some(50),
                tokens_used: Some(150),
                cost_usd: Some(0.001),
                model: "glm-5.2",
                provider: live_provider_ref,
                provider_ref: live_provider_ref,
                max_context_tokens: max_ctx,
                model_context_window: model_ctx_window,
                last_input_tokens: Some(100),
                last_serving_provider_ref: Some(live_provider_ref),
                last_serving_model: Some("glm-5.2"),
            };
            let done = build_done_frame_json(&meta, &[]);
            let v: serde_json::Value = serde_json::from_str(&done.to_string()).unwrap();

            assert_eq!(v["type"], "done");
            assert_eq!(
                v["model_context_window"], 1_000_000,
                "done-frame must carry B's live window after {label}, not A's static alias window"
            );
            // Provider field carries the full configured reference (e.g., "openrouter.b"),
            // matching pre-change gateway behavior. provider_ref carries the serving identity.
            assert_eq!(v["provider"], live_provider_ref);
            assert_eq!(v["provider_ref"], live_provider_ref);
            assert_eq!(v["last_serving_provider_ref"], live_provider_ref);
            assert_eq!(v["last_serving_model"], "glm-5.2");
        }
    }

    /// Blocking (note12): same-profile fallback to a different model must not
    /// borrow the primary model's capacity. Configures `openai.default` for
    /// model-a with a 200k window and fallback_models=[model-b]. Serving
    /// model-b under the same provider_ref must omit `model_context_window`
    /// so clients fall back to the trim budget.
    #[test]
    fn done_frame_model_window_omitted_on_same_profile_model_fallback() {
        use std::collections::HashMap;
        use zeroclaw_config::schema::{AliasedAgentConfig, Config, RuntimeProfileConfig};

        let mut runtime_profiles = HashMap::new();
        runtime_profiles.insert(
            "coding".to_string(),
            RuntimeProfileConfig {
                max_context_tokens: Some(800_000),
                ..RuntimeProfileConfig::default()
            },
        );

        let mut agents = HashMap::new();
        agents.insert(
            "coder".to_string(),
            AliasedAgentConfig {
                enabled: true,
                runtime_profile: "coding".into(),
                model_provider: "openai.default".into(),
                ..AliasedAgentConfig::default()
            },
        );

        let mut providers = zeroclaw_config::providers::Providers::default();
        let entry = providers
            .models
            .ensure("openai", "default")
            .expect("ensure entry");
        entry.model = Some("model-a".to_string());
        entry.fallback_models = vec!["model-b".to_string()];
        entry.context_window = Some(200_000);

        let cfg = Config {
            agents,
            runtime_profiles,
            providers,
            ..Config::default()
        };

        // Shared resolution: primary matches, fallback does not.
        assert_eq!(
            cfg.model_provider_context_window_opt("openai.default", "model-a"),
            Some(200_000)
        );
        assert_eq!(
            cfg.model_provider_context_window_opt("openai.default", "model-b"),
            None,
            "fallback model must not borrow the primary's capacity"
        );

        // Gateway projection: drive the production fold with a model-b Usage
        // event, then resolve exactly as the WS handler does.
        let mut fold = UsageFold::default();
        fold.apply(usage_event(
            "openai.default",
            "model-b",
            Some(1000),
            None,
            Some(500),
            Some(0.01),
            true,
        ));
        assert_eq!(fold.last_provider_ref.as_deref(), Some("openai.default"));
        assert_eq!(fold.last_model.as_deref(), Some("model-b"));

        let effective_model = fold.last_model.as_deref().unwrap_or("model-a");
        let provider_ref = fold.last_provider_ref.as_deref().unwrap();
        let limits = cfg.resolved_context_limits_for_route("coder", provider_ref, effective_model);
        let model_ctx_window = limits.configured_model_context_window().map(|v| v as u64);
        assert!(
            model_ctx_window.is_none(),
            "gateway must omit window when served model differs from configured primary"
        );

        let max_ctx = limits.context_token_budget as u64;
        let meta = DoneFrameMeta {
            full_response: "ok",
            input_tokens: Some(1000),
            output_tokens: Some(500),
            tokens_used: Some(1500),
            cost_usd: Some(0.01),
            model: effective_model,
            provider: "openai.default",
            provider_ref,
            max_context_tokens: max_ctx,
            model_context_window: model_ctx_window,
            last_input_tokens: Some(1000),
            last_serving_provider_ref: Some(provider_ref),
            last_serving_model: Some(effective_model),
        };
        let done = build_done_frame_json(&meta, &[]);
        let v: serde_json::Value = serde_json::from_str(&done.to_string()).unwrap();
        assert!(
            v.get("model_context_window").is_none(),
            "done-frame must omit model_context_window on same-profile fallback"
        );
        assert_eq!(
            v["max_context_tokens"], 800_000,
            "the explicit profile budget survives the same-profile fallback (#10068)"
        );
        assert_eq!(v["last_serving_model"], "model-b");
    }

    /// Regression: two models served under one provider_ref produce two
    /// distinct breakdown entries keyed by (provider_ref, model). Drives the
    /// production fold so a regression in `UsageFold::apply` is caught
    /// (a hand-rolled map would pass even if the fold broke).
    #[test]
    fn usage_by_provider_same_provider_two_models() {
        let mut fold = UsageFold::default();
        fold.apply(usage_event(
            "openrouter.vertex",
            "model-a",
            Some(1000),
            None,
            Some(500),
            Some(0.01),
            true,
        ));
        fold.apply(usage_event(
            "openrouter.vertex",
            "model-b",
            Some(2000),
            Some(100),
            Some(1000),
            Some(0.02),
            true,
        ));

        // Same provider_ref but different models: exactly 2 entries, sorted
        // by model name, with per-model tokens/cost (including cached).
        let entries = fold.take_sorted_entries();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].provider_ref, "openrouter.vertex");
        assert_eq!(entries[0].model, "model-a");
        assert_eq!(entries[0].input_tokens, 1000);
        assert_eq!(entries[0].output_tokens, 500);
        assert_eq!(entries[0].cached_input_tokens, 0);
        assert_eq!(entries[0].cost_usd, 0.01);
        assert_eq!(entries[1].provider_ref, "openrouter.vertex");
        assert_eq!(entries[1].model, "model-b");
        assert_eq!(entries[1].input_tokens, 2000);
        assert_eq!(entries[1].output_tokens, 1000);
        assert_eq!(entries[1].cached_input_tokens, 100);
        assert_eq!(entries[1].cost_usd, 0.02);
        assert_eq!(UsageFold::total_cost_usd(&entries), Some(0.03));
    }

    /// Build a `TurnEvent::Usage` for fold tests.
    fn usage_event(
        provider_ref: &str,
        model: &str,
        input_tokens: Option<u64>,
        cached_input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        cost_usd: Option<f64>,
        accepted: bool,
    ) -> zeroclaw_api::agent::TurnEvent {
        zeroclaw_api::agent::TurnEvent::Usage {
            input_tokens,
            cached_input_tokens,
            output_tokens,
            cost_usd,
            context_token_budget: None,
            model_context_window: None,
            provider_ref: provider_ref.to_string(),
            model: model.to_string(),
            accepted,
            estimated_input_tokens: None,
        }
    }

    /// Blocking regression (note9 blocker 1): an accepted Usage event followed
    /// by a rejected billed Usage event must keep the accepted-serving
    /// snapshot while billing both attempts. Drives `UsageFold::apply` — the
    /// exact function the WS handler invokes per event — then renders the
    /// done frame from the fold state with the same field mapping the handler
    /// uses, asserting the wire-observable contract.
    #[test]
    fn usage_fold_accepted_then_rejected_billed_keeps_accepted_snapshot() {
        let mut fold = UsageFold::default();
        fold.apply(usage_event(
            "openrouter.a",
            "model-a",
            Some(1000),
            None,
            Some(500),
            Some(0.01),
            true,
        ));
        fold.apply(usage_event(
            "openrouter.b",
            "model-b",
            Some(2000),
            None,
            Some(1000),
            Some(0.02),
            false,
        ));

        // Snapshot stays accepted-sourced: the rejected attempt must not
        // re-point identity or the meter ceiling.
        assert_eq!(fold.last_provider_ref.as_deref(), Some("openrouter.a"));
        assert_eq!(fold.last_model.as_deref(), Some("model-a"));
        assert_eq!(fold.last_input_tokens, Some(1000));
        // Billing aggregates both attempts.
        assert_eq!(fold.total_input_tokens, Some(3000));
        assert_eq!(fold.total_output_tokens, Some(1500));

        let entries = fold.take_sorted_entries();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].model, "model-a");
        assert_eq!(entries[0].cost_usd, 0.01);
        assert_eq!(entries[1].model, "model-b");
        assert_eq!(entries[1].cost_usd, 0.02);
        let cost_usd = UsageFold::total_cost_usd(&entries);
        assert_eq!(cost_usd, Some(0.03));

        // Wire contract: done frame carries both attempts in the ledger and
        // cost total, but the serving identity and meter snapshot come from
        // the accepted event.
        let meta = DoneFrameMeta {
            full_response: "ok",
            input_tokens: Some(3000),
            output_tokens: Some(1500),
            tokens_used: Some(4500),
            cost_usd,
            model: "model-a",
            provider: "openrouter.a",
            provider_ref: "openrouter.a",
            max_context_tokens: 800_000,
            model_context_window: Some(1_000_000),
            last_input_tokens: Some(1000),
            last_serving_provider_ref: Some("openrouter.a"),
            last_serving_model: Some("model-a"),
        };
        let done = build_done_frame_json(&meta, &entries);
        let v: serde_json::Value = serde_json::from_str(&done.to_string()).unwrap();
        assert_eq!(v["cost_usd"], 0.03);
        assert_eq!(v["last_serving_provider_ref"], "openrouter.a");
        assert_eq!(v["last_serving_model"], "model-a");
        assert_eq!(v["last_input_tokens"], 1000);
        assert_eq!(v["model_context_window"], 1_000_000);
        let ubp = v["usage_by_provider"].as_array().unwrap();
        assert_eq!(ubp.len(), 2);

        // Negative control: a rejected event with input_tokens: None must
        // neither move the snapshot nor clear the accepted prompt size.
        let mut fold = UsageFold::default();
        fold.apply(usage_event(
            "openrouter.a",
            "model-a",
            Some(1000),
            None,
            Some(500),
            Some(0.01),
            true,
        ));
        fold.apply(usage_event(
            "openrouter.b",
            "model-b",
            None,
            None,
            None,
            Some(0.005),
            false,
        ));
        assert_eq!(fold.last_provider_ref.as_deref(), Some("openrouter.a"));
        assert_eq!(fold.last_model.as_deref(), Some("model-a"));
        assert_eq!(
            fold.last_input_tokens,
            Some(1000),
            "rejected usage-less event must not clear the accepted snapshot"
        );
        assert_eq!(fold.total_input_tokens, Some(1000));
        let entries = fold.take_sorted_entries();
        assert_eq!(entries.len(), 2, "rejected attempt is still billed");
        assert_eq!(UsageFold::total_cost_usd(&entries), Some(0.015));
    }

    /// Boundary regression (note9 warning 2, via the production fold):
    /// provider A reports usage, then accepted provider B succeeds usage-less
    /// (`input_tokens: None`). Identity and the null meter snapshot must
    /// follow B while the billing ledger retains A's tokens.
    #[test]
    fn usage_fold_cross_provider_accepted_usageless_moves_snapshot_not_ledger() {
        let mut fold = UsageFold::default();
        fold.apply(usage_event(
            "openrouter.a",
            "model-a",
            Some(1000),
            None,
            Some(100),
            Some(0.02),
            true,
        ));
        fold.apply(usage_event(
            "ollama.b",
            "model-b",
            None,
            None,
            Some(50),
            None,
            true,
        ));

        // Identity follows the accepted usage-less B; the prompt-size snapshot
        // is cleared rather than going stale.
        assert_eq!(fold.last_provider_ref.as_deref(), Some("ollama.b"));
        assert_eq!(fold.last_model.as_deref(), Some("model-b"));
        assert_eq!(fold.last_input_tokens, None);
        // Billing keeps A's tokens plus B's output.
        assert_eq!(fold.total_input_tokens, Some(1000));
        assert_eq!(fold.total_output_tokens, Some(150));

        let entries = fold.take_sorted_entries();
        assert_eq!(entries.len(), 2);
        let a = entries.iter().find(|e| e.model == "model-a").unwrap();
        assert_eq!(
            (a.input_tokens, a.output_tokens, a.cost_usd),
            (1000, 100, 0.02)
        );

        // Wire contract with B's explicit window: meter ceiling resolves from
        // B, usage snapshot is null, ledger carries A's entry.
        let meta = DoneFrameMeta {
            full_response: "ok",
            input_tokens: Some(1000),
            output_tokens: Some(150),
            tokens_used: Some(1150),
            cost_usd: UsageFold::total_cost_usd(&entries),
            model: "model-b",
            provider: "ollama.b",
            provider_ref: "ollama.b",
            max_context_tokens: 800_000,
            model_context_window: Some(1_000_000),
            last_input_tokens: None,
            last_serving_provider_ref: Some("ollama.b"),
            last_serving_model: Some("model-b"),
        };
        let done = build_done_frame_json(&meta, &entries);
        let v: serde_json::Value = serde_json::from_str(&done.to_string()).unwrap();
        assert_eq!(v["model"], "model-b");
        assert_eq!(v["last_serving_model"], "model-b");
        assert_eq!(v["model_context_window"], 1_000_000);
        assert!(
            v["last_input_tokens"].is_null(),
            "last_input_tokens must be null when the accepted final call is usage-less"
        );
    }

    #[test]
    fn done_frame_accepted_usageless_route_serializes_null_snapshot() {
        // Standalone wire-boundary pin for the accepted usage-less route,
        // independent of UsageFold: identity follows the serving route, the
        // snapshot serializes as explicit null, and the window stays omitted
        // when the provider configures none.
        let entries = vec![ProviderUsageEntry {
            provider_ref: "openrouter.a".to_string(),
            model: "model-a".to_string(),
            input_tokens: 1000,
            output_tokens: 100,
            cached_input_tokens: 0,
            cost_usd: 0.02,
        }];
        let meta = DoneFrameMeta {
            full_response: "ok",
            input_tokens: Some(1000),
            output_tokens: Some(100),
            tokens_used: Some(1100),
            cost_usd: UsageFold::total_cost_usd(&entries),
            model: "model-a",
            provider: "openrouter.a",
            provider_ref: "openrouter.a",
            max_context_tokens: 800_000,
            model_context_window: None,
            last_input_tokens: None,
            last_serving_provider_ref: Some("openrouter.a"),
            last_serving_model: Some("model-a"),
        };
        let done = build_done_frame_json(&meta, &entries);
        let v: serde_json::Value = serde_json::from_str(&done.to_string()).unwrap();
        assert!(v["last_input_tokens"].is_null());
        assert_eq!(v["last_serving_provider_ref"], "openrouter.a");
        assert_eq!(v["usage_by_provider"][0]["input_tokens"], 1000);
        assert!(
            v.get("model_context_window").is_none(),
            "model_context_window is additive and omitted when unset"
        );
    }

    // ── Local-admin sockets and render alerts ──

    const ALERT_HEAD: &str = "[comfy-gen] finished: 2 render(s) (alert cgn-1796422712-4f2a9c). Automatic message from the render watcher, not typed by the user. Reply now; do not poll; do not start a render unless the user's last message asked for one.";

    fn seed_session(
        backend: &dyn zeroclaw_infra::session_backend::SessionBackend,
        session_key: &str,
        agent_alias: &str,
    ) {
        backend
            .append(
                session_key,
                &zeroclaw_providers::ChatMessage::user("render the beach clip"),
            )
            .expect("seed user row");
        backend
            .append(
                session_key,
                &zeroclaw_providers::ChatMessage::assistant("Queued, it is rendering."),
            )
            .expect("seed assistant row");
        backend
            .set_session_agent_alias(session_key, agent_alias)
            .expect("seed agent alias");
    }

    async fn connect_with_admin_token(
        addr: SocketAddr,
        query: &str,
        token: &str,
    ) -> Result<WsClient, tokio_tungstenite::tungstenite::Error> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        // This URL connects only to the test's loopback listener.
        let mut request = format!("ws://{addr}/ws/chat?{query}") // nosemgrep: javascript.lang.security.detect-insecure-websocket.detect-insecure-websocket
            .into_client_request()
            .expect("client request");
        if !token.is_empty() {
            request.headers_mut().insert(
                crate::GATEWAY_ADMIN_TOKEN_HEADER,
                token.parse().expect("header value"),
            );
        }
        connect_async(request).await.map(|(client, _)| client)
    }

    fn assert_unauthorized(result: Result<WsClient, tokio_tungstenite::tungstenite::Error>) {
        match result {
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                assert_eq!(response.status(), axum::http::StatusCode::UNAUTHORIZED);
            }
            Err(other) => panic!("expected a 401 upgrade refusal, got {other}"),
            Ok(_) => panic!("expected a 401 upgrade refusal, the upgrade succeeded"),
        }
    }

    /// An Anthropic-shaped text reply of `text`, closing the parked head's block.
    fn text_stream_tail(text: &str) -> String {
        let delta = serde_json::json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": text},
        });
        format!(
            "event: content_block_delta\n\
data: {delta}\n\n\
event: content_block_stop\n\
data: {{\"type\":\"content_block_stop\",\"index\":0}}\n\n\
event: message_delta\n\
data: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":1}}}}\n\n\
event: message_stop\n\
data: {{\"type\":\"message_stop\"}}\n\n"
        )
    }

    /// Wait for `done`, failing on any error frame first.
    async fn next_done(client: &mut WsClient) -> serde_json::Value {
        loop {
            let frame = next_text_frame(client).await;
            match frame["type"].as_str() {
                Some("done") => break frame,
                Some("error") => panic!("turn failed: {frame}"),
                _ => {}
            }
        }
    }

    fn last_assistant_row(fixture: &ParkedTurnFixture, session_key: &str) -> String {
        fixture
            .backend
            .load(session_key)
            .into_iter()
            .rev()
            .find(|m| m.role == "assistant")
            .expect("an assistant row")
            .content
    }

    #[test]
    fn a_local_admin_socket_resumes_an_existing_session_as_its_stored_agent() {
        run_ws_regression(
            "ws-local-admin-resume",
            a_local_admin_socket_resumes_an_existing_session_as_its_stored_agent_inner,
        );
    }

    async fn a_local_admin_socket_resumes_an_existing_session_as_its_stored_agent_inner() {
        let mut fixture = ParkedTurnFixture::spawn_local_admin().await;
        let token = fixture.admin_token.clone().expect("admin token");
        let session_id = "4a1e0c55-7d0e-4a8b-9d38-000000000001";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        seed_session(fixture.backend.as_ref(), &session_key, "web");

        // The full stored key, no `agent=`, no paired token.
        let mut client = connect_with_admin_token(
            fixture.gateway_addr,
            &format!("session_id={session_key}"),
            &token,
        )
        .await
        .expect("local admin upgrade");
        let start = next_text_frame(&mut client).await;
        assert_eq!(start["type"], "session_start");
        assert_eq!(start["session_id"], session_id);
        assert_eq!(start["resumed"], true);
        assert_eq!(start["message_count"], 2);

        let request = fixture
            .start_parked_turn(&mut client, "how did it come out?")
            .await;
        let history = provider_messages(&request);
        assert!(
            history
                .iter()
                .any(|(role, text)| role == "assistant" && text == "Queued, it is rendering."),
            "the turn runs on the stored transcript: {history:?}"
        );
        fixture.release_next();
        let done = next_done(&mut client).await;
        assert_eq!(done["full_response"], PARKED_TURN_RESPONSE);
        fixture.wait_for_turn_to_settle(&session_key).await;
        drop(client);

        let meta = fixture
            .backend
            .get_session_metadata(&session_key)
            .expect("session metadata");
        assert_eq!(meta.agent_alias.as_deref(), Some("web"));
        assert_eq!(
            meta.origin_principal, None,
            "a local admin stamps no principal"
        );
        assert_eq!(fixture.backend.load(&session_key).len(), 4);

        // The bare id resolves to the same session.
        let mut client = connect_with_admin_token(
            fixture.gateway_addr,
            &format!("session_id={session_id}"),
            &token,
        )
        .await
        .expect("local admin upgrade with a bare id");
        let start = next_text_frame(&mut client).await;
        assert_eq!(start["type"], "session_start");
        assert_eq!(start["session_id"], session_id);
        assert_eq!(start["resumed"], true);
        assert_eq!(start["message_count"], 4);
        drop(client);
        fixture.shutdown();
    }

    #[test]
    fn the_admin_header_counts_only_from_loopback_with_this_runs_token() {
        run_ws_regression(
            "ws-local-admin-gate",
            the_admin_header_counts_only_from_loopback_with_this_runs_token_inner,
        );
    }

    async fn the_admin_header_counts_only_from_loopback_with_this_runs_token_inner() {
        let fixture = ParkedTurnFixture::spawn_local_admin().await;
        let token = fixture.admin_token.clone().expect("admin token");
        let session_key = format!("{GW_SESSION_PREFIX}gate-check");
        seed_session(fixture.backend.as_ref(), &session_key, "web");
        let query = format!("session_id={session_key}");

        // Loopback with a wrong token, or none: the normal paired-token auth refuses.
        assert_unauthorized(
            connect_with_admin_token(fixture.gateway_addr, &query, "zc_not_this_runs").await,
        );
        assert_unauthorized(connect_with_admin_token(fixture.gateway_addr, &query, "").await);
        assert_unauthorized(
            connect_with_admin_token(fixture.gateway_addr, &format!("{query}&agent=web"), "").await,
        );

        // A remote peer with the right token: the normal auth path refuses too.
        let remote_app = Router::new()
            .route("/ws/chat", get(handle_ws_chat))
            .with_state(fixture.state.clone())
            .layer(axum::Extension(ConnectInfo(SocketAddr::from((
                [203, 0, 113, 7],
                40_000,
            )))));
        let remote_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind remote-peer gateway");
        let remote_addr = remote_listener.local_addr().expect("remote-peer address");
        let remote_server = zeroclaw_spawn::spawn!(async move {
            axum::serve(remote_listener, remote_app)
                .await
                .expect("remote-peer gateway serves");
        });
        assert_unauthorized(connect_with_admin_token(remote_addr, &query, &token).await);
        assert_unauthorized(
            connect_with_admin_token(remote_addr, &format!("{query}&agent=web"), &token).await,
        );
        remote_server.abort();

        let meta = fixture
            .backend
            .get_session_metadata(&session_key)
            .expect("session metadata");
        assert_eq!(meta.agent_alias.as_deref(), Some("web"));
        assert_eq!(fixture.backend.load(&session_key).len(), 2);
        fixture.shutdown();
    }

    #[test]
    fn a_local_admin_socket_never_creates_or_stamps_a_missing_session() {
        run_ws_regression(
            "ws-local-admin-missing",
            a_local_admin_socket_never_creates_or_stamps_a_missing_session_inner,
        );
    }

    async fn a_local_admin_socket_never_creates_or_stamps_a_missing_session_inner() {
        let mut fixture = ParkedTurnFixture::spawn_local_admin().await;
        let token = fixture.admin_token.clone().expect("admin token");
        let mut events = fixture.state.event_tx.subscribe();

        // Unknown session, by full key and by bare id.
        for requested in ["gw_0d5c1f3e-gone", "0d5c1f3e-gone"] {
            let mut client = connect_with_admin_token(
                fixture.gateway_addr,
                &format!("session_id={requested}"),
                &token,
            )
            .await
            .expect("the refusal is a WebSocket frame");
            let frame = next_text_frame(&mut client).await;
            assert_eq!(frame["type"], "error");
            assert_eq!(frame["code"], "SESSION_NOT_FOUND");
            let (code, _) = next_close_frame(&mut client).await;
            assert_eq!(code, WS_CLOSE_NORMAL);
        }
        // No session id at all.
        let mut client = connect_with_admin_token(fixture.gateway_addr, "", &token)
            .await
            .expect("the refusal is a WebSocket frame");
        assert_eq!(
            next_text_frame(&mut client).await["code"],
            "SESSION_NOT_FOUND"
        );
        assert!(
            fixture
                .backend
                .get_session_metadata("gw_0d5c1f3e-gone")
                .is_none()
        );
        assert!(fixture.backend.list_sessions().is_empty());

        // A session whose stored agent is not configured.
        let ghost_key = format!("{GW_SESSION_PREFIX}ghost-owned");
        seed_session(fixture.backend.as_ref(), &ghost_key, "ghost");
        let mut client = connect_with_admin_token(
            fixture.gateway_addr,
            &format!("session_id={ghost_key}"),
            &token,
        )
        .await
        .expect("the refusal is a WebSocket frame");
        assert_eq!(
            next_text_frame(&mut client).await["code"],
            "SESSION_AGENT_UNKNOWN"
        );
        assert_eq!(
            fixture
                .backend
                .get_session_metadata(&ghost_key)
                .and_then(|m| m.agent_alias),
            Some("ghost".to_string())
        );

        // Deleted after the socket opened: the message is refused and starts no turn.
        let session_key = format!("{GW_SESSION_PREFIX}deleted-after-connect");
        seed_session(fixture.backend.as_ref(), &session_key, "web");
        let mut client = connect_with_admin_token(
            fixture.gateway_addr,
            &format!("session_id={session_key}"),
            &token,
        )
        .await
        .expect("local admin upgrade");
        assert_eq!(next_text_frame(&mut client).await["type"], "session_start");
        assert!(
            fixture
                .backend
                .delete_session(&session_key)
                .expect("delete session")
        );
        send_chat(&mut client, ALERT_HEAD).await;
        let frame = next_text_frame(&mut client).await;
        assert_eq!(frame["code"], "SESSION_NOT_FOUND", "{frame}");

        // Deleted between two turns: the second message is refused and starts no turn.
        let session_key = format!("{GW_SESSION_PREFIX}deleted-between-turns");
        seed_session(fixture.backend.as_ref(), &session_key, "web");
        let mut client = connect_with_admin_token(
            fixture.gateway_addr,
            &format!("session_id={session_key}"),
            &token,
        )
        .await
        .expect("local admin upgrade");
        assert_eq!(next_text_frame(&mut client).await["type"], "session_start");
        fixture.start_parked_turn(&mut client, "first").await;
        fixture.release_next();
        next_done(&mut client).await;
        fixture.wait_for_turn_to_settle(&session_key).await;
        assert!(
            fixture
                .backend
                .delete_session(&session_key)
                .expect("delete session")
        );
        send_chat(&mut client, ALERT_HEAD).await;
        let frame = next_text_frame(&mut client).await;
        assert_eq!(frame["code"], "SESSION_NOT_FOUND", "{frame}");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            fixture.request_seen.try_recv().is_err(),
            "no provider request for a refused message"
        );

        for key in [
            "gw_0d5c1f3e-gone",
            "gw_deleted-after-connect",
            "gw_deleted-between-turns",
        ] {
            assert!(
                fixture.backend.get_session_metadata(key).is_none(),
                "{key} was recreated"
            );
            assert!(fixture.backend.load(key).is_empty(), "{key} gained rows");
        }
        while let Ok(event) = events.try_recv() {
            assert!(
                !(event["source"] == "sessions" && event["type"] == "session_created"),
                "a local admin socket announced a new session: {event}"
            );
            assert!(
                event["session_key"] != "gw_0d5c1f3e-gone",
                "a refused socket emitted an event: {event}"
            );
        }
        fixture.shutdown();
    }

    #[test]
    fn an_alert_turn_on_a_local_admin_socket_carries_every_alerted_file() {
        run_ws_regression(
            "ws-local-admin-alert",
            an_alert_turn_on_a_local_admin_socket_carries_every_alerted_file_inner,
        );
    }

    async fn an_alert_turn_on_a_local_admin_socket_carries_every_alerted_file_inner() {
        let mut fixture = ParkedTurnFixture::spawn_local_admin().await;
        let token = fixture.admin_token.clone().expect("admin token");
        let session_key = format!("{GW_SESSION_PREFIX}alerted");
        seed_session(fixture.backend.as_ref(), &session_key, "web");

        let roots =
            crate::render_alert::delivery_roots(&fixture.state.config.read(), "web", &session_key);
        for root in &roots {
            std::fs::create_dir_all(root.join("renders")).expect("delivery root");
        }
        let workspace = roots[0].canonicalize().expect("workspace");
        let outputs = roots[1].canonicalize().expect("job outputs");
        let clip = workspace.join("renders/cg_beach.mp4");
        let still = outputs.join("cg-1-0.png");
        std::fs::write(&clip, b"mp4").expect("clip");
        std::fs::write(&still, b"png").expect("still");
        let elsewhere = tempfile::tempdir().expect("outside dir");
        let stranger = elsewhere
            .path()
            .canonicalize()
            .expect("outside")
            .join("cg_other.png");
        std::fs::write(&stranger, b"png").expect("outside file");
        let escape = workspace.join("renders/escape.png");
        std::os::unix::fs::symlink(&stranger, &escape).expect("symlink");
        let missing = workspace.join("renders/never.mp4");
        let (clip, still, stranger, escape, missing) = (
            clip.display().to_string(),
            still.display().to_string(),
            stranger.display().to_string(),
            escape.display().to_string(),
            missing.display().to_string(),
        );
        let alert = format!(
            "{ALERT_HEAD}\n\n\
job cg-video-beach-1 | label beach | video | completed 22:18 UTC (submitted 22:08, 9m21s)\n\
review: OK\n\
file: {stranger}\n\
file: {clip}\n\n\
job cg-1 | label still | image | completed 22:19 UTC (submitted 22:17, 2m03s)\n\
file: {escape}\n\
file: {missing}\n\
file: {still}"
        );

        let mut client = connect_with_admin_token(
            fixture.gateway_addr,
            &format!("session_id={session_key}"),
            &token,
        )
        .await
        .expect("local admin upgrade");
        assert_eq!(next_text_frame(&mut client).await["type"], "session_start");

        // The model already wrote the clip's marker: only the still is added, at the top.
        let reply = format!("The beach clip is done.\n[VIDEO:{clip}]\nThe still came out clean.");
        fixture
            .scripted_tails
            .lock()
            .insert(1, text_stream_tail(&reply));
        fixture.start_parked_turn(&mut client, &alert).await;
        fixture.release_next();
        let done = next_done(&mut client).await;
        let expected = format!("[IMAGE:{still}]\n\n{reply}");
        assert_eq!(done["full_response"], expected);
        fixture.wait_for_turn_to_settle(&session_key).await;
        assert_eq!(last_assistant_row(&fixture, &session_key), expected);

        // The model wrote no marker: both go on top, in alert order.
        fixture.start_parked_turn(&mut client, &alert).await;
        fixture.release_next();
        let done = next_done(&mut client).await;
        let expected = format!("[VIDEO:{clip}]\n[IMAGE:{still}]\n\n{PARKED_TURN_RESPONSE}");
        assert_eq!(done["full_response"], expected);
        fixture.wait_for_turn_to_settle(&session_key).await;
        let stored = last_assistant_row(&fixture, &session_key);
        assert_eq!(stored, expected);
        for refused in [&stranger, &escape, &missing] {
            assert!(
                !stored.contains(refused.as_str()),
                "{refused} reached the reply"
            );
        }

        // The same file lines without the alert header: nothing is added.
        let plain = alert.replacen("[comfy-gen] finished:", "fyi:", 1);
        fixture.start_parked_turn(&mut client, &plain).await;
        fixture.release_next();
        let done = next_done(&mut client).await;
        assert_eq!(done["full_response"], PARKED_TURN_RESPONSE);
        drop(client);
        fixture.shutdown();
    }

    #[test]
    fn an_alert_sent_on_a_normal_socket_gets_no_markers() {
        run_ws_regression(
            "ws-normal-alert-text",
            an_alert_sent_on_a_normal_socket_gets_no_markers_inner,
        );
    }

    async fn an_alert_sent_on_a_normal_socket_gets_no_markers_inner() {
        let mut fixture = ParkedTurnFixture::spawn().await;
        let session_id = "typed-alert";
        let session_key = format!("{GW_SESSION_PREFIX}{session_id}");
        let roots =
            crate::render_alert::delivery_roots(&fixture.state.config.read(), "web", &session_key);
        std::fs::create_dir_all(roots[0].join("renders")).expect("workspace renders");
        let clip = roots[0]
            .canonicalize()
            .expect("workspace")
            .join("renders/cg_beach.mp4");
        std::fs::write(&clip, b"mp4").expect("clip");
        let alert = format!(
            "{ALERT_HEAD}\n\njob cg-video-beach-1 | label beach | video | completed 22:18 UTC (submitted 22:08, 9m21s)\nfile: {}",
            clip.display()
        );

        let (mut client, _) = fixture.connect(session_id).await;
        fixture.start_parked_turn(&mut client, &alert).await;
        fixture.release_next();
        let done = next_done(&mut client).await;
        assert_eq!(done["full_response"], PARKED_TURN_RESPONSE);
        fixture.wait_for_turn_to_settle(&session_key).await;
        assert_eq!(
            last_assistant_row(&fixture, &session_key),
            PARKED_TURN_RESPONSE
        );
        drop(client);
        fixture.shutdown();
    }

    // ── Chained turns ──

    /// Session store that steers the running turn at its first persisted row and can break the session there.
    #[derive(Default)]
    struct ChainProbeBackend {
        rows: std::sync::Mutex<Vec<zeroclaw_providers::ChatMessage>>,
        late: std::sync::Mutex<Option<String>>,
        delete_at_steer: bool,
        break_restore_at_steer: bool,
        gone: std::sync::atomic::AtomicBool,
        restore_broken: std::sync::atomic::AtomicBool,
        observer:
            std::sync::Mutex<Option<tokio::sync::broadcast::Receiver<crate::ws_hub::LiveFrame>>>,
    }

    impl ChainProbeBackend {
        fn steering(late: &str) -> Self {
            Self {
                late: std::sync::Mutex::new(Some(late.to_string())),
                ..Self::default()
            }
        }

        fn is_gone(&self) -> bool {
            self.gone.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// Live frames the observer attached at the steer saw, up to and including the one marked `last`.
        async fn observed_until_last(&self) -> Vec<serde_json::Value> {
            let mut rx = self
                .observer
                .lock()
                .unwrap()
                .take()
                .expect("an observer attached while the turn ran");
            let mut frames = Vec::new();
            loop {
                let frame = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .unwrap_or_else(|_| panic!("no frame marked last; observer saw {frames:?}"))
                    .expect("live frame");
                frames.push(serde_json::from_str(&frame.text).expect("frame JSON"));
                if frame.last {
                    break frames;
                }
            }
        }
    }

    impl zeroclaw_infra::session_backend::SessionBackend for ChainProbeBackend {
        fn load(&self, _session_key: &str) -> Vec<zeroclaw_providers::ChatMessage> {
            if self.is_gone() {
                return Vec::new();
            }
            self.rows.lock().unwrap().clone()
        }
        fn append(
            &self,
            session_key: &str,
            message: &zeroclaw_providers::ChatMessage,
        ) -> std::io::Result<()> {
            if self.is_gone() {
                return Ok(());
            }
            self.rows.lock().unwrap().push(message.clone());
            if let Some(content) = self.late.lock().unwrap().take() {
                let hub = crate::ws_hub::hub_for(session_key);
                *self.observer.lock().unwrap() = hub.attach().map(|(rx, _)| rx);
                hub.steer(content)
                    .expect("the turn still takes steering while it persists");
                if self.delete_at_steer {
                    self.gone.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                if self.break_restore_at_steer {
                    self.restore_broken
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    self.rows
                        .lock()
                        .unwrap()
                        .push(zeroclaw_providers::ChatMessage::user(
                            "another writer's row",
                        ));
                }
            }
            Ok(())
        }
        fn remove_last(&self, _session_key: &str) -> std::io::Result<bool> {
            Ok(false)
        }
        fn list_sessions(&self) -> Vec<String> {
            Vec::new()
        }
        fn session_exists(&self, _session_key: &str) -> bool {
            !self.is_gone()
        }
        fn get_session_agent_alias(&self, _session_key: &str) -> std::io::Result<Option<String>> {
            Ok((!self.is_gone()).then(|| "web".to_string()))
        }
        fn get_session_trim_breadcrumb(&self, _session_key: &str) -> std::io::Result<Option<bool>> {
            if self
                .restore_broken
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(std::io::Error::other("breadcrumb unreadable"));
            }
            Ok(None)
        }
    }

    /// Serves `/ws/chat` with peer addresses and a rotated admin token.
    async fn serve_chat_local_admin(
        mut state: AppState,
        root: &Path,
    ) -> (SocketAddr, String, tokio::task::JoinHandle<()>) {
        state.pairing = Arc::new(zeroclaw_config::pairing::PairingGuard::new(
            true,
            &[],
            zeroclaw_config::pairing::PairingCodePolicy::default(),
        ));
        let token = state.pairing.rotate_admin_token(root).expect("admin token");
        let app = Router::new()
            .route("/ws/chat", get(handle_ws_chat))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local WebSocket gateway");
        let addr = listener.local_addr().expect("gateway address");
        let server = zeroclaw_spawn::spawn!(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .expect("local WebSocket gateway serves");
        });
        (addr, token, server)
    }

    /// Frames up to and including the first non-steering `error`, allowing `skip_done` `done` frames before it.
    async fn frames_until_error(client: &mut WsClient, skip_done: usize) -> Vec<serde_json::Value> {
        let mut frames = Vec::new();
        let mut done = 0;
        loop {
            let frame = next_json_frame(client).await;
            frames.push(frame.clone());
            match frame["type"].as_str() {
                Some("done") if done < skip_done => done += 1,
                Some("done") | Some("aborted") => panic!("unexpected terminal frame: {frames:?}"),
                Some("error") if frame["code"] != "STEERING_CLOSED" => break frames,
                _ => {}
            }
        }
    }

    const LATE_ALERT_LABEL: &str = "label late-8b1e";

    #[test]
    fn steering_chained_on_a_local_admin_socket_is_not_an_alert() {
        on_large_stack("ws-local-admin-chained-alert", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |request| {
                    anthropic_reply(if request.to_string().contains(LATE_ALERT_LABEL) {
                        "two"
                    } else {
                        "one"
                    })
                })
                .await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let config = anthropic_fixture_config(tmp.path(), provider);
            let session_key = format!("{GW_SESSION_PREFIX}chained-alert");
            let workspace = crate::render_alert::delivery_roots(&config, "web", &session_key)[0]
                .join("renders");
            std::fs::create_dir_all(&workspace).expect("workspace renders");
            let workspace = workspace.canonicalize().expect("workspace");
            let (clip_a, clip_b) = (
                workspace.join("cg_alerted.mp4"),
                workspace.join("cg_typed.mp4"),
            );
            std::fs::write(&clip_a, b"mp4").expect("alerted clip");
            std::fs::write(&clip_b, b"mp4").expect("typed clip");
            let (clip_a, clip_b) = (clip_a.display().to_string(), clip_b.display().to_string());
            let alert = format!(
                "{ALERT_HEAD}\n\njob cg-video-a-1 | label a | video | completed 22:18 UTC (submitted 22:08, 9m21s)\nfile: {clip_a}"
            );
            // A paired user's steer that reads like an alert, left unread by the alert turn.
            let typed = format!(
                "{ALERT_HEAD}\n\njob cg-video-b-1 | {LATE_ALERT_LABEL} | video | completed 22:19 UTC (submitted 22:09, 9m21s)\nfile: {clip_b}"
            );
            let backend = Arc::new(ChainProbeBackend::steering(&typed));
            let mut state = crate::api::tests::test_state(config);
            state.session_backend = Some(backend.clone());
            let (gateway, token, gateway_server) = serve_chat_local_admin(state, tmp.path()).await;

            let mut client =
                connect_with_admin_token(gateway, &format!("session_id={session_key}"), &token)
                    .await
                    .expect("local admin upgrade");
            assert_eq!(next_json_frame(&mut client).await["type"], "session_start");
            send_chat(&mut client, &alert).await;

            let mut replies = Vec::new();
            while replies.len() < 2 {
                let frame = next_json_frame(&mut client).await;
                assert_ne!(frame["type"], "error", "unexpected error frame: {frame}");
                if frame["type"] == "done" {
                    replies.push(frame["full_response"].clone());
                }
            }
            assert_eq!(
                replies,
                [format!("[VIDEO:{clip_a}]\n\none"), "two".to_string()],
                "only the socket's own alert gets its file"
            );
            let rows = backend.rows.lock().unwrap().clone();
            let roles: Vec<&str> = rows.iter().map(|row| row.role.as_str()).collect();
            assert_eq!(roles, ["user", "assistant", "user", "assistant"]);
            assert_eq!(rows[3].content, "two");
            assert!(
                !rows
                    .iter()
                    .any(|row| row.content.contains(&format!("[VIDEO:{clip_b}]")))
            );

            gateway_server.abort();
            provider_server.abort();
        });
    }

    #[test]
    fn a_chained_turn_on_a_deleted_session_refuses_its_steering_and_ends_the_run() {
        on_large_stack("ws-local-admin-chained-deleted", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |_| anthropic_reply("one")).await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let session_key = format!("{GW_SESSION_PREFIX}chained-deleted");
            let backend = Arc::new(ChainProbeBackend {
                delete_at_steer: true,
                ..ChainProbeBackend::steering(LATE_STEER)
            });
            let mut state =
                crate::api::tests::test_state(anthropic_fixture_config(tmp.path(), provider));
            state.session_backend = Some(backend.clone());
            let (gateway, token, gateway_server) = serve_chat_local_admin(state, tmp.path()).await;

            let mut client =
                connect_with_admin_token(gateway, &format!("session_id={session_key}"), &token)
                    .await
                    .expect("local admin upgrade");
            assert_eq!(next_json_frame(&mut client).await["type"], "session_start");
            send_chat(&mut client, ALERT_HEAD).await;

            let frames = frames_until_error(&mut client, 1).await;
            let tail: Vec<(&str, &str)> = frames
                .iter()
                .skip_while(|f| f["type"] != "done")
                .map(|f| {
                    (
                        f["type"].as_str().unwrap_or(""),
                        f["code"].as_str().unwrap_or(""),
                    )
                })
                .collect();
            assert_eq!(
                tail,
                [
                    ("done", ""),
                    ("error", "STEERING_CLOSED"),
                    ("error", "SESSION_NOT_FOUND")
                ],
                "{frames:?}"
            );
            assert_eq!(frames[frames.len() - 2]["content"], LATE_STEER);

            let observed = backend.observed_until_last().await;
            let last = observed.last().expect("a terminal frame");
            assert_eq!(last["code"], "SESSION_NOT_FOUND", "{observed:?}");
            assert!(
                observed
                    .iter()
                    .any(|f| f["code"] == "STEERING_CLOSED" && f["content"] == LATE_STEER),
                "observers learn the steer was refused: {observed:?}"
            );
            assert!(
                !crate::ws_hub::hub_for(&session_key).running(),
                "the session's run ended"
            );
            assert_eq!(
                requests.lock().unwrap().len(),
                1,
                "no chained provider call"
            );

            gateway_server.abort();
            provider_server.abort();
        });
    }

    #[test]
    fn a_chained_turn_that_cannot_restore_history_refuses_its_steering_and_ends_the_run() {
        on_large_stack("ws-chained-restore-unavailable", || async {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (provider, provider_server) =
                serve_anthropic_fixture(requests.clone(), |_| anthropic_reply("one")).await;
            let tmp = tempfile::tempdir().expect("temporary gateway root");
            let backend = Arc::new(ChainProbeBackend {
                break_restore_at_steer: true,
                ..ChainProbeBackend::steering(LATE_STEER)
            });
            let mut state =
                crate::api::tests::test_state(anthropic_fixture_config(tmp.path(), provider));
            state.session_backend = Some(backend.clone());
            let (gateway, gateway_server) = serve_chat(state).await;

            let (mut client, _) = connect_async(format!(
                "ws://{gateway}/ws/chat?agent=web&session_id=chained-restore"
            ))
            .await
            .expect("WebSocket upgrade");
            assert_eq!(next_json_frame(&mut client).await["type"], "session_start");
            send_chat(&mut client, "first").await;

            let frames = frames_until_error(&mut client, 1).await;
            let last = frames.last().expect("an error frame");
            assert_eq!(last["code"], "SESSION_RESTORE_UNAVAILABLE", "{frames:?}");
            assert!(
                frames
                    .iter()
                    .any(|f| f["code"] == "STEERING_CLOSED" && f["content"] == LATE_STEER),
                "the chained steer is refused on the socket: {frames:?}"
            );

            let observed = backend.observed_until_last().await;
            assert_eq!(
                observed.last().expect("a terminal frame")["code"],
                "SESSION_RESTORE_UNAVAILABLE",
                "{observed:?}"
            );
            assert!(
                !crate::ws_hub::hub_for("gw_chained-restore").running(),
                "the session's run ended"
            );
            assert_eq!(
                requests.lock().unwrap().len(),
                1,
                "no chained provider call"
            );

            gateway_server.abort();
            provider_server.abort();
        });
    }
}
