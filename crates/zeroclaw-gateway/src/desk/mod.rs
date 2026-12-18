//! Paired WebSocket desk. Only the operator supplies destinations and workspaces.
//! A coding job outlives its initiating socket, never its session authorization.
#[cfg(test)]
mod tests;
mod wire;

use crate::{AppState, api};
use async_trait::async_trait;
use axum::{
    Json,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use uuid::Uuid;
use zeroclaw_api::{
    attribution::{ToolKind, ToolProvenance},
    tool::{Tool, ToolResult},
    tool_attribution,
};
use zeroclaw_config::policy::{SecurityPolicy, ToolOperation};
use zeroclaw_runtime::{
    composition::{NativeRegistryRecipe, RuntimeCapabilities, ToolRequest, ToolSource},
    i18n::{get_required_cli_string as text, get_required_cli_string_with_args as translated},
};
use zeroize::Zeroizing;

const TOOL: &str = "codex_desk";
const LIMIT: usize = 128;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    device: String,
    url: String,
    cwd: String,
    token_env: String,
    agents: Vec<String>,
    #[serde(default)]
    workspace_write: bool,
    #[serde(default)]
    threads: Vec<String>,
}

fn alias(s: &str) -> bool {
    (1..=48).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn thread_id(s: &str) -> bool {
    Uuid::parse_str(s).is_ok_and(|id| id.to_string() == s)
}

impl Target {
    fn valid(&self) -> bool {
        let Ok(url) = reqwest::Url::parse(&self.url) else {
            return false;
        };
        let Some(host) = url.host_str() else {
            return false;
        };
        let local = host.parse::<std::net::Ipv4Addr>().is_ok_and(|ip| {
            let [a, b, ..] = ip.octets();
            ip.is_loopback() || (a == 100 && (64..128).contains(&b))
        }) || host == "[::1]";
        alias(&self.device)
            && (url.scheme() == "wss" || url.scheme() == "ws" && local)
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/"
            && url.port() != Some(0)
            && self.token_env.starts_with("ZC_CODEXD_")
            && self.token_env.ends_with("_TOKEN")
            && self
                .token_env
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            && self.cwd.starts_with('/')
            && self.cwd.len() > 1
            && !self.cwd.chars().any(char::is_control)
            && self.cwd[1..]
                .split('/')
                .all(|s| !matches!(s, "" | "." | ".."))
            && !self.agents.is_empty()
            && self.agents.iter().all(|a| alias(a))
            && self.threads.iter().all(|id| thread_id(id))
    }
}

struct Device {
    target: Target,
    token: Zeroizing<String>,
}

#[derive(Clone, Eq, PartialEq)]
struct Scope {
    key: String,
    agent: String,
    subject: String,
    created: DateTime<Utc>,
}

impl Scope {
    fn authorized(&self, state: &AppState) -> bool {
        let Some(meta) = state
            .session_backend
            .as_ref()
            .and_then(|b| b.get_session_metadata(&self.key))
        else {
            return false;
        };
        let config = state.config.read();
        state.pairing.require_pairing()
            && state.pairing.tokens().contains(&self.subject)
            && self.created == meta.created_at
            && meta.agent_alias.as_deref() == Some(self.agent.as_str())
            && (!config.gateway.scope_sessions_to_device
                || meta.origin_principal == Some(format!("device:{}", self.subject)))
            && config.agent(&self.agent).is_some_and(|a| a.enabled)
            && SecurityPolicy::for_agent(&config, &self.agent).is_ok_and(|p| {
                p.is_tool_allowed(TOOL)
                    && p.authorize_tool_operation(ToolOperation::Act, TOOL).is_ok()
            })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Running,
    NeedsInput,
    Completed,
    Failed,
}
impl Status {
    fn active(self) -> bool {
        matches!(self, Self::Running | Self::NeedsInput)
    }
}

#[derive(Clone, Serialize)]
struct Job {
    #[serde(skip)]
    scope: Scope,
    job_id: String,
    device: String,
    thread_id: String,
    status: Status,
}

#[derive(Clone, Serialize)]
struct Alert {
    #[serde(flatten)]
    job: Job,
    id: String,
    session_id: String,
    agent: String,
    content: String,
    created_at: String,
}

#[derive(Default)]
struct History {
    jobs: VecDeque<Job>,
    alerts: VecDeque<Alert>,
}

#[derive(Default)]
pub(crate) struct Desk {
    devices: Vec<Arc<Device>>,
    history: Mutex<History>,
}

impl Desk {
    pub(crate) fn configured() -> Self {
        let Ok(raw) = std::env::var("ZEROCLAW_DESK_TARGETS") else {
            return Self::default();
        };
        Self::parse(&raw, |name| std::env::var(name).ok()).unwrap_or_default()
    }

    fn parse(raw: &str, env: impl Fn(&str) -> Option<String>) -> Option<Self> {
        let targets: Vec<Target> = serde_json::from_str(raw).ok()?;
        let mut desk = Self::default();
        if targets.len() > 32 {
            return None;
        }
        for target in targets {
            if !target.valid()
                || desk
                    .devices
                    .iter()
                    .any(|d| d.target.device == target.device)
            {
                return None;
            }
            let token = Zeroizing::new(env(&target.token_env)?);
            if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
                return None;
            }
            desk.devices.push(Arc::new(Device { target, token }));
        }
        Some(desk)
    }

    fn devices<'a>(&'a self, agent: &'a str) -> impl Iterator<Item = &'a Arc<Device>> {
        self.devices
            .iter()
            .filter(move |d| d.target.agents.iter().any(|a| a == agent))
    }

    fn reserve(&self, scope: &Scope, target: &Target, thread: Option<&str>) -> Option<Job> {
        let mut history = self.history.lock();
        if history
            .jobs
            .iter()
            .any(|j| j.device == target.device && j.status.active())
        {
            return None;
        }
        if let Some(id) = thread
            && !target.threads.iter().any(|t| t == id)
            && !history.jobs.iter().any(|j| {
                j.scope == *scope
                    && j.device == target.device
                    && j.thread_id == id
                    && !id.is_empty()
            })
        {
            return None;
        }
        if history.jobs.len() >= LIMIT {
            let i = history.jobs.iter().rposition(|j| !j.status.active())?;
            history.jobs.remove(i);
        }
        let job = Job {
            scope: scope.clone(),
            job_id: Uuid::new_v4().to_string(),
            device: target.device.clone(),
            thread_id: thread.unwrap_or_default().to_owned(),
            status: Status::Running,
        };
        history.jobs.push_front(job.clone());
        Some(job)
    }
}

pub(crate) async fn alerts(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let Some(subject) = api::extract_bearer_token(&headers)
        .filter(|_| state.pairing.require_pairing())
        .and_then(|t| state.pairing.authenticate_and_hash(t))
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let current: Vec<_> = state
        .desk
        .history
        .lock()
        .alerts
        .iter()
        .filter(|a| a.job.scope.subject == subject)
        .cloned()
        .collect();
    let mut alerts = Vec::new();
    for alert in current {
        if alert.job.scope.authorized(&state) {
            alerts.push(alert);
        }
    }
    (
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(json!({"alerts":alerts,"enabled":!state.desk.devices.is_empty()})),
    )
        .into_response()
}

pub(crate) fn extend_tools(
    capabilities: &mut RuntimeCapabilities,
    state: &AppState,
    key: &str,
    agent: &str,
    subject: Option<&str>,
) {
    let Some(subject) = subject else { return };
    if state.session_backend.is_none() || state.desk.devices(agent).next().is_none() {
        return;
    }
    capabilities.tools = Arc::new(Source {
        state: state.clone(),
        native: capabilities.tools.clone(),
        agent: agent.to_owned(),
        key: key.to_owned(),
        subject: subject.to_owned(),
    });
}

struct Source {
    state: AppState,
    native: Arc<dyn ToolSource>,
    agent: String,
    key: String,
    subject: String,
}

impl ToolSource for Source {
    fn native_recipe<'s>(
        &'s self,
        request: &ToolRequest<'_>,
    ) -> anyhow::Result<Option<&'s NativeRegistryRecipe>> {
        self.native.native_recipe(request)
    }
    fn tools(&self, request: &ToolRequest<'_>) -> anyhow::Result<Vec<Box<dyn Tool>>> {
        let mut tools = self.native.tools(request)?;
        if request.agent_alias == self.agent && request.security.is_tool_allowed(TOOL) {
            tools.push(Box::new(DeskTool {
                state: self.state.clone(),
                agent: self.agent.clone(),
                key: self.key.clone(),
                subject: self.subject.clone(),
                security: request.security.clone(),
                description: text("desk-description"),
            }));
        }
        Ok(tools)
    }
}

struct DeskTool {
    state: AppState,
    security: Arc<SecurityPolicy>,
    description: String,
    agent: String,
    key: String,
    subject: String,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    List {},
    Start {
        device: String,
        prompt: String,
    },
    Resume {
        device: String,
        thread_id: String,
        prompt: String,
    },
}

tool_attribution!(DeskTool, ToolKind::Plugin, ToolProvenance::Extension);

#[async_trait]
impl Tool for DeskTool {
    fn requires_unrestricted_principal(&self) -> bool {
        true
    }
    fn name(&self) -> &str {
        TOOL
    }
    fn description(&self) -> &str {
        &self.description
    }
    fn parameters_schema(&self) -> Value {
        json!({"type":"object","additionalProperties":false,"required":["action"],"properties":{
            "action":{"type":"string","enum":["list","start","resume"]},
            "device":{"type":"string","enum":self.state.desk.devices(&self.agent).map(|d|&d.target.device).collect::<Vec<_>>()},
            "thread_id":{"type":"string"},"prompt":{"type":"string","maxLength":12000}
        }})
    }
    async fn execute(&self, args: Value) -> anyhow::Result<ToolResult> {
        let deny = || ToolResult::err(text("desk-unavailable"));
        if !zeroclaw_api::TOOL_LOOP_SESSION_KEY
            .try_with(|s| s.as_ref() == Some(&self.key))
            .unwrap_or(false)
        {
            return Ok(deny());
        }
        let Some(meta) = self
            .state
            .session_backend
            .as_ref()
            .and_then(|b| b.get_session_metadata(&self.key))
        else {
            return Ok(deny());
        };
        let scope = Scope {
            key: self.key.clone(),
            agent: self.agent.clone(),
            subject: self.subject.clone(),
            created: meta.created_at,
        };
        if !scope.authorized(&self.state) {
            return Ok(deny());
        }
        let Ok(action) = serde_json::from_value::<Action>(args) else {
            return Ok(deny());
        };
        let desk = &self.state.desk;
        let (device, thread, prompt) = match action {
            Action::List {} => {
                let devices = desk
                    .devices(&scope.agent)
                    .map(|d| {
                        json!({"device":d.target.device,
                    "threads":d.target.threads,"workspace_write":d.target.workspace_write})
                    })
                    .collect::<Vec<_>>();
                let history = desk.history.lock();
                let jobs = history
                    .jobs
                    .iter()
                    .filter(|j| j.scope == scope)
                    .take(20)
                    .collect::<Vec<_>>();
                return Ok(ToolResult::ok(json!({"devices":devices,"jobs":jobs})));
            }
            Action::Start { device, prompt } => (device, None, prompt),
            Action::Resume {
                device,
                thread_id,
                prompt,
            } => (device, Some(thread_id), prompt),
        };
        if prompt.trim().is_empty()
            || prompt.len() > 12000
            || prompt.contains('\0')
            || thread.as_deref().is_some_and(|s| !thread_id(s))
        {
            return Ok(deny());
        }
        let Some(target) = desk
            .devices(&scope.agent)
            .find(|d| d.target.device == device)
            .cloned()
        else {
            return Ok(deny());
        };
        if let Err(e) = self
            .security
            .enforce_tool_operation(ToolOperation::Act, TOOL)
        {
            return Ok(ToolResult::err(e));
        }
        let Some(job) = desk.reserve(&scope, &target.target, thread.as_deref()) else {
            return Ok(deny());
        };
        let result = ToolResult::ok(json!(job));
        let state = self.state.clone();
        ::zeroclaw_spawn::spawn!(async move {
            let mut work = Work { state, job };
            let outcome = tokio::time::timeout(
                Duration::from_secs(7200),
                wire::run(&mut work, &target, prompt),
            )
            .await;
            let status = if matches!(outcome, Ok(Ok(()))) {
                Status::Completed
            } else {
                Status::Failed
            };
            work.update(status).await;
        });
        Ok(result)
    }
}

struct Work {
    state: AppState,
    job: Job,
}

impl Work {
    fn record(&self) {
        let mut history = self.state.desk.history.lock();
        if let Some(job) = history
            .jobs
            .iter_mut()
            .find(|j| j.job_id == self.job.job_id)
        {
            *job = self.job.clone();
        }
    }

    async fn update(&mut self, status: Status) {
        if status == self.job.status {
            return;
        }
        self.job.status = status;
        self.record();
        let key = match status {
            Status::Running => return,
            Status::NeedsInput => "desk-needs-input",
            Status::Completed => "desk-completed",
            Status::Failed => "desk-failed",
        };
        let scope = &self.job.scope;
        let state = &self.state;
        if !scope.authorized(state) {
            return;
        }
        let content = translated(
            key,
            &[("device", &self.job.device), ("job", &self.job.job_id[..8])],
        );
        let alert = Alert {
            job: self.job.clone(),
            id: Uuid::new_v4().to_string(),
            session_id: api::gateway_display_session_id(&scope.key).to_owned(),
            agent: scope.agent.clone(),
            created_at: Utc::now().to_rfc3339(),
            content: content.clone(),
        };
        {
            let mut history = state.desk.history.lock();
            history.alerts.push_front(alert);
            history.alerts.truncate(LIMIT);
        }
        // The originating turn may still hold the session lease. Never race a
        // transcript rewrite or resurrect a session after DELETE.
        for _ in 0..5 {
            if let Ok(_guard) = state.session_queue.acquire(&scope.key).await {
                if !scope.authorized(state) {
                    return;
                }
                let message = zeroclaw_providers::ChatMessage::assistant(&content);
                if let Some(backend) = state.session_backend.as_ref()
                    && backend.append(&scope.key, &message).is_ok()
                {
                    api::announce_session_message(state, &scope.key, &content, "desk");
                    return;
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}
