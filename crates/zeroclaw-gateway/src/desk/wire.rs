//! Minimal app-server v2 client. No redirects, generic RPC surface, approval
//! answers, shell text, or daemon output ever cross the gateway boundary.
use super::{Device, Status, Work, thread_id};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{collections::VecDeque, time::Duration};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        http::{HeaderValue, header},
        protocol::WebSocketConfig,
    },
};
use zeroize::Zeroizing;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn send(ws: &mut Socket, msg: Value) -> Result<(), ()> {
    ws.send(Message::Text(msg.to_string().into()))
        .await
        .map_err(|_| ())
}

async fn read(ws: &mut Socket) -> Result<Value, ()> {
    loop {
        match ws.next().await.ok_or(())?.map_err(|_| ())? {
            Message::Text(raw) => return serde_json::from_str(&raw).map_err(|_| ()),
            Message::Ping(_) | Message::Pong(_) => continue,
            _ => return Err(()),
        }
    }
}

async fn rpc(ws: &mut Socket, id: u8, method: &str, params: Value) -> Result<Value, ()> {
    app_rpc(ws, id, method, params, None).await
}

async fn app_rpc(
    ws: &mut Socket,
    id: u8,
    method: &str,
    params: Value,
    mut early: Option<&mut VecDeque<Value>>,
) -> Result<Value, ()> {
    send(
        ws,
        json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
    )
    .await?;
    loop {
        let mut frame = read(ws).await?;
        if frame.get("method").is_some() {
            // Some implementations send a quick end or approval before
            // acknowledging turn/start. Keep only the routing fields.
            if let Some(queue) = early.as_mut()
                && (!frame["id"].is_null()
                    || matches!(
                        frame["method"].as_str(),
                        Some("turn/completed" | "serverRequest/resolved")
                    ))
            {
                if queue.len() >= 32 {
                    return Err(());
                }
                let p = &frame["params"];
                queue.push_back(json!({"method":frame["method"],"id":frame["id"],"params":{
                    "threadId":p["threadId"],"turnId":p["turnId"],"requestId":p["requestId"],
                    "turn":{"id":p["turn"]["id"],"status":p["turn"]["status"]}
                }}));
            }
            continue;
        }
        if frame["id"] == id {
            if frame.get("error").is_some() || frame.get("result").is_none() {
                return Err(());
            }
            return Ok(frame["result"].take());
        }
    }
}

fn idle_thread(thread: &Value, id: &str, cwd: &str) -> bool {
    thread["id"] == id
        && thread["cwd"] == cwd
        && matches!(
            thread["status"]["type"].as_str(),
            Some("idle" | "notLoaded")
        )
}

async fn launch(
    work: &mut Work,
    device: &Device,
    prompt: String,
    early: &mut VecDeque<Value>,
) -> Result<(Socket, String), ()> {
    if !work.job.scope.authorized(&work.state) {
        return Err(());
    }
    let target = &device.target;
    let mut request = target.url.as_str().into_client_request().map_err(|_| ())?;
    let secret = Zeroizing::new(format!("Bearer {}", device.token.as_str()));
    let mut auth = HeaderValue::from_str(&secret).map_err(|_| ())?;
    auth.set_sensitive(true);
    request.headers_mut().insert(header::AUTHORIZATION, auth);
    let config = WebSocketConfig::default()
        .max_message_size(Some(8 * 1024 * 1024))
        .max_frame_size(Some(8 * 1024 * 1024));
    let (mut ws, _) = connect_async_with_config(request, Some(config), true)
        .await
        .map_err(|_| ())?;
    rpc(
        &mut ws,
        1,
        "initialize",
        json!({
            "clientInfo":{"name":"zeroclaw-desk","version":env!("CARGO_PKG_VERSION")},
            "capabilities":{"experimentalApi":true}
        }),
    )
    .await?;
    send(&mut ws, json!({"jsonrpc":"2.0","method":"initialized"})).await?;

    let resume = !work.job.thread_id.is_empty();
    let sandbox = if target.workspace_write {
        "workspace-write"
    } else {
        "read-only"
    };
    let response = if resume {
        let id = &work.job.thread_id;
        let read = rpc(
            &mut ws,
            2,
            "thread/read",
            json!({"threadId":id,"includeTurns":false}),
        )
        .await?;
        if !idle_thread(&read["thread"], id, &target.cwd) {
            return Err(());
        }
        rpc(
            &mut ws,
            3,
            "thread/resume",
            json!({"threadId":id,"excludeTurns":true}),
        )
        .await?
    } else {
        rpc(
            &mut ws,
            3,
            "thread/start",
            json!({"cwd":target.cwd,"approvalPolicy":"on-request","approvalsReviewer":"user","sandbox":sandbox}),
        )
        .await?
    };
    let thread = &response["thread"];
    let id = thread["id"].as_str().ok_or(())?;
    if response["approvalsReviewer"] != "user"
        || response["cwd"] != target.cwd
        || !thread_id(id)
        || !idle_thread(thread, id, &target.cwd)
        || (resume && work.job.thread_id != id)
    {
        return Err(());
    }
    // Never relax an existing read-only or human-review policy on resume.
    let approval = match response["approvalPolicy"].as_str() {
        Some("untrusted") => "untrusted",
        Some("on-request") => "on-request",
        _ => return Err(()),
    };
    let policy = match response["sandbox"]["type"].as_str() {
        Some("readOnly") => json!({"type":"readOnly","networkAccess":false}),
        Some("workspaceWrite") if target.workspace_write => json!({
           "type":"workspaceWrite","writableRoots":[],"networkAccess":false,
           "excludeTmpdirEnvVar":true,"excludeSlashTmp":true
        }),
        _ => return Err(()),
    };
    work.job.thread_id = id.to_owned();
    work.record();
    if !work.job.scope.authorized(&work.state) {
        return Err(());
    }
    let started = app_rpc(
        &mut ws,
        4,
        "turn/start",
        json!({
            "threadId":id,"cwd":target.cwd,"approvalPolicy":approval,"approvalsReviewer":"user","sandboxPolicy":policy,
            "input":[{"type":"text","text":prompt}]
        }),Some(early),
    )
    .await?;
    let turn = started["turn"]["id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(())?;
    Ok((ws, turn.to_owned()))
}

pub(super) async fn run(work: &mut Work, device: &Device, prompt: String) -> Result<(), ()> {
    let mut early = VecDeque::new();
    let (mut ws, turn) = tokio::time::timeout(
        Duration::from_secs(45),
        launch(work, device, prompt, &mut early),
    )
    .await
    .map_err(|_| ())??;
    let mut pending = Vec::new();
    loop {
        let frame = match early.pop_front() {
            Some(v) => v,
            None => read(&mut ws).await?,
        };
        let params = &frame["params"];
        if params["threadId"] != work.job.thread_id {
            continue;
        }
        match frame["method"].as_str() {
            Some("turn/completed") if params["turn"]["id"] == turn => {
                return if params["turn"]["status"] == "completed" {
                    Ok(())
                } else {
                    Err(())
                };
            }
            Some("serverRequest/resolved") => {
                pending.retain(|id| *id != params["requestId"]);
                if pending.is_empty() {
                    work.update(Status::Running).await;
                }
            }
            Some(_)
                if !frame["id"].is_null()
                    && (params["turnId"].is_null() || params["turnId"] == turn) =>
            {
                // Other authenticated clients can answer on a resumed thread.
                // Never fabricate a response, including for unknown requests.
                if pending.len() < 64 && !pending.contains(&frame["id"]) {
                    pending.push(frame["id"].clone());
                }
                work.update(Status::NeedsInput).await;
            }
            _ => {}
        }
    }
}
