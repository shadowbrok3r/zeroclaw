use super::*;
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::server::{Request, Response as Reply},
    },
};
use zeroclaw_config::{
    pairing::{PairingCodePolicy, PairingGuard},
    schema::{AliasedAgentConfig, Config, RiskProfileConfig},
};

const SESSION: &str = "gw_fixture";
const THREAD: &str = "00000000-0000-4000-8000-000000000001";
const SUBJECT: &str = "fixture-owner";

fn targets(url: &str) -> Value {
    json!([{"device":"lab","agents":["companion","default"],"url":url,"cwd":"/test/repo","token_env":"ZC_CODEXD_TOKEN"}])
}

fn fixture(url: &str) -> (tempfile::TempDir, DeskTool) {
    let tmp = tempfile::tempdir().unwrap();
    let mut c = Config::default();
    c.gateway.scope_sessions_to_device = true;
    c.risk_profiles
        .insert("test".into(), RiskProfileConfig::default());
    c.agents.insert(
        "companion".into(),
        AliasedAgentConfig {
            risk_profile: "test".into(),
            enabled: true,
            ..Default::default()
        },
    );
    let security = Arc::new(SecurityPolicy::for_agent(&c, "companion").unwrap());
    let mut state = api::test_state(c);
    let backend = zeroclaw_infra::make_session_backend(tmp.path(), "sqlite").unwrap();
    let subject = PairingGuard::token_hash(SUBJECT);
    backend
        .append(SESSION, &zeroclaw_providers::ChatMessage::user("fixture"))
        .unwrap();
    backend
        .set_session_agent_alias(SESSION, "companion")
        .unwrap();
    backend
        .set_session_origin_principal(SESSION, &format!("device:{subject}"))
        .unwrap();
    state.session_backend = Some(backend);
    state.pairing = Arc::new(PairingGuard::new(
        true,
        &[SUBJECT.into(), "other".into()],
        PairingCodePolicy::default(),
    ));
    state.desk =
        Arc::new(Desk::parse(&targets(url).to_string(), |_| Some("synthetic".into())).unwrap());
    (
        tmp,
        DeskTool {
            security,
            state,
            agent: "companion".into(),
            subject,
            key: SESSION.into(),
            description: text("desk-description"),
        },
    )
}

async fn invoke(tool: &DeskTool, args: Value) -> ToolResult {
    zeroclaw_api::TOOL_LOOP_SESSION_KEY
        .scope(Some(SESSION.to_owned()), tool.execute(args))
        .await
        .unwrap()
}

async fn poll(state: &AppState, token: &str) -> Response {
    let mut h = HeaderMap::new();
    h.insert(
        header::AUTHORIZATION,
        format!("Bearer {token}").parse().unwrap(),
    );
    alerts(State(state.clone()), h).await
}

async fn rows(state: &AppState, token: &str) -> Value {
    let r = poll(state, token).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()[header::CACHE_CONTROL], "private, no-store");
    let data = axum::body::to_bytes(r.into_body(), 64 * 1024)
        .await
        .unwrap();
    serde_json::from_slice::<Value>(&data).unwrap()["alerts"].take()
}

#[test]
fn only_explicit_operator_targets_and_credentials() {
    let parse = |value: Value| Desk::parse(&value.to_string(), |_| Some("synthetic".into()));
    for url in [
        "ws://192.0.2.2:443",
        "ws://example.com",
        "wss://user@example.com",
        "wss://host?token=x",
        "wss://host/path",
        "http://127.0.0.1",
    ] {
        assert!(parse(targets(url)).is_none());
    }
    for url in [
        "ws://127.0.0.1:42",
        "wss://example.com",
        "ws://100.64.0.1:42",
    ] {
        let d = parse(targets(url)).unwrap();
        assert_eq!(d.devices("default").count(), 1);
        assert_eq!(d.devices("other").count(), 0);
    }
    let valid = targets("ws://127.0.0.1:42");
    assert!(Desk::parse(&valid.to_string(), |_| None).is_none());
    assert!(parse(json!([valid[0], valid[0]])).is_none());
    for (k, v) in [
        ("cwd", "/"),
        ("cwd", "/test/../etc"),
        ("token_env", "PATH"),
        ("token", "embedded"),
    ] {
        let mut value = valid.clone();
        value[0][k] = json!(v);
        assert!(parse(value).is_none());
    }
}

#[tokio::test]
async fn call_binding_and_authority_are_mandatory() {
    let (_tmp, tool) = fixture("ws://127.0.0.1:42");
    let list = json!({"action":"list"});
    assert!(!tool.execute(list.clone()).await.unwrap().success);
    assert!(tool.requires_unrestricted_principal());
    let view = invoke(&tool, list.clone()).await;
    assert!(view.success, "{:?}", view.error);
    let view = view.output.data().unwrap().to_string();
    assert!(view.contains("lab") && !view.contains("synthetic") && !view.contains("/test/repo"));
    for input in [
        json!({"action":"start","device":"lab","prompt":"hello","cwd":"/"}),
        json!({"action":"start","device":"lab","prompt":"hello","sandbox":"danger-full-access"}),
        json!({"action":"start","device":"wss://host","prompt":"hello"}),
        json!({"action":"resume","device":"lab","thread_id":THREAD,"prompt":"hello"}),
        json!({"action":"start","device":"lab","prompt":"  "}),
        json!({"action":"start","device":"lab","prompt":"hello","approved":true}),
    ] {
        assert!(!invoke(&tool, input).await.success);
    }
    assert!(tool.state.desk.history.lock().jobs.is_empty());
    assert_eq!(
        poll(&tool.state, "unpaired").await.status(),
        StatusCode::UNAUTHORIZED
    );
    tool.state
        .publish_test_config(|c| c.agents.get_mut("companion").unwrap().enabled = false);
    assert!(!invoke(&tool, list).await.success);
}

async fn recv(ws: &mut WebSocketStream<TcpStream>, method: &str) -> Value {
    let frame = ws.next().await.unwrap().unwrap();
    let v: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(v["method"], method);
    v
}

async fn send(ws: &mut WebSocketStream<TcpStream>, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}

async fn daemon(listener: &TcpListener, resume: bool) -> WebSocketStream<TcpStream> {
    let (socket, _) = listener.accept().await.unwrap();
    let mut ws =
        tokio_tungstenite::accept_hdr_async(socket, |request: &Request, response: Reply| {
            assert_eq!(request.headers()["authorization"], "Bearer synthetic");
            assert!(request.headers().get("origin").is_none());
            Ok(response)
        })
        .await
        .unwrap();
    recv(&mut ws, "initialize").await;
    send(&mut ws, json!({"id":1,"result":{}})).await;
    recv(&mut ws, "initialized").await;
    let thread = json!({"id":THREAD,"cwd":"/test/repo","status":{"type":"idle"}});
    if resume {
        assert_eq!(
            recv(&mut ws, "thread/read").await["params"]["threadId"],
            THREAD
        );
        send(&mut ws, json!({"id":2,"result":{"thread":thread}})).await;
        assert_eq!(
            recv(&mut ws, "thread/resume").await["params"]["threadId"],
            THREAD
        );
    } else {
        let params = recv(&mut ws, "thread/start").await["params"].take();
        assert_eq!(
            params,
            json!({"cwd":"/test/repo","approvalPolicy":"on-request","approvalsReviewer":"user","sandbox":"read-only"})
        );
    }
    send(&mut ws,json!({"id":3,"result":{"thread":thread,"cwd":"/test/repo","approvalsReviewer":"user","approvalPolicy":"on-request","sandbox":{"type":"readOnly"}}})).await;
    let turn = recv(&mut ws, "turn/start").await;
    assert_eq!(
        turn["params"]["sandboxPolicy"],
        json!({"type":"readOnly","networkAccess":false})
    );
    assert_eq!(turn["params"]["approvalPolicy"], "on-request");
    assert_eq!(turn["params"]["approvalsReviewer"], "user");
    assert_eq!(
        turn["params"]["input"],
        json!([{"type":"text","text":"fixture prompt"}])
    );
    send(&mut ws, json!({"id":4,"result":{"turn":{"id":"t"}}})).await;
    ws
}

#[tokio::test]
async fn ws_handoff_keeps_approvals_human_and_routes_outcomes_only_to_origin() {
    tokio::time::timeout(Duration::from_secs(10),async{
        let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_tmp,tool)=fixture(&format!("ws://{}",listener.local_addr().unwrap()));
        let state=&tool.state;
        let mut events=state.event_tx.subscribe();
        let start=json!({"action":"start","device":"lab","prompt":"fixture prompt"});
        let result=invoke(&tool,start.clone()).await;
        assert!(result.success);
        assert!(!invoke(&tool,start).await.success);
        let mut ws=daemon(&listener,false).await;
        send(&mut ws,json!({"method":"turn/completed","params":{"threadId":THREAD,"turn":{"id":"other","status":"completed"}}})).await;
        send(&mut ws,json!({"id":11,"method":"item/commandExecution/requestApproval","params":{"threadId":THREAD,"turnId":"t","command":"sensitive"}})).await;
        let event=events.recv().await.unwrap();
        assert_eq!(event["session_id"],"fixture");
        assert_eq!(event["type"],"message"); assert_eq!(event["source"],"desk");
        let needs=rows(state,SUBJECT).await;
        assert_eq!(needs[0]["status"],"needs_input");
        assert_eq!(needs[0]["session_id"],"fixture");
        assert_eq!(needs[0]["job_id"],result.output.data().unwrap()["job_id"]);
        assert_eq!(needs[0]["agent"],"companion");
        assert_eq!(needs[0]["thread_id"],THREAD);
        assert_eq!(rows(state,"other").await,json!([]));
        for forbidden in ["sensitive","synthetic","fixture prompt",&tool.subject]{
            assert!(!needs.to_string().contains(forbidden));
        }
        assert!(tokio::time::timeout(Duration::from_millis(60),ws.next()).await.is_err());
        send(&mut ws,json!({"method":"serverRequest/resolved","params":{"threadId":THREAD,"requestId":11}})).await;
        send(&mut ws,json!({"method":"turn/completed","params":{"threadId":THREAD,"turn":{"id":"t","status":"completed"}}})).await;
        let backend=state.session_backend.as_ref().unwrap();
        while backend.load(SESSION).len()<3 {tokio::task::yield_now().await;}
        let finished=rows(state,SUBJECT).await;
        assert_eq!(finished[0]["status"],"completed");
        assert_ne!(finished[0]["id"],finished[1]["id"]);
        assert_eq!(finished[1]["id"],needs[0]["id"]);
        assert_eq!(backend.load(SESSION)[2].content,finished[0]["content"]);
        assert!(invoke(&tool,json!({"action":"resume","device":"lab","thread_id":THREAD,"prompt":"fixture prompt"})).await.success);
        let mut resumed=daemon(&listener,true).await;
        send(&mut resumed,json!({"method":"turn/completed","params":{"threadId":THREAD,"turn":{"id":"t","status":"failed","error":"sensitive"}}})).await;
        while backend.load(SESSION).len()<4 {tokio::task::yield_now().await;}
        let failed=rows(state,SUBJECT).await;
        assert_eq!(failed[0]["status"],"failed");
        assert!(!failed.to_string().contains("sensitive"));
        backend.delete_session(SESSION).unwrap();
        assert_eq!(rows(state,SUBJECT).await,json!([]));
    }).await.unwrap();
}

#[test]
fn native_ws_registry_requires_paired_device_and_profile_permission() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    use wiremock::{Mock,MockServer,ResponseTemplate,matchers::method};
                    let server=MockServer::start().await;
                    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_json(json!({
                        "id":"msg-test","type":"message","role":"assistant","model":"fixture",
                        "content":[{"type":"text","text":"fixture result"}],"stop_reason":"end_turn",
                        "usage":{"input_tokens":1,"output_tokens":1}
                    }))).mount(&server).await;
                    let (tmp, tool) = fixture("ws://127.0.0.1:42");
                    let state = &tool.state;
                    state.publish_test_config(|c| {
                        c.data_dir = tmp.path().join("data");
                        c.config_path = tmp.path().join("config.toml");
                        c.memory.backend = "none".into();
                        c.providers.models.anthropic.insert(
                            "test".into(),
                            zeroclaw_config::schema::AnthropicModelProviderConfig {
                                base: zeroclaw_config::schema::ModelProviderConfig {
                                    api_key: Some("fixture".into()),
                                    uri: Some(server.uri()),
                                    model: Some("fixture".into()),
                                    ..Default::default()
                                },
                                ..Default::default()
                            },
                        );
                        c.runtime_profiles.insert("test".into(), Default::default());
                        let a = c.agents.get_mut("companion").unwrap();
                        a.model_provider = "anthropic.test".into();
                        a.runtime_profile = "test".into();
                        a.workspace.path = Some(tmp.path().join("workspace"));
                    });
                    for (paired, permit) in [(true, true), (true, false), (false, true)] {
                        state.publish_test_config(|c| {
                            let policy = c.risk_profiles.get_mut("test").unwrap();
                            policy.allowed_tools = vec!["file_read".into()];
                            if permit {
                                policy.allowed_tools.push(TOOL.into());
                            }
                        });
                        let config = state.config.read().clone();
                        let mut caps = RuntimeCapabilities::config_backed(&config);
                        extend_tools(
                            &mut caps,
                            state,
                            SESSION,
                            "companion",
                            paired.then_some(tool.subject.as_str()),
                        );
                        let execution = zeroclaw_runtime::AgentExecutionCapability::from_parts(
                            state.config.clone(),
                            state.agent_lifecycle.clone(),
                        );
                        let mut agent =
                            zeroclaw_runtime::agent::Agent::from_ws_session_with_capabilities(
                                &config,
                                "companion",
                                tmp.path(),
                                &caps,
                                None,
                                None,
                                state.canvas_store.clone(),
                                state.config.clone(),
                                execution,
                            )
                            .await
                            .unwrap();
                        agent.turn("local fixture").await.unwrap();
                        let reqs=server.received_requests().await.unwrap();
                        let posted:Value=serde_json::from_slice(&reqs.last().unwrap().body).unwrap();
                        let names:Vec<_>=posted["tools"].as_array().unwrap().iter().filter_map(|v|v["name"].as_str()).collect();
                        assert!(names.contains(&"file_read"),"{names:?}");
                        assert_eq!(names.contains(&TOOL), paired && permit);
                    }
                })
        })
        .unwrap()
        .join()
        .unwrap();
}
