use super::*;

use std::sync::{Arc, Mutex};

use json_patch::Patch;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::{WebSocketStream, accept_hdr_async};

const WAIT: Duration = Duration::from_secs(5);

fn routing_settings(input: &str, output: &str, action: &str) -> Value {
    json!({"RoutingInput": input, "RoutingOutput": output, "RoutingAction": action})
}

fn profile_settings(profile: &str) -> Value {
    json!({"SelectedProfile": profile})
}

fn snapshot() -> DeviceSnapshot {
    let mut router: EnumMap<InputDevice, EnumMap<OutputDevice, bool>> = EnumMap::default();
    router[InputDevice::Music][OutputDevice::ChatMic] = true;
    DeviceSnapshot {
        serial: Some(String::from("S1")),
        router: Some(router),
        profile_name: Some(String::from("Default")),
        profiles: vec![String::from("Default"), String::from("Sleep")],
    }
}

fn event(event: &str, action: &str, context: &str, settings: Value, state: u8) -> Value {
    json!({
        "action": action,
        "context": context,
        "device": "DEVICE",
        "event": event,
        "payload": {
            "coordinates": {"column": 0, "row": 0},
            "isInMultiAction": false,
            "settings": settings,
            "state": state
        }
    })
}

fn set_state(action: &str, context: &str, state: u8) -> Value {
    json!({"action": action, "context": context, "event": "setState", "payload": {"state": state}})
}

// GoXLRCommand has no PartialEq, compare the Debug output
#[track_caller]
fn assert_steps(actual: Vec<Step>, expected: Vec<Step>) {
    assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
}

fn sends(steps: &[Step]) -> Vec<Value> {
    steps
        .iter()
        .filter_map(|s| match s {
            Step::Send(v) => Some(v.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn settings_values_map_to_goxlr_types() {
    assert_eq!(parse_routing_input("Mic"), Some(InputDevice::Microphone));
    assert_eq!(parse_routing_input("Line In"), Some(InputDevice::LineIn));
    assert_eq!(parse_routing_input("Samples"), Some(InputDevice::Samples));
    assert_eq!(parse_routing_input("0"), None);
    assert_eq!(
        parse_routing_output("Broadcast Mix"),
        Some(OutputDevice::BroadcastMix)
    );
    assert_eq!(
        parse_routing_output("Chat Mic"),
        Some(OutputDevice::ChatMic)
    );
    assert_eq!(
        parse_routing_output("Line Out"),
        Some(OutputDevice::LineOut)
    );
    assert_eq!(parse_routing_output("Sampler"), Some(OutputDevice::Sampler));
    assert_eq!(parse_routing_action("Toggle"), Some(RoutingAction::Toggle));
    assert_eq!(parse_routing_action("Turn On"), Some(RoutingAction::TurnOn));
    assert_eq!(
        parse_routing_action("Turn Off"),
        Some(RoutingAction::TurnOff)
    );
    assert_eq!(parse_routing_action("0"), None);
}

#[test]
fn url_uses_the_plugin_query() {
    assert_eq!(
        stream_deck_url("127.0.0.1", 6805),
        "ws://127.0.0.1:6805/?GOXLRApp"
    );
    assert_eq!(stream_deck_url("::1", 6805), "ws://[::1]:6805/?GOXLRApp");
}

#[test]
fn connection_event_requests_settings_for_known_actions() {
    let mut protocol = StreamDeckProtocol::new();
    let reply = json!({"event": "goxlrConnectionEvent", "payload": [
        {"action": ACTION_ROUTING, "context": "r1", "device": "D"},
        {"action": ACTION_PROFILE, "context": "p1", "device": "D"},
        {"action": "com.other.plugin", "context": "x1", "device": "D"},
    ]});
    let steps = protocol.handle_message(&reply, &snapshot());
    assert_eq!(
        sends(&steps),
        vec![
            json!({"action": ACTION_ROUTING, "context": "r1", "event": "getSettings"}),
            json!({"action": ACTION_PROFILE, "context": "p1", "event": "getSettings"}),
        ]
    );

    let empty = json!({"event": "goxlrConnectionEvent", "payload": null});
    assert!(protocol.handle_message(&empty, &snapshot()).is_empty());
}

#[test]
fn received_settings_push_the_device_state() {
    let mut protocol = StreamDeckProtocol::new();
    let snap = snapshot();

    // Music -> Chat Mic is enabled, so 1 must become 0
    let message = event(
        "didReceiveSettings",
        ACTION_ROUTING,
        "r1",
        routing_settings("Music", "Chat Mic", "Toggle"),
        1,
    );
    assert_steps(
        protocol.handle_message(&message, &snap),
        vec![Step::SyncStates],
    );
    assert_eq!(
        protocol.sync_states(&snap),
        vec![set_state(ACTION_ROUTING, "r1", 0)]
    );

    assert!(protocol.sync_states(&snap).is_empty());

    let message = event(
        "didReceiveSettings",
        ACTION_ROUTING,
        "r2",
        routing_settings("Line In", "Chat Mic", "Toggle"),
        1,
    );
    protocol.handle_message(&message, &snap);
    assert!(protocol.sync_states(&snap).is_empty());
}

#[test]
fn unconfigured_buttons_are_left_alone() {
    let mut protocol = StreamDeckProtocol::new();
    let snap = snapshot();
    let message = event(
        "keyUp",
        ACTION_ROUTING,
        "r1",
        routing_settings("0", "Chat Mic", "Toggle"),
        0,
    );
    let steps = protocol.handle_message(&message, &snap);
    assert_steps(steps, vec![Step::SyncStates]);
    assert!(protocol.sync_states(&snap).is_empty());
}

#[test]
fn routing_actions_run_on_key_up() {
    let mut protocol = StreamDeckProtocol::new();
    let snap = snapshot();

    let settings = routing_settings("Music", "Chat Mic", "Toggle");
    let down = event("keyDown", ACTION_ROUTING, "r1", settings.clone(), 0);
    assert!(protocol.handle_message(&down, &snap).is_empty());

    let up = event("keyUp", ACTION_ROUTING, "r1", settings, 0);
    assert_steps(
        protocol.handle_message(&up, &snap),
        vec![
            Step::Command(GoXLRCommand::SetRouter(
                InputDevice::Music,
                OutputDevice::ChatMic,
                false,
            )),
            Step::SyncStates,
        ],
    );

    let on = event(
        "keyUp",
        ACTION_ROUTING,
        "r2",
        routing_settings("Mic", "Headphones", "Turn On"),
        1,
    );
    assert_steps(
        protocol.handle_message(&on, &snap),
        vec![
            Step::Command(GoXLRCommand::SetRouter(
                InputDevice::Microphone,
                OutputDevice::Headphones,
                true,
            )),
            Step::SyncStates,
        ],
    );

    let off = event(
        "keyUp",
        ACTION_ROUTING,
        "r3",
        routing_settings("Game", "Broadcast Mix", "Turn Off"),
        1,
    );
    assert_steps(
        protocol.handle_message(&off, &snap),
        vec![
            Step::Command(GoXLRCommand::SetRouter(
                InputDevice::Game,
                OutputDevice::BroadcastMix,
                false,
            )),
            Step::SyncStates,
        ],
    );
}

#[test]
fn key_up_always_repushes_the_state() {
    // The Stream Deck flips the key itself on release, so the state is resent
    let mut protocol = StreamDeckProtocol::new();
    let snap = snapshot();
    let settings = routing_settings("Music", "Chat Mic", "Turn On");
    protocol.handle_message(
        &event(
            "didReceiveSettings",
            ACTION_ROUTING,
            "r1",
            settings.clone(),
            0,
        ),
        &snap,
    );
    assert!(protocol.sync_states(&snap).is_empty());

    protocol.handle_message(&event("keyUp", ACTION_ROUTING, "r1", settings, 0), &snap);
    assert_eq!(
        protocol.sync_states(&snap),
        vec![set_state(ACTION_ROUTING, "r1", 0)]
    );
}

#[test]
fn profile_buttons() {
    let mut protocol = StreamDeckProtocol::new();
    let snap = snapshot();

    let appear = event(
        "willAppear",
        ACTION_PROFILE,
        "p1",
        profile_settings("Sleep"),
        0,
    );
    let steps = protocol.handle_message(&appear, &snap);
    assert_eq!(
        sends(&steps),
        vec![json!({
            "action": ACTION_PROFILE,
            "context": "p1",
            "event": "sendToPropertyInspector",
            "payload": {"Profiles": ["Default", "Sleep"]}
        })]
    );
    assert_eq!(
        protocol.sync_states(&snap),
        vec![set_state(ACTION_PROFILE, "p1", 1)]
    );

    let up = event("keyUp", ACTION_PROFILE, "p1", profile_settings("Sleep"), 1);
    assert_steps(
        protocol.handle_message(&up, &snap),
        vec![
            Step::Command(GoXLRCommand::LoadProfile(String::from("Sleep"), true)),
            Step::SyncStates,
        ],
    );

    let up = event(
        "keyUp",
        ACTION_PROFILE,
        "p2",
        profile_settings("Default"),
        0,
    );
    assert_steps(protocol.handle_message(&up, &snap), vec![Step::SyncStates]);

    let pi = json!({"action": ACTION_PROFILE, "context": "p1", "device": "D", "event": "propertyInspectorDidAppear"});
    assert_eq!(sends(&protocol.handle_message(&pi, &snap)).len(), 1);
}

#[test]
fn will_disappear_forgets_the_button() {
    let mut protocol = StreamDeckProtocol::new();
    let snap = snapshot();
    protocol.handle_message(
        &event(
            "willAppear",
            ACTION_ROUTING,
            "r1",
            routing_settings("Music", "Chat Mic", "Toggle"),
            1,
        ),
        &snap,
    );
    protocol.handle_message(
        &json!({"action": ACTION_ROUTING, "context": "r1", "event": "willDisappear", "payload": {}}),
        &snap,
    );
    assert!(protocol.sync_states(&snap).is_empty());
}

#[derive(Clone)]
struct FakeDevice {
    snapshot: Arc<Mutex<DeviceSnapshot>>,
    commands: mpsc::UnboundedSender<GoXLRCommand>,
}

impl DeviceAccess for FakeDevice {
    async fn snapshot(&mut self) -> Result<DeviceSnapshot> {
        Ok(self.snapshot.lock().unwrap().clone())
    }

    async fn command(&mut self, _serial: &str, command: GoXLRCommand) -> Result<()> {
        {
            let mut snapshot = self.snapshot.lock().unwrap();
            match &command {
                GoXLRCommand::SetRouter(i, o, e) => {
                    snapshot.router.as_mut().unwrap()[*i][*o] = *e;
                }
                GoXLRCommand::LoadProfile(name, _) => {
                    snapshot.profile_name = Some(name.clone());
                }
                _ => {}
            }
        }
        let _ = self.commands.send(command);
        Ok(())
    }
}

struct FakeButton {
    action: &'static str,
    context: &'static str,
    settings: Value,
    state: u8,
}

#[derive(Debug, Clone, PartialEq)]
enum PluginEvent {
    Connected,
    Received(Value),
    Closed,
}

// Signature imposed by tungstenite
#[allow(clippy::result_large_err)]
async fn plugin_accept(listener: &TcpListener) -> Option<WebSocketStream<TcpStream>> {
    let (stream, _) = listener.accept().await.ok()?;
    let callback = |request: &Request, response: Response| {
        if request.uri().query() == Some(STREAM_DECK_QUERY) {
            Ok(response)
        } else {
            let mut error = ErrorResponse::new(Some(String::from("Rejected")));
            *error.status_mut() = StatusCode::FORBIDDEN;
            Err(error)
        }
    };
    accept_hdr_async(stream, callback).await.ok()
}

async fn plugin_session(
    mut socket: WebSocketStream<TcpStream>,
    buttons: &mut [FakeButton],
    events: &mpsc::UnboundedSender<PluginEvent>,
    inject: &mut mpsc::UnboundedReceiver<Value>,
) {
    let _ = events.send(PluginEvent::Connected);
    loop {
        tokio::select! {
            Some(message) = inject.recv() => {
                if socket.send(Message::text(message.to_string())).await.is_err() {
                    break;
                }
            }
            message = socket.next() => {
                let Some(Ok(Message::Text(text))) = message else {
                    break;
                };
                let value: Value = serde_json::from_str(text.as_str()).unwrap();
                let _ = events.send(PluginEvent::Received(value.clone()));

                let reply = match value["event"].as_str().unwrap() {
                    "goxlrConnectionEvent" => {
                        let list: Vec<Value> = buttons
                            .iter()
                            .map(|b| json!({"action": b.action, "context": b.context, "device": "DEV"}))
                            .collect();
                        let payload = if list.is_empty() { Value::Null } else { Value::Array(list) };
                        Some(json!({"event": "goxlrConnectionEvent", "payload": payload}))
                    }
                    "getSettings" => {
                        let context = value["context"].as_str().unwrap();
                        buttons.iter().find(|b| b.context == context).map(|b| {
                            event("didReceiveSettings", b.action, b.context, b.settings.clone(), b.state)
                        })
                    }
                    "setState" => {
                        let context = value["context"].as_str().unwrap();
                        if let Some(button) = buttons.iter_mut().find(|b| b.context == context) {
                            button.state = value["payload"]["state"].as_u64().unwrap() as u8;
                        }
                        None
                    }
                    _ => None,
                };
                if let Some(reply) = reply
                    && socket.send(Message::text(reply.to_string())).await.is_err()
                {
                    break;
                }
            }
        }
    }
    let _ = events.send(PluginEvent::Closed);
}

async fn next_event(events: &mut mpsc::UnboundedReceiver<PluginEvent>) -> PluginEvent {
    timeout(WAIT, events.recv())
        .await
        .expect("Timed out waiting for the client")
        .expect("Plugin stopped")
}

async fn wait_for_state(events: &mut mpsc::UnboundedReceiver<PluginEvent>, context: &str) -> u64 {
    loop {
        if let PluginEvent::Received(value) = next_event(events).await
            && value["event"] == "setState"
            && value["context"] == context
        {
            return value["payload"]["state"].as_u64().unwrap();
        }
    }
}

fn test_config(port: u16) -> StreamDeckConfig {
    StreamDeckConfig {
        enabled: true,
        host: String::from("127.0.0.1"),
        port,
    }
}

#[tokio::test]
async fn plugin_rejects_a_wrong_query() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { plugin_accept(&listener).await });

    let result = connect_async(format!("ws://127.0.0.1:{port}/?Other")).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn full_session_against_a_fake_plugin() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let (event_tx, mut events) = mpsc::unbounded_channel();
    let (inject_tx, mut inject_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut buttons = vec![
            FakeButton {
                action: ACTION_ROUTING,
                context: "music-chat",
                settings: routing_settings("Music", "Chat Mic", "Toggle"),
                state: 1,
            },
            FakeButton {
                action: ACTION_PROFILE,
                context: "sleep",
                settings: profile_settings("Sleep"),
                state: 0,
            },
        ];
        while let Some(socket) = plugin_accept(&listener).await {
            plugin_session(socket, &mut buttons, &event_tx, &mut inject_rx).await;
        }
    });

    let (command_tx, mut commands) = mpsc::unbounded_channel();
    let shared = Arc::new(Mutex::new(snapshot()));
    let device = FakeDevice {
        snapshot: shared.clone(),
        commands: command_tx,
    };

    let (broadcast_tx, _) = broadcast::channel(16);
    let shutdown = Shutdown::new();
    let client = tokio::spawn(run_stream_deck_client(
        device,
        broadcast_tx.clone(),
        move || async move { test_config(port) },
        Duration::from_millis(100),
        StreamDeckHandle::new(),
        shutdown.clone(),
    ));

    assert_eq!(next_event(&mut events).await, PluginEvent::Connected);
    assert_eq!(
        next_event(&mut events).await,
        PluginEvent::Received(StreamDeckProtocol::hello())
    );

    assert_eq!(wait_for_state(&mut events, "music-chat").await, 0);
    assert_eq!(wait_for_state(&mut events, "sleep").await, 1);

    let settings = routing_settings("Music", "Chat Mic", "Toggle");
    inject_tx
        .send(event(
            "keyDown",
            ACTION_ROUTING,
            "music-chat",
            settings.clone(),
            0,
        ))
        .unwrap();
    inject_tx
        .send(event("keyUp", ACTION_ROUTING, "music-chat", settings, 0))
        .unwrap();
    let command = timeout(WAIT, commands.recv()).await.unwrap().unwrap();
    assert_eq!(
        format!("{command:?}"),
        format!(
            "{:?}",
            GoXLRCommand::SetRouter(InputDevice::Music, OutputDevice::ChatMic, false)
        )
    );
    assert_eq!(wait_for_state(&mut events, "music-chat").await, 1);

    shared.lock().unwrap().router.as_mut().unwrap()[InputDevice::Music][OutputDevice::ChatMic] =
        true;
    broadcast_tx
        .send(PatchEvent {
            data: Patch(vec![]),
        })
        .unwrap();
    assert_eq!(wait_for_state(&mut events, "music-chat").await, 0);

    inject_tx
        .send(event(
            "keyUp",
            ACTION_PROFILE,
            "sleep",
            profile_settings("Sleep"),
            1,
        ))
        .unwrap();
    let command = timeout(WAIT, commands.recv()).await.unwrap().unwrap();
    assert!(matches!(command, GoXLRCommand::LoadProfile(ref name, true) if name == "Sleep"));
    assert_eq!(wait_for_state(&mut events, "sleep").await, 0);

    shutdown.trigger();
    timeout(WAIT, client).await.unwrap().unwrap();
    loop {
        if next_event(&mut events).await == PluginEvent::Closed {
            break;
        }
    }
}

#[tokio::test]
async fn reconnects_when_the_plugin_restarts() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let (event_tx, mut events) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let socket = plugin_accept(&listener).await.unwrap();
        let _ = event_tx.send(PluginEvent::Connected);
        drop(socket);
        let _ = event_tx.send(PluginEvent::Closed);

        let (_inject_tx, mut inject_rx) = mpsc::unbounded_channel();
        let mut buttons = vec![];
        if let Some(socket) = plugin_accept(&listener).await {
            plugin_session(socket, &mut buttons, &event_tx, &mut inject_rx).await;
        }
    });

    let (command_tx, _commands) = mpsc::unbounded_channel();
    let device = FakeDevice {
        snapshot: Arc::new(Mutex::new(snapshot())),
        commands: command_tx,
    };
    let (broadcast_tx, _) = broadcast::channel(16);
    let shutdown = Shutdown::new();
    let client = tokio::spawn(run_stream_deck_client(
        device,
        broadcast_tx,
        move || async move { test_config(port) },
        Duration::from_millis(100),
        StreamDeckHandle::new(),
        shutdown.clone(),
    ));

    assert_eq!(next_event(&mut events).await, PluginEvent::Connected);
    assert_eq!(next_event(&mut events).await, PluginEvent::Closed);
    assert_eq!(next_event(&mut events).await, PluginEvent::Connected);
    assert_eq!(
        next_event(&mut events).await,
        PluginEvent::Received(StreamDeckProtocol::hello())
    );

    shutdown.trigger();
    timeout(WAIT, client).await.unwrap().unwrap();
}

#[tokio::test]
async fn disabling_disconnects_and_stays_idle() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let (event_tx, mut events) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let (_inject_tx, mut inject_rx) = mpsc::unbounded_channel();
        let mut buttons = vec![];
        while let Some(socket) = plugin_accept(&listener).await {
            plugin_session(socket, &mut buttons, &event_tx, &mut inject_rx).await;
        }
    });

    let enabled = Arc::new(Mutex::new(true));
    let flag = enabled.clone();
    let (command_tx, _commands) = mpsc::unbounded_channel();
    let device = FakeDevice {
        snapshot: Arc::new(Mutex::new(snapshot())),
        commands: command_tx,
    };
    let (broadcast_tx, _) = broadcast::channel(16);
    let shutdown = Shutdown::new();
    let client = tokio::spawn(run_stream_deck_client(
        device,
        broadcast_tx,
        move || {
            let enabled = *flag.lock().unwrap();
            async move {
                StreamDeckConfig {
                    enabled,
                    ..test_config(port)
                }
            }
        },
        Duration::from_millis(100),
        StreamDeckHandle::new(),
        shutdown.clone(),
    ));

    assert_eq!(next_event(&mut events).await, PluginEvent::Connected);
    *enabled.lock().unwrap() = false;
    loop {
        if next_event(&mut events).await == PluginEvent::Closed {
            break;
        }
    }

    assert!(
        timeout(Duration::from_secs(2), events.recv())
            .await
            .is_err()
    );

    shutdown.trigger();
    timeout(WAIT, client).await.unwrap().unwrap();
}

async fn wait_for_connection(
    handle: &StreamDeckHandle,
    expected: StreamDeckConnection,
) -> StreamDeckConnection {
    let mut receiver = handle.subscribe();
    let result = timeout(WAIT, receiver.wait_for(|state| *state == expected)).await;
    assert!(
        result.is_ok(),
        "Timed out waiting for {expected:?}, state is {:?}",
        handle.connection()
    );
    handle.connection()
}

#[tokio::test]
async fn connection_state_is_published() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let (event_tx, mut events) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let socket = plugin_accept(&listener).await.unwrap();
        let _ = event_tx.send(PluginEvent::Connected);
        let mut buttons = vec![];
        let (_inject_tx, mut inject_rx) = mpsc::unbounded_channel();
        let session = plugin_session(socket, &mut buttons, &event_tx, &mut inject_rx);
        let _ = timeout(Duration::from_millis(500), session).await;
        drop(listener);
    });

    let enabled = Arc::new(Mutex::new(true));
    let flag = enabled.clone();
    let (command_tx, _commands) = mpsc::unbounded_channel();
    let device = FakeDevice {
        snapshot: Arc::new(Mutex::new(snapshot())),
        commands: command_tx,
    };
    let (broadcast_tx, _) = broadcast::channel(16);
    let handle = StreamDeckHandle::new();
    let shutdown = Shutdown::new();
    let client = tokio::spawn(run_stream_deck_client(
        device,
        broadcast_tx,
        move || {
            let enabled = *flag.lock().unwrap();
            async move {
                StreamDeckConfig {
                    enabled,
                    ..test_config(port)
                }
            }
        },
        Duration::from_millis(100),
        handle.clone(),
        shutdown.clone(),
    ));

    assert_eq!(next_event(&mut events).await, PluginEvent::Connected);
    wait_for_connection(&handle, StreamDeckConnection::Connected).await;

    wait_for_connection(&handle, StreamDeckConnection::NotConnected).await;

    *enabled.lock().unwrap() = false;
    wait_for_connection(&handle, StreamDeckConnection::Disabled).await;

    shutdown.trigger();
    timeout(WAIT, client).await.unwrap().unwrap();
}

#[tokio::test]
async fn reconnect_request_skips_the_retry_delay() {
    let port = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    };

    let (command_tx, _commands) = mpsc::unbounded_channel();
    let device = FakeDevice {
        snapshot: Arc::new(Mutex::new(snapshot())),
        commands: command_tx,
    };
    let (broadcast_tx, _) = broadcast::channel(16);
    let handle = StreamDeckHandle::new();
    let shutdown = Shutdown::new();

    // Only a reconnect request can beat this delay
    let client = tokio::spawn(run_stream_deck_client(
        device,
        broadcast_tx,
        move || async move { test_config(port) },
        Duration::from_secs(600),
        handle.clone(),
        shutdown.clone(),
    ));
    wait_for_connection(&handle, StreamDeckConnection::NotConnected).await;

    let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    let (event_tx, mut events) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let (_inject_tx, mut inject_rx) = mpsc::unbounded_channel();
        let mut buttons = vec![];
        while let Some(socket) = plugin_accept(&listener).await {
            plugin_session(socket, &mut buttons, &event_tx, &mut inject_rx).await;
        }
    });

    handle.request_reconnect();
    assert_eq!(next_event(&mut events).await, PluginEvent::Connected);
    wait_for_connection(&handle, StreamDeckConnection::Connected).await;

    shutdown.trigger();
    timeout(WAIT, client).await.unwrap().unwrap();
}

#[test]
fn connection_state_serialises_for_the_ui() {
    assert_eq!(
        serde_json::to_value(StreamDeckConnection::NotConnected).unwrap(),
        json!("NotConnected")
    );
    assert_eq!(
        serde_json::to_value(StreamDeckConnection::Connected).unwrap(),
        json!("Connected")
    );
    let status: goxlr_ipc::StreamDeckStatus =
        serde_json::from_value(json!({"enabled": true, "host": null})).unwrap();
    assert_eq!(status.connection, StreamDeckConnection::Disabled);
}

#[test]
fn plugin_installer_needs_the_app_and_the_file() {
    let root = std::env::temp_dir().join(format!("goxlr-streamdeck-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let locations = PluginLocations {
        apps: vec![root.join("StreamDeck.exe")],
        installers: vec![root.join("missing"), root.join("plugin.streamDeckPlugin")],
    };

    assert!(PluginLocations::default().install().is_err());

    std::fs::write(root.join("plugin.streamDeckPlugin"), b"").unwrap();
    let error = locations.installer().unwrap_err().to_string();
    assert!(error.contains("Stream Deck software"), "{error}");

    std::fs::write(root.join("StreamDeck.exe"), b"").unwrap();
    assert_eq!(
        locations.installer().unwrap(),
        &root.join("plugin.streamDeckPlugin")
    );

    std::fs::remove_file(root.join("plugin.streamDeckPlugin")).unwrap();
    let error = locations.installer().unwrap_err().to_string();
    assert!(error.contains("installer"), "{error}");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
#[ignore = "reads the real system, run with --ignored --nocapture"]
fn print_system_plugin_installer() {
    println!("{:?}", PluginLocations::system().installer());
}
