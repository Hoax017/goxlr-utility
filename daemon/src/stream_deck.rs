use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use enum_map::EnumMap;
use futures_util::{SinkExt, StreamExt};
use goxlr_ipc::{DaemonStatus, GoXLRCommand, StreamDeckConnection};
use goxlr_types::{InputDevice, OutputDevice};
use log::{debug, info, warn};
use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver as BroadcastReceiver;
use tokio::sync::broadcast::Sender as BroadcastSender;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::PatchEvent;
use crate::primary_worker::{DeviceCommand, DeviceSender};
use crate::settings::SettingsHandle;
use crate::shutdown::Shutdown;

pub const STREAM_DECK_DEFAULT_HOST: &str = "127.0.0.1";
pub const STREAM_DECK_PORT: u16 = 6805;
const STREAM_DECK_QUERY: &str = "GOXLRApp";

const ACTION_PROFILE: &str = "com.tchelicon.goxlr.profilechange";
const ACTION_ROUTING: &str = "com.tchelicon.goxlr.routingtable";

// Same states as the official App: 0 when the route is on / the profile is active
const ROUTE_ENABLED_STATE: u8 = 0;
const ROUTE_DISABLED_STATE: u8 = 1;
const PROFILE_ACTIVE_STATE: u8 = 0;
const PROFILE_INACTIVE_STATE: u8 = 1;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const SETTINGS_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const STATE_SYNC_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone)]
pub struct StreamDeckHandle {
    state: Arc<watch::Sender<StreamDeckConnection>>,
    reconnect: Arc<Notify>,
}

impl Default for StreamDeckHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamDeckHandle {
    pub fn new() -> Self {
        let (state, _) = watch::channel(StreamDeckConnection::Disabled);
        Self {
            state: Arc::new(state),
            reconnect: Arc::new(Notify::new()),
        }
    }

    pub fn connection(&self) -> StreamDeckConnection {
        *self.state.borrow()
    }

    pub fn subscribe(&self) -> watch::Receiver<StreamDeckConnection> {
        self.state.subscribe()
    }

    fn set_connection(&self, connection: StreamDeckConnection) {
        self.state.send_if_modified(|current| {
            let changed = *current != connection;
            *current = connection;
            changed
        });
    }

    pub fn request_reconnect(&self) {
        self.reconnect.notify_one();
    }

    async fn reconnect_requested(&self) {
        self.reconnect.notified().await;
    }
}

pub fn stream_deck_url(host: &str, port: u16) -> String {
    // IPv6 literals need brackets in a URL.
    if host.contains(':') && !host.starts_with('[') {
        format!("ws://[{host}]:{port}/?{STREAM_DECK_QUERY}")
    } else {
        format!("ws://{host}:{port}/?{STREAM_DECK_QUERY}")
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct DeviceSnapshot {
    pub serial: Option<String>,
    pub router: Option<EnumMap<InputDevice, EnumMap<OutputDevice, bool>>>,
    pub profile_name: Option<String>,
    pub profiles: Vec<String>,
}

impl DeviceSnapshot {
    pub fn from_status(status: &DaemonStatus) -> Self {
        // The plugin has no concept of multiple devices, drive the first one
        let serial = status.mixers.keys().min().cloned();
        let mixer = serial.as_ref().and_then(|s| status.mixers.get(s));

        let mut profiles = status.files.profiles.clone();
        profiles.sort_by_key(|p| p.to_lowercase());

        Self {
            serial,
            router: mixer.map(|m| m.router),
            profile_name: mixer.map(|m| m.profile_name.clone()),
            profiles,
        }
    }
}

pub trait DeviceAccess {
    fn snapshot(&mut self) -> impl Future<Output = Result<DeviceSnapshot>> + Send;
    fn command(
        &mut self,
        serial: &str,
        command: GoXLRCommand,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct DaemonDeviceAccess {
    usb_tx: DeviceSender,
}

impl DaemonDeviceAccess {
    pub fn new(usb_tx: DeviceSender) -> Self {
        Self { usb_tx }
    }
}

impl DeviceAccess for DaemonDeviceAccess {
    async fn snapshot(&mut self) -> Result<DeviceSnapshot> {
        let (tx, rx) = oneshot::channel();
        self.usb_tx
            .send(DeviceCommand::SendDaemonStatus(tx))
            .await
            .map_err(|e| anyhow!("Unable to reach the device worker: {}", e))?;
        Ok(DeviceSnapshot::from_status(&rx.await?))
    }

    async fn command(&mut self, serial: &str, command: GoXLRCommand) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.usb_tx
            .send(DeviceCommand::RunDeviceCommand(
                serial.to_owned(),
                command,
                tx,
            ))
            .await
            .map_err(|e| anyhow!("Unable to reach the device worker: {}", e))?;
        rx.await?
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum RoutingAction {
    TurnOn,
    TurnOff,
    Toggle,
}

pub fn parse_routing_input(value: &str) -> Option<InputDevice> {
    match value {
        "Mic" => Some(InputDevice::Microphone),
        "Chat" => Some(InputDevice::Chat),
        "Music" => Some(InputDevice::Music),
        "Game" => Some(InputDevice::Game),
        "Console" => Some(InputDevice::Console),
        "Line In" => Some(InputDevice::LineIn),
        "System" => Some(InputDevice::System),
        "Samples" => Some(InputDevice::Samples),
        _ => None,
    }
}

pub fn parse_routing_output(value: &str) -> Option<OutputDevice> {
    match value {
        "Headphones" => Some(OutputDevice::Headphones),
        "Broadcast Mix" => Some(OutputDevice::BroadcastMix),
        "Line Out" => Some(OutputDevice::LineOut),
        "Chat Mic" => Some(OutputDevice::ChatMic),
        "Sampler" => Some(OutputDevice::Sampler),
        _ => None,
    }
}

pub fn parse_routing_action(value: &str) -> Option<RoutingAction> {
    match value {
        "Turn On" => Some(RoutingAction::TurnOn),
        "Turn Off" => Some(RoutingAction::TurnOff),
        "Toggle" => Some(RoutingAction::Toggle),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq)]
enum ActionSettings {
    Profile(Option<String>),
    Routing(Option<(InputDevice, OutputDevice, RoutingAction)>),
}

impl ActionSettings {
    fn parse(action: &str, settings: Option<&Value>) -> Option<Self> {
        let get = |key: &str| settings.and_then(|s| s.get(key)).and_then(Value::as_str);
        match action {
            ACTION_PROFILE => Some(ActionSettings::Profile(
                get("SelectedProfile")
                    .filter(|p| !p.is_empty() && *p != "0")
                    .map(String::from),
            )),
            ACTION_ROUTING => {
                let input = get("RoutingInput").and_then(parse_routing_input);
                let output = get("RoutingOutput").and_then(parse_routing_output);
                let action = get("RoutingAction").and_then(parse_routing_action);
                Some(ActionSettings::Routing(match (input, output, action) {
                    (Some(i), Some(o), Some(a)) => Some((i, o, a)),
                    _ => None,
                }))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct ActionInstance {
    action: String,
    settings: Option<ActionSettings>,
    // None when unknown
    state: Option<u8>,
}

#[derive(Debug, Clone)]
pub enum Step {
    Send(Value),
    Command(GoXLRCommand),
    SyncStates,
}

#[derive(Debug, Default)]
pub struct StreamDeckProtocol {
    instances: HashMap<String, ActionInstance>,
}

impl StreamDeckProtocol {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn hello() -> Value {
        json!({"device": "GoXLR", "event": "goxlrConnectionEvent"})
    }

    fn get_settings_message(action: &str, context: &str) -> Value {
        json!({"action": action, "context": context, "event": "getSettings"})
    }

    fn set_state_message(action: &str, context: &str, state: u8) -> Value {
        json!({"action": action, "context": context, "event": "setState", "payload": {"state": state}})
    }

    fn profiles_message(context: &str, profiles: &[String]) -> Value {
        json!({
            "action": ACTION_PROFILE,
            "context": context,
            "event": "sendToPropertyInspector",
            "payload": {"Profiles": profiles}
        })
    }

    fn update_instance(&mut self, action: &str, context: &str, payload: Option<&Value>) {
        let settings = payload.and_then(|p| p.get("settings"));
        let state = payload
            .and_then(|p| p.get("state"))
            .and_then(Value::as_u64)
            .and_then(|s| u8::try_from(s).ok());

        let entry = self
            .instances
            .entry(context.to_owned())
            .or_insert_with(|| ActionInstance {
                action: action.to_owned(),
                settings: None,
                state: None,
            });
        entry.action = action.to_owned();
        if settings.is_some() {
            entry.settings = ActionSettings::parse(action, settings);
        }
        if state.is_some() {
            entry.state = state;
        }
    }

    pub fn handle_message(&mut self, message: &Value, snapshot: &DeviceSnapshot) -> Vec<Step> {
        let mut steps = vec![];
        let Some(event) = message.get("event").and_then(Value::as_str) else {
            return steps;
        };
        let action = message.get("action").and_then(Value::as_str);
        let context = message.get("context").and_then(Value::as_str);
        let payload = message.get("payload");

        let known = |a: &str| a == ACTION_PROFILE || a == ACTION_ROUTING;

        match event {
            "goxlrConnectionEvent" => {
                if let Some(list) = payload.and_then(Value::as_array) {
                    for item in list {
                        let action = item.get("action").and_then(Value::as_str);
                        let context = item.get("context").and_then(Value::as_str);
                        if let (Some(action), Some(context)) = (action, context)
                            && known(action)
                        {
                            self.update_instance(action, context, None);
                            steps.push(Step::Send(Self::get_settings_message(action, context)));
                        }
                    }
                }
            }
            "willAppear" | "didReceiveSettings" => {
                if let (Some(action), Some(context)) = (action, context)
                    && known(action)
                {
                    self.update_instance(action, context, payload);
                    steps.push(Step::SyncStates);
                    if action == ACTION_PROFILE {
                        steps.push(Step::Send(Self::profiles_message(
                            context,
                            &snapshot.profiles,
                        )));
                    }
                }
            }
            "propertyInspectorDidAppear" => {
                if let (Some(ACTION_PROFILE), Some(context)) = (action, context) {
                    steps.push(Step::Send(Self::profiles_message(
                        context,
                        &snapshot.profiles,
                    )));
                }
            }
            "willDisappear" => {
                if let Some(context) = context {
                    self.instances.remove(context);
                }
            }
            "keyDown" => {
                // The official App only acts on keyUp
                if let (Some(action), Some(context)) = (action, context)
                    && known(action)
                {
                    self.update_instance(action, context, payload);
                }
            }
            "keyUp" => {
                if let (Some(action), Some(context)) = (action, context)
                    && known(action)
                {
                    self.update_instance(action, context, payload);
                    steps.extend(self.perform(context, snapshot));

                    // The Stream Deck flips multi-state keys itself on release
                    if let Some(instance) = self.instances.get_mut(context) {
                        instance.state = None;
                    }
                    steps.push(Step::SyncStates);
                }
            }
            _ => {}
        }
        steps
    }

    fn perform(&self, context: &str, snapshot: &DeviceSnapshot) -> Vec<Step> {
        let Some(instance) = self.instances.get(context) else {
            return vec![];
        };

        match &instance.settings {
            Some(ActionSettings::Profile(Some(profile))) => {
                // Reloading would drop unsaved changes
                if snapshot.profile_name.as_ref() == Some(profile) {
                    return vec![];
                }
                vec![Step::Command(GoXLRCommand::LoadProfile(
                    profile.clone(),
                    true,
                ))]
            }
            Some(ActionSettings::Routing(Some((input, output, action)))) => {
                let enabled = match action {
                    RoutingAction::TurnOn => true,
                    RoutingAction::TurnOff => false,
                    RoutingAction::Toggle => {
                        let Some(router) = &snapshot.router else {
                            return vec![];
                        };
                        !router[*input][*output]
                    }
                };
                vec![Step::Command(GoXLRCommand::SetRouter(
                    *input, *output, enabled,
                ))]
            }
            _ => vec![],
        }
    }

    fn desired_state(instance: &ActionInstance, snapshot: &DeviceSnapshot) -> Option<u8> {
        match instance.settings.as_ref()? {
            ActionSettings::Profile(Some(profile)) => {
                let current = snapshot.profile_name.as_ref()?;
                Some(if current == profile {
                    PROFILE_ACTIVE_STATE
                } else {
                    PROFILE_INACTIVE_STATE
                })
            }
            ActionSettings::Routing(Some((input, output, _))) => {
                let router = snapshot.router.as_ref()?;
                Some(if router[*input][*output] {
                    ROUTE_ENABLED_STATE
                } else {
                    ROUTE_DISABLED_STATE
                })
            }
            _ => None,
        }
    }

    pub fn sync_states(&mut self, snapshot: &DeviceSnapshot) -> Vec<Value> {
        let mut messages = vec![];

        let mut contexts: Vec<&String> = self.instances.keys().collect();
        contexts.sort();
        let contexts: Vec<String> = contexts.into_iter().cloned().collect();

        for context in contexts {
            let instance = self.instances.get_mut(&context).unwrap();
            if let Some(state) = Self::desired_state(instance, snapshot)
                && instance.state != Some(state)
            {
                instance.state = Some(state);
                messages.push(Self::set_state_message(&instance.action, &context, state));
            }
        }
        messages
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamDeckConfig {
    pub enabled: bool,
    pub host: String,
    pub port: u16,
}

impl StreamDeckConfig {
    pub async fn from_settings(settings: &SettingsHandle) -> Self {
        Self {
            enabled: settings.get_stream_deck_enabled().await,
            host: settings
                .get_stream_deck_host()
                .await
                .unwrap_or_else(|| STREAM_DECK_DEFAULT_HOST.to_owned()),
            port: STREAM_DECK_PORT,
        }
    }

    pub fn url(&self) -> String {
        stream_deck_url(&self.host, self.port)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SessionEnd {
    Shutdown,
    ConfigChanged,
    Disconnected,
}

pub async fn run_session<D, F, Fut>(
    url: &str,
    device: &mut D,
    patches: &mut BroadcastReceiver<PatchEvent>,
    mut config_valid: F,
    handle: &StreamDeckHandle,
    shutdown: &mut Shutdown,
) -> Result<SessionEnd>
where
    D: DeviceAccess,
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let (mut socket, _) = match timeout(CONNECT_TIMEOUT, connect_async(url)).await {
        Ok(result) => result?,
        Err(_) => bail!("Timed out connecting to {}", url),
    };

    info!("Connected to the Stream Deck plugin at {}", url);
    handle.set_connection(StreamDeckConnection::Connected);

    let mut protocol = StreamDeckProtocol::new();
    socket
        .send(Message::text(StreamDeckProtocol::hello().to_string()))
        .await?;

    let mut settings_check = tokio::time::interval(SETTINGS_CHECK_INTERVAL);
    let sync_timer = sleep(STATE_SYNC_INTERVAL);
    tokio::pin!(sync_timer);
    let mut sync_pending = false;

    loop {
        tokio::select! {
            () = shutdown.recv() => {
                let _ = socket.close(None).await;
                return Ok(SessionEnd::Shutdown);
            }
            _ = settings_check.tick() => {
                if !config_valid().await {
                    let _ = socket.close(None).await;
                    return Ok(SessionEnd::ConfigChanged);
                }
            }
            patch = patches.recv() => {
                match patch {
                    Ok(_) | Err(RecvError::Lagged(_)) => {
                        // Debounce bursts of patches
                        if !sync_pending {
                            sync_pending = true;
                            sync_timer.as_mut().reset(Instant::now() + STATE_SYNC_INTERVAL);
                        }
                    }
                    Err(RecvError::Closed) => {
                        let _ = socket.close(None).await;
                        return Ok(SessionEnd::Shutdown);
                    }
                }
            }
            () = &mut sync_timer, if sync_pending => {
                sync_pending = false;
                let snapshot = device.snapshot().await?;
                for message in protocol.sync_states(&snapshot) {
                    socket.send(Message::text(message.to_string())).await?;
                }
            }
            message = socket.next() => {
                let message = match message {
                    Some(Ok(message)) => message,
                    Some(Err(e)) => {
                        warn!("Stream Deck connection error: {}", e);
                        return Ok(SessionEnd::Disconnected);
                    }
                    None => return Ok(SessionEnd::Disconnected),
                };

                let text = match message {
                    Message::Text(text) => text,
                    Message::Close(_) => return Ok(SessionEnd::Disconnected),
                    _ => continue,
                };

                let value: Value = match serde_json::from_str(text.as_str()) {
                    Ok(value) => value,
                    Err(e) => {
                        debug!("Ignoring invalid Stream Deck message: {}", e);
                        continue;
                    }
                };

                let mut snapshot = device.snapshot().await?;
                for step in protocol.handle_message(&value, &snapshot) {
                    match step {
                        Step::Send(message) => {
                            socket.send(Message::text(message.to_string())).await?;
                        }
                        Step::Command(command) => {
                            if let Some(serial) = snapshot.serial.clone() {
                                debug!("Stream Deck running {:?} on {}", command, serial);
                                if let Err(e) = device.command(&serial, command.clone()).await {
                                    warn!("Stream Deck command {:?} failed: {}", command, e);
                                }
                                snapshot = device.snapshot().await?;
                            } else {
                                debug!("Stream Deck command ignored, no GoXLR connected");
                            }
                        }
                        Step::SyncStates => {
                            for message in protocol.sync_states(&snapshot) {
                                socket.send(Message::text(message.to_string())).await?;
                            }
                        }
                    }
                }
            }
        }
    }
}

pub async fn run_stream_deck_client<D, C, CFut>(
    mut device: D,
    broadcast_tx: BroadcastSender<PatchEvent>,
    mut get_config: C,
    reconnect_delay: Duration,
    handle: StreamDeckHandle,
    mut shutdown: Shutdown,
) where
    D: DeviceAccess,
    C: FnMut() -> CFut,
    CFut: Future<Output = StreamDeckConfig>,
{
    let mut last_error: Option<String> = None;

    // Background retries don't show 'Connecting', so the UI doesn't flicker
    let mut announce_connecting = true;

    loop {
        let config = get_config().await;
        if !config.enabled {
            handle.set_connection(StreamDeckConnection::Disabled);
            announce_connecting = true;
            tokio::select! {
                () = shutdown.recv() => return,
                () = handle.reconnect_requested() => continue,
                () = sleep(SETTINGS_CHECK_INTERVAL) => continue,
            }
        }

        if announce_connecting {
            handle.set_connection(StreamDeckConnection::Connecting);
        }
        let url = config.url();
        let mut patches = broadcast_tx.subscribe();
        let current = config.clone();
        let result = run_session(
            &url,
            &mut device,
            &mut patches,
            || {
                let next = get_config();
                let current = current.clone();
                async move { next.await == current }
            },
            &handle,
            &mut shutdown,
        )
        .await;

        match result {
            Ok(SessionEnd::Shutdown) => {
                handle.set_connection(StreamDeckConnection::NotConnected);
                return;
            }
            Ok(SessionEnd::ConfigChanged) => {
                info!("Stream Deck configuration changed, reconnecting..");
                last_error = None;
                announce_connecting = true;
                continue;
            }
            Ok(SessionEnd::Disconnected) => {
                info!("Disconnected from the Stream Deck plugin");
                last_error = None;
            }
            Err(e) => {
                // Only log a repeated failure once
                let error = e.to_string();
                if last_error.as_ref() != Some(&error) {
                    info!(
                        "Unable to connect to the Stream Deck plugin at {}: {}",
                        url, error
                    );
                    last_error = Some(error);
                } else {
                    debug!(
                        "Unable to connect to the Stream Deck plugin at {}: {}",
                        url, error
                    );
                }
            }
        }

        handle.set_connection(StreamDeckConnection::NotConnected);
        tokio::select! {
            () = shutdown.recv() => return,
            () = handle.reconnect_requested() => {
                debug!("Stream Deck reconnection requested");
                last_error = None;
                announce_connecting = true;
            },
            () = sleep(reconnect_delay) => {
                announce_connecting = false;
            },
        }
    }
}

pub async fn spawn_stream_deck_service(
    settings: SettingsHandle,
    usb_tx: DeviceSender,
    broadcast_tx: BroadcastSender<PatchEvent>,
    handle: StreamDeckHandle,
    shutdown: Shutdown,
) {
    info!("Starting Stream Deck Service..");
    let device = DaemonDeviceAccess::new(usb_tx);
    run_stream_deck_client(
        device,
        broadcast_tx,
        || StreamDeckConfig::from_settings(&settings),
        RECONNECT_DELAY,
        handle,
        shutdown,
    )
    .await;
    info!("Stream Deck Service stopped");
}

mod plugin;
pub use plugin::PluginLocations;

#[cfg(test)]
mod tests;
