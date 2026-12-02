use std::sync::Arc;

use lockin_proto::message::Envelope;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

use crate::{
    config::LockinClientConfig,
    error::ClientError,
    net::NetManager,
    session::{SessionManager, SessionState},
    transport::{Dispatcher, TransportManager},
};

pub struct LockinClient {
    transport_manager: Arc<TransportManager>,
    dispatcher: Option<Dispatcher>,
    net: Option<NetManager>,
    session_handle: Option<JoinHandle<anyhow::Result<()>>>,
    server_switch_rx: Option<mpsc::Receiver<()>>,
    net_handle: Option<JoinHandle<anyhow::Result<()>>>,
    dispatcher_handle: Option<JoinHandle<()>>,
}

impl LockinClient {
    pub fn new(config: LockinClientConfig) -> Self {
        let (to_net, from_transport) = mpsc::channel::<Envelope>(100);
        let (to_transport, from_net) = mpsc::channel::<Envelope>(100);
        let (server_switch_tx, server_switch_rx) = mpsc::channel::<()>(100);

        let (transport_manager, dispatcher) =
            TransportManager::new(to_net, from_net, server_switch_tx);
        let transport_manager = Arc::new(transport_manager);

        let net = NetManager::new(
            config.addresses,
            config.max_retries,
            from_transport,
            to_transport,
        );

        Self {
            transport_manager: transport_manager.clone(),
            net: Some(net),
            dispatcher: Some(dispatcher),
            session_handle: None,
            dispatcher_handle: None,
            net_handle: None,
            server_switch_rx: Some(server_switch_rx),
        }
    }

    pub async fn connect(&mut self) -> Result<watch::Receiver<SessionState>, ClientError> {
        let mut dispatcher = self.dispatcher.take().ok_or(ClientError::CreateFailed)?;
        let mut net = self.net.take().ok_or(ClientError::CreateFailed)?;

        let dispatcher_handle = tokio::spawn(async move {
            dispatcher.run().await;
        });
        self.dispatcher_handle = Some(dispatcher_handle);

        let rx = self
            .server_switch_rx
            .take()
            .ok_or(ClientError::CreateFailed)?;
        let net_handle = tokio::spawn(async move { net.run(rx).await });
        self.net_handle = Some(net_handle);

        let mut session_manager = SessionManager::new(self.transport_manager.clone());
        let watch_rx = session_manager
            .create_session()
            .await
            .map_err(|_e| ClientError::CreateFailed)?;

        let session_handle = tokio::spawn(async move { session_manager.keepalive_session().await });
        self.session_handle = Some(session_handle);

        Ok(watch_rx)
    }
}
