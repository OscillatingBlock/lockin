use std::sync::Arc;

use bytes::Bytes;
use lockin_proto::message::{
    Envelope, LockinRequest, LockinResponse, LockinServerError, NamespaceReadRequest,
    NamespaceRequest, NamespaceResponse, NamespaceWriteRequest, SessionId,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

use crate::{
    config::LockinClientConfig,
    error::{ClientError, ProtocolError, ServerError},
    net::NetManager,
    session::{SessionManager, SessionState},
    transport::{Dispatcher, TransportManager},
};

pub struct LockinClient {
    transport_manager: Arc<TransportManager>,
    dispatcher: Option<Dispatcher>,
    net: Option<NetManager>,
    server_switch_rx: Option<mpsc::Receiver<()>>,
    config: LockinClientConfig,
    session_manager: Option<Arc<SessionManager>>,
    handles: JoinHandles,
}

struct JoinHandles {
    session_handle: Option<JoinHandle<Result<(), ClientError>>>,
    dispatcher_handle: Option<JoinHandle<()>>,
    net_handle: Option<JoinHandle<anyhow::Result<()>>>,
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
            config.addresses.clone(),
            config.max_retries.clone(),
            from_transport,
            to_transport,
        );

        Self {
            transport_manager: transport_manager.clone(),
            net: Some(net),
            dispatcher: Some(dispatcher),
            handles: JoinHandles {
                session_handle: None,
                dispatcher_handle: None,
                net_handle: None,
            },
            server_switch_rx: Some(server_switch_rx),
            session_manager: None,
            config: config,
        }
    }

    pub async fn connect(&mut self) -> Result<watch::Receiver<SessionState>, ClientError> {
        let mut dispatcher = self.dispatcher.take().ok_or(ClientError::CreateFailed)?;
        let mut net = self.net.take().ok_or(ClientError::CreateFailed)?;

        let dispatcher_handle = tokio::spawn(async move {
            dispatcher.run().await;
        });
        self.handles.dispatcher_handle = Some(dispatcher_handle);

        let rx = self
            .server_switch_rx
            .take()
            .ok_or(ClientError::CreateFailed)?;
        let net_handle = tokio::spawn(async move { net.run(rx).await });
        self.handles.net_handle = Some(net_handle);

        let mut session_manager = SessionManager::new(self.transport_manager.clone());
        let watch_rx = session_manager
            .create_session()
            .await
            .map_err(|_e| ClientError::CreateFailed)?;

        let session_manager_clone = session_manager.clone();
        self.session_manager = Some(Arc::new(session_manager_clone));
        let session_handle = tokio::spawn(async move { session_manager.keepalive_session().await });

        self.handles.session_handle = Some(session_handle);

        Ok(watch_rx)
    }
}

impl LockinClient {
    async fn call_namespace(
        &self,
        req: NamespaceRequest,
    ) -> Result<NamespaceResponse, ClientError> {
        let response = match self
            .transport_manager
            .call(LockinRequest::Namespace(req))
            .await
        {
            Ok(response) => response,
            Err(e) => {
                return Err(ClientError::Transport(e));
            }
        };

        match response {
            LockinResponse::Namespace(ns_resp) => Ok(ns_resp),

            LockinResponse::Error(e) => match e {
                LockinServerError::NamespaceError(ns_err) => Err(ClientError::Namespace(ns_err)),
                LockinServerError::Internal(internal_err) => {
                    Err(ClientError::Server(ServerError::Internal(internal_err)))
                }
                _ => Err(ClientError::Protocol(ProtocolError::UnexpectedResponse)),
            },

            _ => Err(ClientError::Protocol(ProtocolError::UnexpectedResponse)),
        }
    }

    async fn open(&self, path: &str, create: bool) -> Result<Handle, ClientError> {
        let sid = self.session_id()?;
        let req = NamespaceRequest::Write {
            req: NamespaceWriteRequest::Open {
                path: path.to_string(),
                create,
            },
            id: sid,
        };

        let response = self.call_namespace(req).await?;
        let NamespaceResponse::OpenOk {
            id,
            content_gen,
            instance,
        } = response
        else {
            return Err(ClientError::Protocol(ProtocolError::UnexpectedResponse));
        };
        Ok(Handle { id, instance })
    }

    async fn mkdir(&self, path: &str) -> Result<Handle, ClientError> {
        let sid = self.session_id()?;
        let req = NamespaceRequest::Write {
            req: NamespaceWriteRequest::Mkdir {
                path: path.to_string(),
            },
            id: sid,
        };

        let response = self.call_namespace(req).await?;
        let NamespaceResponse::MkdirOk {
            id,
            content_gen,
            instance,
        } = response
        else {
            return Err(ClientError::Protocol(ProtocolError::UnexpectedResponse));
        };
        Ok(Handle { id, instance })
    }

    async fn get_contents(&self, id: u64) -> Result<Content, ClientError> {
        let sid = self.session_id()?;
        let req = NamespaceRequest::Read {
            req: NamespaceReadRequest::GetContents { id },
            id: sid,
        };

        let response = self.call_namespace(req).await?;
        let NamespaceResponse::GetContentsOk {
            data,
            content_gen,
            instance,
        } = response
        else {
            return Err(ClientError::Protocol(ProtocolError::UnexpectedResponse));
        };

        Ok(Content {
            data,
            content_gen,
            instance,
        })
    }

    async fn set_contents(
        &self,
        data: Bytes,
        expected_gen: u64,
        id: u64,
    ) -> Result<SetContentsOk, ClientError> {
        let sid = self.session_id()?;
        let req = NamespaceRequest::Write {
            req: NamespaceWriteRequest::SetContents {
                id,
                expected_gen,
                data,
            },
            id: sid,
        };

        let response = self.call_namespace(req).await?;
        let NamespaceResponse::SetContentsOk {
            content_gen,
            instance,
        } = response
        else {
            return Err(ClientError::Protocol(ProtocolError::UnexpectedResponse));
        };
        Ok(SetContentsOk {
            content_gen,
            instance,
        })
    }

    async fn delete(&self, id: u64) -> Result<(), ClientError> {
        let sid = self.session_id()?;
        let req = NamespaceRequest::Write {
            req: NamespaceWriteRequest::Delete { id: id },
            id: sid,
        };

        let response = self.call_namespace(req).await?;
        let NamespaceResponse::DeleteOk = response else {
            return Err(ClientError::Protocol(ProtocolError::UnexpectedResponse));
        };
        Ok(())
    }

    fn session_id(&self) -> Result<SessionId, ClientError> {
        let session_mgr = self
            .session_manager
            .as_ref()
            .ok_or(ClientError::CreateFailed)?;
        session_mgr.session_id().ok_or(ClientError::CreateFailed)
    }
}

pub struct Handle {
    id: u64,
    instance: u64,
}

pub struct Content {
    data: Bytes,
    instance: u64,
    content_gen: u64,
}

pub struct SetContentsOk {
    content_gen: u64,
    instance: u64,
}
