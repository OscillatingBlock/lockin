use anyhow::{Context, Result};
use futures::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};

use lockin_proto::message::Envelope;
use std::net::SocketAddr;
use std::sync::{Mutex, atomic::AtomicU64};
use std::{collections::HashMap, sync::Arc};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self, Receiver};
use tokio::task::JoinHandle;
use tokio_util::codec::Framed;
use tracing::{debug, error, info, instrument, warn};

use lockin_proto::codec::Codec;

pub type ConnectionId = u64;

/// Net → Server (inbound from a client socket)
#[derive(Debug)]
pub struct NetToServer {
    pub conn_id: ConnectionId,
    pub msg: Envelope,
}

/// Server → Net (outbound to a specific client socket)
#[derive(Debug)]
pub struct ServerToNet {
    pub conn_id: ConnectionId,
    pub msg: Envelope,
}

pub struct NetworkManager {
    next_conn_id: AtomicU64,
    client_listener_addr: String,
    to_server: mpsc::Sender<NetToServer>,
    connections_map: Arc<ConnectionRegistry>,
}

struct ConnectionRegistry {
    writer_txs: Arc<Mutex<HashMap<ConnectionId, mpsc::Sender<Envelope>>>>,
}

impl ConnectionRegistry {
    fn new() -> Self {
        Self {
            writer_txs: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn register(&self, id: ConnectionId) -> mpsc::Receiver<Envelope> {
        let (tx, rx) = mpsc::channel::<Envelope>(32);
        self.writer_txs.lock().unwrap().insert(id, tx);
        debug!(target: "network", conn_id = id, "registered connection writer channel");
        rx
    }

    async fn send(&self, id: &ConnectionId, msg: Envelope) -> anyhow::Result<()> {
        let tx = self.writer_txs.lock().unwrap().get(id).cloned();
        let Some(tx) = tx else {
            warn!(target: "network", conn_id = *id, "writer channel not found for connection");
            anyhow::bail!("writer channel not available for id: {:?}", id);
        };

        if let Err(e) = tx.send(msg).await {
            warn!(
                target: "network",
                conn_id = *id,
                error = %e,
                "failed to enqueue outbound message to connection writer"
            );
            return Err(e.into());
        }
        Ok(())
    }
}

impl NetworkManager {
    pub fn new(to_server: mpsc::Sender<NetToServer>, client_listener_addr: String) -> Self {
        info!(
            target: "network",
            listener_addr = %client_listener_addr,
            "initializing NetworkManager"
        );
        Self {
            next_conn_id: AtomicU64::new(0),
            connections_map: Arc::new(ConnectionRegistry::new()),
            to_server,
            client_listener_addr,
        }
    }

    pub async fn run(self, from_server: mpsc::Receiver<ServerToNet>) -> anyhow::Result<()> {
        let conn_map = self.connections_map.clone();

        println!("net manager running");
        tokio::spawn(async {
            debug!(target: "network", "starting server-to-network dispatcher task");
            if let Err(e) = dispatch_server_msgs(from_server, conn_map).await {
                warn!(target: "network", error = %e, "failure while dispatching server messages");
            }
            debug!(target: "network", "server-to-network dispatcher task exited");
        });

        info!(
            target: "network",
            addr = %self.client_listener_addr,
            "binding client TCP listener"
        );
        let listener = tokio::net::TcpListener::bind(self.client_listener_addr.clone())
            .await
            .context("failed to bind tcp listener")?;

        info!(
            target: "network",
            addr = %self.client_listener_addr,
            "client TCP listener bound; accepting connections"
        );
        Arc::new(self)
            .listen(listener)
            .await
            .context("failure while listening for incoming connections")
    }

    async fn listen(self: Arc<Self>, listener: TcpListener) -> anyhow::Result<()> {
        loop {
            let (conn, addr) = match listener.accept().await {
                Ok(val) => {
                    println!("accepted incoming connection");
                    val
                }
                Err(e) => {
                    error!(target: "network", error = %e, "failed to accept incoming TCP connection");
                    continue;
                }
            };

            debug!(target: "network", %addr, "accepted new raw TCP stream");
            let framed = Framed::new(conn, Codec::new());

            let self_clone = self.clone();
            tokio::spawn(async move {
                if let Err(e) = self_clone.handle_conn(framed, addr).await {
                    warn!(target: "network", %addr, error = %e, "failure while handling client connection");
                }
            });
        }
    }

    #[instrument(skip_all, fields(conn_id, %addr))]
    async fn handle_conn(
        &self,
        framed: Framed<TcpStream, Codec>,
        addr: SocketAddr,
    ) -> anyhow::Result<()> {
        let conn_id = self
            .next_conn_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::Span::current().record("conn_id", conn_id);

        info!(target: "network", conn_id, %addr, "client connection opened");
        let rx = self.connections_map.register(conn_id).await;

        println!("spawning reader writer task for new conn");
        let (read_conn_task, write_conn_task) = self.spawn_conn_io_tasks(framed, conn_id, rx).await;

        let read_res = read_conn_task.await.context("read connection task panic")?;
        let write_res = write_conn_task
            .await
            .context("write connection task panic")?;

        if let Err(ref e) = read_res {
            warn!(target: "network", conn_id, %addr, error = %e, "read task ended with error");
        }
        if let Err(ref e) = write_res {
            warn!(target: "network", conn_id, %addr, error = %e, "write task ended with error");
        }

        read_res?;
        write_res?;

        info!(target: "network", conn_id, %addr, "client connection closed");
        Ok(())
    }

    async fn spawn_conn_io_tasks(
        &self,
        framed: Framed<TcpStream, Codec>,
        id: ConnectionId,
        rx: Receiver<Envelope>,
    ) -> (JoinHandle<Result<()>>, JoinHandle<Result<()>>) {
        debug!(target: "network", conn_id = id, "spawning read and write I/O tasks");
        let (sink, stream) = framed.split();
        let to_server = self.to_server.clone();
        let read_conn_task = tokio::spawn(async move {
            read_conn(id, stream, to_server)
                .await
                .context("failure while reading tcp connection")
        });

        let write_conn_task = tokio::spawn(async move {
            write_conn(id, sink, rx)
                .await
                .context("failure while writing to tcp connection")
        });
        (read_conn_task, write_conn_task)
    }
}

#[instrument(skip_all, fields(conn_id))]
async fn read_conn(
    conn_id: ConnectionId,
    mut stream: SplitStream<Framed<TcpStream, Codec>>,
    to_server: mpsc::Sender<NetToServer>,
) -> anyhow::Result<()> {
    debug!(target: "network", conn_id, "started reading frames from connection");
    while let Some(msg) = stream.next().await {
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                error!(target: "network", conn_id, error = %e, "error decoding frame from stream, skipping frame");
                continue;
            }
        };

        debug!(target: "network", conn_id, "forwarding inbound frame to server");
        if let Err(e) = to_server.send(NetToServer { conn_id, msg }).await {
            error!(
                target: "network",
                conn_id,
                error = %e,
                "failed to forward message to server channel"
            );
            return Err(e).context("failed to forward message to server");
        }
    }

    debug!(target: "network", conn_id, "peer stream reached EOF");
    Ok(())
}

#[instrument(skip_all, fields(conn_id))]
async fn write_conn(
    conn_id: ConnectionId,
    mut sink: SplitSink<Framed<TcpStream, Codec>, Envelope>,
    mut msg_rx: Receiver<Envelope>,
) -> anyhow::Result<()> {
    debug!(target: "network", conn_id, "started writer task for connection");
    while let Some(msg) = msg_rx.recv().await {
        debug!(target: "network", conn_id, "writing outbound frame to TCP sink");
        if let Err(e) = sink.send(msg).await {
            error!(
                target: "network",
                conn_id,
                error = %e,
                "failed to write message to tcp connection"
            );
            return Err(e).context("failed to write message to tcp connection");
        }
    }

    debug!(target: "network", conn_id, "outbound message channel closed");
    Ok(())
}

async fn dispatch_server_msgs(
    mut from_server: Receiver<ServerToNet>,
    connections_map: Arc<ConnectionRegistry>,
) -> anyhow::Result<()> {
    while let Some(msg) = from_server.recv().await {
        let conn_id = msg.conn_id;
        debug!(target: "network", conn_id, "dispatching outbound server message");
        connections_map
            .send(&conn_id, msg.msg)
            .await
            .context("failed to dispatch message")?;
    }
    debug!(target: "network", "from_server channel closed");
    Ok(())
}
