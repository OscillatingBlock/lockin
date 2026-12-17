use futures::stream::SplitSink;
use futures::{SinkExt, StreamExt};
use lockin_proto::codec::Codec;
use lockin_proto::message::Envelope;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio_util::codec::Framed;
use tracing::{debug, error, info, instrument, warn};

pub struct NetManager {
    leader_addr: Vec<String>,
    max_retries: u32,
    timeout_millis: u64,
    addr_index: AtomicU64,
    from_client: Receiver<Envelope>,
    to_client: Sender<Envelope>,
}

#[derive(Debug)]
enum ConnEnd {
    ClientGone,
    SocketClosed,
}

impl NetManager {
    pub fn new(
        leader_addr: Vec<String>,
        max_retries: u32,
        from_client: Receiver<Envelope>,
        to_client: Sender<Envelope>,
    ) -> Self {
        info!(
            target: "client_net",
            leader_addrs = ?leader_addr,
            max_retries,
            timeout_millis = 5000_u64,
            "initializing client NetManager"
        );
        Self {
            leader_addr,
            max_retries,
            from_client,
            to_client,
            timeout_millis: 5000,
            addr_index: AtomicU64::new(0),
        }
    }

    #[instrument(skip(self), fields(%addr, max_retries = self.max_retries, timeout_millis = self.timeout_millis))]
    async fn dial_with_retry(&self, addr: &str) -> anyhow::Result<TcpStream> {
        let mut retries = 0;

        while retries < self.max_retries {
            let attempt = retries + 1;
            debug!(target: "client_net", %addr, attempt, max_retries = self.max_retries, "attempting TCP connect");

            tokio::select! {
                stream = TcpStream::connect(addr) => {
                    match stream {
                        Ok(s) => {
                            info!(target: "client_net", %addr, attempt, "connected to server");
                            return Ok(s);
                        },
                        Err(e) => {
                            debug!(
                                target: "client_net",
                                %addr,
                                attempt,
                                max_retries = self.max_retries,
                                error = %e,
                                "failed to connect to server, retrying"
                            );
                            tokio::time::sleep(Duration::from_millis(200)).await;
                            retries += 1;
                            continue;
                        },
                    }
                },
                _timeout = tokio::time::sleep(Duration::from_millis(self.timeout_millis)) => {
                    warn!(
                        target: "client_net",
                        %addr,
                        attempt,
                        max_retries = self.max_retries,
                        timeout_millis = self.timeout_millis,
                        "timed out while trying to connect to server, retrying"
                    );
                    retries += 1;
                    continue;
                }
            };
        }

        error!(
            target: "client_net",
            %addr,
            max_retries = self.max_retries,
            "failed to connect to server, max retries exhausted"
        );
        anyhow::bail!("failed to connect to server, max retries exhausted");
    }

    async fn connect(&self, addr: &str) -> anyhow::Result<Framed<TcpStream, Codec>> {
        debug!(target: "client_net", %addr, "opening framed connection");
        let stream = self.dial_with_retry(addr).await?;
        let framed = Framed::new(stream, Codec::new());
        debug!(target: "client_net", %addr, "framed codec initialized");

        Ok(framed)
    }

    fn next_addr(&self) -> &str {
        if self.leader_addr.is_empty() {
            error!(target: "client_net", "leader_addr list is empty");
            panic!("leader_addr must not be empty");
        }
        let index = self.addr_index.fetch_add(1, Ordering::SeqCst) % self.leader_addr.len() as u64;
        let addr = self.leader_addr.get(index as usize).unwrap();
        debug!(target: "client_net", index, %addr, "selected candidate server address");
        addr
    }

    pub async fn run(&mut self, mut server_switch_rx: Receiver<()>) -> anyhow::Result<()> {
        info!(target: "client_net", "starting client NetManager run loop");
        println!("NET MANAGER running");
        loop {
            let addr = self.next_addr().to_string();
            let framed = match self.connect(&addr).await {
                Ok(f) => f,
                Err(e) => {
                    warn!(target: "client_net", %addr, error = %e, backoff_ms = 500_u64, "connect failed, backing off");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
            };

            tokio::select! {
                reason = self.handle_conn(framed, &addr) => {
                    info!(
                        target: "client_net",
                        %addr,
                        ?reason,
                        "connection loop ended; cycling to next address"
                    );
                },
                switched = server_switch_rx.recv() => {
                    match switched {
                        Some(()) => {
                            info!(
                                target: "client_net",
                                %addr,
                                "server switch signaled; closing connection to try next server"
                            );
                        }
                        None => {
                            debug!(
                                target: "client_net",
                                "server_switch_rx closed; continuing connection loop normally"
                            );
                            // Prevent tight-loop spinning if sender was dropped:
                            // let handle_conn run without switch preemption.
                            std::future::pending::<()>().await;
                        }
                    }
                },
            }
        }
    }

    #[instrument(skip(self, framed), fields(%addr))]
    async fn handle_conn(&mut self, framed: Framed<TcpStream, Codec>, addr: &str) -> ConnEnd {
        let (mut sink, mut stream) = framed.split();
        info!(target: "client_net", %addr, "active connection handler started");

        loop {
            tokio::select! {
                out = self.from_client.recv() => {
                    if let Err(e) = handle_from_client(out, addr, &mut sink).await {
                        return e;
                    }
                },
                inb = stream.next() => match inb {
                    Some(Ok(env)) => {
                        debug!(target: "client_net", %addr, "received inbound frame from server, forwarding to client");
                        if let Err(e) = self.to_client.send(env).await {
                            warn!(target: "client_net", %addr, error = %e, reason = ?ConnEnd::ClientGone, "failed to forward inbound frame to client");
                            return ConnEnd::ClientGone;
                        }
                    }
                    Some(Err(e)) => {
                        warn!(target: "client_net", %addr, error = %e, reason = ?ConnEnd::SocketClosed, "error decoding inbound frame from socket");
                        return ConnEnd::SocketClosed;
                    }
                    None => {
                        info!(target: "client_net", %addr, reason = ?ConnEnd::SocketClosed, "server closed socket (EOF)");
                        return ConnEnd::SocketClosed;
                    }
                },
            }
        }
    }
}

async fn handle_from_client(
    out: Option<Envelope>,
    addr: &str,
    sink: &mut SplitSink<Framed<TcpStream, Codec>, Envelope>,
) -> Result<(), ConnEnd> {
    match out {
        None => {
            info!(target: "client_net", %addr, reason = ?ConnEnd::ClientGone, "from_client channel closed");
            return Err(ConnEnd::ClientGone);
        }
        Some(env) => {
            debug!(target: "client_net", %addr, "sending outbound frame to server");
            println!("received message from client");
            if let Err(e) = sink.send(env).await {
                warn!(target: "client_net", %addr, error = %e, reason = ?ConnEnd::SocketClosed, "failed to send frame over socket");
                return Err(ConnEnd::SocketClosed);
            }
        }
    }
    Ok(())
}
