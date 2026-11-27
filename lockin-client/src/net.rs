use std::time::Duration;
use tracing::error;

use anyhow::Context;
use futures::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use lockin_proto::message::Envelope;
use tokio::{
    net::TcpStream,
    sync::mpsc::{self, Sender},
};
use tokio_util::codec::Framed;
use tracing::warn;

use lockin_proto::codec::Codec;

pub struct NetManager {
    leader_addr: Vec<String>,
    max_retries: u32,
    timeout_millis: u64,
}

impl NetManager {
    pub fn new(leader_addr: Vec<String>, max_retries: u32) -> Self {
        Self {
            leader_addr,
            max_retries,
            timeout_millis: 5000,
        }
    }

    async fn dial_with_retry(&self) -> anyhow::Result<TcpStream> {
        let mut retries = 0;

        while retries < self.max_retries {
            tokio::select! {
                //TODO: fix to use next address if the current address node is not master
                stream = TcpStream::connect(self.leader_addr[0].clone()) => {
                    match stream {
                        Ok(s) => {
                            return Ok(s);
                        },
                        Err(e) => {
                            warn!("failed to connect to server {e}, retrying to connect");
                            retries += 1;
                            continue;
                        },
                    }
                },
                _timeout = tokio::time::sleep(Duration::from_millis(self.timeout_millis)) => {
                    warn!("timed out while trying to connect to server, retrying to connect");
                    retries += 1;
                    continue;
                }
            };
        }

        anyhow::bail!("failed to connect to server, max retries exhausted");
    }

    async fn connect(&self) -> anyhow::Result<Framed<TcpStream, Codec>> {
        let stream = self
            .dial_with_retry()
            .await
            .context("failed to dial server")?;
        let framed = Framed::new(stream, Codec::new());
        Ok(framed)
    }

    pub async fn run(
        &self,
        from_client: mpsc::Receiver<Envelope>,
        to_client: Sender<Envelope>,
    ) -> anyhow::Result<()> {
        let framed = self
            .connect()
            .await
            .context("failed to connect to server")?;

        self.handle_conn(framed, from_client, to_client).await
    }

    async fn handle_conn(
        &self,
        framed: Framed<TcpStream, Codec>,
        from_client: mpsc::Receiver<Envelope>,
        to_client: mpsc::Sender<Envelope>,
    ) -> anyhow::Result<()> {
        let (sink, stream) = framed.split();
        self.spawn_io_tasks(sink, stream, from_client, to_client)
            .await
    }

    async fn spawn_io_tasks(
        &self,
        sink: SplitSink<Framed<TcpStream, Codec>, Envelope>,
        stream: SplitStream<Framed<TcpStream, Codec>>,
        from_client: mpsc::Receiver<Envelope>,
        to_client: mpsc::Sender<Envelope>,
    ) -> anyhow::Result<()> {
        let write_conn_task = tokio::spawn(async move { write_conn(sink, from_client).await });

        let read_conn_task = tokio::spawn(async move { read_conn(stream, to_client).await });

        write_conn_task
            .await
            .context("failure while writing messages to tcp connection")?
            .context("failure while handling write connection task")?;

        read_conn_task
            .await
            .context("failure while reading messages from tcp connection")?
            .context("read connection task crased")?;
        Ok(())
    }
}

async fn write_conn(
    mut sink: SplitSink<Framed<TcpStream, Codec>, Envelope>,
    mut rx: mpsc::Receiver<Envelope>,
) -> anyhow::Result<()> {
    while let Some(msg) = rx.recv().await {
        sink.send(msg)
            .await
            .context("failed to write message to tcp connection")?;
    }
    Ok(())
}

async fn read_conn(
    mut stream: SplitStream<Framed<TcpStream, Codec>>,
    to_client: mpsc::Sender<Envelope>,
) -> anyhow::Result<()> {
    while let Some(envlope) = stream.next().await {
        let env = match envlope {
            Ok(env) => env,
            Err(e) => {
                error!(target: "network", error = %e, "error decoding frame from stream, skipping frame");
                continue;
            }
        };

        to_client
            .send(env)
            .await
            .context("failed to send envelope to client")?;
    }
    Ok(())
}
