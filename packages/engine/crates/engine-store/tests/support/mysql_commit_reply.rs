use std::{
    io,
    net::SocketAddr,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

// Forward only this test's loopback connection, then cut it after MySQL sends
// the successful COMMIT packet. The caller cannot infer the durable outcome.
pub(crate) async fn lose_commit_reply(listener: TcpListener, upstream: SocketAddr) -> io::Result<()> {
    lose_reply(listener, upstream, b"\x03COMMIT AND NO CHAIN NO RELEASE").await
}

pub(crate) async fn lose_rollback_reply(listener: TcpListener, upstream: SocketAddr) -> io::Result<()> {
    lose_reply(listener, upstream, b"\x03ROLLBACK AND NO CHAIN NO RELEASE").await
}

async fn lose_reply(listener: TcpListener, upstream: SocketAddr, command: &[u8]) -> io::Result<()> {
    let (client, _) = listener.accept().await?;
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = TcpStream::connect(upstream).await?.into_split();
    let sent = AtomicBool::new(false);
    tokio::select! {
        result = async {
            loop {
                let packet = read_packet(&mut from_client).await?;
                if packet[3] == 0 && &packet[4..] == command {
                    sent.store(true, Ordering::Release);
                }
                to_server.write_all(&packet).await?;
            }
        } => result,
        result = async {
            loop {
                let packet = read_packet(&mut from_server).await?;
                if sent.load(Ordering::Acquire) {
                    assert_eq!(packet.get(4), Some(&0), "MySQL must acknowledge the command");
                    return Ok(());
                }
                to_client.write_all(&packet).await?;
            }
        } => result,
    }
}

async fn read_packet(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let mut header = [0; 4];
    stream.read_exact(&mut header).await?;
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut packet = vec![0; 4 + len];
    packet[..4].copy_from_slice(&header);
    stream.read_exact(&mut packet[4..]).await?;
    Ok(packet)
}
