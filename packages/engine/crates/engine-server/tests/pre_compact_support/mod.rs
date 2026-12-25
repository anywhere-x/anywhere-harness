use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::rngs::OsRng;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{Oaep, RsaPublicKey};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};
use zeroize::Zeroizing;

// Emit an SDK transport envelope for a synthetic loopback bearer.
pub(crate) fn seal(key: &RsaPublicKey, text: &str) -> Value {
    const MAGIC: &[u8] = b"AH2\0";
    let data_key = Zeroizing::new(rand::random::<[u8; 32]>());
    let nonce = rand::random::<[u8; 12]>();
    let wrapped = key
        .encrypt(&mut OsRng, Oaep::new::<Sha256>(), data_key.as_slice())
        .unwrap();
    let aes = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, data_key.as_slice()).unwrap());
    let mut ciphertext = Zeroizing::new(text.as_bytes().to_vec());
    aes.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(MAGIC), &mut *ciphertext)
        .unwrap();
    let mut wire = MAGIC.to_vec();
    wire.extend(wrapped);
    wire.extend(nonce);
    wire.extend_from_slice(&ciphertext);
    json!({"$enc": URL_SAFE_NO_PAD.encode(wire)})
}

pub(crate) async fn receive(listener: &TcpListener) -> (TcpStream, String, Option<String>, Value) {
    let (stream, path, mut headers, body) = receive_headers(listener).await;
    (stream, path, headers.remove("authorization"), body)
}

pub(crate) async fn receive_headers(listener: &TcpListener) -> (TcpStream, String, std::collections::BTreeMap<String, String>, Value) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let mut request = line.split_whitespace();
    assert_eq!(request.next(), Some("POST"));
    let path = request.next().unwrap().to_owned();
    let mut length = None;
    let mut headers = std::collections::BTreeMap::new();
    let mut json = false;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("content-length") {
            length = Some(value.trim().parse::<usize>().unwrap());
        }
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        if name.eq_ignore_ascii_case("content-type") {
            json = value.trim() == "application/json";
        }
    }
    assert!(json);
    let length = length.unwrap();
    assert!(length <= 512 * 1024);
    let mut body = vec![0; length];
    reader.read_exact(&mut body).await.unwrap();
    (stream, path, headers, serde_json::from_slice(&body).unwrap())
}

pub(crate) async fn reply(mut stream: TcpStream, status: &str, headers: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {status}\r\n{headers}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await.unwrap();
}

pub(crate) async fn complete_model(stream: TcpStream, text: &str) {
    let text = json!({"type":"response.output_text.delta", "delta":text});
    let completed = json!({
        "type":"response.completed",
        "response":{"status":"completed", "usage":{"input_tokens":41,"output_tokens":8}},
    });
    reply(
        stream,
        "200 OK",
        "Content-Type: text/event-stream\r\n",
        &format!("data: {text}\n\ndata: {completed}\n\n"),
    )
    .await;
}
