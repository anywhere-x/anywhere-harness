use super::*;

const TLS_ERROR: &str = "DEVICE_TLS_VERIFICATION_FAILED";

// @proves DV-39 DO-05 DO-08
// @scenario http-device-custom-ca@c85c13cf53b38901
#[tokio::test]
async fn public_device_tls_verification_reports_no_dispatch() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = directory.path().canonicalize().unwrap();
    let root = fixture.join("workspace");
    fs::create_dir(&root).unwrap();
    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = fixture.join("credential.sha256");
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&credential)
        .unwrap();
    writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(file);
    let device = Device::start(&root, &credential).await;
    let relay = Relay::start(&device).await;
    let tls = tls::VerificationTls::start(&fixture, &relay.origin).await;
    let engine = Engine::start(&fixture).await;
    let sealed = encrypt(&engine.transport, token.as_str());
    let encrypted_token = sealed["$enc"].as_str().unwrap();

    let post = |base_url: &str, ca: Option<&str>, path: Option<&str>| {
        let mut device = json!({
            "id":DEVICE_REF, "type":"http", "root":root, "device_id":DEVICE_ID,
            "base_url":base_url, "token":sealed,
        });
        if let Some(ca) = ca {
            device["tls_ca_pem"] = json!(ca);
        }
        let mut payload = json!({
            "authorization_context_id":"public-tls-fixture",
            "workspace":{"id":"fixture", "path":root, "device":device},
        });
        let route = if let Some(path) = path {
            payload["path"] = json!(path);
            "/v1/devices/files/mkdir"
        } else {
            payload["capabilities_only"] = json!(true);
            "/v1/devices/probe"
        };
        let request = engine
            .client
            .post(format!("{}{route}", engine.origin))
            .bearer_auth(engine.bearer.as_str())
            .json(&payload);
        let token = token.as_str();
        async move {
            let reply = request.send().await.unwrap();
            let status = reply.status();
            let raw = reply.text().await.unwrap();
            assert!(
                !raw.contains(token),
                "public response disclosed the Device token"
            );
            assert!(
                !raw.contains(encrypted_token),
                "public response disclosed the encrypted Device token"
            );
            assert!(
                !raw.contains("BEGIN CERTIFICATE"),
                "public response disclosed a CA bundle"
            );
            let body: Value = serde_json::from_str(&raw).expect("public Device response is JSON");
            (status, body)
        }
    };

    let (status, probe) = post(&tls.origin, Some(&tls.ca_pem), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(probe["reachable"], true);
    assert_eq!(probe["capabilities"]["device_id"], DEVICE_ID);
    let (status, _) = post(&tls.origin, Some(&tls.ca_pem), Some("created")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(root.join("created").is_dir());
    assert_eq!(
        observed(&relay.take()),
        [
            "identity",
            "capabilities",
            "identity",
            "capabilities",
            "exec"
        ]
    );

    // All case URLs use numeric loopback. The mismatched leaf advertises
    // a different IP address in its subject alternative name.
    for (case, origin, ca) in [
        (
            "wrong root",
            tls.origin.as_str(),
            Some(tls.wrong_ca_pem.as_str()),
        ),
        (
            "wrong name",
            tls.wrong_name.as_str(),
            Some(tls.ca_pem.as_str()),
        ),
        (
            "expired leaf",
            tls.expired.as_str(),
            Some(tls.ca_pem.as_str()),
        ),
        ("custom root omitted", tls.origin.as_str(), None),
    ] {
        let (probe_status, probe) = post(origin, ca, None).await;
        let (operation_status, operation) = post(origin, ca, Some("blocked")).await;
        assert!(relay.take().is_empty(), "{case} forwarded application data");
        assert!(
            !root.join("blocked").exists(),
            "{case} created the directory"
        );
        assert_eq!(
            (
                probe_status,
                probe["reachable"].as_bool(),
                probe["error"].as_str()
            ),
            (StatusCode::OK, Some(false), Some(TLS_ERROR)),
            "{case} probe",
        );
        assert_eq!(
            (
                operation_status,
                operation["error"].as_str(),
                operation["dispatch_stage"].as_str(),
                operation["result_certainty"].as_str()
            ),
            (
                StatusCode::BAD_REQUEST,
                Some(TLS_ERROR),
                Some("not_sent"),
                Some("not_executed")
            ),
            "{case} mkdir",
        );
        let detail = probe["detail"].as_str().expect("safe Device TLS detail");
        assert!(!detail.is_empty() && !detail.contains(origin));
        assert_eq!(operation["detail"], detail);
    }

    // The plain HTTP peer supplies no certificate verification verdict.
    let plain_peer = relay.origin.replacen("http://", "https://", 1);
    let (status, probe) = post(&plain_peer, Some(&tls.ca_pem), None).await;
    assert_eq!(
        (
            status,
            probe["reachable"].as_bool(),
            probe["error"].as_str()
        ),
        (StatusCode::OK, Some(false), Some("DEVICE_UNREACHABLE"))
    );
    assert!(relay.take().is_empty());

    tls.stop().await;
    device.stop().await;
    engine.stop().await;
}
