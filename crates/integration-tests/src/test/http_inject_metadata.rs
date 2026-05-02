use crate::kumod::DaemonWithMaildir;
use anyhow::Context;
use bstr::ByteSlice;
use std::time::Duration;

/// Verify that recipient.metadata produces a single X-Metadata header on the
/// generated message, with per-recipient values, and that metadata wins over
/// content.headers["X-Metadata"] on collision.
#[tokio::test]
async fn http_inject_metadata() -> anyhow::Result<()> {
    let mut daemon = DaemonWithMaildir::start()
        .await
        .context("DaemonWithMaildir::start")?;

    let payload = serde_json::json!({
        "envelope_sender": "sender@example.com",
        "recipients": [
            {
                "email": "alice@example.com",
                "name": "Alice",
                "metadata": {"x-gw-id": 123, "x-sb-name": "prod"}
            },
            {
                "email": "bob@example.com",
                "name": "Bob"
            }
        ],
        "content": {
            "text_body": "Hello {{ name }}!",
            "subject": "Test",
            "headers": {
                "X-Metadata": "static-from-headers"
            }
        }
    });

    let json_data = serde_json::to_vec(&payload)?;
    let client = reqwest::Client::new();
    let response = client
        .post(format!(
            "http://{}/api/inject/v1",
            daemon.source.listener("http")
        ))
        .header("Content-Type", "application/json")
        .body(json_data)
        .send()
        .await?;

    anyhow::ensure!(
        response.status() == 200,
        "Response status: {}",
        response.status()
    );
    let response_json: serde_json::Value = response.json().await?;
    assert_eq!(response_json["success_count"], 2);
    assert_eq!(response_json["fail_count"], 0);

    daemon
        .wait_for_maildir_count(2, Duration::from_secs(10))
        .await;

    daemon.stop_both().await.context("stop_both")?;
    daemon.assert_no_acct_deny().await?;

    let mut messages = daemon.extract_maildir_messages()?;
    assert_eq!(messages.len(), 2);

    let mut found_alice = false;
    let mut found_bob = false;
    for entry in &mut messages {
        // Read raw bytes first and own them before calling parsed().
        let raw = entry.read_data()?.to_vec();
        let parsed = entry.parsed()?;
        let to = parsed.headers().to()?;
        let to_str = format!("{to:?}");

        if to_str.contains("alice") {
            found_alice = true;
            assert!(
                raw.contains_str(br#"X-Metadata: {"x-gw-id":123,"x-sb-name":"prod"}"#),
                "alice X-Metadata wrong/missing:\n{}",
                String::from_utf8_lossy(&raw)
            );
            assert!(
                !raw.contains_str(b"static-from-headers"),
                "alice X-Metadata should be replaced by metadata:\n{}",
                String::from_utf8_lossy(&raw)
            );
            // Exactly one X-Metadata header.
            let count = raw
                .windows(b"X-Metadata:".len())
                .filter(|w| *w == b"X-Metadata:")
                .count();
            assert_eq!(count, 1, "expected exactly one X-Metadata header for alice");
        } else if to_str.contains("bob") {
            found_bob = true;
            // Bob has no metadata, so the static header from content.headers
            // survives.
            assert!(
                raw.contains_str(b"static-from-headers"),
                "bob X-Metadata should keep the static value:\n{}",
                String::from_utf8_lossy(&raw)
            );
        } else {
            panic!("unexpected recipient: {to_str}");
        }
    }
    assert!(found_alice && found_bob, "missing recipient");

    Ok(())
}

/// Smoke test: 100 recipients, each with a distinctive metadata blob.
/// Asserts the request succeeds end-to-end within a generous timeout
/// to ensure we have not introduced an O(N^2) blowup, and verifies one
/// boundary recipient's metadata actually lands as a header.
#[tokio::test]
async fn http_inject_metadata_scale() -> anyhow::Result<()> {
    let mut daemon = DaemonWithMaildir::start()
        .await
        .context("DaemonWithMaildir::start")?;

    let mut recipients = Vec::with_capacity(100);
    for i in 0..100u32 {
        recipients.push(serde_json::json!({
            "email": format!("user{i}@example.com"),
            "metadata": {
                "seq": i,
                "kind": "test",
                "shard": (i % 4)
            }
        }));
    }

    let payload = serde_json::json!({
        "envelope_sender": "sender@example.com",
        "recipients": recipients,
        "content": {
            "text_body": "hi",
            "subject": "t"
        }
    });

    let started = std::time::Instant::now();
    let client = reqwest::Client::new();
    let response = client
        .post(format!(
            "http://{}/api/inject/v1",
            daemon.source.listener("http")
        ))
        .header("Content-Type", "application/json")
        .body(serde_json::to_vec(&payload)?)
        .send()
        .await?;
    anyhow::ensure!(
        response.status() == 200,
        "status: {}",
        response.status()
    );
    let elapsed = started.elapsed();
    let response_json: serde_json::Value = response.json().await?;
    assert_eq!(response_json["success_count"], 100);
    assert_eq!(response_json["fail_count"], 0);
    anyhow::ensure!(
        elapsed < Duration::from_secs(15),
        "100-recipient inject took {elapsed:?}"
    );

    daemon
        .wait_for_maildir_count(100, Duration::from_secs(30))
        .await;
    daemon.stop_both().await?;
    daemon.assert_no_acct_deny().await?;

    // Spot-check a boundary recipient.
    let mut messages = daemon.extract_maildir_messages()?;
    let mut found_99 = false;
    for entry in &mut messages {
        let parsed = entry.parsed()?;
        let to = parsed.headers().to()?;
        let to_str = format!("{to:?}");
        if to_str.contains("user99") {
            found_99 = true;
            let raw = entry.read_data()?.to_vec();
            assert!(
                raw.contains_str(br#""seq":99"#),
                "user99 metadata missing:\n{}",
                String::from_utf8_lossy(&raw)
            );
            // Sanity: the X-Metadata header itself is present.
            assert!(
                raw.contains_str(b"X-Metadata: "),
                "user99 X-Metadata header missing"
            );
            break;
        }
    }
    assert!(found_99, "user99 message not found in maildir");

    Ok(())
}
