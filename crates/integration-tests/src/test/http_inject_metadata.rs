use crate::kumod::DaemonWithMaildir;
use anyhow::Context;
use bstr::ByteSlice;
use data_encoding::BASE64;
use std::time::Duration;

/// Decode every X-KumoRef header in a raw maildir message. A relayed message
/// can carry multiple X-KumoRef headers (one per kumod hop), so callers
/// should search the full list for the attributes they expect.
fn decode_all_x_kumoref(raw: &[u8]) -> anyhow::Result<Vec<serde_json::Value>> {
    let text = std::str::from_utf8(raw).context("message bytes are not utf-8")?;
    // Stop at the first blank line — that's the body boundary; X-KumoRef in
    // the body would be a quoted/forwarded message, not a real header.
    let header_block = text
        .split_once("\r\n\r\n")
        .map(|(h, _)| h)
        .or_else(|| text.split_once("\n\n").map(|(h, _)| h))
        .unwrap_or(text);

    let mut out = Vec::new();
    let mut current: Option<String> = None;
    let flush = |buf: &mut Option<String>, out: &mut Vec<serde_json::Value>| -> anyhow::Result<()> {
        if let Some(value) = buf.take() {
            let bytes = BASE64
                .decode(value.as_bytes())
                .with_context(|| format!("base64 decode of X-KumoRef value {value:?}"))?;
            let parsed: serde_json::Value =
                serde_json::from_slice(&bytes).context("X-KumoRef payload is not JSON")?;
            out.push(parsed);
        }
        Ok(())
    };

    for line in header_block.split("\r\n").flat_map(|s| s.split('\n')) {
        if line.starts_with(' ') || line.starts_with('\t') {
            if let Some(c) = current.as_mut() {
                c.push_str(line.trim_start());
            }
            continue;
        }
        // Non-continuation line: flush any in-progress X-KumoRef and decide
        // whether this line starts a new one.
        flush(&mut current, &mut out)?;
        if let Some(rest) = line.strip_prefix("X-KumoRef:") {
            current = Some(rest.trim_start().to_string());
        }
    }
    flush(&mut current, &mut out)?;
    anyhow::ensure!(!out.is_empty(), "no X-KumoRef header found in:\n{text}");
    Ok(out)
}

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

            // The inject path's apply_supplemental should embed the entire
            // metadata object under the "metadata" key so downstream bounce
            // handling (and any later hook inspecting the trace header) can
            // recover it without a separate state lookup. Multiple X-KumoRef
            // headers may exist (each kumod hop prepends one), so search
            // every header for the source-side payload.
            let kumorefs = decode_all_x_kumoref(&raw).expect("alice X-KumoRef decode");
            let expected = serde_json::json!({"x-gw-id": 123, "x-sb-name": "prod"});
            let has_metadata = kumorefs
                .iter()
                .any(|v| v.get("metadata") == Some(&expected));
            assert!(
                has_metadata,
                "alice X-KumoRef hops did not include expected metadata; saw {kumorefs:?}"
            );
        } else if to_str.contains("bob") {
            found_bob = true;
            // Bob has no metadata, so the static header from content.headers
            // survives.
            assert!(
                raw.contains_str(b"static-from-headers"),
                "bob X-Metadata should keep the static value:\n{}",
                String::from_utf8_lossy(&raw)
            );

            // Bob has no metadata, so NONE of the X-KumoRef hops should
            // contain a metadata attribute — we don't want a stray
            // "metadata: null" leaking in.
            let kumorefs = decode_all_x_kumoref(&raw).expect("bob X-KumoRef decode");
            for v in &kumorefs {
                assert!(
                    v.get("metadata").is_none(),
                    "bob X-KumoRef hop contained metadata attribute: {v}"
                );
            }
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
