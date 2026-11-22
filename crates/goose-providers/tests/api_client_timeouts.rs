use anyhow::{Context, Result};
use goose_providers::api_client::{ApiClient, AuthMethod};
use goose_providers::conversation::message::Message;
use goose_providers::declarative::{from_json, EnvKeyResolver};
use goose_providers::model::ModelConfig;
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::json;
use std::future::{pending, Future};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const IDLE: Duration = Duration::from_secs(1);
const GUARD: Duration = Duration::from_secs(15);
const CHUNK_INTERVAL: Duration = Duration::from_millis(250);
const CHUNKS: usize = 7;

enum Reply {
    NoHeaders,
    StalledBody,
    ActiveBody,
    ActiveSse,
}

async fn serve(listener: TcpListener, reply: Reply) -> Result<()> {
    let (mut stream, _) = listener.accept().await?;
    let mut request = Vec::new();
    let mut buffer = [0; 1024];
    while !request.windows(4).any(|part| part == b"\r\n\r\n") {
        let count = stream.read(&mut buffer).await?;
        anyhow::ensure!(count != 0, "request ended before its headers");
        request.extend_from_slice(&buffer[..count]);
    }

    if matches!(reply, Reply::NoHeaders) {
        return pending().await;
    }
    stream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
        .await?;
    let body = if matches!(reply, Reply::ActiveSse) {
        "data: {\"id\":\"test\",\"model\":\"test\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"x\"}}]}\n\n"
    } else {
        "x"
    };
    let chunk = format!("{:x}\r\n{}\r\n", body.len(), body);
    stream.write_all(chunk.as_bytes()).await?;
    if matches!(reply, Reply::StalledBody) {
        return pending().await;
    }

    for _ in 1..CHUNKS {
        tokio::time::sleep(CHUNK_INTERVAL).await;
        stream.write_all(chunk.as_bytes()).await?;
    }
    if matches!(reply, Reply::ActiveSse) {
        stream.write_all(b"e\r\ndata: [DONE]\n\n\r\n").await?;
    }
    stream.write_all(b"0\r\n\r\n").await?;
    Ok(())
}

async fn with_server<T, F: Future<Output = Result<T>>>(
    reply: Reply,
    operation: impl FnOnce(String) -> F,
) -> Result<T> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let host = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(serve(listener, reply));
    let result = tokio::time::timeout(GUARD, operation(host))
        .await
        .context("request exceeded test guard")
        .and_then(|result| result);

    // Stalled responses intentionally keep their connection open until cleanup.
    server.abort();
    match server.await {
        Ok(Err(error))
            if error.downcast_ref::<std::io::Error>().is_some_and(|error| {
                matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                )
            }) => {}
        Ok(server_result) => server_result?,
        Err(error) if error.is_cancelled() => {}
        Err(error) => return Err(error.into()),
    }
    result
}

async fn exercise(
    reply: Reply,
    make_client: impl FnOnce(String) -> Result<ApiClient>,
) -> Result<(bool, Result<Vec<u8>>)> {
    with_server(reply, |host| async move {
        let client = make_client(host)?;
        let mut received_headers = false;
        let result = async {
            let response = client.response_get("test").await?;
            received_headers = true;
            Ok(response.bytes().await?.to_vec())
        }
        .await;
        Ok((received_headers, result))
    })
    .await
}

fn idle_client(host: String) -> Result<ApiClient> {
    ApiClient::with_idle_timeout_and_tls(host, AuthMethod::NoAuth, IDLE, None)
}

fn assert_timeout(result: Result<Vec<u8>>) {
    let error = result.expect_err("stalled request unexpectedly succeeded");
    assert!(
        error.chain().any(|cause| cause
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_timeout)),
        "expected native request timeout, got {error:#}"
    );
}

#[test]
fn active_stream_outlives_idle_interval_after_header_rebuilds() -> Result<()> {
    tokio::runtime::Runtime::new()?.block_on(async {
        for rebuild in 0..3 {
            let (_, result) = exercise(Reply::ActiveBody, |host| {
                let client = idle_client(host)?;
                match rebuild {
                    0 => Ok(client),
                    1 => client.with_header("x-test", "single"),
                    _ => {
                        let mut headers = HeaderMap::new();
                        headers.insert("x-test", HeaderValue::from_static("multiple"));
                        client.with_headers(headers)
                    }
                }
            })
            .await?;
            assert_eq!(result?, vec![b'x'; CHUNKS]);
        }
        Ok(())
    })
}

#[test]
fn idle_timeout_rejects_missing_response_headers() -> Result<()> {
    tokio::runtime::Runtime::new()?.block_on(async {
        let (received_headers, result) = exercise(Reply::NoHeaders, idle_client).await?;
        assert!(!received_headers);
        assert_timeout(result);
        Ok(())
    })
}

#[test]
fn idle_timeout_rejects_body_stalling_after_headers() -> Result<()> {
    tokio::runtime::Runtime::new()?.block_on(async {
        let (received_headers, result) = exercise(Reply::StalledBody, idle_client).await?;
        assert!(received_headers);
        assert_timeout(result);
        Ok(())
    })
}

#[test]
fn existing_total_timeout_still_limits_an_active_stream() -> Result<()> {
    tokio::runtime::Runtime::new()?.block_on(async {
        let (received_headers, result) = exercise(Reply::ActiveBody, |host| {
            ApiClient::with_timeout_and_tls(host, AuthMethod::NoAuth, IDLE, None)
        })
        .await?;
        assert!(received_headers);
        assert_timeout(result);
        Ok(())
    })
}

#[test]
fn declarative_openai_stream_uses_idle_timeout_with_custom_headers() -> Result<()> {
    tokio::runtime::Runtime::new()?.block_on(async {
        let message = with_server(Reply::ActiveSse, |host| async move {
            let config = json!({
                "name": "idle-timeout-test",
                "engine": "openai",
                "display_name": "Idle timeout test",
                "base_url": host,
                "models": [],
                "requires_auth": false,
                "headers": { "x-test": "factory" },
                "timeout_seconds": IDLE.as_secs()
            });
            let provider = from_json(&config.to_string(), None, EnvKeyResolver::new())?;
            let (message, _) = provider
                .complete(
                    &ModelConfig::new("test-model"),
                    "test system",
                    &[Message::user().with_text("test request")],
                    &[],
                )
                .await?;
            Ok(message)
        })
        .await?;
        assert_eq!(message.as_concat_text(), "x".repeat(CHUNKS));
        Ok(())
    })
}
