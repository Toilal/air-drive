//! Drive REST HTTP client.
//!
//! [`DriveHttp`] wraps a [`reqwest::Client`] and centralises:
//!
//! - **Base URLs** — defaults to the Google endpoints; overridable per process via
//!   `AIR_DRIVE_DRIVE_BASE_URL` and `AIR_DRIVE_DRIVE_UPLOAD_BASE_URL` (integration
//!   tests use this to redirect the daemon at a wiremock server).
//! - **Auth** — every request gets `Authorization: Bearer <tok>` from an
//!   `Arc<dyn TokenProvider>`. Refresh and OAuth dance live in [`super::auth`].
//! - **Retries** — transient errors ([`Error::is_transient`]) are retried with
//!   exponential backoff (1 s → 16 s) plus ±20 % jitter, up to [`MAX_ATTEMPTS`] tries.
//!   Any other error fails immediately so the caller can decide.
//!
//! The client is `Clone` (everything inside is `Arc`-shared) — pass it down by value.

use std::collections::HashMap;
use std::io::SeekFrom;
use std::sync::Arc;
use std::time::Duration;

use rand::Rng;
use reqwest::header::{AUTHORIZATION, CONTENT_RANGE, CONTENT_TYPE, HeaderValue, LOCATION, RANGE};
use reqwest::{Client, Method};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::drive::auth::TokenProvider;
use crate::error::{Error, Result};

/// Maximum number of attempts (initial + retries) for a single request.
pub const MAX_ATTEMPTS: u32 = 6;

/// Initial backoff delay; doubles after each retry.
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);

/// Hard cap on a single backoff delay before jitter.
const MAX_BACKOFF: Duration = Duration::from_secs(16);

/// Bytes sent per request of a resumable upload. Drive requires a multiple of
/// 256 KiB; one chunk is held in memory at a time.
const RESUMABLE_CHUNK: u64 = 8 * 1024 * 1024;

/// Per-chunk timeout, overriding the client-wide one so a slow uplink can still
/// push a full [`RESUMABLE_CHUNK`].
const RESUMABLE_CHUNK_TIMEOUT: Duration = Duration::from_secs(600);

/// How long a request sent only once waits for an answer.
const ONCE_TIMEOUT: Duration = Duration::from_secs(15);

/// Default REST base URL when `AIR_DRIVE_DRIVE_BASE_URL` is unset.
pub const DEFAULT_DRIVE_BASE: &str = "https://www.googleapis.com/drive/v3";

/// Default multipart upload base URL when `AIR_DRIVE_DRIVE_UPLOAD_BASE_URL` is unset.
pub const DEFAULT_UPLOAD_BASE: &str = "https://www.googleapis.com/upload/drive/v3";

/// Drive REST client. Cheap to `Clone` (internal state lives behind an [`Arc`]).
#[derive(Clone)]
pub struct DriveHttp {
    inner: Arc<Inner>,
}

/// Token-bucket burst capacity: the number of requests that may fire
/// back-to-back before pacing kicks in. Sized to cover a bootstrap walk / change
/// batch without throttling it.
const RATE_BURST: f64 = 100.0;

/// Sustained request ceiling (tokens refilled per second) once the burst is
/// spent. Drive's quota is 1000 req / 100 s / user; steady-state work (one
/// `changes.list` per ≥10 s poll) sits far below this, so the limiter's real job
/// is to cap a pathological burst / runaway loop rather than to throttle normal
/// use.
const RATE_REFILL_PER_SEC: f64 = 10.0;

struct Inner {
    client: Client,
    base_url: String,
    upload_base_url: String,
    token_provider: Arc<dyn TokenProvider>,
    limiter: RateLimiter,
}

/// A simple token-bucket rate limiter shared across all Drive requests.
struct RateLimiter {
    state: tokio::sync::Mutex<BucketState>,
    capacity: f64,
    refill_per_sec: f64,
}

struct BucketState {
    tokens: f64,
    last: std::time::Instant,
}

impl RateLimiter {
    fn new(capacity: f64, refill_per_sec: f64) -> Self {
        Self {
            state: tokio::sync::Mutex::new(BucketState {
                tokens: capacity,
                last: std::time::Instant::now(),
            }),
            capacity,
            refill_per_sec,
        }
    }

    /// Block until a token is available, then consume it. The lock is held only
    /// to refill + check the bucket, never across the sleep.
    async fn acquire(&self) {
        loop {
            let wait = {
                let mut s = self.state.lock().await;
                let now = std::time::Instant::now();
                let elapsed = now.duration_since(s.last).as_secs_f64();
                s.tokens = (s.tokens + elapsed * self.refill_per_sec).min(self.capacity);
                s.last = now;
                if s.tokens >= 1.0 {
                    s.tokens -= 1.0;
                    return;
                }
                Duration::from_secs_f64((1.0 - s.tokens) / self.refill_per_sec)
            };
            tokio::time::sleep(wait).await;
        }
    }
}

impl DriveHttp {
    /// Build a new client with default URLs (or env-var overrides) and the given token
    /// provider.
    pub fn new(token_provider: Arc<dyn TokenProvider>) -> Result<Self> {
        let base_url = std::env::var("AIR_DRIVE_DRIVE_BASE_URL")
            .unwrap_or_else(|_| DEFAULT_DRIVE_BASE.to_owned());
        let upload_base_url = std::env::var("AIR_DRIVE_DRIVE_UPLOAD_BASE_URL")
            .unwrap_or_else(|_| DEFAULT_UPLOAD_BASE.to_owned());
        let client = Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| Error::Drive(format!("reqwest client init: {e}")))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                base_url,
                upload_base_url,
                token_provider,
                limiter: RateLimiter::new(RATE_BURST, RATE_REFILL_PER_SEC),
            }),
        })
    }

    /// Explicit constructor — used by tests that prefer not to mutate env vars.
    pub fn with_bases(
        token_provider: Arc<dyn TokenProvider>,
        base_url: impl Into<String>,
        upload_base_url: impl Into<String>,
    ) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| Error::Drive(format!("reqwest client init: {e}")))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                base_url: base_url.into(),
                upload_base_url: upload_base_url.into(),
                token_provider,
                limiter: RateLimiter::new(RATE_BURST, RATE_REFILL_PER_SEC),
            }),
        })
    }

    /// REST base URL the client is currently using (e.g. for diagnostics).
    pub fn base_url(&self) -> &str {
        &self.inner.base_url
    }

    /// Multipart-upload base URL the client is currently using.
    pub fn upload_base_url(&self) -> &str {
        &self.inner.upload_base_url
    }

    // -- public verbs ---------------------------------------------------------

    /// `GET <base>/<path>?<query>` returning the parsed JSON body.
    pub async fn get_json(&self, path: &str, query: &[(&str, &str)]) -> Result<Value> {
        let url = self.url(path);
        self.with_retry(|| async {
            let req = self.inner.client.get(&url).query(query);
            let req = self.with_bearer(req).await?;
            let resp = req.send().await.map_err(map_reqwest)?;
            json_or_err(resp).await
        })
        .await
    }

    /// `GET <base>/<path>?<query>` returning the raw body bytes (binary downloads).
    pub async fn get_bytes(&self, path: &str, query: &[(&str, &str)]) -> Result<Vec<u8>> {
        let url = self.url(path);
        self.with_retry(|| async {
            let req = self.inner.client.get(&url).query(query);
            let req = self.with_bearer(req).await?;
            let resp = req.send().await.map_err(map_reqwest)?;
            bytes_or_err(resp).await
        })
        .await
    }

    /// `POST <base>/<path>?<query>` with a JSON body returning the parsed JSON
    /// response. Used for resource creation (e.g. folder creation in
    /// [`crate::drive::metadata::create_folder`]) that does not involve a multipart
    /// upload — there is no content part, just metadata.
    pub async fn post_json(
        &self,
        path: &str,
        query: &[(&str, &str)],
        body: &Value,
    ) -> Result<Value> {
        let url = self.url(path);
        self.with_retry(|| async {
            let req = self.inner.client.post(&url).query(query).json(body);
            let req = self.with_bearer(req).await?;
            let resp = req.send().await.map_err(map_reqwest)?;
            json_or_err(resp).await
        })
        .await
    }

    /// `PATCH <base>/<path>?<query>` with a JSON body.
    pub async fn patch_json(
        &self,
        path: &str,
        query: &[(&str, &str)],
        body: &Value,
    ) -> Result<Value> {
        let url = self.url(path);
        self.with_retry(|| async {
            let req = self.inner.client.patch(&url).query(query).json(body);
            let req = self.with_bearer(req).await?;
            let resp = req.send().await.map_err(map_reqwest)?;
            json_or_err(resp).await
        })
        .await
    }

    /// `DELETE <base>/<path>`.
    pub async fn delete(&self, path: &str) -> Result<()> {
        let url = self.url(path);
        self.with_retry(|| async {
            let req = self.inner.client.delete(&url);
            let req = self.with_bearer(req).await?;
            let resp = req.send().await.map_err(map_reqwest)?;
            empty_or_err(resp).await
        })
        .await
    }

    /// Ask Drive for something that depends on no item, once: a transient error tells that
    /// Drive cannot be reached or is unavailable.
    pub async fn probe(&self) -> Result<()> {
        empty_or_err(self.get_once("about", &[("fields", "kind")]).await?).await
    }

    /// [`Self::get_json`] without retries, for a caller that asks again later.
    pub async fn get_json_once(&self, path: &str, query: &[(&str, &str)]) -> Result<Value> {
        json_or_err(self.get_once(path, query).await?).await
    }

    async fn get_once(&self, path: &str, query: &[(&str, &str)]) -> Result<reqwest::Response> {
        self.inner.limiter.acquire().await;
        let req = self
            .inner
            .client
            .get(self.url(path))
            .query(query)
            .timeout(ONCE_TIMEOUT);
        let req = self.with_bearer(req).await?;
        req.send().await.map_err(map_reqwest)
    }

    /// `PATCH <upload_base>/files/<file_id>?uploadType=media` — overwrites the
    /// content of an existing remote file while keeping its Drive ID stable.
    /// Body is the raw bytes; `content_type` is sent verbatim. Returns the file
    /// resource Drive sends back.
    pub async fn patch_upload_media(
        &self,
        file_id: &str,
        content_type: &str,
        content: &[u8],
    ) -> Result<Value> {
        let url = format!(
            "{}/files/{file_id}?uploadType=media",
            self.inner.upload_base_url
        );
        let header_value = content_type.to_owned();
        let body = Arc::new(content.to_vec());
        self.with_retry(|| {
            let url = url.clone();
            let header_value = header_value.clone();
            let body = body.clone();
            async move {
                let req = self
                    .inner
                    .client
                    .patch(&url)
                    .header(
                        CONTENT_TYPE,
                        HeaderValue::from_str(&header_value)
                            .map_err(|e| Error::Drive(format!("invalid content-type: {e}")))?,
                    )
                    .body((*body).clone());
                let req = self.with_bearer(req).await?;
                let resp = req.send().await.map_err(map_reqwest)?;
                json_or_err(resp).await
            }
        })
        .await
    }

    /// `PATCH <upload_base>/files/<file_id>?uploadType=resumable` — overwrites the
    /// content of an existing remote file, keeping its Drive ID, by streaming
    /// `source` in chunks. `metadata` is applied along with the content; `fields`
    /// selects what the returned file resource carries.
    ///
    /// Drive swaps the content only once every byte has arrived: a failed or
    /// interrupted upload leaves the remote file untouched.
    pub async fn patch_upload_resumable(
        &self,
        file_id: &str,
        metadata: &Value,
        fields: &str,
        source: &mut tokio::fs::File,
    ) -> Result<Value> {
        let target = (Method::PATCH, format!("files/{file_id}"));
        self.upload_resumable(target, metadata, fields, source, RESUMABLE_CHUNK)
            .await
    }

    /// `POST <upload_base>/files?uploadType=resumable` — [`Self::patch_upload_resumable`] for
    /// a new file, which exists once every byte has arrived. With an `id` in `metadata`, from
    /// [`crate::drive::metadata::generate_id`], Drive answers `409` when it has that file
    /// already.
    pub async fn post_upload_resumable(
        &self,
        metadata: &Value,
        fields: &str,
        source: &mut tokio::fs::File,
    ) -> Result<Value> {
        let target = (Method::POST, "files".to_owned());
        self.upload_resumable(target, metadata, fields, source, RESUMABLE_CHUNK)
            .await
    }

    async fn upload_resumable(
        &self,
        target: (Method, String),
        metadata: &Value,
        fields: &str,
        source: &mut tokio::fs::File,
        chunk_size: u64,
    ) -> Result<Value> {
        let len = source.metadata().await?.len();
        let session = self.open_resumable(&target, metadata, fields, len).await?;

        let mut offset = 0u64;
        // After a failed chunk Drive may hold any prefix of it, so ask how far it
        // got instead of resending blindly.
        let mut query_offset = false;
        let mut failures = 0u32;
        let mut delay = INITIAL_BACKOFF;
        loop {
            self.inner.limiter.acquire().await;
            let step = if query_offset {
                self.put_resumable(&session, Some(format!("bytes */{len}")), Vec::new())
                    .await
            } else {
                let size = chunk_size.min(len - offset);
                let mut chunk = vec![0u8; size as usize];
                source.seek(SeekFrom::Start(offset)).await?;
                source.read_exact(&mut chunk).await?;
                // An empty file has no valid byte range; Drive takes a bare PUT.
                let range =
                    (len > 0).then(|| format!("bytes {offset}-{}/{len}", offset + size - 1));
                self.put_resumable(&session, range, chunk).await
            };
            match step {
                Ok(ResumableStep::Done(file)) => return Ok(file),
                Ok(ResumableStep::Continue(next)) => {
                    let all_sent = len > 0 && next >= len;
                    if next > offset {
                        failures = 0;
                        delay = INITIAL_BACKOFF;
                    } else if !query_offset || all_sent {
                        failures += 1;
                        if failures >= MAX_ATTEMPTS {
                            return Err(Error::Drive(format!(
                                "resumable upload to {} stalled at byte {offset}/{len}",
                                target.1
                            )));
                        }
                    }
                    offset = next;
                    query_offset = all_sent;
                }
                Err(e) if e.is_transient() && failures + 1 < MAX_ATTEMPTS => {
                    failures += 1;
                    tokio::time::sleep(jittered(delay)).await;
                    delay = (delay * 2).min(MAX_BACKOFF);
                    query_offset = true;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Open a resumable session and return its URI.
    async fn open_resumable(
        &self,
        (method, path): &(Method, String),
        metadata: &Value,
        fields: &str,
        len: u64,
    ) -> Result<String> {
        let url = format!("{}/{path}", self.inner.upload_base_url);
        self.with_retry(|| async {
            let req = self
                .inner
                .client
                .request(method.clone(), &url)
                .query(&[("uploadType", "resumable"), ("fields", fields)])
                .header("X-Upload-Content-Length", len)
                .json(metadata);
            let resp = self
                .with_bearer(req)
                .await?
                .send()
                .await
                .map_err(map_reqwest)?;
            let status = resp.status();
            if !status.is_success() {
                return Err(http_error(status, resp.text().await.unwrap_or_default()));
            }
            resp.headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
                .ok_or_else(|| Error::Drive("resumable session has no `Location`".into()))
        })
        .await
    }

    async fn put_resumable(
        &self,
        session: &str,
        range: Option<String>,
        body: Vec<u8>,
    ) -> Result<ResumableStep> {
        let mut req = self
            .inner
            .client
            .put(session)
            .timeout(RESUMABLE_CHUNK_TIMEOUT)
            .body(body);
        if let Some(range) = range {
            req = req.header(CONTENT_RANGE, range);
        }
        let resp = self
            .with_bearer(req)
            .await?
            .send()
            .await
            .map_err(map_reqwest)?;
        if resp.status() == reqwest::StatusCode::PERMANENT_REDIRECT {
            // 308 is "resume incomplete"; `Range: bytes=0-N` is what Drive holds,
            // absent when it holds nothing.
            let next = resp
                .headers()
                .get(RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.rsplit('-').next())
                .and_then(|last| last.parse::<u64>().ok())
                .map_or(0, |last| last + 1);
            return Ok(ResumableStep::Continue(next));
        }
        json_or_err(resp).await.map(ResumableStep::Done)
    }

    /// `POST <upload_base>/files?uploadType=multipart` with a Drive-style
    /// multipart/related body: one JSON metadata part, one binary content part.
    /// Returns the parsed file resource (id, name, size, md5Checksum…).
    pub async fn upload_multipart(
        &self,
        metadata: &Value,
        content_type: &str,
        content: &[u8],
    ) -> Result<Value> {
        let url = format!("{}/files?uploadType=multipart", self.inner.upload_base_url);
        let boundary = format!("air-drive-{:016x}", rand::thread_rng().r#gen::<u64>());
        let body = build_related_body(&boundary, metadata, content_type, content)?;
        let header_value = format!("multipart/related; boundary={boundary}");
        let body = Arc::new(body); // share across retries
        self.with_retry(|| {
            let url = url.clone();
            let header_value = header_value.clone();
            let body = body.clone();
            async move {
                let req = self
                    .inner
                    .client
                    .post(&url)
                    .header(
                        CONTENT_TYPE,
                        HeaderValue::from_str(&header_value).map_err(|e| {
                            Error::Drive(format!("invalid multipart content-type: {e}"))
                        })?,
                    )
                    .body((*body).clone());
                let req = self.with_bearer(req).await?;
                let resp = req.send().await.map_err(map_reqwest)?;
                json_or_err(resp).await
            }
        })
        .await
    }

    // -- internals ------------------------------------------------------------

    fn url(&self, path: &str) -> String {
        let p = path.trim_start_matches('/');
        format!("{}/{p}", self.inner.base_url)
    }

    async fn with_bearer(&self, req: reqwest::RequestBuilder) -> Result<reqwest::RequestBuilder> {
        let token = self.inner.token_provider.token().await?;
        let mut header = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|e| Error::Oauth(format!("invalid bearer token: {e}")))?;
        // Defense in depth: keep the bearer out of any header dump / Debug.
        header.set_sensitive(true);
        Ok(req.header(AUTHORIZATION, header))
    }

    async fn with_retry<F, Fut, T>(&self, mut f: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let mut delay = INITIAL_BACKOFF;
        for attempt in 1..=MAX_ATTEMPTS {
            // Pace every request (including retries — they spend quota too)
            // through the shared token bucket.
            self.inner.limiter.acquire().await;
            match f().await {
                Ok(v) => return Ok(v),
                Err(e) if e.is_transient() && attempt < MAX_ATTEMPTS => {
                    let sleep_for = jittered(delay);
                    tracing::debug!(
                        attempt,
                        retry_in_ms = sleep_for.as_millis() as u64,
                        error = %e,
                        "drive request transient failure; retrying"
                    );
                    tokio::time::sleep(sleep_for).await;
                    delay = (delay * 2).min(MAX_BACKOFF);
                }
                Err(e) => return Err(e),
            }
        }
        // Unreachable: the loop above either returns Ok or hits the last-attempt branch.
        Err(Error::Drive("retry loop exhausted (unreachable)".into()))
    }
}

/// Drive's answer to one request of a resumable upload.
enum ResumableStep {
    /// Every byte arrived; carries the updated file resource.
    Done(Value),
    /// More bytes expected, starting at this offset.
    Continue(u64),
}

// ---------------------------------------------------------------------------
// Response decoding
// ---------------------------------------------------------------------------

async fn json_or_err(resp: reqwest::Response) -> Result<Value> {
    let status = resp.status();
    if status.is_success() {
        let body = resp.bytes().await.map_err(map_reqwest)?;
        return serde_json::from_slice(&body)
            .map_err(|e| Error::Drive(format!("response is not valid JSON: {e}")));
    }
    let body = resp.text().await.unwrap_or_default();
    Err(http_error(status, body))
}

async fn bytes_or_err(resp: reqwest::Response) -> Result<Vec<u8>> {
    let status = resp.status();
    if status.is_success() {
        let bytes = resp.bytes().await.map_err(map_reqwest)?;
        return Ok(bytes.to_vec());
    }
    let body = resp.text().await.unwrap_or_default();
    Err(http_error(status, body))
}

async fn empty_or_err(resp: reqwest::Response) -> Result<()> {
    let status = resp.status();
    if status.is_success() {
        return Ok(());
    }
    let body = resp.text().await.unwrap_or_default();
    Err(http_error(status, body))
}

fn http_error(status: reqwest::StatusCode, body: String) -> Error {
    // Classify auth failures (401) separately from generic Drive errors so the
    // dispatcher / poller can flip the daemon to `blocked` instead of
    // retrying forever. 403 stays on the Drive side because Google uses it
    // for both permission denials and quota / not-allowed-by-policy, which
    // are NOT necessarily fatal auth failures.
    if status == reqwest::StatusCode::UNAUTHORIZED {
        Error::Oauth(format!("HTTP 401: {body}"))
    } else {
        Error::DriveHttp {
            status: status.as_u16(),
            body,
        }
    }
}

fn map_reqwest(e: reqwest::Error) -> Error {
    Error::Network(e.to_string())
}

/// Sleep duration with ±20 % uniform jitter so a fleet of daemons doesn't synchronise
/// retries against the same backend.
fn jittered(base: Duration) -> Duration {
    let ms = base.as_millis() as i64;
    let jitter_range = ms / 5; // 20 %
    let mut rng = rand::thread_rng();
    let delta: i64 = rng.gen_range(-jitter_range..=jitter_range);
    let total = (ms + delta).max(0) as u64;
    Duration::from_millis(total)
}

// ---------------------------------------------------------------------------
// Multipart/related body construction
// ---------------------------------------------------------------------------

/// Build the two-part body Drive expects for `uploadType=multipart`: a JSON metadata
/// part followed by the binary content part, separated by `--<boundary>`.
fn build_related_body(
    boundary: &str,
    metadata: &Value,
    content_type: &str,
    content: &[u8],
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(content.len() + 256);
    let meta_bytes = serde_json::to_vec(metadata)
        .map_err(|e| Error::Drive(format!("metadata serialisation: {e}")))?;
    write_all(&mut out, format!("--{boundary}\r\n").as_bytes());
    write_all(
        &mut out,
        b"Content-Type: application/json; charset=UTF-8\r\n\r\n",
    );
    write_all(&mut out, &meta_bytes);
    write_all(&mut out, b"\r\n");
    write_all(&mut out, format!("--{boundary}\r\n").as_bytes());
    write_all(
        &mut out,
        format!("Content-Type: {content_type}\r\n\r\n").as_bytes(),
    );
    write_all(&mut out, content);
    write_all(&mut out, b"\r\n");
    write_all(&mut out, format!("--{boundary}--\r\n").as_bytes());
    Ok(out)
}

fn write_all(buf: &mut Vec<u8>, src: &[u8]) {
    buf.extend_from_slice(src);
}

// ---------------------------------------------------------------------------
// Headers helper exposed to other modules (e.g. drive::metadata for custom calls)
// ---------------------------------------------------------------------------

/// Return a static map of headers the daemon attaches to every request. Currently
/// empty; reserved for future tracing / User-Agent additions without churning every
/// caller.
pub fn default_headers() -> HashMap<&'static str, &'static str> {
    HashMap::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drive::auth::StaticToken;

    #[test]
    fn url_concatenates_base_and_path() {
        let provider = Arc::new(StaticToken::new("t"));
        let http = DriveHttp::with_bases(provider, "http://x/v3", "http://x/upload").unwrap();
        assert_eq!(http.url("files"), "http://x/v3/files");
        assert_eq!(http.url("/files/abc"), "http://x/v3/files/abc");
    }

    #[tokio::test]
    async fn rate_limiter_bursts_then_paces() {
        // 2-token burst, refilling 10/s (one token per 100 ms).
        let rl = RateLimiter::new(2.0, 10.0);
        let start = std::time::Instant::now();
        rl.acquire().await; // burst 1 — instant
        rl.acquire().await; // burst 2 — instant
        assert!(
            start.elapsed() < Duration::from_millis(50),
            "burst must not pace"
        );
        rl.acquire().await; // bucket empty — must wait ~100 ms for a refill
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(80),
            "third acquire should pace: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "but not stall: {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn a_connection_cut_in_the_middle_of_an_answer_is_tried_again() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            // Each of the two requests is cut once.
            for body in ["{\"id\"", "{\"id\":1}", "{\"id\"", "{\"id\":1}"] {
                let (mut conn, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let _ = conn.read(&mut request).await.unwrap();
                let head = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 8\r\n\r\n";
                conn.write_all(format!("{head}{body}").as_bytes())
                    .await
                    .unwrap();
            }
        });
        let http =
            DriveHttp::with_bases(Arc::new(StaticToken::new("t")), base.clone(), base).unwrap();
        assert_eq!(http.get_json("files/f1", &[]).await.unwrap()["id"], 1);
        assert_eq!(
            http.get_bytes("files/f1", &[]).await.unwrap(),
            b"{\"id\":1}"
        );
    }

    #[test]
    fn build_related_body_round_trips_metadata_and_content() {
        let metadata = serde_json::json!({ "name": "hi.txt", "parents": ["p1"] });
        let body = build_related_body("BND", &metadata, "text/plain", b"hello").unwrap();
        let s = String::from_utf8_lossy(&body);
        assert!(s.contains("--BND\r\n"));
        assert!(s.contains("Content-Type: application/json"));
        assert!(s.contains("\"name\":\"hi.txt\""));
        assert!(s.contains("Content-Type: text/plain"));
        assert!(s.contains("hello"));
        assert!(s.ends_with("--BND--\r\n"));
    }

    #[test]
    fn jittered_stays_within_plus_minus_20_percent() {
        let base = Duration::from_millis(1000);
        for _ in 0..200 {
            let j = jittered(base);
            assert!(j >= Duration::from_millis(800));
            assert!(j <= Duration::from_millis(1200));
        }
    }

    /// Drive's side of a resumable session: stores what it receives, can drop a
    /// connection's worth of bytes, and keeps the `Content-Range` of each request.
    #[derive(Clone, Default)]
    struct Session(Arc<std::sync::Mutex<SessionState>>);

    #[derive(Default)]
    struct SessionState {
        stored: Vec<u8>,
        ranges: Vec<Option<String>>,
        /// 0-based request index answered with a 503 after storing this many bytes.
        fail_at: Option<(usize, usize)>,
    }

    impl wiremock::Respond for Session {
        fn respond(&self, req: &wiremock::Request) -> wiremock::ResponseTemplate {
            use wiremock::ResponseTemplate;
            let mut st = self.0.lock().unwrap();
            let range = req
                .headers
                .get("content-range")
                .map(|v| v.to_str().unwrap().to_owned());
            let index = st.ranges.len();
            st.ranges.push(range.clone());
            if let Some((at, keep)) = st.fail_at
                && at == index
            {
                st.stored.extend_from_slice(&req.body[..keep]);
                return ResponseTemplate::new(503);
            }
            st.stored.extend_from_slice(&req.body);
            let total: usize = range
                .as_deref()
                .and_then(|r| r.rsplit('/').next())
                .map_or(0, |t| t.parse().unwrap());
            if st.stored.len() == total {
                return ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": "f1" }));
            }
            let resp = ResponseTemplate::new(308);
            match st.stored.len() {
                0 => resp,
                n => resp.insert_header("range", format!("bytes=0-{}", n - 1)),
            }
        }
    }

    async fn resumable(
        content: &[u8],
        fail_at: Option<(usize, usize)>,
    ) -> (Result<Value>, Vec<u8>, Vec<Option<String>>) {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::builder().start().await;
        let session = Session::default();
        session.0.lock().unwrap().fail_at = fail_at;
        Mock::given(method("PATCH"))
            .and(path("/files/f1"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("location", format!("{}/session", server.uri())),
            )
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/session"))
            .respond_with(session.clone())
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        std::fs::write(&file, content).unwrap();
        let mut source = tokio::fs::File::open(&file).await.unwrap();
        let http =
            DriveHttp::with_bases(Arc::new(StaticToken::new("t")), server.uri(), server.uri())
                .unwrap();
        let target = (Method::PATCH, "files/f1".to_owned());
        let out = http
            .upload_resumable(target, &serde_json::json!({}), "id", &mut source, 4)
            .await;
        let st = session.0.lock().unwrap();
        (out, st.stored.clone(), st.ranges.clone())
    }

    #[tokio::test]
    async fn resumable_upload_sends_every_chunk_in_order() {
        let (out, stored, ranges) = resumable(b"0123456789", None).await;
        assert_eq!(out.unwrap()["id"], "f1");
        assert_eq!(stored, b"0123456789");
        assert_eq!(
            ranges,
            ["bytes 0-3/10", "bytes 4-7/10", "bytes 8-9/10"].map(|r| Some(r.to_owned()))
        );
    }

    #[tokio::test]
    async fn resumable_upload_resumes_from_the_offset_drive_reports() {
        let (out, stored, ranges) = resumable(b"0123456789", Some((1, 2))).await;
        assert_eq!(out.unwrap()["id"], "f1");
        assert_eq!(stored, b"0123456789");
        assert_eq!(
            ranges,
            ["bytes 0-3/10", "bytes 4-7/10", "bytes */10", "bytes 6-9/10",]
                .map(|r| Some(r.to_owned()))
        );
    }

    #[tokio::test]
    async fn resumable_upload_of_an_empty_file_sends_no_range() {
        let (out, stored, ranges) = resumable(b"", None).await;
        assert_eq!(out.unwrap()["id"], "f1");
        assert!(stored.is_empty());
        assert_eq!(ranges, [None]);
    }
}
