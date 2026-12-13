//! Segment worker - downloads a single segment to a temporary file
//!
//! Each segment worker is independent and writes to its own temp file.
//! On completion, all segment files are merged into the final file.

use crate::engine::rate_limiter::RateLimiter;
use crate::engine::persistence::DownloadDatabase;
use crate::error::DlmanError;
use dlman_types::{CoreEvent, Segment};
use futures::StreamExt;
use reqwest::Client;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::fs::OpenOptions;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::broadcast;
use tracing::{debug, info};
use uuid::Uuid;

/// Result of a segment download
pub struct SegmentResult {
    /// Path to the downloaded segment file
    pub path: PathBuf,
    /// Total size discovered during download (if previously unknown)
    pub discovered_size: Option<u64>,
}

/// A segment worker that downloads a byte range to a temporary file
pub struct SegmentWorker {
    download_id: Uuid,
    segment: Segment,
    url: String,
    temp_file_path: PathBuf,
    client: Client,
    rate_limiter: RateLimiter,
    db: DownloadDatabase,
    event_tx: broadcast::Sender<CoreEvent>,
    paused: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    downloaded_bytes: Arc<AtomicU64>,
    /// Optional credentials for authenticated downloads
    credentials: Option<(String, String)>, // (username, password)
    /// Optional browser cookies for session-based authentication
    cookies: Option<String>,
}

impl SegmentWorker {
    /// Create a new segment worker
    pub fn new(
        download_id: Uuid,
        segment: Segment,
        url: String,
        temp_dir: PathBuf,
        client: Client,
        rate_limiter: RateLimiter,
        db: DownloadDatabase,
        event_tx: broadcast::Sender<CoreEvent>,
        paused: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
        downloaded_bytes: Arc<AtomicU64>,
    ) -> Self {
        let temp_file_path = temp_dir.join(format!(
            "{}_segment_{}.part",
            download_id, segment.index
        ));
        
        Self {
            download_id,
            segment,
            url,
            temp_file_path,
            client,
            rate_limiter,
            db,
            event_tx,
            paused,
            cancelled,
            downloaded_bytes,
            credentials: None,
            cookies: None,
        }
    }
    
    /// Create a new segment worker with credentials and cookies
    pub fn new_with_credentials(
        download_id: Uuid,
        segment: Segment,
        url: String,
        temp_dir: PathBuf,
        client: Client,
        rate_limiter: RateLimiter,
        db: DownloadDatabase,
        event_tx: broadcast::Sender<CoreEvent>,
        paused: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
        downloaded_bytes: Arc<AtomicU64>,
        credentials: Option<(String, String)>,
        cookies: Option<String>,
    ) -> Self {
        let temp_file_path = temp_dir.join(format!(
            "{}_segment_{}.part",
            download_id, segment.index
        ));
        
        Self {
            download_id,
            segment,
            url,
            temp_file_path,
            client,
            rate_limiter,
            db,
            event_tx,
            paused,
            cancelled,
            downloaded_bytes,
            credentials,
            cookies,
        }
    }
    
    /// Run the segment download
    pub async fn run(mut self) -> Result<SegmentResult, DlmanError> {
        info!(
            "Starting segment {} for download {} (bytes {}-{})",
            self.segment.index, self.download_id, self.segment.start, self.segment.end
        );
        
        // Track if we discover the total size during download
        let mut discovered_size: Option<u64> = None;
        
        // Check if segment is already complete
        if self.segment.complete {
            info!("Segment {} already complete", self.segment.index);
            return Ok(SegmentResult {
                path: self.temp_file_path,
                discovered_size: None,
            });
        }
        
        // Open or create temp file
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .open(&self.temp_file_path)
            .await?;
        
        // Check existing file size for resume
        // For unknown size segments, we always resume from whatever we have
        let existing_size = file.metadata().await?.len();
        if existing_size > 0 {
            // For unknown size, always resume; for known size, only if within bounds
            if self.segment.is_unknown_size() || existing_size <= self.segment.size() {
                self.segment.downloaded = existing_size;
                file.seek(std::io::SeekFrom::Start(existing_size)).await?;
                info!(
                    "Resuming segment {} from byte {}",
                    self.segment.index, existing_size
                );
            } else {
                // The leftover file is larger than the segment it should hold, so it is
                // stale/corrupt. Start over; otherwise the old tail would survive the
                // overwrite and end up inside the merged file.
                info!(
                    "Segment {} temp file ({} bytes) exceeds segment size, restarting",
                    self.segment.index, existing_size
                );
                file.set_len(0).await?;
                file.seek(std::io::SeekFrom::Start(0)).await?;
                self.segment.downloaded = 0;
            }
        }
        
        // Calculate actual byte range to download
        let start_byte = self.segment.start + self.segment.downloaded;
        let end_byte = self.segment.end;
        let unknown_size = end_byte == u64::MAX;
        
        // For unknown size, we don't know if we're done until the stream ends
        // The range is inclusive (`end` is the last byte), so the segment is only done
        // once we are PAST `end`. `>=` skipped the last byte of a resumed segment and
        // never downloaded 1-byte files at all.
        if !unknown_size && start_byte > end_byte {
            // Already complete
            self.segment.complete = true;
            self.db
                .update_segment_progress(
                    self.download_id,
                    self.segment.index,
                    self.segment.downloaded,
                    true,
                )
                .await?;
            return Ok(SegmentResult {
                path: self.temp_file_path,
                discovered_size: None,
            });
        }
        
        // Build HTTP request
        // For unknown size (end = MAX), use open-ended range "bytes=N-"
        // For known size, use "bytes=N-M"
        let mut request = if unknown_size {
            if start_byte == 0 {
                // No resume, just download from the beginning
                self.client.get(&self.url)
            } else {
                // Resume from start_byte with open-ended range
                self.client
                    .get(&self.url)
                    .header("Range", format!("bytes={}-", start_byte))
            }
        } else {
            // Known size, use specific range
            let range_header = format!("bytes={}-{}", start_byte, end_byte);
            debug!("Segment {} requesting range: {}", self.segment.index, range_header);
            self.client.get(&self.url).header("Range", range_header)
        };
        
        // Apply credentials if available (HTTP Basic Auth)
        if let Some((ref username, ref password)) = self.credentials {
            request = request.basic_auth(username, Some(password));
        }
        
        // Apply browser cookies if available (session-based auth)
        if let Some(ref cookies) = self.cookies {
            request = request.header(reqwest::header::COOKIE, cookies);
        }
        
        let response = request.send().await?;
        
        // Check response status
        let status = response.status();
        if status.as_u16() == 401 || status.as_u16() == 403 {
            // Authentication required - extract domain for credential lookup
            let domain = url::Url::parse(&self.url)
                .ok()
                .and_then(|u| u.host_str().map(|h| h.to_string()))
                .unwrap_or_else(|| "unknown".to_string());
            
            return Err(DlmanError::AuthenticationRequired {
                domain,
                url: self.url.clone(),
                status: status.as_u16(),
            });
        }
        if !status.is_success() && status.as_u16() != 206 {
            return Err(DlmanError::ServerError {
                status: status.as_u16(),
                message: format!("Failed to download segment {}", self.segment.index),
            });
        }
        
        // We sent a Range header whenever the size is known or we are resuming. A server
        // that ignores it answers `200 OK` with the WHOLE file. Writing that into a
        // segment silently corrupts the download, so handle it explicitly.
        let range_requested = !unknown_size || start_byte > 0;
        if range_requested && status.as_u16() != 206 {
            if self.segment.start != 0 {
                return Err(DlmanError::ServerError {
                    status: status.as_u16(),
                    message: format!(
                        "Server ignored the Range header for segment {}; it cannot be downloaded in parts or resumed",
                        self.segment.index
                    ),
                });
            }
            // The body starts at byte 0, which is where this segment starts. Discard any
            // partial data and take the stream from the beginning.
            if self.segment.downloaded > 0 {
                info!(
                    "Server ignored Range on resume for segment {}, restarting it from 0",
                    self.segment.index
                );
                let discarded = self.segment.downloaded;
                let _ = self.downloaded_bytes.fetch_update(Ordering::AcqRel, Ordering::Acquire, |v| {
                    Some(v.saturating_sub(discarded))
                });
                self.segment.downloaded = 0;
                file.set_len(0).await?;
                file.seek(std::io::SeekFrom::Start(0)).await?;
            }
        }
        let start_byte = self.segment.start + self.segment.downloaded;
        // Never write past the end of the segment, even if the server sends more bytes
        // than requested (e.g. a 200 with the full file for the first segment).
        let max_bytes = if unknown_size { u64::MAX } else { self.segment.size() };

        // If we have unknown size, try to detect it from response headers
        if unknown_size {
            // Try Content-Range first (for 206 responses): "bytes 0-X/12345"
            if let Some(content_range) = response.headers().get(reqwest::header::CONTENT_RANGE) {
                if let Ok(range_str) = content_range.to_str() {
                    if let Some(total) = range_str.split('/').last() {
                        if total != "*" {
                            if let Ok(total_size) = total.parse::<u64>() {
                                info!("Got total size from Content-Range: {} bytes", total_size);
                                self.segment.end = total_size.saturating_sub(1);
                                discovered_size = Some(total_size);
                            }
                        }
                    }
                }
            }
            
            // Try Content-Length for 200 OK responses (full content)
            if self.segment.end == u64::MAX {
                if let Some(content_length) = response.headers().get(reqwest::header::CONTENT_LENGTH) {
                    if let Ok(len_str) = content_length.to_str() {
                        if let Ok(len) = len_str.parse::<u64>() {
                            // If resuming, add existing downloaded to get total
                            let total = if start_byte > 0 { start_byte + len } else { len };
                            info!("Got total size from Content-Length: {} bytes", total);
                            self.segment.end = total.saturating_sub(1);
                            discovered_size = Some(total);
                        }
                    }
                }
            }
        }
        
        // Stream and write chunks
        let mut stream = response.bytes_stream();
        let mut last_db_update = tokio::time::Instant::now();
        let mut last_event_emit = tokio::time::Instant::now();
        
        while let Some(chunk_result) = stream.next().await {
            // Check cancellation first
            if self.cancelled.load(Ordering::Acquire) {
                info!("Segment {} cancelled", self.segment.index);
                self.save_progress().await?;
                return Err(DlmanError::Cancelled);
            }
            
            // Check pause - save progress and return Paused error
            // This allows the HTTP connection to be closed and resumed later
            if self.paused.load(Ordering::Acquire) {
                info!("Segment {} paused", self.segment.index);
                self.save_progress().await?;
                return Err(DlmanError::Paused);
            }
            
            let mut chunk = chunk_result?;
            let remaining = max_bytes.saturating_sub(self.segment.downloaded);
            if remaining == 0 {
                break; // segment is full; ignore any surplus bytes
            }
            if chunk.len() as u64 > remaining {
                chunk.truncate(remaining as usize);
            }
            let chunk_len = chunk.len() as u64;
            
            // Apply rate limiting
            self.rate_limiter.acquire(chunk_len).await;
            
            // Write to temp file
            file.write_all(&chunk).await?;
            
            // Update progress atomically
            self.segment.downloaded += chunk_len;
            self.downloaded_bytes.fetch_add(chunk_len, Ordering::AcqRel);
            
            // Emit segment progress event every 300ms (throttled, not per-chunk)
            if last_event_emit.elapsed().as_millis() >= 300 {
                let _ = self.event_tx.send(CoreEvent::SegmentProgress {
                    download_id: self.download_id,
                    segment_index: self.segment.index,
                    downloaded: self.segment.downloaded,
                });
                last_event_emit = tokio::time::Instant::now();
            }
            
            // Periodically save to database (every 2 seconds)
            if last_db_update.elapsed().as_secs() >= 2 {
                self.save_progress().await?;
                last_db_update = tokio::time::Instant::now();
            }
        }
        
        // Flush and sync to disk
        file.flush().await?;
        file.sync_all().await?;
        
        // Mark segment as complete
        self.segment.complete = true;
        self.save_progress().await?;
        
        info!(
            "Segment {} complete ({} bytes)",
            self.segment.index, self.segment.downloaded
        );
        
        Ok(SegmentResult {
            path: self.temp_file_path,
            discovered_size,
        })
    }
    
    /// Save progress to database
    async fn save_progress(&self) -> Result<(), DlmanError> {
        self.db
            .update_segment_progress(
                self.download_id,
                self.segment.index,
                self.segment.downloaded,
                self.segment.complete,
            )
            .await?;
        
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    /// Tiny HTTP server. `honor_range == false` mimics a server that ignores `Range`
    /// and always answers `200 OK` with the whole body.
    async fn serve(body: Vec<u8>, honor_range: bool) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { return };
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_lowercase();
                    let range = req.lines().find_map(|l| l.strip_prefix("range: bytes="));
                    let (status, slice, extra) = match (range, honor_range) {
                        (Some(r), true) => {
                            let (a, b) = r.trim().split_once('-').unwrap();
                            let a: usize = a.parse().unwrap();
                            let b: usize = b.parse().unwrap_or(body.len() - 1);
                            (
                                "206 Partial Content",
                                body[a..=b.min(body.len() - 1)].to_vec(),
                                format!("Content-Range: bytes {}-{}/{}\r\n", a, b, body.len()),
                            )
                        }
                        _ => ("200 OK", body.clone(), String::new()),
                    };
                    let head = format!(
                        "HTTP/1.1 {}\r\nContent-Length: {}\r\n{}Connection: close\r\n\r\n",
                        status,
                        slice.len(),
                        extra
                    );
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(&slice).await;
                });
            }
        });
        format!("http://{}/f.bin", addr)
    }

    async fn run_segment(url: String, seg: Segment, pre: Option<Vec<u8>>) -> Result<Vec<u8>, DlmanError> {
        let dir = tempfile_dir();
        let id = Uuid::new_v4();
        let db = DownloadDatabase::new(dir.join("t.db")).await.unwrap();
        if let Some(pre) = pre {
            std::fs::write(dir.join(format!("{}_segment_{}.part", id, seg.index)), pre).unwrap();
        }
        let (tx, _rx) = broadcast::channel(16);
        let w = SegmentWorker::new(
            id,
            seg,
            url,
            dir.clone(),
            Client::new(),
            RateLimiter::unlimited(),
            db,
            tx,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let res = w.run().await?;
        Ok(std::fs::read(res.path).unwrap())
    }

    fn tempfile_dir() -> PathBuf {
        let d = std::env::temp_dir().join(format!("dlman-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn data(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i % 251) as u8).collect()
    }

    #[tokio::test]
    async fn one_byte_file_is_actually_downloaded() {
        let body = data(1);
        let url = serve(body.clone(), true).await;
        let got = run_segment(url, Segment::new(0, 0, 0), None).await.unwrap();
        assert_eq!(got, body);
    }

    #[tokio::test]
    async fn resume_with_one_byte_left_fetches_the_last_byte() {
        let body = data(100);
        let url = serve(body.clone(), true).await;
        let got = run_segment(url, Segment::new(0, 0, 99), Some(body[..99].to_vec())).await.unwrap();
        assert_eq!(got, body);
    }

    #[tokio::test]
    async fn server_ignoring_range_does_not_corrupt_first_segment() {
        let body = data(1000);
        let url = serve(body.clone(), false).await;
        // first half of the file; server returns all 1000 bytes with 200
        let got = run_segment(url, Segment::new(0, 0, 499), None).await.unwrap();
        assert_eq!(got, body[..500].to_vec());
    }

    #[tokio::test]
    async fn server_ignoring_range_fails_later_segments_instead_of_corrupting() {
        let body = data(1000);
        let url = serve(body, false).await;
        let err = run_segment(url, Segment::new(1, 500, 999), None).await.unwrap_err();
        assert!(matches!(err, DlmanError::ServerError { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn oversized_stale_part_file_is_discarded() {
        let body = data(100);
        let url = serve(body.clone(), true).await;
        let got = run_segment(url, Segment::new(0, 0, 99), Some(vec![9u8; 500])).await.unwrap();
        assert_eq!(got, body);
    }
}
