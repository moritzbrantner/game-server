use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use wtransport::Identity;
use wtransport::tls::Sha256Digest;

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

pub(crate) struct TestDirectory(PathBuf);
impl TestDirectory {
    pub(crate) fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "game-server-test-{}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
    /// Writes a loopback TLS identity; returns its hash, certificate path and key path.
    pub(crate) async fn self_signed_identity(&self) -> (Sha256Digest, PathBuf, PathBuf) {
        let identity = Identity::self_signed(["localhost", "127.0.0.1"]).unwrap();
        let chain = identity.certificate_chain();
        let (certificate, key) = (self.0.join("cert.pem"), self.0.join("key.pem"));
        chain.store_pemfile(&certificate).await.unwrap();
        let private_key = identity.private_key();
        private_key.store_secret_pemfile(&key).await.unwrap();
        (chain.as_slice()[0].hash(), certificate, key)
    }
}
impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The whole response of a loopback server to one GET request.
pub(crate) async fn http_get(port: u16, path: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    stream
        .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}
