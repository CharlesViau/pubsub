use tokio::io::{AsyncWrite, AsyncWriteExt};

#[derive(Clone, Default)]
pub(super) enum Response {
    #[default]
    Json,
    Chunked,
    Redirect(String),
}

impl Response {
    pub(super) async fn write(
        &self,
        stream: &mut (impl AsyncWrite + Unpin),
        status: &str,
        body: &str,
    ) {
        let response = match self {
            Self::Json => format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ),
            Self::Chunked => format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:X}\r\n{body}\r\n0\r\n\r\n",
                body.len()
            ),
            Self::Redirect(location) => format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            ),
        };
        let _ = stream.write_all(response.as_bytes()).await;
    }
}
