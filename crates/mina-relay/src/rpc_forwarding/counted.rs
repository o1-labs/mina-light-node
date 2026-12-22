use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use libp2p::futures::AsyncRead;
use pin_project_lite::pin_project;
use prometheus_client::metrics::counter::Counter;

pin_project! {
    /// A reader that adds every byte it reads to a counter, as it reads them: a long
    /// stream shows up while it runs, and a stream that fails still counts what it carried.
    pub(crate) struct Counted<R> {
        #[pin]
        inner: R,
        bytes: Counter,
    }
}

impl<R> Counted<R> {
    pub(crate) fn new(inner: R, bytes: Counter) -> Self {
        Self { inner, bytes }
    }
}

impl<R: AsyncRead> AsyncRead for Counted<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.project();
        let read = this.inner.poll_read(cx, buf);
        if let Poll::Ready(Ok(n)) = &read {
            this.bytes.inc_by(*n as u64);
        }
        read
    }
}

#[cfg(test)]
mod tests {
    use libp2p::futures::AsyncReadExt;

    use super::*;

    #[tokio::test]
    async fn counts_what_it_reads() {
        let bytes = Counter::default();
        let mut reader = Counted::new(&b"twelve bytes"[..], bytes.clone());
        let mut read = Vec::new();
        reader.read_to_end(&mut read).await.unwrap();
        assert_eq!(read, b"twelve bytes");
        assert_eq!(bytes.get(), 12);
    }
}
