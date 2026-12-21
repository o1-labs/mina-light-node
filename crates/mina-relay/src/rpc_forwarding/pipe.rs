use std::io;
use std::time::Duration;

use libp2p::futures::{future, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::{HeldStream, RpcPair};

/// The longest a forwarded RPC stream may stay open. Daemons heartbeat an open RPC stream
/// every 10 s and give up after 120 s without one, so this only ends a stream that keeps
/// heartbeating without end.
const MAX_STREAM_LIFETIME: Duration = Duration::from_secs(15 * 60);

/// Copy bytes both ways between the private peer's stream and the full node's. When one
/// side finishes sending, close the other side's writing half, so it sees the end too.
/// When either side fails, drop both streams.
pub(crate) async fn pipe(pair: RpcPair) {
    let RpcPair {
        from_private:
            HeldStream {
                stream: from_private,
                hold: _private_hold,
            },
        to_upstream:
            HeldStream {
                stream: to_upstream,
                hold: _upstream_hold,
            },
        upstream,
    } = pair;
    let (private_read, private_write) = from_private.split();
    let (upstream_read, upstream_write) = to_upstream.split();
    let both_ways = future::try_join(
        copy_then_close(private_read, upstream_write),
        copy_then_close(upstream_read, private_write),
    );
    match tokio::time::timeout(MAX_STREAM_LIFETIME, both_ways).await {
        Ok(Ok(((), ()))) => {}
        Ok(Err(e)) => log::debug!("forwarded RPC stream to {upstream} ended: {e}"),
        Err(_) => log::debug!("forwarded RPC stream to {upstream} hit its time limit"),
    }
}

async fn copy_then_close(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
) -> io::Result<()> {
    libp2p::futures::io::copy(&mut reader, &mut writer).await?;
    writer.close().await
}
