use std::io;
use std::time::{Duration, Instant};

use libp2p::futures::{future, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::{repolled, Counted, HeldStream, RpcPair};
use crate::metrics::{RpcMetrics, StreamDirection};

/// The longest a forwarded RPC stream may stay open. Daemons heartbeat an open RPC stream
/// every 10 s and give up after 120 s without one, so this only ends a stream that keeps
/// heartbeating without end.
const MAX_STREAM_LIFETIME: Duration = Duration::from_secs(15 * 60);

/// How often the copies are polled again although nothing woke them, so that a full node
/// closing its half is seen within this long: see [`repolled`].
const REPOLL_EVERY: Duration = Duration::from_secs(5);

/// Copy bytes both ways between the private peer's stream and the full node's. When one
/// side finishes sending, close the other side's writing half, so it sees the end too.
/// When either side fails, drop both streams. `metrics` count the bytes as they pass, and
/// how long the stream stayed open.
pub(crate) async fn pipe(pair: RpcPair, metrics: RpcMetrics) {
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
    let counted =
        |reader, direction| Counted::new(reader, metrics.bytes.get_or_create(&direction).clone());
    let both_ways = future::try_join(
        copy_then_close(
            counted(private_read, StreamDirection::ToFullNode),
            upstream_write,
        ),
        copy_then_close(
            counted(upstream_read, StreamDirection::ToPrivatePeer),
            private_write,
        ),
    );
    let both_ways = repolled(both_ways, REPOLL_EVERY);
    metrics.open_streams.inc();
    let opened = Instant::now();
    match tokio::time::timeout(MAX_STREAM_LIFETIME, both_ways).await {
        Ok(Ok(((), ()))) => {}
        Ok(Err(e)) => log::debug!("forwarded RPC stream to {upstream} ended: {e}"),
        Err(_) => log::warn!("forwarded RPC stream to {upstream} hit its time limit"),
    }
    metrics
        .stream_seconds
        .observe(opened.elapsed().as_secs_f64());
    metrics.open_streams.dec();
}

async fn copy_then_close(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
) -> io::Result<()> {
    libp2p::futures::io::copy(&mut reader, &mut writer).await?;
    writer.close().await
}
