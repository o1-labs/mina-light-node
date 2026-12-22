use std::future::Future;
use std::pin::pin;
use std::time::Duration;

/// Runs `future`, polling it again every `every` even when nothing wakes it.
///
/// yamux 0.12 misses a wakeup: when a FIN arrives in a window-update frame, which is how
/// go-yamux, and so a Mina daemon, closes its half of a stream, it marks the stream
/// half-closed but wakes only the stream's writer. A reader waiting for that end is not told
/// until something else polls it. yamux 0.13 wakes the reader too; libp2p 0.53 still uses
/// 0.12.
pub(crate) async fn repolled<F: Future>(future: F, every: Duration) -> F::Output {
    let mut future = pin!(future);
    let mut tick = tokio::time::interval(every);
    loop {
        tokio::select! {
            output = &mut future => return output,
            _ = tick.tick() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use super::*;

    /// Ready from its second poll on, but never wakes anyone: a missed wakeup.
    struct ReadyUnannounced {
        polled: bool,
    }

    impl Future for ReadyUnannounced {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            if self.polled {
                return Poll::Ready(());
            }
            self.polled = true;
            Poll::Pending
        }
    }

    /// What a forwarded stream did before: it ended only when the 15-minute limit's own
    /// timer polled it again, and then cleanly, as the limit polls the future first.
    #[tokio::test(start_paused = true)]
    async fn a_missed_wakeup_leaves_a_future_waiting_until_a_timer_polls_it() {
        let started = tokio::time::Instant::now();
        let limit = Duration::from_secs(15 * 60);
        let waited = tokio::time::timeout(limit, ReadyUnannounced { polled: false }).await;
        assert!(waited.is_ok());
        assert_eq!(started.elapsed(), limit);
    }

    #[tokio::test(start_paused = true)]
    async fn finishes_a_future_nothing_wakes_within_one_period() {
        let started = tokio::time::Instant::now();
        repolled(ReadyUnannounced { polled: false }, Duration::from_secs(5)).await;
        assert!(started.elapsed() <= Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn returns_what_the_future_gives() {
        let output = repolled(async { 7 }, Duration::from_secs(5)).await;
        assert_eq!(output, 7);
    }
}
