//! Keeping the node connected to its configured peers, the seeds, without wearing them out:
//! a seed that refuses the node, or soon hangs up, is left alone for longer each time.

mod seed;
mod seed_dialer;
#[cfg(test)]
mod tests;

pub(crate) use seed_dialer::SeedDialer;
