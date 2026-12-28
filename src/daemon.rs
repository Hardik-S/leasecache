//! Deletes from the cache every key that faultline's log says was written
//! (L5), for the writers that died, or lost their delete, on the way.

use crate::client::CacheClient;
use fl_kv::Changes;
use fl_server::tail::Tail;
use std::io;
use std::time::Duration;

/// How long to wait when the log has nothing new. A value that a dead writer
/// left stays for about half of this on average, on top of the commit reaching
/// the node the daemon asks (docs/staleness.md).
pub const IDLE: Duration = Duration::from_millis(5);

pub struct Daemon {
    tail: Tail,
    cache: CacheClient,
    /// Every key written up to this log index has been deleted. `None` until
    /// the cache has said where to go on from.
    done: Option<u64>,
}

impl Daemon {
    /// Goes on from where the cache was last brought up to (L11).
    pub fn new(tail: Tail, cache: CacheClient) -> Daemon {
        Daemon {
            tail,
            cache,
            done: None,
        }
    }

    /// Deals with one batch of the log. Returns whether there was one, so
    /// the caller knows to wait a little if not. After an error the same
    /// batch comes again on the next call.
    pub fn step(&mut self) -> io::Result<bool> {
        let done = match self.done {
            Some(done) => done,
            None => *self.done.insert(self.cache.followed()?),
        };
        let upto = match self.tail.poll(done)? {
            Changes::Keys { upto, keys } => {
                if upto > done {
                    self.cache.follow(upto, keys)?;
                }
                upto
            }
            // Which keys were written is lost, so all of them may have been.
            Changes::Compacted { upto } => {
                self.cache.flush()?;
                self.cache.follow(upto, vec![])?;
                upto
            }
        };
        self.done = Some(upto);
        Ok(upto > done)
    }
}
