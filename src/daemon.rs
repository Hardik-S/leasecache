//! Deletes from the cache every key that faultline's log says was written
//! (L5), for the writers that died, or lost their delete, on the way.

use crate::client::CacheClient;
use fl_kv::Changes;
use fl_server::tail::Tail;
use std::io;

pub struct Daemon {
    tail: Tail,
    cache: CacheClient,
    /// Every key written up to this log index has been deleted.
    done: u64,
}

impl Daemon {
    /// Starts from the oldest log entry, as nobody knows which deletes the
    /// cache has had. Deleting a key too often only costs a miss.
    pub fn new(tail: Tail, cache: CacheClient) -> Daemon {
        Daemon {
            tail,
            cache,
            done: 0,
        }
    }

    /// Deals with one batch of the log. Returns whether there was one, so
    /// the caller knows to wait a little if not. After an error the same
    /// batch comes again on the next call.
    pub fn step(&mut self) -> io::Result<bool> {
        let upto = match self.tail.poll(self.done)? {
            Changes::Keys { upto, keys } => {
                if !keys.is_empty() {
                    self.cache.delete(keys)?;
                }
                upto
            }
            // Which keys were written is lost, so all of them may have been.
            Changes::Compacted { upto } => {
                self.cache.flush()?;
                upto
            }
        };
        let moved = upto > self.done;
        self.done = upto;
        Ok(moved)
    }
}
