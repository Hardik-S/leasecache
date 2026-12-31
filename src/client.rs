//! A connection to the cache server, one request at a time.

use crate::cache::{Lookup, Stats, Token};
use crate::proto::{Request, decode_lookup, decode_lookups, decode_stats};
use fl_server::frame;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

/// Any call can fail, and none is retried: the cache may be down, and what
/// to do without it is the caller's to decide. The next call connects again.
pub struct CacheClient {
    addr: SocketAddr,
    conn: Option<(TcpStream, Duration)>,
    /// How long to wait for a connection, and then for an answer.
    pub timeout: Duration,
}

impl CacheClient {
    pub fn new(addr: SocketAddr) -> CacheClient {
        CacheClient {
            addr,
            conn: None,
            timeout: Duration::from_millis(200),
        }
    }

    pub fn get(&mut self, key: &[u8]) -> io::Result<Lookup> {
        self.get_waiting(key, Duration::ZERO)
    }

    /// Like `get`, but if someone else is fetching the key, the server holds
    /// the answer back for up to `wait` and gives the value once it is there
    /// (L8). `wait` is cut to half of `timeout`, so that a server that is
    /// only waiting isn't taken for one that is down.
    pub fn get_waiting(&mut self, key: &[u8], wait: Duration) -> io::Result<Lookup> {
        let wait = wait.min(self.timeout / 2).as_millis() as u32;
        let answer = self.call(&Request::Get(key.to_vec(), wait))?;
        decode_lookup(&answer).ok_or_else(bad_answer)
    }

    /// What `get` says for each key, in one round trip. The answer is
    /// shorter than `keys` if the values are too big for one.
    pub fn get_many(&mut self, keys: Vec<Vec<u8>>) -> io::Result<Vec<Lookup>> {
        let asked = keys.len();
        let answer = self.call(&Request::GetMany(keys))?;
        decode_lookups(&answer)
            .filter(|found| found.len() <= asked)
            .ok_or_else(bad_answer)
    }

    /// Whether the value was taken (see `Cache::fill`).
    pub fn fill(&mut self, key: &[u8], token: Token, value: &[u8]) -> io::Result<bool> {
        let taken = self.fill_many(vec![(key.to_vec(), token, value.to_vec())])?;
        Ok(taken == [true])
    }

    /// `fill` for each key, in one round trip.
    pub fn fill_many(&mut self, fills: Vec<(Vec<u8>, Token, Vec<u8>)>) -> io::Result<Vec<bool>> {
        let asked = fills.len();
        let answer = self.call(&Request::Fill(fills))?;
        if answer.len() != asked || answer.iter().any(|&taken| taken > 1) {
            return Err(bad_answer());
        }
        Ok(answer.iter().map(|&taken| taken == 1).collect())
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.yes_or_no(&Request::Set(key.to_vec(), value.to_vec()))
            .map(drop)
    }

    pub fn delete(&mut self, keys: Vec<Vec<u8>>) -> io::Result<()> {
        self.yes_or_no(&Request::Delete(keys)).map(drop)
    }

    /// Deletes the keys that the database's log says were written up to index
    /// `upto`, and has the cache remember that it got that far.
    pub fn follow(&mut self, upto: u64, keys: Vec<Vec<u8>>) -> io::Result<()> {
        self.yes_or_no(&Request::Follow(upto, keys)).map(drop)
    }

    /// Up to which index of the log the cache has had the deletes.
    pub fn followed(&mut self) -> io::Result<u64> {
        let answer = self.call(&Request::Followed)?;
        let index = answer.try_into().map_err(|_| bad_answer())?;
        Ok(u64::from_le_bytes(index))
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.yes_or_no(&Request::Flush).map(drop)
    }

    pub fn stats(&mut self) -> io::Result<Stats> {
        let answer = self.call(&Request::Stats)?;
        decode_stats(&answer).ok_or_else(bad_answer)
    }

    fn yes_or_no(&mut self, request: &Request) -> io::Result<bool> {
        match self.call(request)?[..] {
            [0] => Ok(false),
            [1] => Ok(true),
            _ => Err(bad_answer()),
        }
    }

    fn call(&mut self, request: &Request) -> io::Result<Vec<u8>> {
        // Out of `self` until it has answered: after a timeout, a late answer
        // must not be taken for the answer to the next request.
        let (mut conn, previous) = match self.conn.take() {
            Some((conn, timeout)) => (conn, Some(timeout)),
            None => {
                let conn = TcpStream::connect_timeout(&self.addr, self.timeout)?;
                conn.set_nodelay(true)?;
                (conn, None)
            }
        };
        if previous != Some(self.timeout) {
            conn.set_read_timeout(Some(self.timeout))?;
            conn.set_write_timeout(Some(self.timeout))?;
        }
        frame::write(&mut conn, &request.encode())?;
        let answer = frame::read(&mut conn)?.ok_or(io::ErrorKind::UnexpectedEof)?;
        self.conn = Some((conn, self.timeout));
        Ok(answer)
    }
}

fn bad_answer() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "bad answer from the cache")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn changing_timeout_updates_an_open_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = CacheClient::new(listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            for _ in 0..2 {
                assert!(frame::read(&mut stream).unwrap().is_some());
                frame::write(&mut stream, &[1]).unwrap();
            }
        });
        client.flush().unwrap();
        client.timeout = Duration::from_secs(2);
        client.flush().unwrap();
        server.join().unwrap();
        let (conn, _) = client.conn.unwrap();
        assert_eq!(conn.read_timeout().unwrap(), Some(client.timeout));
        assert_eq!(conn.write_timeout().unwrap(), Some(client.timeout));
    }
}
