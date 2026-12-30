//! What a client and the cache server say to each other. Each request and
//! each answer is one of faultline's frames (`len: u32 LE | payload`).
//!
//! Requests, with `key` as `len: u32 LE | bytes`:
//! - `0 | wait: u32 LE | key`: get. Answered with `0 | value`, `1 | token:
//!   u64 LE` for a miss with a lease, `2` for wait, or `3 | value` for wait,
//!   with the stale value. The server holds back a wait for up to `wait`
//!   milliseconds, in case the key is filled (L8).
//! - `1 | (token: u64 LE | key | value)*`: fill, here with `value` written as
//!   a key is. Answered with a byte for each: `1` if taken, or `0`.
//! - `2 | key | value`: set. Answered `1`.
//! - `3 | key*`: delete. Answered `1`.
//! - `4`: flush. Answered `1`.
//! - `5`: stats. Answered with the seven counts, each a `u64 LE`, in the order
//!   `Stats` declares them.
//! - `6 | upto: u64 LE | key*`: the daemon's delete, of the keys written up to
//!   that index of the database's log. Answered `1`.
//! - `7`: up to which index the log was followed. Answered with a `u64 LE`.
//! - `8 | key*`: get many. Answered at once with what a get without a wait
//!   answers for each key, each as `len: u32 LE | bytes`, in the order of the
//!   keys. It ends early if the rest doesn't fit in a frame.
//!
//! The server hangs up on anything else.

use crate::cache::{Lookup, Stats, Token};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// The key, and for how many milliseconds a wait may be held back.
    Get(Vec<u8>, u32),
    /// Any number of keys, each with its lease and its value.
    Fill(Vec<(Vec<u8>, Token, Vec<u8>)>),
    Set(Vec<u8>, Vec<u8>),
    Delete(Vec<Vec<u8>>),
    Flush,
    Stats,
    Follow(u64, Vec<Vec<u8>>),
    Followed,
    GetMany(Vec<Vec<u8>>),
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Request::Get(key, wait) => {
                out.push(0);
                out.extend_from_slice(&wait.to_le_bytes());
                put_key(&mut out, key);
            }
            Request::Fill(fills) => {
                out.push(1);
                for (key, token, value) in fills {
                    out.extend_from_slice(&token.to_le_bytes());
                    put_key(&mut out, key);
                    put_key(&mut out, value);
                }
            }
            Request::Set(key, value) => {
                out.push(2);
                put_key(&mut out, key);
                out.extend_from_slice(value);
            }
            Request::Delete(keys) => {
                out.push(3);
                for key in keys {
                    put_key(&mut out, key);
                }
            }
            Request::Flush => out.push(4),
            Request::Stats => out.push(5),
            Request::Follow(upto, keys) => {
                out.push(6);
                out.extend_from_slice(&upto.to_le_bytes());
                for key in keys {
                    put_key(&mut out, key);
                }
            }
            Request::Followed => out.push(7),
            Request::GetMany(keys) => {
                out.push(8);
                for key in keys {
                    put_key(&mut out, key);
                }
            }
        }
        out
    }

    /// `None` for anything that isn't exactly one well-formed request.
    pub fn decode(buf: &[u8]) -> Option<Request> {
        let (tag, mut rest) = buf.split_first()?;
        match tag {
            0 => {
                let (wait, mut rest) = rest.split_first_chunk()?;
                let key = take_key(&mut rest)?;
                let wait = u32::from_le_bytes(*wait);
                rest.is_empty().then_some(Request::Get(key, wait))
            }
            1 => {
                let mut fills = Vec::new();
                while !rest.is_empty() {
                    let (token, after) = rest.split_first_chunk()?;
                    rest = after;
                    let token = Token::from_le_bytes(*token);
                    fills.push((take_key(&mut rest)?, token, take_key(&mut rest)?));
                }
                Some(Request::Fill(fills))
            }
            2 => Some(Request::Set(take_key(&mut rest)?, rest.to_vec())),
            3 => Some(Request::Delete(take_keys(rest)?)),
            4 => rest.is_empty().then_some(Request::Flush),
            5 => rest.is_empty().then_some(Request::Stats),
            6 => {
                let (upto, rest) = rest.split_first_chunk()?;
                let upto = u64::from_le_bytes(*upto);
                Some(Request::Follow(upto, take_keys(rest)?))
            }
            7 => rest.is_empty().then_some(Request::Followed),
            8 => Some(Request::GetMany(take_keys(rest)?)),
            _ => None,
        }
    }
}

pub fn encode_lookup(lookup: &Lookup) -> Vec<u8> {
    match lookup {
        Lookup::Hit(value) => [&[0], &value[..]].concat(),
        Lookup::Miss(token) => [&[1], &token.to_le_bytes()[..]].concat(),
        Lookup::Wait(None) => vec![2],
        Lookup::Wait(Some(stale)) => [&[3], &stale[..]].concat(),
    }
}

pub fn decode_lookup(buf: &[u8]) -> Option<Lookup> {
    let (tag, rest) = buf.split_first()?;
    match tag {
        0 => Some(Lookup::Hit(rest.to_vec())),
        1 => Some(Lookup::Miss(Token::from_le_bytes(rest.try_into().ok()?))),
        2 if rest.is_empty() => Some(Lookup::Wait(None)),
        3 => Some(Lookup::Wait(Some(rest.to_vec()))),
        _ => None,
    }
}

/// `None` if any of them is malformed.
pub fn decode_lookups(buf: &[u8]) -> Option<Vec<Lookup>> {
    let answers = take_keys(buf)?;
    answers.iter().map(|answer| decode_lookup(answer)).collect()
}

pub fn encode_stats(s: &Stats) -> Vec<u8> {
    [
        s.hits,
        s.misses,
        s.waits,
        s.stale,
        s.fills,
        s.refused,
        s.evictions,
    ]
    .map(u64::to_le_bytes)
    .concat()
}

pub fn decode_stats(buf: &[u8]) -> Option<Stats> {
    let (counts, []) = buf.as_chunks() else {
        return None;
    };
    let [hits, misses, waits, stale, fills, refused, evictions] = <[[u8; 8]; 7]>::try_from(counts)
        .ok()?
        .map(u64::from_le_bytes);
    Some(Stats {
        hits,
        misses,
        waits,
        stale,
        fills,
        refused,
        evictions,
    })
}

pub fn put_key(out: &mut Vec<u8>, key: &[u8]) {
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
}

fn take_key(buf: &mut &[u8]) -> Option<Vec<u8>> {
    let (len, rest) = buf.split_first_chunk()?;
    let (key, rest) = rest.split_at_checked(u32::from_le_bytes(*len) as usize)?;
    *buf = rest;
    Some(key.to_vec())
}

fn take_keys(mut buf: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut keys = Vec::new();
    while !buf.is_empty() {
        keys.push(take_key(&mut buf)?);
    }
    Some(keys)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_round_trip_and_garbage_is_refused() {
        let (k, v) = (b"key".to_vec(), b"value".to_vec());
        for request in [
            Request::Get(k.clone(), 1 << 20),
            Request::Fill(vec![
                (k.clone(), 1 << 40, v.clone()),
                (v.clone(), 7, vec![]),
            ]),
            Request::Fill(vec![]),
            Request::Set(k.clone(), vec![]),
            Request::Delete(vec![k.clone(), vec![], v.clone()]),
            Request::Follow(1 << 40, vec![k.clone(), v.clone()]),
            Request::Follow(7, vec![]),
            Request::Followed,
            Request::GetMany(vec![k.clone(), vec![], k.clone()]),
            Request::Delete(vec![]),
            Request::Flush,
            Request::Stats,
        ] {
            assert_eq!(Request::decode(&request.encode()), Some(request));
        }
        let get = Request::Get(k.clone(), 0).encode();
        for cut in 0..get.len() {
            assert_eq!(Request::decode(&get[..cut]), None, "cut at {cut}");
        }
        let fill = Request::Fill(vec![(k.clone(), 7, v.clone())]).encode();
        for cut in 2..fill.len() {
            assert_eq!(Request::decode(&fill[..cut]), None, "cut at {cut}");
        }
        let long_key = [&[3][..], &u32::MAX.to_le_bytes(), &k].concat();
        for garbage in [&[9][..], &[4, 0], &[&get[..], &[0]].concat(), &long_key] {
            assert_eq!(Request::decode(garbage), None, "{garbage:?}");
        }
    }

    /// Every count is different, so two that are swapped would show.
    #[test]
    fn stats_round_trip() {
        let stats = Stats {
            hits: 1,
            misses: 2,
            waits: 3,
            stale: 4,
            fills: 5,
            refused: 6,
            evictions: u64::MAX,
        };
        let buf = encode_stats(&stats);
        assert_eq!(decode_stats(&buf), Some(stats));
        assert_eq!(decode_stats(&buf[1..]), None);
        assert_eq!(decode_stats(&buf[8..]), None);
    }

    #[test]
    fn lookups_round_trip() {
        for lookup in [
            Lookup::Hit(vec![]),
            Lookup::Hit(b"v".to_vec()),
            Lookup::Miss(u64::MAX),
            Lookup::Wait(None),
            Lookup::Wait(Some(vec![])),
        ] {
            assert_eq!(decode_lookup(&encode_lookup(&lookup)), Some(lookup));
        }
        assert_eq!(decode_lookup(&[1, 2, 3]), None);
    }
}
