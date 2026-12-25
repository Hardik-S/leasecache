//! A 3-node faultline cluster in this process, on loopback and with real
//! files, for the tests and the experiment.

use fl_server::client::Client;
use fl_server::server::{self, Config, Handle};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;

pub struct Cluster {
    nodes: Vec<Handle>,
    addrs: Vec<SocketAddr>,
    dir: PathBuf,
}

impl Cluster {
    /// `name` keeps the files of clusters that run at the same time apart.
    /// Each node snapshots, and compacts its log, every `snap_every` entries.
    pub fn start(name: &str, snap_every: u64) -> io::Result<Cluster> {
        let dir = std::env::temp_dir().join(format!("leasecache-{name}-{}", std::process::id()));
        let listeners = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0"))
            .collect::<io::Result<Vec<_>>>()?;
        let addrs = listeners
            .iter()
            .map(TcpListener::local_addr)
            .collect::<io::Result<Vec<_>>>()?;
        let nodes = (0..3)
            .zip(listeners)
            .map(|(id, listener)| {
                let cfg = Config {
                    id,
                    addrs: addrs.clone(),
                    dir: dir.join(id.to_string()),
                    snap_every,
                };
                server::spawn(cfg, listener)
            })
            .collect::<io::Result<_>>()?;
        Ok(Cluster { nodes, addrs, dir })
    }

    pub fn addrs(&self) -> &[SocketAddr] {
        &self.addrs
    }

    pub fn client(&self) -> Client {
        Client::new(self.addrs.clone())
    }

    /// Stops the nodes and removes their files.
    pub fn stop(self) -> io::Result<()> {
        for node in self.nodes {
            node.stop()?;
        }
        std::fs::remove_dir_all(self.dir)
    }
}
