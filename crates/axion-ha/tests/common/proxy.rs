//! Packet-level TCP link proxy/partition middleware for HA integration tests.
//!
//! Each directed logical link `(src, dst)` owns a real TCP listener that
//! forwards bytes to `dst`'s actual HA listener. Node `src` is configured with
//! the proxy address for `dst`, so existing connections and reconnects traverse
//! the middleware. Links can be blocked (existing and new connections close),
//! delayed, or made to drop/duplicate/reorder forwarded chunks.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use axion_ha::HaPeer;

#[derive(Default)]
pub struct LinkFault {
    pub blocked: AtomicBool,
    pub delay_ms: AtomicU64,
    pub drop_every: AtomicU64,
    pub duplicate_every: AtomicU64,
    pub reorder: AtomicBool,
}

pub struct PartitionNet {
    ids: Vec<String>,
    real_addrs: BTreeMap<String, String>,
    proxy_addrs: BTreeMap<(String, String), String>,
    links: BTreeMap<(String, String), Arc<LinkFault>>,
    shutdown: Arc<AtomicBool>,
    listeners: Vec<JoinHandle<()>>,
}

impl PartitionNet {
    pub fn new(ids: &[&str], real_addrs: &[String]) -> Self {
        assert_eq!(ids.len(), real_addrs.len());
        let mut net = Self {
            ids: ids.iter().map(|s| s.to_string()).collect(),
            real_addrs: BTreeMap::new(),
            proxy_addrs: BTreeMap::new(),
            links: BTreeMap::new(),
            shutdown: Arc::new(AtomicBool::new(false)),
            listeners: Vec::new(),
        };
        for (id, addr) in ids.iter().zip(real_addrs.iter()) {
            net.real_addrs.insert((*id).to_string(), addr.clone());
        }
        for src in ids {
            for dst in ids {
                if src == dst {
                    continue;
                }
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let proxy_addr = listener.local_addr().unwrap().to_string();
                listener.set_nonblocking(true).unwrap();
                let key = (src.to_string(), dst.to_string());
                let link = Arc::new(LinkFault::default());
                let dst_real = net.real_addrs.get(*dst).unwrap().clone();
                let link2 = Arc::clone(&link);
                let shutdown = Arc::clone(&net.shutdown);
                let handle = thread::spawn(move || {
                    loop {
                        if shutdown.load(Ordering::SeqCst) {
                            break;
                        }
                        match listener.accept() {
                            Ok((client, _)) => {
                                if shutdown.load(Ordering::SeqCst)
                                    || link2.blocked.load(Ordering::SeqCst)
                                {
                                    let _ = client.shutdown(Shutdown::Both);
                                    continue;
                                }
                                let dst_addr = dst_real.clone();
                                let link3 = Arc::clone(&link2);
                                let shutdown3 = Arc::clone(&shutdown);
                                thread::spawn(move || {
                                    proxy_connection(client, &dst_addr, link3, shutdown3)
                                });
                            }
                            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                                thread::sleep(Duration::from_millis(5));
                            }
                            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                            Err(_) => thread::sleep(Duration::from_millis(5)),
                        }
                    }
                });
                net.proxy_addrs.insert(key.clone(), proxy_addr);
                net.links.insert(key, link);
                net.listeners.push(handle);
            }
        }
        net
    }

    pub fn peers_for(&self, src: &str) -> Vec<HaPeer> {
        let mut out = Vec::new();
        for id in &self.ids {
            let addr = if id == src {
                self.real_addrs.get(id).unwrap().clone()
            } else {
                self.proxy_addrs
                    .get(&(src.to_string(), id.clone()))
                    .unwrap()
                    .clone()
            };
            out.push(HaPeer {
                id: id.clone(),
                addr,
            });
        }
        out
    }

    pub fn real_addr(&self, id: &str) -> String {
        self.real_addrs.get(id).unwrap().clone()
    }

    pub fn link(&self, src: &str, dst: &str) -> Arc<LinkFault> {
        Arc::clone(
            self.links
                .get(&(src.to_string(), dst.to_string()))
                .unwrap(),
        )
    }

    pub fn set_blocked(&self, src: &str, dst: &str, blocked: bool) {
        self.link(src, dst)
            .blocked
            .store(blocked, Ordering::SeqCst);
    }

    pub fn block_both(&self, a: &str, b: &str, blocked: bool) {
        self.set_blocked(a, b, blocked);
        self.set_blocked(b, a, blocked);
    }

    pub fn isolate(&self, group: &[&str], all: &[&str], blocked: bool) {
        for a in all {
            for b in all {
                if a == b {
                    continue;
                }
                let a_in = group.iter().any(|g| g == a);
                let b_in = group.iter().any(|g| g == b);
                if a_in != b_in {
                    self.set_blocked(a, b, blocked);
                }
            }
        }
    }

    pub fn set_delay(&self, src: &str, dst: &str, ms: u64) {
        self.link(src, dst).delay_ms.store(ms, Ordering::SeqCst);
    }

    pub fn set_drop_every(&self, src: &str, dst: &str, every: u64) {
        self.link(src, dst).drop_every.store(every, Ordering::SeqCst);
    }

    pub fn set_duplicate_every(&self, src: &str, dst: &str, every: u64) {
        self.link(src, dst)
            .duplicate_every
            .store(every, Ordering::SeqCst);
    }

    pub fn set_reorder(&self, src: &str, dst: &str, on: bool) {
        self.link(src, dst).reorder.store(on, Ordering::SeqCst);
    }

    pub fn clear_faults(&self) {
        for link in self.links.values() {
            link.blocked.store(false, Ordering::SeqCst);
            link.delay_ms.store(0, Ordering::SeqCst);
            link.drop_every.store(0, Ordering::SeqCst);
            link.duplicate_every.store(0, Ordering::SeqCst);
            link.reorder.store(false, Ordering::SeqCst);
        }
    }
}

impl Drop for PartitionNet {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        for handle in self.listeners.drain(..) {
            let _ = handle.join();
        }
    }
}

fn proxy_connection(
    client: TcpStream,
    dst_addr: &str,
    link: Arc<LinkFault>,
    shutdown: Arc<AtomicBool>,
) {
    let upstream = match TcpStream::connect(dst_addr) {
        Ok(s) => s,
        Err(_) => {
            let _ = client.shutdown(Shutdown::Both);
            return;
        }
    };
    let _ = client.set_nodelay(true);
    let _ = upstream.set_nodelay(true);
    let client_reader = match client.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let upstream_reader = match upstream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let stop = Arc::new(AtomicBool::new(false));
    let c2 = Arc::clone(&stop);
    let l2 = Arc::clone(&link);
    let s2 = Arc::clone(&shutdown);
    let req = thread::spawn(move || pipe(client_reader, upstream, l2, c2, s2));
    let c3 = Arc::clone(&stop);
    let l3 = Arc::clone(&link);
    let s3 = Arc::clone(&shutdown);
    let resp = thread::spawn(move || pipe(upstream_reader, client, l3, c3, s3));
    let _ = req.join();
    stop.store(true, Ordering::SeqCst);
    let _ = resp.join();
}

fn pipe(
    mut reader: TcpStream,
    mut writer: TcpStream,
    link: Arc<LinkFault>,
    stop: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
) {
    let _ = reader.set_read_timeout(Some(Duration::from_millis(50)));
    let _ = writer.set_write_timeout(Some(Duration::from_millis(500)));
    let mut buf = [0u8; 8192];
    let mut count = 0u64;
    let mut pending: Option<Vec<u8>> = None;
    loop {
        if stop.load(Ordering::SeqCst)
            || shutdown.load(Ordering::SeqCst)
            || link.blocked.load(Ordering::SeqCst)
        {
            break;
        }
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(_) => break,
        };
        if stop.load(Ordering::SeqCst)
            || shutdown.load(Ordering::SeqCst)
            || link.blocked.load(Ordering::SeqCst)
        {
            break;
        }
        let delay = link.delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            thread::sleep(Duration::from_millis(delay.min(1000)));
        }
        if link.blocked.load(Ordering::SeqCst) {
            break;
        }
        count = count.wrapping_add(1);
        let drop_every = link.drop_every.load(Ordering::SeqCst);
        if drop_every > 0 && count % drop_every == 0 {
            continue;
        }
        let mut chunk = buf[..n].to_vec();
        if link.reorder.load(Ordering::SeqCst) {
            if let Some(prev) = pending.take() {
                if writer.write_all(&chunk).is_err() {
                    break;
                }
                let _ = writer.flush();
                chunk = prev;
            } else {
                pending = Some(chunk);
                continue;
            }
        }
        if writer.write_all(&chunk).is_err() {
            break;
        }
        let duplicate_every = link.duplicate_every.load(Ordering::SeqCst);
        if duplicate_every > 0 && count % duplicate_every == 0 {
            if writer.write_all(&chunk).is_err() {
                break;
            }
        }
        if writer.flush().is_err() {
            break;
        }
    }
    stop.store(true, Ordering::SeqCst);
    let _ = writer.shutdown(Shutdown::Both);
    let _ = reader.shutdown(Shutdown::Both);
}
