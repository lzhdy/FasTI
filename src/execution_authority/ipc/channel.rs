//! One dispatch per loopback connection. A fresh two-sided challenge binds the
//! directional AEAD keys to this session. Counters are implicit and never reset.
use crate::authority_contracts::ExecutionInstance;
use ring::{
    aead, hkdf,
    rand::{SecureRandom, SystemRandom},
};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    io::{ErrorKind, Read, Write},
    net::TcpStream,
    time::{Duration, Instant},
};

const IO: &str = "执行 IPC 连接中断";
const AUTH: &str = "执行 IPC 认证失败";
const FRAME: &str = "执行 IPC 帧无效";
const LIMIT: usize = 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(15);
// Windows socket timeouts use milliseconds in a DWORD. Keep the wait finite.
const MAX_SOCKET_TIMEOUT: Duration = Duration::from_millis(u32::MAX as u64 - 1);

struct Direction {
    key: aead::LessSafeKey,
    seq: u64,
}

impl Direction {
    fn new(prk: &hkdf::Prk, label: &[u8]) -> Result<Self, String> {
        let algorithm = &aead::CHACHA20_POLY1305;
        let info = [b"fasti-execution/v1/".as_slice(), label];
        let material = prk.expand(&info, algorithm).map_err(|_| AUTH)?;
        Ok(Self {
            key: aead::LessSafeKey::new(material.into()),
            seq: 0,
        })
    }

    fn next(&mut self) -> Result<aead::Nonce, String> {
        self.seq = self.seq.checked_add(1).ok_or(FRAME)?;
        let mut bytes = [0; 12];
        bytes[4..].copy_from_slice(&self.seq.to_be_bytes());
        Ok(aead::Nonce::assume_unique_for_key(bytes))
    }
}

pub(super) struct Channel {
    stream: TcpStream,
    tx: Direction,
    rx: Direction,
}

impl Channel {
    pub fn open(
        mut stream: TcpStream,
        secret: &[u8; 32],
        server: bool,
        instance: Option<&ExecutionInstance>,
    ) -> Result<Self, String> {
        let timeout = Some(IO_TIMEOUT);
        stream.set_read_timeout(timeout).map_err(|_| IO)?;
        stream.set_write_timeout(timeout).map_err(|_| IO)?;
        stream.set_nodelay(true).map_err(|_| IO)?;
        let mut challenges = [0u8; 64];
        let (client, service) = challenges.split_at_mut(32);
        let (own, peer) = if server {
            (service, client)
        } else {
            (client, service)
        };
        SystemRandom::new().fill(own).map_err(|_| AUTH)?;
        stream.write_all(own).map_err(|_| IO)?;
        stream.read_exact(peer).map_err(|_| IO)?;
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, &challenges).extract(secret);
        let up = Direction::new(&prk, b"runtime")?;
        let down = Direction::new(&prk, b"executor")?;
        let (tx, rx) = if server { (down, up) } else { (up, down) };
        let mut channel = Self { stream, tx, rx };
        // Authenticate both endpoints and confirm matching execution instances
        // before sending any request material.
        let own = instance.cloned();
        channel.send(&own)?;
        let peer: Option<ExecutionInstance> = channel.recv()?;
        if peer.as_ref() != own.as_ref() {
            return Err("执行实例不匹配".into());
        }
        Ok(channel)
    }

    pub fn set_timeout(&mut self, timeout: Option<Duration>) -> Result<(), String> {
        self.stream.set_read_timeout(timeout).map_err(|_| IO)?;
        self.stream.set_write_timeout(timeout).map_err(|_| IO)?;
        Ok(())
    }

    pub fn send<T: Serialize>(&mut self, value: &T) -> Result<(), String> {
        let mut frame = serde_json::to_vec(value).map_err(|_| FRAME)?;
        if frame.len() + aead::MAX_TAG_LEN > LIMIT {
            return Err(FRAME.into());
        }
        let nonce = self.tx.next()?;
        self.tx
            .key
            .seal_in_place_append_tag(nonce, aead::Aad::empty(), &mut frame)
            .map_err(|_| AUTH)?;
        self.stream
            .write_all(&(frame.len() as u32).to_be_bytes())
            .map_err(|_| IO)?;
        self.stream.write_all(&frame).map_err(|_| IO.into())
    }

    pub fn recv<T: DeserializeOwned>(&mut self) -> Result<T, String> {
        self.recv_frame(|stream, buf| stream.read_exact(buf).map_err(|_| IO))
    }

    pub fn recv_apply_reply<T: DeserializeOwned>(&mut self, budget: Duration) -> Result<T, String> {
        // Allow the execution budget plus the usual IPC time for callback
        // checks and result delivery. Both frame reads share one deadline.
        let wait = budget.saturating_add(IO_TIMEOUT).min(MAX_SOCKET_TIMEOUT);
        let deadline = Instant::now() + wait;
        let reply = self.recv_frame(|stream, mut buf| {
            while !buf.is_empty() {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(IO);
                }
                stream.set_read_timeout(Some(remaining)).map_err(|_| IO)?;
                match stream.read(buf) {
                    Ok(0) => return Err(IO),
                    Ok(n) => buf = &mut buf[n..],
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => return Err(IO),
                }
            }
            Ok(())
        })?;
        self.stream
            .set_read_timeout(Some(IO_TIMEOUT))
            .map_err(|_| IO)?;
        Ok(reply)
    }

    fn recv_frame<T: DeserializeOwned>(
        &mut self,
        mut read_exact: impl FnMut(&mut TcpStream, &mut [u8]) -> Result<(), &'static str>,
    ) -> Result<T, String> {
        let mut len = [0; 4];
        read_exact(&mut self.stream, &mut len)?;
        let n = u32::from_be_bytes(len) as usize;
        if n == 0 || n > LIMIT {
            return Err(FRAME.into());
        }
        let mut frame = vec![0; n];
        read_exact(&mut self.stream, &mut frame)?;
        let nonce = self.rx.next()?;
        let plain = self
            .rx
            .key
            .open_in_place(nonce, aead::Aad::empty(), &mut frame)
            .map_err(|_| AUTH)?;
        serde_json::from_slice(plain).map_err(|_| FRAME.into())
    }
}
