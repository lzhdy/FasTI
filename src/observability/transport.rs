//! 开放、版本化的事实传输契约与 TCP/JSON 行外的长度分帧适配器。
//!
//! 传输只搬运事实和查询，不做评分、分析或因果推断。自定义适配器可以实现
//! [`FactTransport`] / [`FactQueryTransport`]，不必使用 TCP。

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::facts::{Fact, FactPage, FactQuery};
use super::Observation;

/// 当前线协议版本；未知版本必须由接收端显式拒绝。
pub const FACT_TRANSPORT_PROTOCOL: u32 = 1;
const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// 一个生产者的一批事实。`producer_id` 在同一个运行进程的重连之间保持不变；
/// 接收端忽略客户端填写的 `Fact.id`，统一分配存储游标。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TransportBatch {
    pub producer_id: String,
    pub facts: Vec<Fact>,
}

impl TransportBatch {
    pub fn new(producer_id: impl Into<String>, mut facts: Vec<Fact>) -> Self {
        for fact in &mut facts {
            fact.id = 0;
        }
        Self {
            producer_id: producer_id.into(),
            facts,
        }
    }
}

/// 接收端确认。重复批次按来源身份去重，`accepted` 是实际新写入条数。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishAck {
    pub accepted: usize,
    pub duplicates: usize,
}

/// 跨进程请求信封。新增请求类型属于协议扩展，未知类型应返回错误而非忽略。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ObservationRequest {
    Publish {
        protocol: u32,
        batch: TransportBatch,
    },
    Query {
        protocol: u32,
        query: FactQuery,
    },
}

impl ObservationRequest {
    pub fn protocol(&self) -> u32 {
        match self {
            Self::Publish { protocol, .. } | Self::Query { protocol, .. } => *protocol,
        }
    }
}

/// 跨进程响应信封。错误只包含传输 / 存储诊断，不回传会话正文。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ObservationResponse {
    Published { ack: PublishAck },
    Page { page: FactPage },
    Error { message: String },
}

/// 事实输出传输。实现可替换为 Unix socket、消息队列或其他进程间通道。
pub trait FactTransport: Send {
    fn publish_batch(&mut self, batch: &TransportBatch) -> Result<PublishAck, String>;
}

/// 独立历史查询传输；与事实输出分开，避免查询通道阻塞 Agent 事实发送。
pub trait FactQueryTransport: Send {
    fn query(&mut self, query: &FactQuery) -> Result<FactPage, String>;
}

/// 简单的回环 / 受信网络 TCP 适配器。每次请求使用长度前缀 JSON 帧；
/// 连接可复用，发生 I/O 错误后丢弃，下一次请求重新连接。
pub struct TcpFactTransport {
    address: String,
    stream: Option<TcpStream>,
    connect_timeout: Duration,
    io_timeout: Duration,
}

impl TcpFactTransport {
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            stream: None,
            connect_timeout: Duration::from_millis(750),
            io_timeout: Duration::from_secs(10),
        }
    }

    fn connect(&mut self) -> Result<&mut TcpStream, String> {
        if self.stream.is_none() {
            let address = self
                .address
                .to_socket_addrs()
                .map_err(|error| format!("解析观察地址失败：{error}"))?
                .next()
                .ok_or_else(|| "观察地址没有可用套接字".to_string())?;
            let stream = TcpStream::connect_timeout(&address, self.connect_timeout)
                .map_err(|error| format!("连接观察进程失败：{error}"))?;
            stream
                .set_read_timeout(Some(self.io_timeout))
                .map_err(|error| format!("设置观察读取超时失败：{error}"))?;
            stream
                .set_write_timeout(Some(self.io_timeout))
                .map_err(|error| format!("设置观察写入超时失败：{error}"))?;
            stream
                .set_nodelay(true)
                .map_err(|error| format!("设置观察 TCP 选项失败：{error}"))?;
            self.stream = Some(stream);
        }
        Ok(self.stream.as_mut().expect("刚设置观察连接"))
    }

    fn roundtrip(&mut self, request: &ObservationRequest) -> Result<ObservationResponse, String> {
        let result = (|| -> Result<ObservationResponse, String> {
            let stream = self.connect()?;
            write_json_frame(stream, request)?;
            read_json_frame(stream)?.ok_or_else(|| "观察进程在响应前关闭连接".to_string())
        })();
        if result.is_err() {
            self.stream = None;
        }
        result
    }
}

impl FactTransport for TcpFactTransport {
    fn publish_batch(&mut self, batch: &TransportBatch) -> Result<PublishAck, String> {
        let response = self.roundtrip(&ObservationRequest::Publish {
            protocol: FACT_TRANSPORT_PROTOCOL,
            batch: batch.clone(),
        })?;
        match response {
            ObservationResponse::Published { ack } => Ok(ack),
            ObservationResponse::Error { message } => Err(message),
            ObservationResponse::Page { .. } => Err("观察进程对发布请求返回了查询页".into()),
        }
    }
}

impl FactQueryTransport for TcpFactTransport {
    fn query(&mut self, query: &FactQuery) -> Result<FactPage, String> {
        let response = self.roundtrip(&ObservationRequest::Query {
            protocol: FACT_TRANSPORT_PROTOCOL,
            query: query.clone(),
        })?;
        match response {
            ObservationResponse::Page { page } => Ok(page),
            ObservationResponse::Error { message } => Err(message),
            ObservationResponse::Published { .. } => Err("观察进程对查询请求返回了发布确认".into()),
        }
    }
}

/// 在已绑定的监听器上提供接收与查询。每个连接独立线程；存储写入仍由
/// `Observation` 的单后台线程串行化。函数只在监听器接受失败时返回。
pub fn serve_tcp(listener: TcpListener, observation: Observation) -> std::io::Result<()> {
    loop {
        let (mut stream, peer) = match listener.accept() {
            Ok(accepted) => accepted,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        let observation = observation.clone();
        std::thread::Builder::new()
            .name("fasti-observer-connection".into())
            .spawn(move || {
                if let Err(error) = stream.set_nodelay(true) {
                    let _ = writeln!(std::io::stderr(), "观察连接设置失败：{error}");
                }
                loop {
                    let request = match read_json_frame::<_, ObservationRequest>(&mut stream) {
                        Ok(Some(request)) => request,
                        Ok(None) => break,
                        Err(error) => {
                            let _ = write_json_frame(
                                &mut stream,
                                &ObservationResponse::Error {
                                    message: super::sanitize_error(&error, 1600),
                                },
                            );
                            break;
                        }
                    };
                    let response = if request.protocol() != FACT_TRANSPORT_PROTOCOL {
                        ObservationResponse::Error {
                            message: format!(
                                "不支持的观察协议版本 {}，当前为 {FACT_TRANSPORT_PROTOCOL}",
                                request.protocol()
                            ),
                        }
                    } else {
                        match request {
                            ObservationRequest::Publish { batch, .. } => {
                                match observation.ingest(batch) {
                                    Ok(ack) => ObservationResponse::Published { ack },
                                    Err(error) => ObservationResponse::Error {
                                        message: super::sanitize_error(&error, 1600),
                                    },
                                }
                            }
                            ObservationRequest::Query { query, .. } => {
                                match observation.query(&query) {
                                    Ok(page) => ObservationResponse::Page { page },
                                    Err(error) => ObservationResponse::Error {
                                        message: super::sanitize_error(&error, 1600),
                                    },
                                }
                            }
                        }
                    };
                    if write_json_frame(&mut stream, &response).is_err() {
                        break;
                    }
                }
                let _ = peer;
            })
            .map_err(|error| std::io::Error::other(format!("启动观察连接线程失败：{error}")))?;
    }
}

fn write_json_frame<W: Write, T: Serialize>(writer: &mut W, value: &T) -> Result<(), String> {
    let bytes =
        serde_json::to_vec(value).map_err(|error| format!("序列化观察消息失败：{error}"))?;
    let length = u32::try_from(bytes.len()).map_err(|_| "观察消息超过 4 GiB".to_string())?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(format!(
            "观察消息超过 {} MiB 上限",
            MAX_FRAME_BYTES / 1024 / 1024
        ));
    }
    writer
        .write_all(&length.to_be_bytes())
        .and_then(|_| writer.write_all(&bytes))
        .map_err(|error| format!("写入观察消息失败：{error}"))
}

fn read_json_frame<R: Read, T: DeserializeOwned>(reader: &mut R) -> Result<Option<T>, String> {
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(format!("读取观察帧头失败：{error}")),
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > MAX_FRAME_BYTES {
        return Err(format!(
            "观察帧长度 {length} 超过 {} MiB 上限",
            MAX_FRAME_BYTES / 1024 / 1024
        ));
    }
    let mut bytes = vec![0u8; length];
    reader
        .read_exact(&mut bytes)
        .map_err(|error| format!("读取观察帧正文失败：{error}"))?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|error| format!("解析观察 JSON 消息失败：{error}"))
}
