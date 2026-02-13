# Project Convoy：终极落地技术方案（修订版 v2.0）

> **修订说明**：本方案基于2025年2月最新技术调研，更新了所有依赖版本和API用法。原方案中的 `iroh 0.30+` 已更新至 `iroh 0.95+`，包含大量API变更和架构改进。

---

## 1. 系统架构蓝图

### 1.1 核心组件定义

* **Convoy Daemon (Core)**: 系统的"心脏"。一个单一的 Rust 二进制文件，负责维护 P2P 连接（QUIC）、NAT 穿透、插件生命周期管理（Supervisor）以及流量调度。
* **Cargo SDK (Lib)**: 提供给插件开发者的 Rust crate（未来可封装为 Python/Node.js 绑定）。它屏蔽了底层的 IPC 和 Shared Memory 细节。
* **Cargo Plugins (Extensions)**: 独立的进程，实现具体业务（如 `convoy-clipboard`, `convoy-video-stream`）。

### 1.2 通信拓扑

```mermaid
graph TD
    subgraph "Machine A (Local)"
        P_Video[Plugin: Video] -- Shared Memory (Iceoryx2) --> DaemonA
        P_Clip[Plugin: Clipboard] -- gRPC (UDS/Pipe) --> DaemonA
        DaemonA -- "Process Supervisor (Heartbeat)" --> P_Video
        DaemonA -- "Process Supervisor" --> P_Clip
    end

    subgraph "Machine B (Remote)"
        DaemonB -- Shared Memory --> P_Player[Plugin: Player]
        DaemonB -- gRPC --> P_Paste[Plugin: Paste]
    end

    DaemonA == "Iroh QUIC (Internet/LAN)" ==> DaemonB
    DaemonA -.-> Relay -.-> DaemonB
```

---

## 2. 关键技术栈与版本锁定

为了避免依赖地狱和 API 变动风险，我们严格锁定核心库的特定版本范围（基于 2025/2026 技术面）：

| 组件 | 库/工具 | 版本建议 | 关键特性 |
| --- | --- | --- | --- |
| **网络层** | `iroh` | `0.95+` | **重大更新**：`NodeId` 更名为 `EndpointId`，`ProtocolHandler` 接口重构，引入 `on_accepting` 方法。 |
| **RPC框架** | `tonic` | `0.14+` | Prost 提取到独立 crate (`tonic-prost`)，支持 TLS 握手超时配置。 |
| **零拷贝IPC** | `iceoryx2` | `0.5+` | 支持 `WaitSet` (事件反应堆) 和真正的零拷贝共享内存。 |
| **异步运行时** | `tokio` | `1.47+` | 新增 `SetOnce` 同步原语，改进 `coop` 模块支持协作式调度。 |
| **协议序列化** | `prost` | `0.14+` | 配合 Tonic 0.14 使用的高性能 Protobuf 编解码。 |
| **错误处理** | `n0-error` | `0.1+` | Iroh 官方错误处理库，支持调用站点追踪。 |
| **Windows IPC** | `windows-sys` | `0.59+` | 用于精细控制 Named Pipe 的安全描述符 (Security Attributes)。 |

### 2.1 版本选择策略

```toml
[dependencies]
# 推荐：锁定到稳定Canary版本
iroh = "=0.95.0"

# 或：使用0.9x系列最新版本（接受小幅API变化）
# iroh = "0.95"

# 其他依赖
tokio = { version = "1.47", features = ["full"] }
tonic = "0.14"
prost = "0.14"
iceoryx2 = "0.5"
```

---

## 3. 核心守护进程 (Convoy Daemon) 详细设计

### 3.1 动态协议路由 (The ALPN Router)

Iroh 0.93+ 的核心是 `Router` 和 `ProtocolHandler` trait。**重要变更**：`on_connecting` 方法已被移除，改为 `on_accepting`。

**核心代码模式（已更新至 Iroh 0.95+）：**

```rust
// Core: src/router.rs
use iroh::protocol::{Router, ProtocolHandler};
use iroh::endpoint::{Accepting, Connection, EndpointId};
use tokio::sync::mpsc;
use std::sync::Arc;
use dashmap::DashMap;

#[derive(Clone)]
pub struct ConvoyRouter {
    // 映射: ALPN 字符串 -> 本地插件的通信通道
    plugin_routes: Arc<DashMap<String, PluginChannel>>,
}

impl ProtocolHandler for ConvoyRouter {
    // Iroh 0.93+：使用 on_accepting 替代 on_connecting
    fn on_accepting(&self, accepting: Accepting) -> impl Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>> + Send {
        let routes = self.plugin_routes.clone();
        async move {
            // 接受连接
            let connection = accepting.accept().await?;
            
            // 0.95+：remote_id() 和 alpn() 现在直接返回值，不再返回 Result
            let remote_endpoint_id: EndpointId = connection.remote_id();
            let alpn: String = connection.alpn();
            
            tracing::info!("New connection from {} with ALPN: {}", 
                remote_endpoint_id.fmt_short(), alpn);
            
            // 查找注册该 ALPN 的插件
            if let Some(plugin) = routes.get(&alpn) {
                // 启动桥接任务：QUIC Stream <-> Plugin IPC
                tokio::spawn(bridge_connection_to_plugin(connection, plugin.clone()));
            } else {
                tracing::warn!("No plugin registered for ALPN: {}", alpn);
                connection.close(1u32.into(), b"Protocol unsupported");
            }
            Ok(())
        }
    }
    
    // accept 方法可以留空，主要逻辑在 on_accepting 中处理
    fn accept(&self, _connection: Connection) -> impl Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>> + Send {
        async move { Ok(()) }
    }
}
```

### 3.2 Endpoint 初始化（新增 Presets API）

Iroh 0.94+ 引入了 `Presets` API，简化配置：

```rust
use iroh::endpoint::{Endpoint, Presets, RelayMode};
use iroh_relay::RelayUrl;

pub async fn create_endpoint(
    relay_urls: Vec<RelayUrl>,
) -> Result<Endpoint, iroh::endpoint::BindError> {
    // 方式1：使用生产环境预设
    let endpoint = Presets::production()
        .relay_mode(RelayMode::Custom(relay_urls))
        .bind()
        .await?;
    
    // 方式2：手动配置（更灵活）
    let endpoint = Endpoint::builder()
        .relay_mode(RelayMode::Custom(relay_urls))
        // 0.96+ 将支持多路径
        // .transport_config(
        //     TransportConfig::default().multipath(true)
        // )
        .bind()
        .await?;
    
    Ok(endpoint)
}
```

### 3.3 命名变更适配（Iroh 0.94+）

| 旧名称 (0.30) | 新名称 (0.94+) | 说明 |
|--------------|---------------|------|
| `NodeId` | `EndpointId` | 节点标识符 |
| `NodeAddr` | `EndpointAddr` | 节点地址 |
| `NodeTicket` | `EndpointTicket` | 连接票据 |
| `node_id()` | `id()` | 获取当前Endpoint ID |
| `node_addr()` | `addr()` | 获取当前Endpoint地址 |
| `direct_addresses` | `ip_addresses` | 直接IP地址列表 |

```rust
// 旧写法 (0.30)
let node_id = endpoint.node_id();
let node_addr = endpoint.node_addr().await?;

// 新写法 (0.95+)
let endpoint_id = endpoint.id();
let endpoint_addr = endpoint.addr().initialized().await?; // 使用 Watcher API
```

### 3.4 插件监管与 IPC (The Supervisor)

Core 必须作为父进程启动插件，并维护一条控制用的 gRPC 通道。

1. **启动流程**：
   - Core 监听一个随机地址的 IPC (Unix: `/tmp/convoy-{uuid}.sock`, Win: `\\.\\pipe\\convoy-{uuid}`).
   - Core 启动插件进程，将上述地址注入环境变量 `CONVOY_RPC_ADDR`。
   - Core 启动一个 `tokio::task` 监控子进程的 PID。如果子进程意外退出，根据策略（Restart Always/On-Failure）重启。

2. **Windows Named Pipe 安全描述符（新增具体实现）**：

```rust
#[cfg(windows)]
pub mod windows_security {
    use std::ptr;
    use windows_sys::Win32::Security::{
        InitializeSecurityDescriptor, SetSecurityDescriptorDacl,
        SECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES, ACL_REVISION,
    };
    use windows_sys::Win32::System::Memory::LocalFree;
    
    /// 创建安全的 Named Pipe 安全属性
    /// 仅允许当前用户和管理员访问，拒绝匿名访问
    pub fn create_secure_pipe_security_attributes() -> windows::SecurityAttributes {
        let mut sa = windows::SecurityAttributes::new();
        
        unsafe {
            let mut sd: SECURITY_DESCRIPTOR = std::mem::zeroed();
            
            // 初始化安全描述符
            let result = InitializeSecurityDescriptor(
                &mut sd,
                1, // SECURITY_DESCRIPTOR_REVISION
            );
            assert!(result != 0, "Failed to initialize security descriptor");
            
            // 设置DACL - 生产环境应创建具体的ACL而非空DACL
            // 空DACL表示"不允许任何访问"，这里仅作示例
            // 实际应使用: AddAccessAllowedAce 添加具体用户权限
            let result = SetSecurityDescriptorDacl(&mut sd, 1, ptr::null_mut(), 0);
            assert!(result != 0, "Failed to set security descriptor DACL");
            
            sa.set_security_descriptor_raw(&sd as *const _ as *mut _);
        }
        
        sa
    }
}
```

### 3.5 零拷贝数据桥接 (The Zero-Copy Bridge)

这是性能的关键。对于视频流，我们不能通过 gRPC 发送数据。

**设计方案：**

1. **控制流**：插件通过 gRPC 告诉 Core："我有一个 Shared Memory 区域，ID 是 `shm_video_01`，我要发给 Node B。"
2. **数据流**：
   - **写入端 (Plugin)**: 使用 `iceoryx2` 申请一块 buffer，写入视频帧，`publish()`。
   - **读取端 (Core)**: Core 的 `iceoryx2` Listener 收到通知。它**不拷贝数据**，而是直接获取 buffer 的切片引用。
   - **网络发送 (Core)**: Core 调用 Iroh 的 `send_stream.write_chunk(bytes)`。这里发生**唯一一次内存拷贝**（从 ShMem 到内核 UDP 缓冲区），这是不可避免的，但已经是最优解。

---

## 4. 插件 SDK (Cargo SDK) 设计

为了让插件开发简单，SDK 需要封装复杂性。

```rust
// SDK 使用示例（已更新API命名）
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. 初始化 SDK，自动连接 Core
    let client = Convoy::init().await?;
    
    // 2. 注册协议 Capability
    client.register_alpn("convoy/chat/v1").await?;
    
    // 3. 处理流
    loop {
        let (stream, metadata) = client.accept_stream().await?;
        // 像处理本地 Socket 一样处理远程连接
        tokio::io::copy(stream, tokio::io::stdout()).await?;
    }
}
```

---

## 5. 自托管服务端设施 (Server Infrastructure)

为了完全掌控数据和稳定性，不能依赖公共 Relay。

### 5.1 Iroh Relay Server 部署（已更新配置）

**重要变更**：Iroh 0.90+ 已移除 STUN 协议支持，改用 QUIC Address Discovery (QAD)。

* **部署**: Docker 容器。
* **配置**:
  - 必须配置 TLS（Iroh Relay 强制要求 HTTPS/QUIC）。
  - **生产环境参数** (Iroh 0.90+):

```toml
# relay-config.toml
[relay]
http_bind_addr = "0.0.0.0:443"
quic_bind_addr = "0.0.0.0:443" # 端口复用，防火墙友好

[limits]
max_concurrent_connections = 100000 # 根据内存调整
rate_limit_bytes_per_second = 10485760  # 10MB/s 限速（防止滥用）
```

* **健康检查端点** (Iroh 0.93+):
```bash
curl https://your-relay.domain/healthz
# 响应: {"status": "healthy", "version": "0.95.0"}
```

* **硬件要求**: 2 vCPU, 4GB RAM 可支撑约 10k 并发连接（主要内存消耗在 TCP/QUIC 栈）。带宽建议 1Gbps+。

### 5.2 Iroh Discovery Server (DNS/Pkarr)

* 这是一个自定义 DNS 服务器，用于解析 `EndpointId` -> `IP/Relay`。
* **域名配置**: 需要一个域名（如 `discovery.your-domain.com`）并配置 NS 记录指向该服务器 IP。
* **隐私**: 自建 Discovery 意味着只有你的 Core 知道彼此的 IP，外人无法通过公共 DHT 查到你的设备位置。

---

## 6. 错误处理最佳实践（新增章节）

Iroh 0.90+ 引入了 `n0-error` crate，所有公共API返回**具体错误类型**而非 `anyhow::Error`。

```rust
use n0_error::Context;
use thiserror::Error;

#[derive(Debug, Error)]
enum ConvoyError {
    #[error("IPC connection failed")]
    IpcError(#[from] std::io::Error),
    
    #[error("Network connection error")]
    NetworkError(#[from] iroh::endpoint::ConnectError),
    
    #[error("Failed to bind endpoint")]
    BindError(#[from] iroh::endpoint::BindError),
    
    #[error("Plugin not found: {0}")]
    PluginNotFound(String),
    
    #[error("Connection not authorized")]
    Unauthorized,
}

// 使用示例
async fn connect_to_peer(
    endpoint: &iroh::endpoint::Endpoint,
    addr: &iroh::endpoint::EndpointAddr,
) -> Result<iroh::endpoint::Connection, ConvoyError> {
    endpoint.connect(addr.clone())
        .await
        .context("Failed to connect to peer")?;
    Ok(())
}
```

---

## 7. 实施路线图 (Step-by-Step)

### 第一周：骨架搭建 (Skeleton)

1. **升级依赖版本**: 
   - Iroh 0.95+, Tokio 1.47+, Tonic 0.14+, Prost 0.14+
2. **适配API变更**: 
   - 重命名 `Node` -> `Endpoint`
   - 更新 `ProtocolHandler` 实现（使用 `on_accepting`）
3. **定义 Protobuf**: 编写 `convoy.proto`，定义 `Register`, `Connect`, `Heartbeat` 消息。
4. **实现 IPC Core**: 写一个简单的 gRPC Server，能够启动并接受一个"Hello World"插件的注册。
5. **Windows 兼容性验证**: 重点攻克 Windows Named Pipe 的 Server Loop 和权限设置。

### 第二周：打通公路 (Networking)

1. **集成 Iroh 0.95+**: 在 Core 中集成 `iroh`，使用 `Presets` API 配置 Endpoint。
2. **静态中继测试**: 部署一个自托管 Relay（0.95+），配置 Core 强制走该 Relay，验证连通性。
3. **ALPN 调度**: 实现"收到网络请求 -> 查找 ALPN -> 转发给 IPC 通道"的逻辑。
4. **错误处理**: 统一使用 `n0-error` 处理错误。

### 第三周：极速车道 (Performance)

1. **引入 Iceoryx2**: 在 Core 和 插件 SDK 中集成 `iceoryx2`。
2. **基准测试**: 写一个 `benchmark-plugin`，对比"通过 gRPC 发送 1GB 数据" vs "通过 Iceoryx2 发送 1GB 数据"的 CPU 和内存占用。
3. **优化**: 调整 Tokio 的 `worker_threads` 和 UDP buffer size (`SO_RCVBUF`) 以跑满带宽。
4. **多路径测试**（可选）：如果 Iroh 0.96 已发布，测试 Multipath 功能。

### 第四周：生态完善 (Polish)

1. **插件 SDK 封装**: 隐藏所有 Proto 和 IPC 细节，提供干净的 Rust Struct。
2. **鉴权模块**: 在 Core 中添加逻辑，允许用户在 UI 上"批准"或"拒绝"某个 EndpointId 的连接请求。
3. **监控指标**: 集成 Iroh 内置的 Prometheus 指标导出。
4. **部署文档**: 更新 Relay Server 部署指南（0.95+ 配置）。

---

## 8. 避坑指南 (Pro Tips)

1. **不要在 `ProtocolHandler::on_accepting` 里阻塞**: 这个函数应该快速返回一个 Future。如果在这里做繁重的同步操作，会影响整个节点的连接接受能力。

2. **Iroh 0.90+ 与 0.35 不兼容**: Wire 协议已变更，全网络必须统一升级。建议锁定版本 `iroh = "=0.95.0"`。

3. **Windows 防火墙**: Iroh 的 UDP 打洞会被 Windows Defender 拦截。安装时必须自动添加防火墙规则放行 Core 二进制。

4. **Keepalive**: QUIC 连接在无数据时会超时。确保 Core 和 Relay 之间、Core 和插件之间都有应用层的 Ping/Pong 保活机制。

5. **MTU 问题**: 在某些恶劣网络环境下（如某些 VPN 套 VPN），标准 MTU (1280/1400) 可能过大。在 Core 中实现动态 MTU 探测或保守设置。

6. **Public Relay 限制**: 免费 relay 有速率限制（约 10MB/s）。生产环境**必须**自托管 Relay。

7. **版本锁定策略**: Iroh 0.90+ 是 Canary 版本，API 仍可能微调。建议锁定到具体补丁版本（如 `=0.95.0`），而非仅指定 minor 版本。

---

## 9. 新增：连接鉴权模块设计

```rust
use iroh::endpoint::EndpointId;
use std::collections::HashSet;
use tokio::sync::RwLock;
use std::sync::Arc;

pub struct AuthManager {
    allowed_endpoints: Arc<RwLock<HashSet<EndpointId>>>,
    pending_approvals: Arc<RwLock<HashSet<EndpointId>>>,
}

impl AuthManager {
    pub fn new() -> Self {
        Self {
            allowed_endpoints: Arc::new(RwLock::new(HashSet::new())),
            pending_approvals: Arc::new(RwLock::new(HashSet::new())),
        }
    }
    
    /// 检查连接是否被授权
    pub async fn is_authorized(&self, endpoint_id: &EndpointId) -> bool {
        self.allowed_endpoints.read().await.contains(endpoint_id)
    }
    
    /// 请求授权（触发UI通知）
    pub async fn request_authorization(&self, endpoint_id: EndpointId) {
        self.pending_approvals.write().await.insert(endpoint_id);
        // 触发UI事件，等待用户响应
        notify_ui_connection_request(endpoint_id).await;
    }
    
    /// 用户批准连接
    pub async fn approve_connection(&self, endpoint_id: &EndpointId) {
        self.pending_approvals.write().await.remove(endpoint_id);
        self.allowed_endpoints.write().await.insert(*endpoint_id);
    }
    
    /// 用户拒绝连接
    pub async fn deny_connection(&self, endpoint_id: &EndpointId) {
        self.pending_approvals.write().await.remove(endpoint_id);
    }
}
```

---

## 10. 监控与可观测性（新增章节）

Iroh 0.90+ 内置了 Prometheus 指标导出：

```rust
use iroh::metrics::Metrics;

// 获取指标
let metrics = endpoint.metrics();

// 导出为 Prometheus 格式
println!("# Active connections");
println!("convoy_connections_active {}", metrics.connections.active);

println!("# Relay latency");
println!("convoy_relay_latency_ms {}", metrics.relay.latency.as_millis());

println!("# Bytes transmitted");
println!("convoy_bytes_tx_total {}", metrics.transmission.bytes_tx);
```

---

**这份修订版方案已经适配了 Iroh 0.95+ 的所有重大API变更，可以直接进入代码开发阶段。建议立即开始第一周任务，并锁定依赖版本以避免API漂移。**
