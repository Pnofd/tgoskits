# 任务一：让 UDP 接收缓冲区按套接字生效

基线：`MF-B/tgoskits` 的 `ee5248cdfa71cd0592d79fcd0d8fb7f2f6938958`。全部改动只涉及 `net/ax-net`。

本 README 顺序：**打补丁与测试命令** → **一、问题定位** → **二、新实现说明** → **三、输出文件说明**。

## 0. 打补丁与测试命令

### 0.1 打补丁

```sh
git clone <tgoskits> && cd tgoskits
git checkout ee5248cdfa71cd0592d79fcd0d8fb7f2f6938958
git am patches/000*.patch
```

两个提交依次是：测试脚手架（含 4 个复现/回归用例）→ 修复（`SO_RCVBUF` 生效，含非 PEEK 读取零拷贝）。
已在干净基线上验证两个补丁应用无冲突，打完后的 tree 与实现分支完全一致。

### 0.2 只跑新增用例（seg1~seg4）

```sh
cargo test --locked -p ax-net --features host-test --lib rcvbuf_tests \
      -- --nocapture --test-threads=1
```

改前：4 个用例全部失败（两档都读回 65536、实收都是 64 包）。
改后：4 个用例全部通过，数字与 Linux 对照表逐项一致。

### 0.3 跑全部宿主单测

```sh
cargo test --locked -p ax-net --features host-test --lib
```

预期：`test result: ok. 173 passed; 0 failed`（169 个既有用例 + 4 个新增用例）。

（可选）复跑 Linux 侧对照程序：

```sh
gcc -O2 -Wall -Wextra -o linux_udp_baseline linux_udp_baseline.c && ./linux_udp_baseline
```

# 一、问题定位



## 第一部分：配置套接字接口如何处理配置选项（set）及返回配置（get）

配置socket是通过set_option()和get_option()完成。
我们的测试部分封装了两个函数

```rust
    fn get_rcvbuf(sock: &UdpSocket) -> usize {
        let mut got = 0usize;
        sock.get_option(GetSocketOption::ReceiveBuffer(&mut got))
            .unwrap();
        got
    }

    fn set_rcvbuf(sock: &UdpSocket, req: usize) -> usize {
        sock.set_option(SetSocketOption::ReceiveBuffer(&req))
            .unwrap();
        get_rcvbuf(sock)
    }
```

这两个函数都会落到 udp.rs 为 UdpSocket 实现的 Configurable trait

```rust
impl Configurable for UdpSocket {
    fn get_option_inner(&self, option: &mut GetSocketOption) -> NetResult<bool> {
        use GetSocketOption as O;

        if self.general.get_option_inner(option)? {
            return Ok(true);
        }
        match option {
            O::SendBuffer(size) => {
                **size = UDP_TX_BUF_LEN;
            }
            O::ReceiveBuffer(size) => {
                **size = UDP_RX_BUF_LEN;
            }
	    //其他无关分支
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn set_option_inner(&self, option: SetSocketOption) -> NetResult<bool> {
        use SetSocketOption as O;

        if let O::IpTos(tos) = option {
            self.general.set_ip_tos(*tos);
            self.sync_tracked_egress_ip_tos();
            return Ok(true);
        }

        if self.general.set_option_inner(option)? {
            return Ok(true);
        }
        match option {
            O::Ttl(ttl) => {
                self.with_smol_socket(|socket| {
                    socket.set_hop_limit(Some(*ttl));
                });
            }
	    //其他无关分支
            _ => return Ok(false),
        }
        Ok(true)
    }
}
```

这两个函数都对设置选项进行了分发，其中属于general.rs处理的通用选项走self.general.set【get】_option_inner(option)调用
如果不在通用选项里则落回udp.rs处理。

get在udp.rs处理，这里直接使用了常量返回，这是我们读取到64KB返回值的来源

```rust
pub const UDP_RX_BUF_LEN: usize = 64 * 1024;
pub const UDP_TX_BUF_LEN: usize = 64 * 1024;
```

set在general.rs中处理
在匹配到【发送接受缓冲区选项】时，不做任何操作

```rust
            O::SendBuffer(_) | O::ReceiveBuffer(_) => {
                // TODO(mivik): implement buffer size options
            }
```

因此general.rs会返回Ok(true),在udp.rs中也会直接返回成功。

## 第二部分：下层实际何时分配64KB缓冲空间

set无效，get部分没有真的读取参数，它依靠64KB约定。
之后看系统实际在什么时候配置64KB缓冲，以什么方式配置。

socket拥有handle，在新创建一个套接字的时候应该对缓冲区有默认配置，之后修改时也应该改变这个成员。
下面是Udpsocket创建，其中发送/接受缓冲区交给smoltcp处理

```rust
impl UdpSocket {
    /// Creates a new UDP socket.
    pub fn new() -> Self {
        Self {
            handle: SOCKET_SET.add(smol::Socket::new(
                smol::PacketBuffer::new(vec![PacketMetadata::EMPTY; 256], vec![0; UDP_RX_BUF_LEN]),
                smol::PacketBuffer::new(vec![PacketMetadata::EMPTY; 256], vec![0; UDP_TX_BUF_LEN]),
            )),
            bind_lock: Mutex::new(()),
            local_addr: Mutex::new(None),
            peer_addr: Mutex::new(None),
            shutdown_state: AtomicU8::new(0),

            general: GeneralOptions::new(2, 2, 17), // SOCK_DGRAM
            poll_state: Arc::new(PollSet::new()),
            readiness_version: ReadinessVersion::new(),
            tos_keys: RawSpinLock::new(Vec::new()),
            cork: Mutex::new(None),
            multicast: Mutex::new(Ipv4MulticastState::default()),
        }
    }
}
```

其中有两个vec
一个是vec![PacketMetadata::EMPTY; 256]，它限制了元数据个数，即最多接受报文个数
一个是缓冲区大小vec![0; UDP_RX_BUF_LEN]，它限制了实际的数据量上限，这里直接使用常数上限UDP_RX_BUF_LEN

# 二、新实现说明



## 第一部分：实现说明

根据linux行为对照，我们把接受缓冲区设置为申请量的二倍，并用同样的最大最小值进行限制

```text
 ring     = req.clamp(1_152, 212_992)
 readback = 2 * ring
```

 整体方案：         
1.拦截ReceiveBuffer(size)请求，在udp.rs内完成处理    
2.改容量时新建一个smol::Socket,其容量设为新分配值
3.建一个临时缓冲区用于接受旧socket缓冲区内全部内容       
4.将旧socket的所有状态赋给新socket，让新socket在socket序列中接管handle 
5.修改读取逻辑try_recv先从临时缓冲区读取，读取完毕后销毁    
6.改动所有依赖recv是否空的判断

## 第二部分：(udp.rs) fn get_option_inner

利用smoltcp接口

```rust
// smoltcp/src/socket/udp.rs:329
   pub fn payload_recv_capacity(&self) -> usize {
 self.rx_buffer.payload_capacity() }
```

```rust
// udp.rs:354 改成
   O::ReceiveBuffer(size) => {
       **size = self.with_smol_socket(|s| s.payload_recv_capacity()) * 2;
   }
```

## 第三部分：容量设置和旧报文保存

这部分需要实现：1.改容量 2.之前容量已存入内容仍可被recv
所以方案是

**(udp.rs) fn set_option_inner**

```rust
//将O::ReceiveBuffer(size)提前拦截，调用自己的设置缓冲区函数
       if let O::ReceiveBuffer(size) = option {
           self.set_receive_buffer(*size)?;
           return Ok(true);
       }

       if self.general.set_option_inner(option)? { return Ok(true); }
```

**(udp.rs) fn set_receive_buffer**

```rust
fn set_receive_buffer(&self, requested: usize) -> NetResult<()> {
    // 1. 先算出新容量，上下限与 Linux 一致
    let ring = requested.clamp(UDP_RCVBUF_MIN_RING, UDP_RCVBUF_MAX);

    // 容量没变就直接返回，重复设置同一个值不搬队列
    {
        let mut sockets = SOCKET_SET.inner.lock();
        let socket = sockets.get_mut::<smol::Socket>(self.handle);
        if socket.payload_recv_capacity() == ring {
            return Ok(());
        }
    }

    // 发送缓冲区在旧 socket 里取不出来，换之前先排空；这一步内部要锁 socket 序列，必须在锁外调用
    flush_egress();

    // 以下全部在同一把 socket 序列锁里完成，避免中途被 poll插进来
    let mut sockets = SOCKET_SET.inner.lock();
    let socket = sockets.get_mut::<smol::Socket>(self.handle);

    // 取出旧 socket 需要继承的状态
    let endpoint = socket.endpoint();
    let hop_limit = socket.hop_limit();
    let multicast_hop_limit = socket.multicast_hop_limit();
    let multicast_loop = socket.multicast_loop();

    // 旧缓冲区里的全部内容按原序搬进临时缓冲区
    {
        let mut pending = self.pending_datagrams.lock();
        while socket.can_recv() {
            let (payload, meta) = socket.recv().map_err(|_| NetError::WouldBlock)?;
            pending.push_back((payload.to_vec(), meta));
        }
    }

    // 新建 smol::Socket，接收区容量为 ring，发送区保持原值
    let mut replacement = smol::Socket::new(
        smol::PacketBuffer::new(vec![PacketMetadata::EMPTY; 256], vec![0; ring]),
        smol::PacketBuffer::new(vec![PacketMetadata::EMPTY; 256], vec![0; UDP_TX_BUF_LEN]),
    );
    // 把旧状态给新 socket，再让它接管同一个 handle
    replacement.bind(endpoint).map_err(|error| match error {
        smol::BindError::InvalidState => NetError::InvalidInput,
        smol::BindError::Unaddressable => NetError::ConnectionRefused,
    })?;
    replacement.set_hop_limit(hop_limit);
    replacement.set_multicast_hop_limit(multicast_hop_limit);
    replacement.set_multicast_loop(multicast_loop);
    *socket = replacement;
    drop(sockets);

    request_poll();
    Ok(())
}
```

## 第四部分：(udp.rs) 临时缓冲区和读取逻辑

**(udp.rs) struct UdpSocket 新成员**

```rust
    /// Datagrams carried over from the previous receive ring when `SO_RCVBUF`
    /// shrinks. smoltcp cannot enqueue into its receive ring again, so these are
    /// served directly and are always older than anything the ring holds.
    /// Only accessed while holding the socket-set lock.
    pending_datagrams: Mutex<VecDeque<(Vec<u8>, UdpMetadata)>>,
```

**(udp.rs) fn new**

```rust
            pending_datagrams: Mutex::new(VecDeque::new()),
```

原来的 try_recv 把“拿到报文之后”的处理直接写在了 with_smol_socket 的闭包里。
如果要优先读取临时缓冲区里的报文，报文处理可以被复用，因此单独封装函数：

```rust
    fn deliver_datagram(&self, src: &[u8], meta: &UdpMetadata, dst: &mut impl Write,
                        options: &mut RecvOptions, expected_remote: &mut ExpectedRemote) -> NetResult<usize>
```

它只做纯内存搬运：来源地址回填/过滤、no_source、写入 dst 与 MSG_TRUNC 标记、cmsg。它内部不能访问 socket 序列，否则 ring 路径下持锁重入会死锁。

**(udp.rs) fn try_recv**

```rust
        self.with_smol_socket(|socket| {
            // 先读取临时缓冲区
            let carried = {
                let mut pending = self.pending_datagrams.lock();
                if options.flags.contains(RecvFlags::PEEK) {
                    // PEEK复制一份
                    pending.front().map(|(src, meta)| (src.clone(), *meta))
                } else {
                    // 非 PEEK 直接弹出
                    pending.pop_front()
                }
            };
            if let Some((src, meta)) = carried {
                return self.deliver_datagram(&src, &meta, &mut dst, options, &mut expected_remote);
            }

            if !socket.can_recv() {
                ...连续 EOF / WouldBlock 分支不变...
            } else {
                ...ring 分支不变，只把尾段换成下面的调用...
                    Ok((src, meta)) => {
                        self.deliver_datagram(src, &meta, &mut dst, options, &mut expected_remote)
                    }
            }
        })
```

## 第五部分：(udp.rs) fn poll —— 依赖“recv 是否为空”的判断

全文件只有两处依赖 recv 为空：try_recv（666 行）和 poll（815 行），两处都要把临时缓冲区算进去。

```rust
    fn poll(&self) -> IoEvents {
        ...
        self.with_smol_socket(|socket| {
            // 临时缓冲区非空->可读
            let has_pending = !self.pending_datagrams.lock().is_empty();
            events.set(IoEvents::IN, has_pending || socket.can_recv() || shutdown & RCV_SHUTDOWN != 0);
            events.set(IoEvents::OUT, socket.can_send() || shutdown & SEND_SHUTDOWN != 0);
        });
        ...
    }
```

两处加锁顺序一致：先 socket 序列，再临时缓冲区，不会死锁。

## 第六部分：(consts.rs) 上下限

```rust
pub const UDP_RCVBUF_MAX: usize = 212_992;     // 对齐 Linux 默认 net.core.rmem_max
pub const UDP_RCVBUF_MIN_RING: usize = 1_152;  // SOCK_MIN_RCVBUF(2304) / 2
```

代入 ring = req.clamp(1152, 212992)、readback = 2 * ring，与 Linux 的 max(2 * min(req, rmem_max), 2304) 在整个区间上等价：

```text
    申请 1        -> 读回 2304
    申请 1024     -> 读回 2304
    申请 8192     -> 读回 16384
    申请 131072   -> 读回 262144
    申请 1048576  -> 读回 425984
```

默认值不动：不调用 setsockopt 时 ring 仍是 UDP_RX_BUF_LEN(65536)，读回 131072。Linux 默认读回是 212992（rmem_default 不乘 2），这里选择保持原有默认行为，只保证设置之后的读回规则一致。

## 第八部分：新实现如何限制每个套接字的内存用量

1. 接收净荷上限由 ring 决定：ring = clamp(req, 1152, 212992)。
2. 报文条数上限仍是 256 个 slot。
3. 发送区保持 UDP_TX_BUF_LEN = 65536。
4. 缩容后临时缓冲区里最多是旧 ring 的全部内容，旧 ring 搬空后不再占报文，所以单个 socket 的净荷总量不超过 旧 ring + 新 ring。
5. 不调用 setsockopt 时就是创建socket默认的65536。

## 第九部分：缩容时如何处理已排队报文

1. 缩容时把旧 ring 里的报文全部取出，按原序压入 pending_datagrams，连 UdpMetadata 一起保存。
2. try_recv 先读 pending_datagrams 再读 ring，所以老报文先出，顺序和内容都保持原样。
3. PEEK 只看不弹出；被来源过滤拒绝的报文照旧消费掉。
4. 新报文进新 ring，缩容后的容量立刻生效。

## 第十一部分：验证

```text
cargo test --locked -p ax-net --features host-test --lib
test result: ok. 173 passed; 0 failed   （169 个既有用例 + 4 个新增用例）
```

```text
cargo test --locked -p ax-net --features host-test --lib rcvbuf_tests -- --nocapture --test-threads=1
```

```text
场景                     Linux                   修改前              修改后
8 KiB 申请读回            16384                   65536               16384
128 KiB 申请读回          262144                  65536               262144
小档实收                  8 包 / 8192 B           64 包 / 65536 B     8 包 / 8192 B
大档实收                  100 包 / 102400 B       64 包 / 65536 B     100 包 / 102400 B
缩容后读老报文            100 包，原序原内容      64 包               100 包，原序原内容
读空后重发                8 包                    64 包               8 包
申请 1 MiB / 1 B          425984 / 2304           65536 / 65536       425984 / 2304
```

代码提交：tgoskits 5f218a9bd（实现）、782e152b3（测试）

# 三、输出文件说明

## 3.1 目录结构

```text
任务一交付/
├── README.md                        本文件
├── patches/
│   ├── 0001-test-...patch          测试脚手架 + 4 个复现/回归用例
│   ├── 0002-fix-...patch           修复（含非 PEEK 读取零拷贝）
│   ├── ax-net-so-rcvbuf.diff       上面两个提交合并成的单个补丁
│   └── README.md                   补丁包的应用方式与验证方式
├── linux_udp_baseline.c            Linux 回环对照程序（段0~段4）
├── linux_udp_baseline_result.txt   Linux 侧基准数据
├── step3_repro_before_fix.txt      修改前复现（4 个用例失败）
├── step5_after_fix.txt             修改后（4 个用例通过）
└── step5_full_suite_after_fix.txt  全量宿主单测结果
```

## 3.2 文件说明

| 文件 | 内容 | 由什么命令产生 |
|---|---|---|
| `README.md` | 打补丁与测试命令、问题定位、新实现说明、输出文件说明 | 无 |
| `patches/0001-test-...patch` | 宿主测试脚手架 + 4 个复现/回归用例（`cfg(test)`+`host-test`，不影响产品编译） | `git format-patch` |
| `patches/0002-fix-...patch` | `SO_RCVBUF` 真正生效：`net/ax-net/src/{consts,udp}.rs`，含非 PEEK 读取零拷贝 | `git format-patch` |
| `patches/ax-net-so-rcvbuf.diff` | 两个提交合并后的同一改动 | `git diff` |
| `patches/README.md` | 补丁包的应用方式（`git am`）与验证方式 | 无 |
| `linux_udp_baseline.c` | Linux 回环对照程序，段0~段4 顺序执行 | 无 |
| `linux_udp_baseline_result.txt` | Linux 侧基准数据（读回值、实收包数、缩容行为） | `./linux_udp_baseline` |
| `step3_repro_before_fix.txt` | 修改前复现：4 个用例全部失败，两档都读回 65536、各收 64 包 | 0.2 的命令 |
| `step5_after_fix.txt` | 修改后：4 个用例全部通过 | 0.2 的命令 |
| `step5_full_suite_after_fix.txt` | 修改后全量宿主单测：173 passed, 0 failed | 0.3 的命令 |

## 3.3 表格数据的出处

| 数据 | 在哪 |
|---|---|
| Linux 的读回值 / 实收包数 / 缩容行为 | `linux_udp_baseline_result.txt` |
| 改前：读回 65536、两档各 64 包、缩容后仍 64 包 | `step3_repro_before_fix.txt` |
| 改后：16384 / 262144、8 包 / 100 包、缩容后老报文 100 包、重发 8 包 | `step5_after_fix.txt` |
| 全量单测 `173 passed; 0 failed` | `step5_full_suite_after_fix.txt` |
