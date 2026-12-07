//! UDP socket implementation.
//!
//! UDP sockets wrap smoltcp datagram sockets with POSIX-style bind/connect,
//! per-address port ownership, connected-peer filtering, route-aware source
//! selection, and MSG_MORE corking for datagram coalescing.
//!
//! # Bind And Routing Semantics
//!
//! Public binds are checked through `SocketSetWrapper` so wildcard and specific
//! address conflicts match Linux expectations. When a socket is connected or
//! sends to a destination, the control plane selects the source address and
//! device binding from the route table unless the socket was explicitly bound
//! to a concrete local address/interface.
//!
//! # Datagram Semantics
//!
//! smoltcp stores UDP payload plus metadata, while the POSIX surface exposes
//! per-call source addresses, `MSG_TRUNC`, `MSG_PEEK`, `MSG_DONTWAIT`, and
//! `MSG_MORE`. This module is responsible for preserving message boundaries and
//! for filtering connected sockets to their expected peer.
//!
//! # Polling
//!
//! UDP send/recv operations request the unique protocol executor after socket
//! state changes. They do not run the interface poll loop directly.

use alloc::{boxed::Box, collections::VecDeque, sync::Arc, vec, vec::Vec};
use core::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::atomic::{AtomicU8, Ordering},
    task::Waker,
};

use ax_io::prelude::*;
use ax_sync::{Mutex, RawSpinLock};
use axpoll::{ExclusiveRegistrationSink, IoEvents, Pollable, SharedRegistrationSink};
use axpoll_set::PollSet;
use smoltcp::{
    iface::SocketHandle,
    phy::PacketMeta,
    socket::udp::{self as smol, UdpMetadata},
    storage::PacketMetadata,
    wire::{IpAddress, IpEndpoint, IpListenEndpoint, IpProtocol},
};

use crate::{
    ConnectStatus, IpCmsg, NetError, NetResult, ReadinessVersion, RecvFlags, RecvOptions,
    SOCKET_SET, SendFlags, SendOptions, Shutdown, SocketAddrEx, SocketDeferPollWake, SocketOps,
    addr::allocate_ephemeral_port,
    config::{DeviceBinding, InterfaceId},
    consts::{UDP_RCVBUF_MAX, UDP_RCVBUF_MIN_RING, UDP_RX_BUF_LEN, UDP_TX_BUF_LEN},
    flush_egress,
    general::GeneralOptions,
    get_control, interface_by_id,
    ip_tos::{EgressIpTosKey, clear_egress_ip_tos, set_egress_ip_tos},
    options::{
        Configurable, GetSocketOption, Ipv4MulticastInterface, Ipv4MulticastMembership,
        SetSocketOption,
    },
    request_poll,
    rx_meta::{ReceivedTrafficClass, received_traffic_class},
};

const RCV_SHUTDOWN: u8 = 1;
const SEND_SHUTDOWN: u8 = 2;
const SHUTDOWN_MASK: u8 = RCV_SHUTDOWN | SEND_SHUTDOWN;

/// Buffered state for MSG_MORE corking: captures the target endpoint
/// and source address at the first MSG_MORE call so the merged datagram
/// is always delivered to the correct peer regardless of subsequent
/// calls' addresses.
struct CorkState {
    buf: Vec<u8>,
    remote: IpEndpoint,
    source: IpAddress,
}

#[derive(Default)]
struct Ipv4MulticastState {
    output: Ipv4MulticastInterface,
    memberships: Vec<(Ipv4Addr, InterfaceId)>,
}

/// How the source of the next datagram is reported or filtered.
enum ExpectedRemote {
    Any,
    AnyDiscard,
    Expecting(IpEndpoint),
}

/// A UDP socket that provides POSIX-like APIs.
pub struct UdpSocket {
    /// Handle into the global smoltcp socket set.
    handle: SocketHandle,
    /// Serializes the multi-step public bind transaction.
    bind_lock: Mutex<()>,
    /// Bound local endpoint as exposed by POSIX socket calls.
    local_addr: Mutex<Option<IpEndpoint>>,
    /// Connected remote endpoint plus selected source address.
    peer_addr: Mutex<Option<(IpEndpoint, IpAddress)>>,
    /// Permanent shutdown bits, published before waking local waiters.
    shutdown_state: AtomicU8,

    /// Shared socket options and blocking helpers.
    general: GeneralOptions,
    /// Multiplexes protocol and timer wakeups to owned poll registrations.
    poll_state: Arc<PollSet>,
    /// Generation published for each socket readiness wake.
    readiness_version: ReadinessVersion,
    /// Egress IP_TOS policies registered for recently used UDP destinations.
    tos_keys: RawSpinLock<Vec<EgressIpTosKey>>,
    /// MSG_MORE corking state: captures endpoint at first MSG_MORE
    /// so the merged datagram always goes to the correct peer.
    // Linux serializes UDP corking with the process-context socket lock. This
    // state may remain held while the global protocol socket is contended, so
    // it must be sleepable rather than an IRQ-disabling raw spin lock.
    // It also serializes sends with write shutdown. When both are needed,
    // peer_addr precedes cork; neither lock may be held across poll wakeups.
    cork: Mutex<Option<CorkState>>,
    /// Membership changes precede service/socket-set locks; the poller never
    /// takes this lock. Each entry owns one shared interface membership.
    multicast: Mutex<Ipv4MulticastState>,
    /// Datagrams carried over from the previous receive ring when `SO_RCVBUF`
    /// shrinks. smoltcp cannot enqueue into its receive ring again, so these are
    /// served directly and are always older than anything the ring holds.
    /// Only accessed while holding the socket-set lock.
    pending_datagrams: Mutex<VecDeque<(Vec<u8>, UdpMetadata)>>,
}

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
            pending_datagrams: Mutex::new(VecDeque::new()),
        }
    }

    /// Returns the latest readiness wake generation for edge-triggered pollers.
    pub fn readiness_version(&self) -> u64 {
        self.readiness_version.current()
    }

    /// Restricts this socket to one interface for route selection.
    pub fn bind_device(&self, interface_id: InterfaceId) -> NetResult {
        if interface_by_id(interface_id).is_none() {
            return Err(NetError::NoSuchDevice);
        }
        self.general.set_device_binding(DeviceBinding {
            bound_if: Some(interface_id),
        });
        Ok(())
    }

    /// Borrows the underlying smoltcp UDP socket by handle.
    fn with_smol_socket<R>(&self, f: impl FnOnce(&mut smol::Socket) -> R) -> R {
        SOCKET_SET.with_socket_mut::<smol::Socket, _, _>(self.handle, f)
    }

    /// Delivers one already-dequeued datagram: reports or filters its source,
    /// copies the payload into `dst` and fills the ancillary data in `options`.
    ///
    /// Must not touch the socket set: the receive paths that call it already
    /// hold its lock.
    fn deliver_datagram(
        &self,
        src: &[u8],
        meta: &UdpMetadata,
        dst: &mut impl Write,
        options: &mut RecvOptions,
        expected_remote: &mut ExpectedRemote,
    ) -> NetResult<usize> {
        match expected_remote {
            ExpectedRemote::Any => {
                if let Some(remote_addr) = options.from.as_deref_mut() {
                    *remote_addr = SocketAddrEx::Ip(meta.endpoint.into());
                }
            }
            ExpectedRemote::AnyDiscard => {
                // recv() with no addr buffer and no peer — accept from any
            }
            ExpectedRemote::Expecting(expected) => {
                if (!expected.addr.is_unspecified() && expected.addr != meta.endpoint.addr)
                    || (expected.port != 0 && expected.port != meta.endpoint.port)
                {
                    return Err(NetError::WouldBlock);
                }
            }
        }
        if let Some(no_source) = options.no_source.as_deref_mut() {
            *no_source = false;
        }

        let read = dst.write(src)?;
        if read < src.len() {
            warn!("UDP message truncated: {} -> {} bytes", src.len(), read);
            if let Some(ref mut truncated) = options.truncated {
                **truncated = true;
            }
        }

        if let Some(cmsg) = options.cmsg.as_deref_mut()
            && let Some(traffic_class) = received_traffic_class(meta.meta)
        {
            match traffic_class {
                ReceivedTrafficClass::Ipv4(tos) if self.general.recv_traffic_class() => {
                    cmsg.push(Box::new(IpCmsg::Ipv6TrafficClass(tos)));
                }
                ReceivedTrafficClass::Ipv4(tos) if self.general.recv_tos() => {
                    cmsg.push(Box::new(IpCmsg::Ipv4Tos(tos)));
                }
                ReceivedTrafficClass::Ipv6(tclass) if self.general.recv_traffic_class() => {
                    cmsg.push(Box::new(IpCmsg::Ipv6TrafficClass(tclass)));
                }
                _ => {}
            }
        }

        Ok(if options.flags.contains(RecvFlags::TRUNCATE) {
            src.len()
        } else {
            read
        })
    }

    /// Applies `SO_RCVBUF` to this socket.
    ///
    /// The smoltcp receive ring is the payload budget, so changing the option
    /// means replacing the smoltcp socket: a `PacketBuffer` can neither be
    /// resized nor taken out. Datagrams still queued in the old ring move to
    /// `pending_datagrams` first, because smoltcp has no way to enqueue into its
    /// receive ring again and dropping them would break the contract that queued
    /// data survives a shrink.
    fn set_receive_buffer(&self, requested: usize) -> NetResult<()> {
        let ring = requested.clamp(UDP_RCVBUF_MIN_RING, UDP_RCVBUF_MAX);

        // Fast path: the ring already has the requested capacity.
        {
            let mut sockets = SOCKET_SET.inner.lock();
            let socket = sockets.get_mut::<smol::Socket>(self.handle);
            if socket.payload_recv_capacity() == ring {
                return Ok(());
            }
        }

        // The transmit buffer lives inside the old socket and cannot be taken
        // out, so drain egress before the socket is replaced. This locks the
        // socket set internally and must run without that lock held.
        flush_egress();

        // One socket-set critical section: reading the carried-over state,
        // draining the old ring and installing the replacement must not be
        // interleaved with a protocol poll.
        let mut sockets = SOCKET_SET.inner.lock();
        let socket = sockets.get_mut::<smol::Socket>(self.handle);
        if socket.payload_recv_capacity() == ring {
            return Ok(());
        }

        let endpoint = socket.endpoint();
        let hop_limit = socket.hop_limit();
        let multicast_hop_limit = socket.multicast_hop_limit();
        let multicast_loop = socket.multicast_loop();

        // Keep queued datagrams readable in order, with their source metadata, so
        // recvfrom still reports the original peer after a shrink.
        {
            let mut pending = self.pending_datagrams.lock();
            while socket.can_recv() {
                let (payload, meta) = socket.recv().map_err(|_| NetError::WouldBlock)?;
                pending.push_back((payload.to_vec(), meta));
            }
        }

        let mut replacement = smol::Socket::new(
            smol::PacketBuffer::new(vec![PacketMetadata::EMPTY; 256], vec![0; ring]),
            smol::PacketBuffer::new(
                vec![PacketMetadata::EMPTY; 256],
                vec![0; UDP_TX_BUF_LEN],
            ),
        );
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

    /// Returns the connected peer and cached source address.
    fn remote_endpoint(&self) -> NetResult<(IpEndpoint, IpAddress)> {
        let (endpoint, source) = match self.peer_addr.try_lock() {
            Some(addr) => addr.ok_or(NetError::NotConnected)?,
            None => return Err(NetError::NotConnected),
        };
        if endpoint.addr.is_multicast() {
            Ok((endpoint, self.send_source_for_remote(&endpoint.addr)?))
        } else {
            Ok((endpoint, source))
        }
    }

    /// Selects the source address used to reach `remote`.
    fn source_for_remote(&self, remote: &IpAddress) -> NetResult<IpAddress> {
        Ok(get_control()
            .select_route_with_binding(remote, self.general.device_binding())?
            .source)
    }

    fn send_source_for_remote(&self, remote: &IpAddress) -> NetResult<IpAddress> {
        if let IpAddress::Ipv4(group) = remote
            && group.is_multicast()
        {
            let output = self.multicast.lock().output;
            return self
                .resolve_multicast_interface(*group, output)
                .map(|(_, source)| source);
        }
        if let Some(local_ep) = *self.local_addr.lock()
            && !local_ep.addr.is_multicast()
            && !local_ep.addr.is_unspecified()
        {
            Ok(local_ep.addr)
        } else {
            self.source_for_remote(remote)
        }
    }

    fn source_and_binding_update_for_remote(
        &self,
        remote: &IpAddress,
    ) -> NetResult<(IpAddress, bool)> {
        if remote.is_multicast() {
            return Ok((self.send_source_for_remote(remote)?, false));
        }
        if let Some(local_ep) = *self.local_addr.lock()
            && !local_ep.addr.is_multicast()
            && !local_ep.addr.is_unspecified()
        {
            Ok((local_ep.addr, false))
        } else {
            Ok((self.source_for_remote(remote)?, true))
        }
    }

    fn track_egress_ip_tos(&self, local_addr: Option<IpAddress>, remote: IpEndpoint) {
        let tos = self.general.ip_tos();
        if tos == 0 {
            return;
        }
        let Some(local_addr) = local_addr else {
            return;
        };
        let Some(local) = self.local_addr.lock().map(|endpoint| IpEndpoint {
            addr: local_addr,
            port: endpoint.port,
        }) else {
            return;
        };
        let Some(key) = EgressIpTosKey::exact(IpProtocol::Udp, local, remote) else {
            return;
        };

        let mut keys = self.tos_keys.lock();
        if !keys.contains(&key) {
            keys.push(key);
        }
        set_egress_ip_tos(key, tos);
    }

    fn sync_tracked_egress_ip_tos(&self) {
        let tos = self.general.ip_tos();
        for key in self.tos_keys.lock().iter().copied() {
            set_egress_ip_tos(key, tos);
        }
    }

    fn clear_tracked_egress_ip_tos(&self) {
        for key in self.tos_keys.lock().drain(..) {
            clear_egress_ip_tos(key);
        }
    }

    fn resolve_multicast_interface(
        &self,
        group: Ipv4Addr,
        selection: Ipv4MulticastInterface,
    ) -> NetResult<(InterfaceId, IpAddress)> {
        let binding = self.general.device_binding();
        let selected = if let Some(interface_id) = selection.interface {
            Some(interface_id)
        } else if !selection.address.is_unspecified() {
            get_control()
                .local_binding_for(&IpListenEndpoint {
                    addr: Some(IpAddress::Ipv4(selection.address)),
                    port: 0,
                })?
                .bound_if
        } else {
            binding.bound_if
        };
        let interface_id = match selected {
            Some(interface_id) => interface_id,
            None => get_control().select_route(&IpAddress::Ipv4(group))?.interface_id,
        };
        if binding.bound_if.is_some_and(|bound| bound != interface_id) {
            return Err(NetError::InvalidInput);
        }
        let interface = interface_by_id(interface_id).ok_or(NetError::NoSuchDevice)?;
        let source = interface.ipv4.ok_or(NetError::NoSuchDeviceOrAddress)?.address.address();
        Ok((interface_id, IpAddress::Ipv4(source)))
    }

    fn add_ipv4_membership(&self, request: Ipv4MulticastMembership) -> NetResult {
        if !request.group.is_multicast() {
            return Err(NetError::InvalidInput);
        }
        let (interface_id, _) =
            self.resolve_multicast_interface(request.group, request.interface)?;
        let mut multicast = self.multicast.lock();
        let membership = (request.group, interface_id);
        if multicast.memberships.contains(&membership) {
            return Err(NetError::AddrInUse);
        }
        crate::get_service().join_ipv4_multicast(request.group, interface_id)?;
        multicast.memberships.push(membership);
        drop(multicast);
        request_poll();
        Ok(())
    }

    fn drop_ipv4_membership(&self, request: Ipv4MulticastMembership) -> NetResult {
        if !request.group.is_multicast() {
            return Err(NetError::InvalidInput);
        }
        let interface_id = if request.interface == Ipv4MulticastInterface::default() {
            None
        } else {
            Some(self.resolve_multicast_interface(request.group, request.interface)?.0)
        };
        let mut multicast = self.multicast.lock();
        let index = multicast.memberships.iter().position(|(group, id)| {
            *group == request.group && interface_id.is_none_or(|selected| selected == *id)
        }).ok_or(NetError::NoSuchDeviceOrAddress)?;
        let (group, interface_id) = multicast.memberships.swap_remove(index);
        crate::get_service().leave_ipv4_multicast(group, interface_id);
        drop(multicast);
        request_poll();
        Ok(())
    }

    fn leave_ipv4_memberships(&self) {
        let memberships = core::mem::take(&mut self.multicast.lock().memberships);
        if memberships.is_empty() {
            return;
        }
        {
            let mut service = crate::get_service();
            for (group, interface_id) in memberships {
                service.leave_ipv4_multicast(group, interface_id);
            }
        }
        request_poll();
    }
}

impl Configurable for UdpSocket {
    fn get_option_inner(&self, option: &mut GetSocketOption) -> NetResult<bool> {
        use GetSocketOption as O;

        if self.general.get_option_inner(option)? {
            return Ok(true);
        }
        match option {
            O::Ttl(ttl) => {
                self.with_smol_socket(|socket| {
                    **ttl = socket.hop_limit().unwrap_or(64);
                });
            }
            O::SendBuffer(size) => {
                **size = UDP_TX_BUF_LEN;
            }
            O::ReceiveBuffer(size) => {
                // The receive ring is the payload budget. Report it the way Linux
                // does: twice the capacity the socket can actually queue.
                **size = self.with_smol_socket(|socket| socket.payload_recv_capacity()) * 2;
            }
            O::Ipv4MulticastInterface(interface) => {
                **interface = self.multicast.lock().output;
            }
            O::Ipv4MulticastTtl(ttl) => {
                **ttl = self.with_smol_socket(|socket| socket.multicast_hop_limit());
            }
            O::Ipv4MulticastLoop(enabled) => {
                **enabled = self.with_smol_socket(|socket| socket.multicast_loop());
            }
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

        // Handled here rather than in `GeneralOptions`, which treats the buffer
        // size options as no-ops and would swallow this request as if it had
        // succeeded. TCP and raw sockets never see this branch, so their
        // behaviour is unchanged.
        if let O::ReceiveBuffer(size) = option {
            self.set_receive_buffer(*size)?;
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
            O::Ipv4MulticastInterface(interface) => {
                if *interface != Ipv4MulticastInterface::default() {
                    self.resolve_multicast_interface(Ipv4Addr::new(224, 0, 0, 1), *interface)?;
                }
                self.multicast.lock().output = *interface;
            }
            O::Ipv4MulticastTtl(ttl) => {
                self.with_smol_socket(|socket| socket.set_multicast_hop_limit(*ttl));
            }
            O::Ipv4MulticastLoop(enabled) => {
                self.with_smol_socket(|socket| socket.set_multicast_loop(*enabled));
            }
            O::AddIpv4Membership(request) => self.add_ipv4_membership(*request)?,
            O::DropIpv4Membership(request) => self.drop_ipv4_membership(*request)?,
            _ => return Ok(false),
        }
        Ok(true)
    }
}
impl SocketOps for UdpSocket {
    /// Binds the UDP socket and records public port ownership.
    fn bind(&self, local_addr: SocketAddrEx) -> NetResult {
        let mut local_addr = local_addr.into_ip()?;
        let _bind_guard = self.bind_lock.lock();

        if self.local_addr.lock().is_some() {
            return Err(NetError::InvalidInput);
        }
        if local_addr.port() == 0 {
            local_addr.set_port(get_ephemeral_port()?);
        }

        let local_endpoint = IpEndpoint::from(local_addr);
        let endpoint = IpListenEndpoint {
            addr: (!local_endpoint.addr.is_unspecified()).then_some(local_endpoint.addr),
            port: local_endpoint.port,
        };
        let binding = if endpoint.addr.is_some_and(|address| address.is_multicast()) {
            DeviceBinding::default()
        } else {
            get_control().local_binding_for(&endpoint)?
        };

        self.with_smol_socket(|socket| {
            socket.bind(endpoint).map_err(|e| match e {
                smol::BindError::InvalidState => NetError::InvalidInput,
                smol::BindError::Unaddressable => NetError::ConnectionRefused,
            })
        })?;
        if let Err(err) = SOCKET_SET.udp_bind(
            self.handle,
            local_endpoint.addr,
            local_endpoint.port,
            self.general.reuse_port(),
            self.general.reuse_address(),
        ) {
            self.with_smol_socket(|socket| socket.close());
            return Err(err);
        }
        if binding.bound_if.is_some() {
            self.general.set_device_binding(binding);
        }

        *self.local_addr.lock() = Some(local_endpoint);
        info!("UDP socket {}: bound on {}", self.handle, endpoint);
        Ok(())
    }

    /// Stores a default peer and source address for connected UDP semantics.
    fn start_connect(&self, remote_addr: SocketAddrEx) -> NetResult<ConnectStatus> {
        let remote_addr = remote_addr.into_ip()?;
        let mut guard = self.peer_addr.lock();

        if self.local_addr.lock().is_none() {
            self.bind(SocketAddrEx::Ip(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                0,
            )))?;
        }

        let remote_addr = IpEndpoint::from(remote_addr);
        let local_port = self.local_addr.lock().map_or(0, |endpoint| endpoint.port);
        let (src, should_update_binding) =
            self.source_and_binding_update_for_remote(&remote_addr.addr)?;

        *guard = Some((remote_addr, src));

        if should_update_binding {
            self.general
                .set_device_binding(get_control().local_binding_for(&IpListenEndpoint {
                    addr: Some(src),
                    port: local_port,
                })?);
        }

        debug!("UDP socket {}: connected to {}", self.handle, remote_addr);
        Ok(ConnectStatus::Connected)
    }

    /// Sends one datagram, or appends to/flushed a MSG_MORE corked datagram.
    fn try_send(&self, mut src: impl Read + IoBuf, options: &mut SendOptions) -> NetResult<usize> {
        // MSG_OOB is only valid on stream sockets (SOCK_STREAM), not DGRAM.
        if options.flags.contains(SendFlags::OOB) {
            return Err(NetError::OperationNotSupported);
        }

        if self.local_addr.lock().is_none() {
            self.bind(SocketAddrEx::Ip(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                0,
            )))?;
        }
        // MSG_MORE buffers one datagram, bounded by its IP/UDP length fields
        // as well as the socket's TX capacity.
        let more = options.flags.contains(SendFlags::MORE);

        if more {
            let (remote_addr, source_addr) = match options.to.clone() {
                Some(addr) => {
                    let addr = IpEndpoint::from(addr.into_ip()?);
                    let src = self.send_source_for_remote(&addr.addr)?;
                    (addr, src)
                }
                None => match self.remote_endpoint() {
                    Ok((endpoint, src)) => (endpoint, src),
                    Err(_) => return Err(NetError::DestAddrRequired),
                },
            };
            if remote_addr.port == 0 || remote_addr.addr.is_unspecified() {
                return Err(NetError::InvalidInput);
            }
            let mut cork = self.cork.lock();
            let remote = cork.as_ref().map_or(remote_addr, |pending| pending.remote);
            let previous = cork.as_ref().map_or(0, |pending| pending.buf.len());
            let len = src.remaining();
            let total = previous.checked_add(len).ok_or(NetError::MessageTooLong)?;
            if total > max_payload_len(remote.addr) {
                return Err(NetError::MessageTooLong);
            }
            if self.shutdown_state.load(Ordering::Acquire) & SEND_SHUTDOWN != 0 {
                return Err(NetError::BrokenPipe);
            }
            let mut tmp = alloc::vec![0u8; len];
            let read = src.read(&mut tmp)?;
            if cork.is_none() {
                *cork = Some(CorkState {
                    buf: tmp[..read].to_vec(),
                    remote: remote_addr,
                    source: source_addr,
                });
            } else {
                cork.as_mut().unwrap().buf.extend_from_slice(&tmp[..read]);
            }
            return Ok(read);
        }

        // Resolve destination for direct send or cork flush.
        // None means unconnected socket without explicit destination;
        // the poller closure checks cork before demanding an address.
        let resolved = match options.to.clone() {
            Some(addr) => {
                let addr = IpEndpoint::from(addr.into_ip()?);
                let src = self.send_source_for_remote(&addr.addr)?;
                Some((addr, src))
            }
            None => self.remote_endpoint().ok(),
        };

        request_poll();
        let mut cork_guard = self.cork.lock();
        // When flushing corked data, always use the endpoint captured
        // at the first MSG_MORE call (matching Linux semantics).
        let (endpoint, local_addr, payload_len) = if let Some(ref c) = *cork_guard {
            let total = c
                .buf
                .len()
                .checked_add(src.remaining())
                .ok_or(NetError::MessageTooLong)?;
            if total > max_payload_len(c.remote.addr) {
                return Err(NetError::MessageTooLong);
            }
            (c.remote, Some(c.source), total)
        } else {
            match resolved {
                Some((remote, source)) => {
                    if remote.port == 0 || remote.addr.is_unspecified() {
                        return Err(NetError::InvalidInput);
                    }
                    if src.remaining() > max_payload_len(remote.addr) {
                        return Err(NetError::MessageTooLong);
                    }
                    (remote, Some(source), src.remaining())
                }
                None => return Err(NetError::DestAddrRequired),
            }
        };
        if self.shutdown_state.load(Ordering::Acquire) & SEND_SHUTDOWN != 0 {
            return Err(NetError::BrokenPipe);
        }
        let result = self.with_smol_socket(|socket| {
            if !socket.is_open() {
                // not connected
                Err(NetError::NotConnected)
            } else if !socket.can_send() {
                Err(NetError::WouldBlock)
            } else {
                self.track_egress_ip_tos(local_addr, endpoint);
                // UDP allows zero-length payloads (IP header + UDP header only).
                if payload_len == 0 {
                    socket
                        .send(
                            0,
                            UdpMetadata {
                                endpoint,
                                local_address: local_addr,
                                meta: PacketMeta::default(),
                            },
                        )
                        .map_err(|e| match e {
                            smol::SendError::BufferFull => NetError::WouldBlock,
                            smol::SendError::Unaddressable => NetError::ConnectionRefused,
                        })?;
                    *cork_guard = None;
                    return Ok(0);
                }
                let buf = socket
                    .send(
                        payload_len,
                        UdpMetadata {
                            endpoint,
                            local_address: local_addr,
                            meta: PacketMeta::default(),
                        },
                    )
                    .map_err(|e| match e {
                        smol::SendError::BufferFull => NetError::WouldBlock,
                        smol::SendError::Unaddressable => NetError::ConnectionRefused,
                    })?;
                let mut total_written = 0;
                let mut cur_read = 0;
                if let Some(ref c) = *cork_guard {
                    let n = c.buf.len().min(buf.len());
                    buf[..n].copy_from_slice(&c.buf[..n]);
                    total_written += n;
                }
                if total_written < buf.len() {
                    cur_read = src.read(&mut buf[total_written..])?;
                    total_written += cur_read;
                }
                assert_eq!(total_written, buf.len());
                // Success — clear cork state.
                *cork_guard = None;
                // Return only bytes consumed from the *current* user buffer.
                Ok(cur_read)
            }
        })?;
        request_poll();
        Ok(result)
    }

    /// Receives one datagram while honoring peer filters and recv flags.
    fn try_recv(&self, mut dst: impl Write, options: &mut RecvOptions) -> NetResult<usize> {
        let mut expected_remote = if options.from.is_some() {
            ExpectedRemote::Any
        } else {
            match self.remote_endpoint() {
                Ok((endpoint, _)) => ExpectedRemote::Expecting(endpoint),
                Err(_) => ExpectedRemote::AnyDiscard,
            }
        };

        request_poll();
        self.with_smol_socket(|socket| {
            // Datagrams carried over by a SO_RCVBUF shrink are older than anything
            // the current ring holds, so they are served first. PEEK keeps the head
            // queued, which is the only case that has to copy the payload.
            let carried = {
                let mut pending = self.pending_datagrams.lock();
                if options.flags.contains(RecvFlags::PEEK) {
                    pending.front().map(|(src, meta)| (src.clone(), *meta))
                } else {
                    pending.pop_front()
                }
            };
            if let Some((src, meta)) = carried {
                return self.deliver_datagram(&src, &meta, &mut dst, options, &mut expected_remote);
            }

            if !socket.can_recv() {
                // Linux dequeues datagrams before considering SHUT_RD. Its
                // empty-queue EOF path is reached only by blocking receives;
                // MSG_DONTWAIT and O_NONBLOCK still report EAGAIN.
                if self.shutdown_state.load(Ordering::Acquire) & RCV_SHUTDOWN != 0
                    && !self.general.nonblocking()
                    && !options.flags.contains(RecvFlags::DONTWAIT)
                {
                    if let Some(no_source) = options.no_source.as_deref_mut() {
                        *no_source = true;
                    }
                    Ok(0)
                } else {
                    Err(NetError::WouldBlock)
                }
            } else {
                let result = if options.flags.contains(RecvFlags::PEEK) {
                    socket.peek().map(|(data, meta)| (data, *meta))
                } else {
                    socket.recv()
                };
                match result {
                    Ok((src, meta)) => {
                        self.deliver_datagram(src, &meta, &mut dst, options, &mut expected_remote)
                    }
                    Err(smol::RecvError::Exhausted) => Err(NetError::WouldBlock),
                    Err(smol::RecvError::Truncated) => {
                        unreachable!("UDP socket recv never returns Err(Truncated)")
                    }
                }
            }
        })
    }

    fn local_addr(&self) -> NetResult<SocketAddrEx> {
        match self.local_addr.try_lock() {
            Some(addr) => addr
                .map(Into::into)
                .map(SocketAddrEx::Ip)
                .ok_or(NetError::NotConnected),
            None => Err(NetError::NotConnected),
        }
    }

    fn peer_addr(&self) -> NetResult<SocketAddrEx> {
        self.remote_endpoint()
            .map(|it| it.0.into())
            .map(SocketAddrEx::Ip)
    }

    fn shutdown(&self, how: Shutdown) -> NetResult {
        let mut shutdown = 0;
        if how.has_read() {
            shutdown |= RCV_SHUTDOWN;
        }
        if how.has_write() {
            shutdown |= SEND_SHUTDOWN;
        }
        let connected = {
            let peer = self.peer_addr.lock();
            let mut cork = self.cork.lock();
            if how.has_write() {
                *cork = None;
            }
            self.shutdown_state.fetch_or(shutdown, Ordering::Release);
            peer.is_some()
        };

        let mut events = IoEvents::empty();
        events.set(IoEvents::IN | IoEvents::RDHUP, how.has_read());
        events.set(IoEvents::OUT, how.has_write());
        events.set(
            IoEvents::HUP,
            self.shutdown_state.load(Ordering::Acquire) == SHUTDOWN_MASK,
        );
        self.readiness_version.publish();
        // SAFETY: permanent state is published and no socket lock is held.
        // Every blocked receiver must observe EOF, including exclusive ones.
        unsafe { self.poll_state.wake_all(events) };

        // Linux inet_shutdown applies the flags and wakes waiters even when
        // an unconnected UDP socket reports ENOTCONN to the shutdown caller.
        if connected {
            Ok(())
        } else {
            Err(NetError::NotConnected)
        }
    }
}

impl Pollable for UdpSocket {
    fn poll(&self) -> IoEvents {
        request_poll();
        let shutdown = self.shutdown_state.load(Ordering::Acquire);
        let mut events = IoEvents::empty();
        self.with_smol_socket(|socket| {
            // Datagrams carried over by a shrink keep the socket readable even when
            // the ring itself is empty.
            let has_pending = !self.pending_datagrams.lock().is_empty();
            events.set(
                IoEvents::IN,
                has_pending || socket.can_recv() || shutdown & RCV_SHUTDOWN != 0,
            );
            events.set(IoEvents::OUT, socket.can_send() || shutdown & SEND_SHUTDOWN != 0);
        });
        events.set(IoEvents::RDHUP, shutdown & RCV_SHUTDOWN != 0);
        events.set(IoEvents::HUP, shutdown == SHUTDOWN_MASK);
        events
    }

    unsafe fn register_shared(&self, sink: &mut dyn SharedRegistrationSink, events: IoEvents) {
        unsafe { sink.register_shared(&self.poll_state, events) };
        self.arm_poll_sources(events);
    }

    unsafe fn register_exclusive(
        &self,
        sink: &mut dyn ExclusiveRegistrationSink,
        events: IoEvents,
    ) {
        unsafe { sink.register_exclusive(&self.poll_state, events) };
        self.arm_poll_sources(events);
    }
}

impl UdpSocket {
    fn arm_poll_sources(&self, events: IoEvents) {
        self.with_smol_socket(|socket| {
            if events.contains(IoEvents::IN) {
                socket.register_recv_waker(&Waker::from(Arc::new(SocketDeferPollWake::new(
                    self.poll_state.clone(),
                    IoEvents::IN,
                    self.readiness_version.clone(),
                ))));
            }
            if events.contains(IoEvents::OUT) {
                socket.register_send_waker(&Waker::from(Arc::new(SocketDeferPollWake::new(
                    self.poll_state.clone(),
                    IoEvents::OUT,
                    self.readiness_version.clone(),
                ))));
            }
        });
        if events.intersects(IoEvents::IN | IoEvents::OUT) {
            self.general
                .register_waker(&Waker::from(Arc::new(SocketDeferPollWake::new(
                    self.poll_state.clone(),
                    events,
                    self.readiness_version.clone(),
                ))));
        }
    }
}

impl Default for UdpSocket {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        // Dispatch any datagram still queued in the TX buffer to its destination
        // while the socket is still open, so a send immediately followed by close
        // is not lost (Linux keeps the datagram in the peer's receive buffer).
        // smoltcp's `close()` drops the send buffer, so this must run before it.
        flush_egress();
        self.with_smol_socket(|socket| socket.close());
        self.leave_ipv4_memberships();
        self.clear_tracked_egress_ip_tos();
        SOCKET_SET.remove(self.handle);
    }
}

fn get_ephemeral_port() -> NetResult<u16> {
    allocate_ephemeral_port(|port| {
        SOCKET_SET.udp_port_available(IpAddress::Ipv4(Ipv4Addr::UNSPECIFIED), port)
    })
}

fn max_payload_len(remote: IpAddress) -> usize {
    // IPv4's total length includes the minimum 20-byte IP header, whereas
    // IPv6's payload length starts after its fixed header. UDP uses 8 bytes.
    let protocol_limit = match remote {
        IpAddress::Ipv4(_) => u16::MAX as usize - 20 - 8,
        IpAddress::Ipv6(_) => u16::MAX as usize - 8,
    };
    protocol_limit.min(UDP_TX_BUF_LEN)
}

// ---------------------------------------------------------------------------
// SO_RCVBUF regression tests (host-test only)
// ---------------------------------------------------------------------------
//
// Same segment layout, printing style and checks as the Linux baseline
// (`linux_udp_baseline.c`), so the two result tables line up line by line.
// Segment mapping to the acceptance table:
//   seg1 -> two tiers read back independently
//   seg2 -> one batch of numbered datagrams, read only after sending finishes
//   seg3 -> queue is over the small tier when shrinking 128 KiB -> 8 KiB
//   seg4 -> request above/below the clamp bounds
//
// Accounting convention under test (matches Linux):
//   clamped  = min(req, UDP_RCVBUF_MAX)
//   readback = max(2 * clamped, UDP_RCVBUF_MIN)   // getsockopt
//   ring     = clamped                            // payload bytes actually queued
#[cfg(all(test, feature = "host-test"))]
mod rcvbuf_tests {
    use std::{println, sync::Mutex as StdMutex};

    use super::*;

    const KIB: usize = 1024;
    const PKT_SIZE: usize = 1024;
    const BATCH: usize = 100;

    /// SERVICE/NET_CONTROL/SOCKET_SET are process-wide singletons: keep the
    /// segments serial even when the harness runs tests in parallel.
    static SEGMENT_LOCK: StdMutex<()> = StdMutex::new(());

    fn enter() -> std::sync::MutexGuard<'static, ()> {
        let guard = SEGMENT_LOCK.lock().unwrap_or_else(|poison| poison.into_inner());
        crate::init_host_loopback_for_test();
        guard
    }

    fn bind_loopback_udp() -> (UdpSocket, SocketAddrEx) {
        let sock = UdpSocket::new();
        sock.bind(SocketAddrEx::Ip(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            0,
        )))
        .unwrap();
        let addr = sock.local_addr().unwrap();
        (sock, addr)
    }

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

    /// Sends `count` numbered 1 KiB datagrams. Each send is followed by a poll
    /// pass: the host test plays the protocol executor, so without it the TX
    /// ring would fill and `try_send` would report WouldBlock.
    fn send_batch(sender: &UdpSocket, dst: &SocketAddrEx, count: usize) -> usize {
        let mut sent = 0;
        for seq in 0..count {
            let mut pkt = [(seq & 0xFF) as u8; PKT_SIZE];
            pkt[..4].copy_from_slice(&(seq as u32).to_be_bytes());
            let mut opts = SendOptions {
                to: Some(dst.clone()),
                ..Default::default()
            };
            let mut queued = false;
            for _ in 0..4 {
                match sender.try_send(&pkt[..], &mut opts) {
                    Ok(_) => {
                        queued = true;
                        break;
                    }
                    Err(NetError::WouldBlock) => crate::poll_host_loopback_for_test(),
                    Err(err) => panic!("send seq {seq} failed: {err:?}"),
                }
            }
            assert!(queued, "send seq {seq} still blocked after draining TX");
            crate::poll_host_loopback_for_test();
            sent += 1;
        }
        sent
    }

    struct Drained {
        pkts: usize,
        bytes: usize,
        first: Option<u32>,
        last: Option<u32>,
        ordered: bool,
        content_ok: bool,
    }

    fn drain_and_print(sock: &UdpSocket, tag: &str) -> Drained {
        let mut buf = [0u8; PKT_SIZE];
        let mut d = Drained {
            pkts: 0,
            bytes: 0,
            first: None,
            last: None,
            ordered: true,
            content_ok: true,
        };
        loop {
            let mut opts = RecvOptions::default();
            match sock.try_recv(&mut buf[..], &mut opts) {
                Ok(n) => {
                    let seq = u32::from_be_bytes(buf[..4].try_into().unwrap());
                    if d.first.is_none() {
                        d.first = Some(seq);
                    }
                    if let Some(prev) = d.last
                        && seq <= prev
                    {
                        d.ordered = false;
                    }
                    d.last = Some(seq);
                    if n != PKT_SIZE || buf[4..n].iter().any(|&b| b != (seq & 0xFF) as u8) {
                        d.content_ok = false;
                    }
                    d.pkts += 1;
                    d.bytes += n;
                }
                Err(NetError::WouldBlock) => break,
                Err(err) => panic!("{tag}: recv failed: {err:?}"),
            }
        }
        println!(
            "  {tag}: 实收 {:3} 包 ({:6} B) | 序号 {:?}..{:?} | 递增 {} | 原内容 {}",
            d.pkts,
            d.bytes,
            d.first,
            d.last,
            if d.ordered { "YES" } else { "NO" },
            if d.content_ok { "YES" } else { "NO" },
        );
        d
    }

    #[test]
    fn seg1_two_tiers_read_back_and_stay_independent() {
        let _serial = enter();
        println!("\n=== 段1 两档读回 + 每套接字独立 ===");

        let (a, _) = bind_loopback_udp();
        let (b, _) = bind_loopback_udp();

        let got_a = set_rcvbuf(&a, 8 * KIB);
        let got_b = set_rcvbuf(&b, 128 * KIB);
        println!("  A 申请 {:6} B -> 读回 {:6} B (×{:.2})", 8 * KIB, got_a, got_a as f64 / (8 * KIB) as f64);
        println!("  B 申请 {:6} B -> 读回 {:6} B (×{:.2})", 128 * KIB, got_b, got_b as f64 / (128 * KIB) as f64);
        let reread_a = get_rcvbuf(&a);
        println!("  设完 B 之后复读 A = {reread_a} B");
        let touched = set_rcvbuf(&a, 64 * KIB);
        println!("  改动 A(申请 {:5} B) -> 读回 {:6} B", 64 * KIB, touched);
        let reread_b = get_rcvbuf(&b);
        println!("  改动 A 之后复读 B = {reread_b} B");
        let restored = set_rcvbuf(&a, 8 * KIB);
        println!("  复原 A 申请 {:5} B -> 读回 {:6} B", 8 * KIB, restored);

        assert_eq!(got_a, 16 * KIB, "8 KiB 请求应读回 16384");
        assert_eq!(got_b, 256 * KIB, "128 KiB 请求应读回 262144");
        assert_eq!(reread_a, 16 * KIB, "设置 B 不能影响 A");
        assert_eq!(touched, 128 * KIB, "64 KiB 请求应读回 131072");
        assert_eq!(reread_b, 256 * KIB, "改动 A 不能影响 B");
        assert_eq!(restored, 16 * KIB, "A 复原后应读回 16384");
    }

    #[test]
    fn seg2_batch_is_read_after_sending_finishes() {
        let _serial = enter();
        println!("\n=== 段2 同一批报文，两个接收端都在发送结束后才读 ===");

        let (a, addr_a) = bind_loopback_udp();
        let (b, addr_b) = bind_loopback_udp();
        let (sender, _) = bind_loopback_udp();

        let got_a = set_rcvbuf(&a, 8 * KIB);
        let got_b = set_rcvbuf(&b, 128 * KIB);
        println!("  A 申请 {:6} B -> 读回 {:6} B | B 申请 {:6} B -> 读回 {:6} B",
            8 * KIB, got_a, 128 * KIB, got_b);

        let sent_a = send_batch(&sender, &addr_a, BATCH);
        let sent_b = send_batch(&sender, &addr_b, BATCH);
        println!("  发往 A: {sent_a} 条 | 发往 B: {sent_b} 条");

        let da = drain_and_print(&a, "A(8 KiB 档)  ");
        let db = drain_and_print(&b, "B(128 KiB 档)");

        assert_eq!(sent_a, BATCH);
        assert_eq!(sent_b, BATCH);
        assert!(da.ordered && da.content_ok, "A: 报文必须原序原内容");
        assert!(db.ordered && db.content_ok, "B: 报文必须原序原内容");
        assert!(
            db.bytes > 64 * KIB,
            "128 KiB 档一次排队的净荷必须超过 64 KiB，实际 {} B",
            db.bytes
        );
        assert!(
            db.pkts > da.pkts,
            "大档应容纳更多报文：A={} B={}",
            da.pkts,
            db.pkts
        );
        assert_eq!(da.pkts, 8, "8 KiB 档（ring 8192）应排下 8 条 1 KiB 报文");
        assert_eq!(db.pkts, BATCH, "128 KiB 档应排下全部报文");
    }

    #[test]
    fn seg3_shrink_keeps_queued_datagrams_and_new_limit_applies() {
        let _serial = enter();
        println!("\n=== 段3 大档灌满后 128 KiB -> 8 KiB 缩容 ===");

        let (c, addr_c) = bind_loopback_udp();
        let (sender, _) = bind_loopback_udp();

        let big = set_rcvbuf(&c, 128 * KIB);
        println!("  C 申请 {:6} B -> 读回 {:6} B", 128 * KIB, big);

        let sent1 = send_batch(&sender, &addr_c, BATCH);
        println!("  灌入 C: {sent1} 条（读之前）");

        let small = set_rcvbuf(&c, 8 * KIB);
        println!("  缩容后读回 = {small} B");
        let old = drain_and_print(&c, "缩容后读老报文");

        let sent2 = send_batch(&sender, &addr_c, BATCH);
        println!("  读空后重发: {sent2} 条");
        let new = drain_and_print(&c, "重发后       ");

        assert_eq!(big, 256 * KIB);
        assert_eq!(small, 16 * KIB, "缩容后读回应为 16384");
        assert_eq!(sent1, BATCH);
        assert_eq!(sent2, BATCH);
        assert_eq!(old.pkts, BATCH, "缩容不能丢弃已排队的报文");
        assert!(old.ordered && old.content_ok, "老报文必须原序原内容读出");
        assert_eq!(new.pkts, 8, "读空后重发，小档容量必须生效");
        assert!(new.ordered && new.content_ok, "重发报文必须原序原内容读完");
    }

    #[test]
    fn seg4_request_is_clamped_by_cap_and_floor() {
        let _serial = enter();
        println!("\n=== 段4 请求值撞上限 / 撞下限 ===");

        let (s, _) = bind_loopback_udp();
        let capped = set_rcvbuf(&s, 1024 * KIB);
        let floored = set_rcvbuf(&s, 1);
        println!(
            "  申请 {:7} B -> 读回 {:7} B (2 × rmem_max) | 申请 {:7} B -> 读回 {:7} B (下限)",
            1024 * KIB,
            capped,
            1,
            floored
        );

        assert_eq!(capped, 2 * 212_992, "1 MiB 请求应被截断到 2 × 212992");
        assert_eq!(floored, 2_304, "1 B 请求应被抬到下限 2304");
    }
}
