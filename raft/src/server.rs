//! Real-network transports for Raft replicas.
//!
//! The consensus logic in [`crate::state`] is pure and synchronous; a transport
//! inserts it into the real world. Two transports are available so a replica can
//! run on its own machine and speak RPCs over TCP, or be exercised inside the
//! deterministic in-memory simulator:
//!
//! * [`RpcReplica`] — a standalone, threaded RPC server. Each replica binds a
//!   TCP address, exchanges [`Message`] envelopes with its peers, advances its
//!   `RaftNode` on a timer, and answers client queries. Replicas of a cluster
//!   may run in separate processes or machines.
//! * [`RpcClient`] — a network facade that submits commands to a replica and
//!   queries its state over the same TCP transport.
//!
//! Reliability: TCP gives reliable, ordered, in-order delivery, which matches the
//! assumptions the pure simulator makes and lets Raft replication proceed without
//! application-level retransmission.

use std::collections::HashMap;
use std::io;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use crate::message::{Message, NodeId};
use crate::state::RaftNode;
use crate::Role;

// ---------------------------------------------------------------------------
// Wire protocol
// ---------------------------------------------------------------------------

/// A serialized wire envelope: either a consensus message or a client
/// request/reply. Distinguished by tag.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum WireEnvelope {
    /// A consensus message between replicas.
    Consensus(Message),
    /// A client request directed at a replica.
    ClientRequest(ClientRequest),
    /// A reply to a client request.
    ClientReply(ClientReply),
}

/// A client-side request to a replica.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum ClientRequest {
    /// Submit a raw command to be replicated (the leader proposes it).
    Submit(Vec<u8>),
    /// Ask which node is the current leader.
    WhoIsLeader,
    /// Ask for the replica's status.
    Status,
    /// Read the committed value of a key from the replica's state machine.
    Read { key: String },
}

/// A reply to a [`ClientRequest`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum ClientReply {
    /// The command was proposed; index `0` means this replica is not the leader.
    Submitted { index: u64 },
    /// Leader id, or `None` if unknown.
    Leader(Option<NodeId>),
    /// The replica's status.
    Status { leader: Option<NodeId>, role: RoleWire, term: u64, commit_index: u64, applied: usize },
    /// The committed value of a key, or `None` if unset.
    Read { value: Option<String> },
}

/// A serializable form of [`Role`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RoleWire {
    Follower,
    Candidate,
    Leader,
}

impl From<&Role> for RoleWire {
    fn from(r: &Role) -> Self {
        match r {
            Role::Follower => RoleWire::Follower,
            Role::Candidate => RoleWire::Candidate,
            Role::Leader => RoleWire::Leader,
        }
    }
}

/// Framing: [u32 little-endian length][bincode body]. Returns `Ok(None)` on a
/// clean EOF at a frame boundary (peer shut down).
fn encode_frame(e: &WireEnvelope) -> io::Result<Vec<u8>> {
    let body = bincode::serialize(e).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let mut out = (body.len() as u32).to_le_bytes().to_vec();
    out.extend_from_slice(&body);
    Ok(out)
}

fn write_frame(stream: &mut TcpStream, e: &WireEnvelope) -> io::Result<()> {
    let frame = encode_frame(e)?;
    stream.write_all(&frame)?;
    stream.flush()
}

fn read_frame(stream: &mut TcpStream) -> io::Result<Option<WireEnvelope>> {
    let mut len_buf = [0u8; 4];
    match read_exact_n(stream, &mut len_buf)? {
        ReadStatus::Present => {}
        ReadStatus::Closed => return Ok(None),
        ReadStatus::Truncated => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "truncated header")),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    let mut body = vec![0u8; len];
    match read_exact_n(stream, &mut body)? {
        ReadStatus::Present => {}
        ReadStatus::Closed | ReadStatus::Truncated => {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "truncated frame body"))
        }
    }
    let env = bincode::deserialize(&body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(env))
}

enum ReadStatus {
    Present,
    Closed,
    Truncated,
}

/// Read exactly `buf.len()` bytes. `Closed` means the peer closed the stream
/// cleanly before contributing any bytes; `Truncated` means it closed early but
/// after sending some bytes (a framing error upstream).
fn read_exact_n(stream: &mut TcpStream, buf: &mut [u8]) -> io::Result<ReadStatus> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = stream.read(&mut buf[filled..])?;
        if n == 0 {
            return Ok(if filled == 0 { ReadStatus::Closed } else { ReadStatus::Truncated });
        }
        filled += n;
    }
    Ok(ReadStatus::Present)
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// The id and listen address of a single replica in a cluster.
#[derive(Debug, Clone)]
pub struct ReplicaAddr {
    pub id: NodeId,
    pub addr: SocketAddr,
}

// ---------------------------------------------------------------------------
// Shared node + peer-side state
// ---------------------------------------------------------------------------

/// The state machine a replica applies committed commands to and serves reads
/// from. Implemented by the application layer (e.g. a key/value store); the
/// consensus transport is agnostic to the command encoding.
pub trait Machine: Send + 'static {
    /// Apply one committed command (raw log payload) to the machine.
    fn apply(&mut self, command: &[u8]);
    /// Return the committed value of `key`, if present.
    fn get(&mut self, key: &str) -> Option<String>;
}

/// A no-op machine used when replicas only care about the Raft log/commit
/// progress (e.g. raw consensus tests).
#[derive(Default)]
pub struct RawOnly;
impl Machine for RawOnly {
    fn apply(&mut self, _command: &[u8]) {}
    fn get(&mut self, _key: &str) -> Option<String> {
        None
    }
}

/// The state shared between the acceptor thread, the ticker thread, and the
/// client-facing methods: the `RaftNode`, the application state machine, plus
/// lazily-dialed outbound connections to each peer (indexed by peer id).
struct Shared<M: Machine> {
    node: Mutex<RaftNode>,
    peers: Mutex<HashMap<NodeId, SocketAddr>>,
    /// Persistent outbound streams to peers, dialed on first use.
    sinks: Mutex<HashMap<NodeId, TcpStream>>,
    machine: Mutex<M>,
}

/// The message handler core: step a consensus message through the node and ship
/// its outbound envelopes to the addressed peers. Reply attribution is carried
/// by the `server_id` field in the reply messages themselves (there is no stable
/// connection identity on the wire), so no pending-sender bookkeeping is needed.
fn on_consensus<M: Machine>(shared: &Shared<M>, msg: Message) {
    let fx = {
        let mut node = shared.node.lock().unwrap();
        node.step(msg)
    };
    // Apply newly committed entries to the state machine.
    if !fx.applied.is_empty() {
        let mut machine = shared.machine.lock().unwrap();
        for (_idx, cmd) in &fx.applied {
            machine.apply(cmd);
        }
        drop(machine);
    }
    for (to, out_msg) in fx.out {
        if let Some(addr) = shared.peers.lock().unwrap().get(&to).copied() {
            let _ = write_to_peer(shared, to, addr, &out_msg);
        }
    }
}

/// Send a consensus message to a peer, reusing a persistent stream when possible.
fn write_to_peer<M: Machine>(
    shared: &Shared<M>,
    to: NodeId,
    addr: SocketAddr,
    msg: &Message,
) -> io::Result<()> {
    let env = WireEnvelope::Consensus(msg.clone());
    // Try an existing stream first.
    {
        let mut sinks = shared.sinks.lock().unwrap();
        if let Some(stream) = sinks.get_mut(&to) {
            let r = write_frame(stream, &env);
            if r.is_ok() {
                return r;
            }
            // Stream broken; remove it so we redial below.
            sinks.remove(&to);
        }
    }
    let mut stream = TcpStream::connect(addr)?;
    write_frame(&mut stream, &env)?;
    shared.sinks.lock().unwrap().insert(to, stream);
    Ok(())
}

/// Advance the node's logical tick, and forward any outbound heartbeats /
/// vote requests / elections that become due.
fn run_tick<M: Machine>(shared: &Shared<M>) {
    let fx = {
        let mut node = shared.node.lock().unwrap();
        node.step(Message::Tick)
    };
    if !fx.applied.is_empty() {
        let mut machine = shared.machine.lock().unwrap();
        for (_idx, cmd) in &fx.applied {
            machine.apply(cmd);
        }
        drop(machine);
    }
    for (to, msg) in fx.out {
        if let Some(addr) = shared.peers.lock().unwrap().get(&to).copied() {
            let _ = write_to_peer(shared, to, addr, &msg);
        }
    }
}

/// Handle a client request and produce a reply (does no I/O of its own except
/// through the node's effect forwarding).
fn on_client_request<M: Machine>(shared: &Shared<M>, req: &ClientRequest) -> ClientReply {
    match req {
        ClientRequest::WhoIsLeader => {
            let n = shared.node.lock().unwrap();
            ClientReply::Leader(if n.role == Role::Leader { Some(n.id) } else { n.known_leader })
        }
        ClientRequest::Status => {
            let n = shared.node.lock().unwrap();
            ClientReply::Status {
                leader: if n.role == Role::Leader { Some(n.id) } else { n.known_leader },
                role: RoleWire::from(&n.role),
                term: n.current_term,
                commit_index: n.commit_index,
                applied: n.last_applied as usize,
            }
        }
        ClientRequest::Read { key } => {
            let mut machine = shared.machine.lock().unwrap();
            ClientReply::Read { value: machine.get(key) }
        }
        ClientRequest::Submit(cmd) => {
            let fx = {
                let mut n = shared.node.lock().unwrap();
                if n.role != Role::Leader {
                    return ClientReply::Submitted { index: 0 };
                }
                n.step(Message::ClientCommand(cmd.clone()))
            };
            let index = shared.node.lock().unwrap().log.last_index();
            // Apply anything the submit immediately committed (usually nothing
            // yet; commit happens via append replies).
            if !fx.applied.is_empty() {
                let mut machine = shared.machine.lock().unwrap();
                for (_idx, c) in &fx.applied {
                    machine.apply(c);
                }
                drop(machine);
            }
            for (to, msg) in fx.out {
                if let Some(addr) = shared.peers.lock().unwrap().get(&to).copied() {
                    let _ = write_to_peer(shared, to, addr, &msg);
                }
            }
            ClientReply::Submitted { index }
        }
    }
}

/// Serve a single accepted TCP connection until the peer closes it. Any peer or
/// client may connect to the same listener; messages are dispatched by their
/// wire type.
fn serve_conn<M: Machine>(shared: &Arc<Shared<M>>, stream: &mut TcpStream) {
    loop {
        let env = match read_frame(stream) {
            Ok(Some(e)) => e,
            Ok(None) | Err(_) => return,
        };
        match env {
            WireEnvelope::Consensus(msg) => {
                on_consensus(shared, msg);
            }
            WireEnvelope::ClientRequest(req) => {
                let reply = on_client_request(shared, &req);
                if let Ok(frame) = encode_frame(&WireEnvelope::ClientReply(reply)) {
                    if stream.write_all(&frame).is_err() {
                        return;
                    }
                }
            }
            WireEnvelope::ClientReply(_) => {
                // A replica normally never receives a client reply; ignore.
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Replica
// ---------------------------------------------------------------------------

const TICK_MS: u64 = 100;

/// A standalone, threaded RPC replica (one node of one cluster).
pub struct RpcReplica<M: Machine = RawOnly> {
    id: NodeId,
    cluster_size: u32,
    shared: Arc<Shared<M>>,
    listener: Option<TcpListener>,
    stop: Arc<Mutex<bool>>,
    ticker: Option<thread::JoinHandle<()>>,
}

impl<M: Machine> RpcReplica<M> {
    /// Create (but do not start) a replica with `cluster_size` peers total
    /// (including itself), listening on `bind`. `peers` lists every other
    /// replica's `(id, address)`. `machine` starts the replica's state machine.
    pub fn new(id: NodeId, cluster_size: u32, bind: SocketAddr, peers: &[ReplicaAddr], machine: M) -> io::Result<Self> {
        let node = RaftNode::new(id, cluster_size);
        let mut table = HashMap::new();
        for p in peers {
            if p.id != id {
                table.insert(p.id, p.addr);
            }
        }
        let shared = Arc::new(Shared {
            node: Mutex::new(node),
            peers: Mutex::new(table),
            sinks: Mutex::new(HashMap::new()),
            machine: Mutex::new(machine),
        });
        let listener = TcpListener::bind(bind)?;
        Ok(RpcReplica {
            id,
            cluster_size,
            shared,
            listener: Some(listener),
            stop: Arc::new(Mutex::new(false)),
            ticker: None,
        })
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn cluster_size(&self) -> u32 {
        self.cluster_size
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.as_ref().expect("listener taken").local_addr()
    }

    pub fn set_election_timeout(&self, ticks: u64) {
        self.shared.node.lock().unwrap().election_timeout = ticks;
    }

    /// Current leader per this replica's knowledge.
    pub fn leader(&self) -> Option<NodeId> {
        let n = self.shared.node.lock().unwrap();
        if n.role == Role::Leader {
            Some(n.id)
        } else {
            n.known_leader
        }
    }

    pub fn commit_index(&self) -> u64 {
        self.shared.node.lock().unwrap().commit_index
    }

    pub fn peer_addrs(&self) -> HashMap<NodeId, SocketAddr> {
        self.shared.peers.lock().unwrap().clone()
    }

    /// Start the acceptor and ticker threads. `start` is idempotent.
    pub fn start(&mut self) -> io::Result<()> {
        if self.ticker.is_some() {
            return Ok(());
        }
        let shared = self.shared.clone();
        let listener = self.listener.take().expect("listener already started");
        let _acceptor = thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = match stream {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                let shared = shared.clone();
                thread::spawn(move || serve_conn(&shared, &mut stream));
            }
        });

        let ticker_node = self.shared.clone();
        let stop = self.stop.clone();
        let ticker = thread::spawn(move || {
            while !*stop.lock().unwrap() {
                run_tick(&ticker_node);
                thread::sleep(Duration::from_millis(TICK_MS));
            }
        });
        self.ticker = Some(ticker);
        Ok(())
    }

    /// Stop the ticker thread (best-effort; the acceptor also closes when the
    /// listener is dropped).
    pub fn stop(&mut self) {
        *self.stop.lock().unwrap() = true;
        if let Some(t) = self.ticker.take() {
            let _ = t.join();
        }
    }
}

impl<M: Machine> Drop for RpcReplica<M> {
    fn drop(&mut self) {
        self.stop();
    }
}

/// A network client to a replica.
pub struct RpcClient {
    addr: SocketAddr,
}

impl RpcClient {
    /// Construct a client pointed at a replica's address.
    pub fn new(addr: SocketAddr) -> Self {
        RpcClient { addr }
    }

    fn request(&self, req: ClientRequest) -> io::Result<ClientReply> {
        let mut stream = TcpStream::connect(self.addr)?;
        write_frame(&mut stream, &WireEnvelope::ClientRequest(req))?;
        match read_frame(&mut stream)? {
            Some(WireEnvelope::ClientReply(r)) => Ok(r),
            Some(_) => Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected envelope")),
            None => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "no reply")),
        }
    }

    /// Ask which replica is the current leader.
    pub fn who_is_leader(&self) -> io::Result<Option<NodeId>> {
        match self.request(ClientRequest::WhoIsLeader)? {
            ClientReply::Leader(l) => Ok(l),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "bad reply")),
        }
    }

    /// Query a replica's status.
    pub fn status(&self) -> io::Result<ClientReply> {
        self.request(ClientRequest::Status)
    }

    /// Submit a raw command to a replica. Index `0` means the replica was not
    /// the leader; the caller should redirect to the leader and resubmit.
    pub fn submit(&self, cmd: Vec<u8>) -> io::Result<u64> {
        match self.request(ClientRequest::Submit(cmd))? {
            ClientReply::Submitted { index } => Ok(index),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "bad reply")),
        }
    }

    /// Read the committed value of a key from a replica's state machine.
    pub fn read(&self, key: &str) -> io::Result<Option<String>> {
        match self.request(ClientRequest::Read { key: key.to_string() })? {
            ClientReply::Read { value } => Ok(value),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "bad reply")),
        }
    }
}