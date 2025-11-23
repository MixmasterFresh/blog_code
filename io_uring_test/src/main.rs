use std::{
    cmp, collections::{HashMap, HashSet}, mem, net::{SocketAddr, SocketAddrV4, UdpSocket}, os::fd::AsRawFd, sync::{
        Arc,
        atomic::AtomicBool,
        mpsc::{self, Receiver},
    }, thread, time::{Duration, Instant}
};

use cpu_time::ProcessTime;
use io_uring::{
    IoUring, cqueue, opcode, types::{self, Fixed, RecvMsgOut, SubmitArgs, Timespec}
};
use libc::msghdr;
use slab::Slab;
mod register_buf_ring;

const SOCKET_IDENTIFIER_V4: Fixed = Fixed(0);

enum SocketType {
    Basic,
    IoUring,
}

enum TokenType {
    Recv,
    Send(usize),
}

const MAX_PACKET_SIZE: usize = 1500;
const BUFFER_GROUP_ID: u16 = 0xdead;
const IORING_CQE_F_MORE: u32 = 1 << 1;
const MSG_HDR : msghdr = msghdr {
    msg_name: std::ptr::null_mut(),
    msg_namelen: 32,
    msg_iov: std::ptr::null_mut(),
    msg_iovlen: 0,
    msg_control: std::ptr::null_mut(),
    msg_controllen: 0,
    msg_flags: 0,
};

enum Socket {
    Basic(UdpSocket, Receiver<(SocketAddr, Vec<u8>)>),
    IoUring(
        UdpSocket,
        IoUring,
        register_buf_ring::FixedSizeBufRing,
        Slab<TokenType>,
        BufferPool,
        HashMap<SocketAddr, Box<libc::sockaddr_in>>,
    ),
}

struct BufferPool {
    empty_bufs: Vec<Vec<u8>>,
    allocated_bufs: Slab<Vec<u8>>,
}

impl BufferPool {
    fn new() -> Self {
        BufferPool {
            empty_bufs: Vec::with_capacity(128),
            allocated_bufs: Slab::with_capacity(128),
        }
    }

    fn get_buffer(&mut self, capacity: usize) -> (usize, &mut Vec<u8>) {
        match self.empty_bufs.pop() {
            Some(mut buf) => {
                if buf.capacity() < capacity {
                    buf.resize(capacity, 0u8);
                }
                let entry = self.allocated_bufs.vacant_entry();
                let index = entry.key();
                (index, entry.insert(buf))
            }
            None => {
                let buf = vec![0u8; capacity];
                let entry = self.allocated_bufs.vacant_entry();
                let index = entry.key();
                (index, entry.insert(buf))
            }
        }
    }

    fn return_buffer(&mut self, index: usize) {
        if let Some(buf) = self.allocated_bufs.try_remove(index) {
            self.empty_bufs.push(buf);
        }
    }
}

fn main() {
    // Check args for server or client mode
    // either cargo run -- server <port>
    // or cargo run -- client <server_ip>:<port>
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("Usage: {} <server|client> [<server_ip>:<port>]", args[0]);
        return;
    }

    match args[1].as_str() {
        "server" => {
            if args.len() < 4 {
                eprintln!("Usage: {} server <port> [basic | iouring]", args[0]);
                return;
            }
            let port = &args[2];
            let socket_type = match args[3].as_str() {
                "basic" => SocketType::Basic,
                "iouring" => SocketType::IoUring,
                _ => {
                    eprintln!("Invalid socket type. Use 'basic' or 'iouring'.");
                    return;
                }
            };

            run_recv_server(port.parse().expect("Invalid port number"), socket_type);
        }
        "client" => {
            if args.len() < 4 {
                eprintln!(
                    "Usage: {} client <server_ip>:<port> <client_count>",
                    args[0]
                );
                return;
            }
            let server_addr = &args[2];
            let client_count: usize = args[3].parse().expect("Invalid client count");
            let mut handles = vec![];
            for _ in 0..client_count {
                let server_addr = server_addr.to_string();
                handles.push(thread::spawn(move || {
                    run_client(&server_addr);
                }));
            }
            for handle in handles {
                handle.join().expect("Failed to join client thread");
            }
        }
        _ => {
            eprintln!("Invalid mode. Use 'server' or 'client'.");
        }
    }
}

fn run_recv_server(port: u16, socket_type: SocketType) {
    println!("Running in server mode on port {}...", port);

    let mut socket = match socket_type {
        SocketType::Basic => setup_basic_socket(port),
        SocketType::IoUring => setup_iouring_socket(port),
    };

    let time_per_tick = Duration::from_millis(20); // 50 ticks per second
    let mut last_tick = Instant::now();
    let mut addr_set: HashSet<SocketAddr> = HashSet::new();

    let mut cpu_processor_time = ProcessTime::now();
    let mut real_time = Instant::now();
    let mut active_tick_counter = 0;

    loop {
        let now = Instant::now();
        if now.duration_since(last_tick) >= time_per_tick {
            match &mut socket {
                Socket::Basic(sock, rx) => basic_recv_game_tick(rx, sock, &mut addr_set),
                Socket::IoUring(_, io_uring, buf_ring, slab, buf_pool, hashmap) => {
                    iouring_recv_game_tick(io_uring, buf_ring, slab, buf_pool, &mut addr_set, hashmap, now + time_per_tick);
                }
            }

            if active_tick_counter % 250 == 0 {
                let cpu_time_elapsed = cpu_processor_time.elapsed();
                let real_time_elapsed = real_time.elapsed();
                let cpu_usage = if real_time_elapsed.as_secs_f64() > 0.0 {
                    cpu_time_elapsed.as_secs_f64() / real_time_elapsed.as_secs_f64() * 100.0
                } else {
                    0.0
                };
                println!(
                    "Server active ticks: {}, CPU time: {:.2?}, Real time: {:.2?}, Cpu Usage: {:.4}%, Addr count: {}",
                    active_tick_counter,
                    cpu_time_elapsed,
                    real_time_elapsed,
                    cpu_usage,
                    addr_set.len()
                );
                cpu_processor_time = ProcessTime::now();
                real_time = Instant::now();
            }
            active_tick_counter += 1;
            last_tick = now;
        } else {
            let time_to_sleep = time_per_tick - now.duration_since(last_tick);
            if time_to_sleep > Duration::from_millis(0) {
                thread::sleep(time_to_sleep);
            }
        }
    }
}

////////////////////////////////////////////////////////////////
/// Basic Socket Implementation
////////////////////////////////////////////////////////////////

fn basic_recv_game_tick(
    rx: &Receiver<(SocketAddr, Vec<u8>)>,
    socket: &UdpSocket,
    addr_set: &mut HashSet<SocketAddr>,
) {
    while let Ok((src, packet)) = rx.try_recv() {
        addr_set.insert(src);
        for addr in addr_set.iter() {
            socket
                .send_to(&packet, addr)
                .expect("Failed to send packet");
        }
    }
}

fn setup_basic_socket(port: u16) -> Socket {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    ).expect("Failed to create socket");

    // Set large buffers to avoid packet loss
    socket.set_recv_buffer_size(1024 * 1024).expect("Failed to set recv buffer size");
    socket.set_send_buffer_size(1024 * 1024).expect("Failed to set send buffer size");

    socket
        .bind(&socket2::SockAddr::from(SocketAddr::V4(SocketAddrV4::new(
            "0.0.0.0".parse().unwrap(),
            port,
        ))))
        .expect("Failed to bind socket");

    let socket : UdpSocket = socket.into();
    let (tx, rx) = mpsc::channel();
    let cloned_socket = socket.try_clone().expect("Failed to clone socket");
    cloned_socket
        .set_read_timeout(Some(Duration::from_secs(1)))
        .expect("Failed to set read timeout");

    // Spawn our listening thread
    thread::spawn(move || {
        // Create a 1500 byte buffer for receiving packets. Ethernet MTU is typically 1500 bytes.
        let mut buf = [0u8; 1500];

        loop {
            match cloned_socket.recv_from(&mut buf) {
                Ok((size, src)) => {
                    // Get a slice of the the relevant portion of the buffer
                    let packet = buf[..size].to_vec();
                    tx.send((src, packet))
                        .expect("Failed to send packet to main thread");
                }
                Err(e) => {
                    // Do nothing on timeout errors
                    if e.kind() != std::io::ErrorKind::WouldBlock
                        && e.kind() != std::io::ErrorKind::TimedOut
                    {
                        eprintln!("Failed to receive packet: {}", e);
                    }
                }
            }
        }
    });
    return Socket::Basic(socket, rx);
}

/////////////////////////////////////////////////////////////////
/// IoUring Socket Implementation
/////////////////////////////////////////////////////////////////

fn setup_iouring_socket(port: u16) -> Socket {
    let mut io_uring = IoUring::builder()
        .setup_single_issuer()
        .setup_cqsize(8192)
        .setup_coop_taskrun()
        .setup_submit_all()
        .build(8192)
        .expect("Failed to create IoUring");
    let buf_ring = register_buf_ring::Builder::new(BUFFER_GROUP_ID)
        .buf_cnt(1024)
        .buf_len(MAX_PACKET_SIZE)
        .build()
        .expect("Failed to create buffer ring");

    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    ).expect("Failed to create socket");

    socket.set_recv_buffer_size(1024 * 1024).expect("Failed to set recv buffer size");
    socket.set_send_buffer_size(1024 * 1024).expect("Failed to set send buffer size");

    let mut slab = Slab::with_capacity(256);

    buf_ring
        .rc
        .register(&mut io_uring)
        .expect("Failed to register buffer ring");


    let token_index = slab.insert(TokenType::Recv);

    socket
        .bind(&socket2::SockAddr::from(SocketAddr::V4(SocketAddrV4::new(
            "0.0.0.0".parse().unwrap(),
            port,
        ))))
        .expect("Failed to bind socket");

    io_uring.submitter()
        .register_files(&[socket.as_raw_fd()])
        .expect("Failed to register socket fd");

    let recv = prep_multi_recv(token_index, &MSG_HDR as *const _);

    // push multi-recv entry here
    unsafe {
        io_uring
            .submission()
            .push(&recv)
            .expect("Failed to push multi-recv entry");
    }
    io_uring
        .submit()
        .expect("Failed to submit io_uring entries");

    return Socket::IoUring(socket.into(), io_uring, buf_ring, slab, BufferPool::new(), HashMap::new());
}

fn prep_multi_recv(
    token_index: usize,
    msghdr: *const libc::msghdr,
) -> io_uring::squeue::Entry {
    return opcode::RecvMsgMulti::new(
        SOCKET_IDENTIFIER_V4,
        msghdr,
        BUFFER_GROUP_ID,
    )
    .build()
    .user_data(token_index as _);
}

fn iouring_recv_game_tick(
    io_uring: &mut IoUring,
    buf_ring: &register_buf_ring::FixedSizeBufRing,
    slab: &mut Slab<TokenType>,
    buf_pool: &mut BufferPool,
    addr_set: &mut HashSet<SocketAddr>,
    addr_map: &mut HashMap<SocketAddr, Box<libc::sockaddr_in>>,
    deadline: Instant,
) {
    let (submitter, mut sq, cq) = io_uring.split();

    // Keep track of how many new events we have added
    let mut count = sq.len();
    let mut submitted_total = 0;

    // Process the completion queue
    for cqe in cq {
        let token_index = cqe.user_data() as usize;
        match slab.get(token_index) {
            Some(TokenType::Recv) => {
                let result = cqe.result();
                if result > 1500 || result < 0 {
                    eprintln!("Multi-recv returned unexpected result: {}", result);
                    continue;
                }
                let bufs = buf_ring.rc.get_bufs(buf_ring, result as u32, cqe.flags());
                if bufs.len() != 1 {
                    continue;
                }
                let buf_entry = &bufs[0];
                let data = &buf_entry.as_slice();

                // Create empty msghdr to parse RecvMsgOut
                let mut msghdr: libc::msghdr = unsafe { mem::zeroed() };
                msghdr.msg_namelen = 32;
                msghdr.msg_controllen = 0;
                let msg = RecvMsgOut::parse(&data, &msghdr).expect("Failed to parse RecvMsgOut");
                let name_data = unsafe { *(msg.name_data().as_ptr() as *const libc::sockaddr_in) };

                let addr = SocketAddr::V4(SocketAddrV4::new(
                    u32::from_be(name_data.sin_addr.s_addr).into(),
                    u16::from_be(name_data.sin_port),
                ));

                addr_set.insert(addr);
                for addr in addr_set.iter() {
                    // Get or create sockaddr_in for this address
                    let sockaddr = addr_map.entry(*addr).or_insert_with(|| Box::new(libc::sockaddr_in {
                        sin_family: libc::AF_INET as u16,
                        sin_port: u16::to_be(addr.port()),
                        sin_addr: libc::in_addr {
                            s_addr: u32::to_be(match addr {
                                SocketAddr::V4(a) => a.ip().to_owned().into(),
                                _ => 0,
                            }),
                        },
                        sin_zero: [0; 8],
                    }));

                    // Get a pointer to the sockaddr_in
                    let addr_ptr : *const libc::sockaddr_in = &**sockaddr;

                    let payload = msg.payload_data();

                    let (buf_index, buf) = buf_pool.get_buffer(payload.len());
                    buf[..payload.len()].copy_from_slice(payload);

                    let index = slab.insert(TokenType::Send(buf_index));

                    let send = opcode::SendZc::new(
                                    SOCKET_IDENTIFIER_V4,
                                    buf.as_ptr(),
                                    payload.len() as u32,
                                )
                                .dest_addr(addr_ptr as *const _)
                                .dest_addr_len(size_of::<libc::sockaddr_in>() as u32)
                                .build()
                                .user_data(index as _);
                    unsafe {
                        sq.push(&send).expect("Failed to push send entry");
                    }

                    let pending_sqes = sq.len() - count;
                    if pending_sqes >= 1024 {
                        submitter.submit().expect("Failed to submit io_uring entries");
                        count = sq.len();
                        submitted_total += pending_sqes;
                    }
                }

                // Re-issue multi-recv if needed
                if cqe.flags() & IORING_CQE_F_MORE == 0 {
                    let recv = prep_multi_recv(token_index, &MSG_HDR as *const _);
                    unsafe {
                        sq.push(&recv).expect("Failed to push multi-recv entry");
                    }
                }
            }
            Some(TokenType::Send(buf_index)) => {
                if !cqueue::notif(cqe.flags()) {
                    continue;
                }
                buf_pool.return_buffer(*buf_index);
                slab.remove(token_index);
            },
            None => {
                eprintln!("Received unknown token index: {}", token_index);
            }
        }
    }
    let new_events = sq.len() - count + submitted_total;
    sq.sync();

    let mut args = SubmitArgs::default();
    let now = Instant::now();

    let mut ts = Timespec::new();
    if now < deadline {
        let duration = deadline.duration_since(now);
        ts = ts.nsec(duration.as_nanos() as u32);
    }
    args = args.timespec(&ts);

    // Wait for at least 256 or the amount of new events we are submitting (whichever is larger)
    // but timeout if we reach the deadline to start the next tick
    match submitter.submit_with_args(cmp::max(new_events, 256), &args) {
        Ok(_) => {}
        Err(e) => {
            if e.raw_os_error() == Some(62) { // Timeout
                return;
            }
            eprintln!("Failed to submit io_uring entries: {}", e);
        }
    }
}

fn run_client(server_addr: &str) {
    let id = rand::random::<u32>();
    println!(
        "Running in client mode with id {}, connecting to {}...",
        id, server_addr
    );
    // set up client socket
    // get starting time to run game loop at fixed tick rate
    // enter game loop
    let mut buf = [0u8; 1024];
    let socket = UdpSocket::bind("0.0.0.0:0").expect("Failed to bind client socket");
    let packet_count = 10_000;
    let start = Instant::now();
    let stopped = Arc::new(AtomicBool::new(false));
    let handle = client_receive_packets(&socket, packet_count, id, start, stopped.clone());

    let mut index: u32 = 0;
    for _ in 0..packet_count {
        // write id, timestamp, and index to packet
        buf[..4].copy_from_slice(&id.to_le_bytes());
        let elapsed = start.elapsed().as_millis() as u64;
        buf[4..12].copy_from_slice(&elapsed.to_le_bytes());
        buf[12..16].copy_from_slice(&index.to_le_bytes());
        index += 1;
        socket
            .send_to(&buf, server_addr)
            .expect("Failed to send packet");
        thread::sleep(Duration::from_millis(10));
    }
    thread::sleep(Duration::from_secs(2));

    stopped.store(true, std::sync::atomic::Ordering::Relaxed);
    handle.join().expect("Failed to join client receive thread");
}

fn client_receive_packets(
    socket: &UdpSocket,
    packet_count: usize,
    client_id: u32,
    start: Instant,
    stopped: Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
    // receive packets from server
    let mut buf = [0u8; 1024];
    let socket = socket.try_clone().expect("Failed to clone socket");
    socket
        .set_read_timeout(Some(Duration::from_secs(1)))
        .expect("Failed to set read timeout");
    let mut delays = vec![0; packet_count];
    return thread::spawn(move || {
        while !stopped.load(std::sync::atomic::Ordering::Relaxed) {
            match socket.recv_from(&mut buf) {
                Ok((size, _src)) => {
                    let packet = &buf[..size];
                    let recv_time = start.elapsed().as_millis() as u64;
                    let id = u32::from_le_bytes(packet[0..4].try_into().unwrap());
                    if id != client_id {
                        continue;
                    }
                    let sent_time = u64::from_le_bytes(packet[4..12].try_into().unwrap());
                    let index = u32::from_le_bytes(packet[12..16].try_into().unwrap());
                    let delay = recv_time - sent_time;
                    if index as usize >= packet_count {
                        eprintln!(
                            "Client {}: Received out of bounds packet index {}",
                            client_id, index
                        );
                        continue;
                    }
                    if delays[index as usize] != 0 {
                        eprintln!(
                            "Client {}: Received duplicate packet index {}",
                            client_id, index
                        );
                        continue;
                    }
                    delays[index as usize] = delay;
                }
                Err(e) => {
                    // Do nothing on timeout errors
                    if e.kind() != std::io::ErrorKind::WouldBlock
                        && e.kind() != std::io::ErrorKind::TimedOut
                    {
                        eprintln!("Client {}: Failed to receive packet: {}", client_id, e);
                    }
                }
            }
        }

        // count lost packets and calculate average delay
        let mut lost_packets = 0;
        let mut total_delay = 0u64;
        for &delay in delays.iter() {
            if delay == 0 {
                lost_packets += 1;
            } else {
                total_delay += delay;
            }
        }
        let received_packets = packet_count - lost_packets;
        let average_delay = if received_packets > 0 {
            total_delay / received_packets as u64
        } else {
            0
        };

        let mut delays: Vec<u64> = delays
            .into_iter()
            .filter(|&d| d > 0)
            .collect();

        let remaining_packets = delays.len();
        if remaining_packets == 0 {
            println!(
                "Client {}: Sent packets: {}, Lost packets: {}, No packets received.",
                client_id, packet_count, lost_packets
            );
            return;
        }

        delays.sort_unstable();
        let p50 = delays[(remaining_packets as f64 * 0.50) as usize];
        let p90 = delays[(remaining_packets as f64 * 0.90) as usize];
        let p99 = delays[(remaining_packets as f64 * 0.99) as usize];
        let max = delays[remaining_packets - 1];

        println!(
            "Client {}: Sent packets: {}, Lost packets: {}, Average delay: {} ms, P50: {}, P90: {}, P99: {}, max: {}",
            client_id, packet_count, lost_packets, average_delay, p50, p90, p99, max
        );
    });
}
