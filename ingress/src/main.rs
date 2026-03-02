use affinity::{get_allowed_cpu_ids, pin_current_thread_to_cpu, select_worker_cpu_ids};
use clap::Parser;
use ingress_sigverify_types::IngressSigverifyMessage;
use rts_alloc::Allocator;
use serde::Deserialize;
use shaq::mpmc::Producer as MpmcProducer;
use solana_address::Address;
use solana_hash::Hash;
use solana_instruction::{AccountMeta, Instruction};
use solana_keypair::Keypair;
use solana_keypair::Signer;
use solana_message::{VersionedMessage, v1};
use solana_system_interface::program as system_program;
use solana_transaction::versioned::VersionedTransaction;
use std::error::Error;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const FROM_OFFSET: usize = 42;
const TO_OFFSET: usize = FROM_OFFSET + 32;
const SIGNATURE_SIZE: usize = 64;

#[derive(Debug, Parser)]
#[command(name = "ingress")]
struct Args {
    #[arg(long)]
    uds_path: PathBuf,

    #[arg(long)]
    config: Option<PathBuf>,
}

#[derive(Debug, Deserialize, Clone)]
struct IngressRuntimeConfig {
    #[serde(default = "default_cadence_interval_ns")]
    cadence_interval_ns: u64,
    #[serde(default = "default_num_threads")]
    num_threads: usize,
    #[serde(default = "default_keypair_pool_size")]
    keypair_pool_size: usize,
}

fn default_cadence_interval_ns() -> u64 {
    1_000_000
}

fn default_num_threads() -> usize {
    1
}

fn default_keypair_pool_size() -> usize {
    64
}

impl Default for IngressRuntimeConfig {
    fn default() -> Self {
        Self {
            cadence_interval_ns: default_cadence_interval_ns(),
            num_threads: default_num_threads(),
            keypair_pool_size: default_keypair_pool_size(),
        }
    }
}

fn recv_fds(stream_fd: RawFd) -> Result<Vec<OwnedFd>, Box<dyn Error>> {
    let mut payload = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast(),
        iov_len: payload.len(),
    };

    let control_len =
        unsafe { libc::CMSG_SPACE((2 * std::mem::size_of::<RawFd>()) as u32) as usize };
    let mut control = vec![0u8; control_len];

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = (&mut iov as *mut libc::iovec).cast();
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = control.len();

    let received = unsafe { libc::recvmsg(stream_fd, &mut msg, 0) };
    if received < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if received == 0 {
        return Err("UDS closed before fd transfer".into());
    }

    let mut fds = Vec::new();
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let cmsg_payload_len =
                    ((*cmsg).cmsg_len as usize).saturating_sub(libc::CMSG_LEN(0) as usize);
                let num_fds = cmsg_payload_len / std::mem::size_of::<RawFd>();
                let data = libc::CMSG_DATA(cmsg).cast::<RawFd>();
                for i in 0..num_fds {
                    let fd = *data.add(i);
                    fds.push(OwnedFd::from_raw_fd(fd));
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }

    if fds.len() < 2 {
        return Err(format!("expected at least 2 fds, got {}", fds.len()).into());
    }
    fds.truncate(2);
    Ok(fds)
}

fn connect_uds(path: &PathBuf) -> Result<UnixStream, Box<dyn Error>> {
    let start = std::time::Instant::now();
    let timeout = Duration::from_secs(5);
    loop {
        match UnixStream::connect(path) {
            Ok(stream) => return Ok(stream),
            Err(err) => {
                if start.elapsed() >= timeout {
                    return Err(err.into());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn load_runtime_config(
    config_path: Option<&PathBuf>,
) -> Result<IngressRuntimeConfig, Box<dyn Error>> {
    let Some(path) = config_path else {
        return Ok(IngressRuntimeConfig::default());
    };

    let contents = std::fs::read_to_string(path)?;
    let config: IngressRuntimeConfig = toml::from_str(&contents)?;
    if config.num_threads == 0 {
        return Err("num_threads must be greater than zero".into());
    }
    if config.cadence_interval_ns == 0 {
        return Err("cadence_interval_ns must be greater than zero".into());
    }
    if config.keypair_pool_size == 0 {
        return Err("keypair_pool_size must be greater than zero".into());
    }
    Ok(config)
}

fn dup_fd(fd: RawFd) -> Result<OwnedFd, Box<dyn Error>> {
    let duped = unsafe { libc::dup(fd) };
    if duped < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duped) })
}

fn run_ingress_thread(
    thread_index: usize,
    worker_cpu_id: usize,
    allocator_fd: OwnedFd,
    queue_fd: OwnedFd,
    cadence_interval_ns: u64,
    keypair_pool_size: usize,
    sent_messages: Arc<AtomicU64>,
    dropped_messages: Arc<AtomicU64>,
    outstanding_allocations_by_thread: Arc<Vec<AtomicU64>>,
    shutdown_requested: Arc<AtomicBool>,
) -> Result<(), Box<dyn Error>> {
    const BATCH_SIZE: usize = 64;
    let tick = Duration::from_nanos(cadence_interval_ns);
    pin_current_thread_to_cpu(worker_cpu_id)?;

    let allocator_file = File::from(allocator_fd);
    let queue_file = File::from(queue_fd);
    let allocator = Allocator::join(&allocator_file)?;
    let queue = unsafe { MpmcProducer::<IngressSigverifyMessage>::join(&queue_file)? };
    let keypairs: Vec<Keypair> = (0..keypair_pool_size).map(|_| Keypair::new()).collect();

    let mut next_tick = Instant::now() + tick;
    let mut next_destination: u64 = 0;
    let recent_blockhash = Hash::new_from_array([7u8; 32]);
    let template = build_transfer_template(
        keypairs.first().ok_or("missing template keypair")?,
        destination_address(0),
        &recent_blockhash,
    )?;
    let mut allocated_ptrs = Vec::with_capacity(BATCH_SIZE);
    let mut messages = Vec::with_capacity(BATCH_SIZE);
    let mut previous_batch_payloads: Vec<Vec<u8>> = Vec::with_capacity(BATCH_SIZE);
    let mut generated_batch_payloads: Vec<Vec<u8>> = Vec::with_capacity(BATCH_SIZE);

    while !shutdown_requested.load(Ordering::Relaxed) {
        allocator.clean_remote_free_lists();
        outstanding_allocations_by_thread[thread_index].store(
            allocator.outstanding_allocation_bytes() as u64,
            Ordering::Relaxed,
        );

        let now = Instant::now();
        let use_previous_batch = now > next_tick && !previous_batch_payloads.is_empty();
        if now < next_tick {
            while Instant::now() < next_tick {
                std::hint::spin_loop();
            }
        }

        allocated_ptrs.clear();
        messages.clear();
        if use_previous_batch {
            for packet in &previous_batch_payloads {
                let packet_length = packet.len();
                let Some(ptr) = allocator.allocate(packet_length as u32) else {
                    allocator.clean_remote_free_lists();
                    break;
                };

                let tx_slice = unsafe {
                    let tx_ptr = ptr.as_ptr();
                    std::slice::from_raw_parts_mut(tx_ptr, packet_length)
                };
                tx_slice.copy_from_slice(packet);

                let offset = unsafe { allocator.offset(ptr) };
                messages.push(IngressSigverifyMessage {
                    flags: 0,
                    src_addr: [0u8; 16],
                    packet_offset: offset as u64,
                    packet_length: packet_length as u16,
                });
                allocated_ptrs.push(ptr);
            }
        } else {
            generated_batch_payloads.clear();
            for _ in 0..BATCH_SIZE {
                let from_keypair = &keypairs[(next_destination as usize) % keypairs.len()];
                let destination = destination_address(next_destination);
                next_destination = next_destination.wrapping_add(1);

                let packet_length = template.serialized_tx.len();
                let Some(ptr) = allocator.allocate(packet_length as u32) else {
                    allocator.clean_remote_free_lists();
                    break;
                };

                let tx_slice = unsafe {
                    let tx_ptr = ptr.as_ptr();
                    std::slice::from_raw_parts_mut(tx_ptr, packet_length)
                };
                tx_slice.copy_from_slice(&template.serialized_tx);

                tx_slice[FROM_OFFSET..FROM_OFFSET + 32]
                    .copy_from_slice(from_keypair.pubkey().as_array());
                tx_slice[TO_OFFSET..TO_OFFSET + 32].copy_from_slice(destination.as_array());

                let signature_offset = packet_length - SIGNATURE_SIZE;
                let message_slice = &tx_slice[..signature_offset];
                let signature = from_keypair.sign_message(message_slice);
                tx_slice[signature_offset..packet_length].copy_from_slice(signature.as_ref());

                generated_batch_payloads.push(tx_slice.to_vec());

                let offset = unsafe { allocator.offset(ptr) };
                messages.push(IngressSigverifyMessage {
                    flags: 0,
                    src_addr: [0u8; 16],
                    packet_offset: offset as u64,
                    packet_length: packet_length as u16,
                });
                allocated_ptrs.push(ptr);
            }
        }

        if !messages.is_empty() && !queue.try_write_slice(&messages) {
            for &ptr in &allocated_ptrs {
                unsafe { allocator.free(ptr) };
            }
            dropped_messages.fetch_add(messages.len() as u64, Ordering::Relaxed);
        } else if !messages.is_empty() {
            sent_messages.fetch_add(messages.len() as u64, Ordering::Relaxed);
            if !use_previous_batch && !generated_batch_payloads.is_empty() {
                previous_batch_payloads.clear();
                previous_batch_payloads.extend(generated_batch_payloads.iter().cloned());
            }
        }

        let now = Instant::now();
        if now >= next_tick {
            next_tick = now + tick;
        } else {
            next_tick += tick;
        }
    }
    outstanding_allocations_by_thread[thread_index].store(0, Ordering::Relaxed);

    Ok(())
}

struct TransferTemplate {
    serialized_tx: Vec<u8>,
}

fn destination_address(counter: u64) -> Address {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&counter.to_le_bytes());
    Address::new_from_array(bytes)
}

fn build_transfer_template(
    from_keypair: &Keypair,
    to_address: Address,
    recent_blockhash: &Hash,
) -> Result<TransferTemplate, Box<dyn Error>> {
    let instruction = build_system_transfer_instruction(from_keypair.pubkey(), to_address, 1);
    let message = v1::Message::try_compile_with_config(
        &from_keypair.pubkey(),
        &[instruction],
        recent_blockhash.clone(),
        v1::TransactionConfig::empty(),
    )?;
    let transaction =
        VersionedTransaction::try_new(VersionedMessage::V1(message), &[from_keypair])?;
    let serialized_tx = wincode::serialize(&transaction)?;
    let packet_length = serialized_tx.len();
    if packet_length > u16::MAX as usize {
        return Err("serialized transaction exceeds u16 packet length".into());
    }
    if packet_length < SIGNATURE_SIZE {
        return Err("serialized transaction too small for trailing signature".into());
    }

    if FROM_OFFSET + 32 > packet_length || TO_OFFSET + 32 > packet_length {
        return Err("hard-coded key offsets out of bounds for serialized template".into());
    }
    if serialized_tx[TO_OFFSET..TO_OFFSET + 32] != *to_address.as_array() {
        return Err(format!(
            "to_offset assertion failed: expected key at offset {}",
            TO_OFFSET
        )
        .into());
    }
    if serialized_tx[FROM_OFFSET..FROM_OFFSET + 32] != *from_keypair.pubkey().as_array() {
        return Err(format!(
            "from_offset assertion failed: expected key at offset {}",
            FROM_OFFSET
        )
        .into());
    }

    Ok(TransferTemplate { serialized_tx })
}

fn build_system_transfer_instruction(from: Address, to: Address, lamports: u64) -> Instruction {
    // SystemInstruction::Transfer bincode payload:
    // u32 enum discriminant (2) + u64 lamports (little-endian)
    let mut data = Vec::with_capacity(12);
    data.extend_from_slice(&2u32.to_le_bytes());
    data.extend_from_slice(&lamports.to_le_bytes());

    Instruction {
        program_id: system_program::id(),
        accounts: vec![AccountMeta::new(from, true), AccountMeta::new(to, false)],
        data,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transfer_template_offsets_are_correct() -> Result<(), Box<dyn Error>> {
        let from = Keypair::new();
        let to = destination_address(42);
        let recent_blockhash = Hash::new_from_array([9u8; 32]);
        let template = build_transfer_template(&from, to, &recent_blockhash)?;
        let bytes = &template.serialized_tx;

        assert!(bytes.len() > SIGNATURE_SIZE);
        assert!(TO_OFFSET + 32 <= bytes.len());
        assert!(FROM_OFFSET + 32 <= bytes.len());

        assert_eq!(&bytes[TO_OFFSET..TO_OFFSET + 32], to.as_array());
        assert_eq!(
            &bytes[FROM_OFFSET..FROM_OFFSET + 32],
            from.pubkey().as_array()
        );

        let signature_offset = bytes.len() - SIGNATURE_SIZE;
        let expected_signature = from.sign_message(&bytes[..signature_offset]);
        assert_eq!(
            &bytes[signature_offset..],
            expected_signature.as_ref(),
            "trailing 64 bytes should be the message signature"
        );

        Ok(())
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let runtime_config = load_runtime_config(args.config.as_ref())?;
    let allowed_cpu_ids = get_allowed_cpu_ids()?;
    let worker_cpu_ids = select_worker_cpu_ids(runtime_config.num_threads, &allowed_cpu_ids)?;

    let stream = connect_uds(&args.uds_path)?;
    let fds = recv_fds(stream.as_raw_fd())?;

    let mut fds_iter = fds.into_iter();
    let allocator_fd = fds_iter.next().ok_or("missing allocator fd")?;
    let queue_fd = fds_iter.next().ok_or("missing ingress queue fd")?;

    let shutdown_requested = Arc::new(AtomicBool::new(false));
    let sent_messages = Arc::new(AtomicU64::new(0));
    let dropped_messages = Arc::new(AtomicU64::new(0));
    let outstanding_allocations_by_thread = Arc::new(
        (0..runtime_config.num_threads)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>(),
    );
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&shutdown_requested))?;

    let mut handles: Vec<JoinHandle<Result<(), String>>> =
        Vec::with_capacity(runtime_config.num_threads);
    for thread_index in 0..runtime_config.num_threads {
        let worker_shutdown = Arc::clone(&shutdown_requested);
        let worker_sent_messages = Arc::clone(&sent_messages);
        let worker_dropped_messages = Arc::clone(&dropped_messages);
        let worker_outstanding_allocations = Arc::clone(&outstanding_allocations_by_thread);
        let thread_allocator_fd = dup_fd(allocator_fd.as_raw_fd())?;
        let thread_queue_fd = dup_fd(queue_fd.as_raw_fd())?;
        let cadence_interval_ns = runtime_config.cadence_interval_ns;
        let keypair_pool_size = runtime_config.keypair_pool_size;
        let worker_cpu_id = worker_cpu_ids[thread_index];
        handles.push(std::thread::spawn(move || {
            run_ingress_thread(
                thread_index,
                worker_cpu_id,
                thread_allocator_fd,
                thread_queue_fd,
                cadence_interval_ns,
                keypair_pool_size,
                worker_sent_messages,
                worker_dropped_messages,
                worker_outstanding_allocations,
                worker_shutdown,
            )
            .map_err(|err| err.to_string())
        }));
    }

    while !shutdown_requested.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_secs(1));
        let sent_per_sec = sent_messages.swap(0, Ordering::Relaxed);
        let dropped_per_sec = dropped_messages.swap(0, Ordering::Relaxed);
        let outstanding_allocations_bytes: u64 = outstanding_allocations_by_thread
            .iter()
            .map(|v| v.load(Ordering::Relaxed))
            .sum();
        println!(
            "[INGRESS] sent_messages_per_sec={}, dropped_messages_per_sec={}, outstanding_allocation_bytes={}",
            sent_per_sec, dropped_per_sec, outstanding_allocations_bytes
        );
    }

    for handle in handles {
        let thread_result = handle
            .join()
            .map_err(|_| "ingress worker thread panicked".to_string())?;
        if let Err(err) = thread_result {
            return Err(err.into());
        }
    }
    Ok(())
}
