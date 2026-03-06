use std::io;

pub fn get_allowed_cpu_ids() -> io::Result<Vec<usize>> {
    let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let cpuset_size = std::mem::size_of::<libc::cpu_set_t>();
    let result = unsafe { libc::sched_getaffinity(0, cpuset_size, &mut cpuset) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }

    let cpuset_bytes = unsafe {
        std::slice::from_raw_parts(
            (&cpuset as *const libc::cpu_set_t).cast::<u8>(),
            cpuset_size,
        )
    };
    let mut cpu_ids = Vec::new();
    for (byte_index, byte) in cpuset_bytes.iter().enumerate() {
        if *byte == 0 {
            continue;
        }
        for bit in 0..8 {
            if (byte & (1 << bit)) != 0 {
                cpu_ids.push((byte_index * 8) + bit);
            }
        }
    }

    if cpu_ids.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "no CPUs available in affinity mask",
        ));
    }

    Ok(cpu_ids)
}

pub fn select_worker_cpu_ids(
    num_threads: usize,
    allowed_cpu_ids: &[usize],
) -> io::Result<Vec<usize>> {
    if allowed_cpu_ids.len() < num_threads {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "num_threads={} requires at least {} CPUs in process affinity mask, only {} available",
                num_threads,
                num_threads,
                allowed_cpu_ids.len()
            ),
        ));
    }
    Ok(allowed_cpu_ids.iter().copied().take(num_threads).collect())
}

pub fn pin_current_thread_to_cpu(cpu_id: usize) -> io::Result<()> {
    let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let cpuset_size = std::mem::size_of::<libc::cpu_set_t>();
    let total_cpus_in_set = cpuset_size * 8;
    if cpu_id >= total_cpus_in_set {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("cpu_id {} out of range for cpu_set_t", cpu_id),
        ));
    }

    let cpuset_bytes = unsafe {
        std::slice::from_raw_parts_mut(
            (&mut cpuset as *mut libc::cpu_set_t).cast::<u8>(),
            cpuset_size,
        )
    };
    cpuset_bytes[cpu_id / 8] |= 1u8 << (cpu_id % 8);

    let result = unsafe { libc::sched_setaffinity(0, cpuset_size, &cpuset) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
