#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn main() -> std::io::Result<()> {
    let mut ring = stratum_uring::Ring::new(2)?;
    println!(
        "capacity={} single_mmap={}",
        ring.capacity(),
        ring.single_mapping()
    );
    let mut count = 0;
    for _ in 0..1000 {
        let a = ring.nop()?;
        let b = ring.nop()?;
        while ring.pending() != 0 {
            match ring.submit(true) {
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                result => {
                    result?;
                }
            }
            while let Some(c) = ring.completion()? {
                assert!(c.token == a || c.token == b);
                assert_eq!(c.result, 0);
                count += 1;
            }
        }
    }
    println!("terminal_nops={count} pending={}", ring.pending());
    Ok(())
}
#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn main() {
    eprintln!("Unsupported: io_uring requires Linux x86_64 or aarch64");
    std::process::exit(2);
}
