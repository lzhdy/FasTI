use minimal_host::{ctl_entry, facts_entry, handoff_entry, host_bin_entry, worker_entry};

fn usage() -> i32 {
    eprintln!(
        "usage: minimal-host <run|ctl|facts|handoff|worker> [args...]\n\
         host binaries: host-v1, host-v2, worker-v1, worker-v2, handoff"
    );
    2
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = match args.first().map(String::as_str) {
        Some("run") => host_bin_entry(env!("CARGO_PKG_VERSION"), &args),
        Some("ctl") => ctl_entry(&args[1..]),
        Some("facts") => facts_entry(&args[1..]),
        Some("handoff") => handoff_entry(&args[1..]),
        Some("worker") => worker_entry(env!("CARGO_PKG_VERSION")),
        Some(_) => usage(),
        None => usage(),
    };
    std::process::exit(code);
}
