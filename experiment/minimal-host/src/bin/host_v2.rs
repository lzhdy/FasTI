fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    std::process::exit(minimal_host::host_bin_entry("2.0.0", &args));
}
