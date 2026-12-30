fn main() {
    eprintln!("host-bad: intentionally fails before readiness");
    std::process::exit(3);
}
