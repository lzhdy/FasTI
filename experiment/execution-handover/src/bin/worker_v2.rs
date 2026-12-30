fn main() {
    if let Err(error) = execution_handover::run_worker("v2") {
        eprintln!("execution-handover worker v2: {error}");
        std::process::exit(2);
    }
}
