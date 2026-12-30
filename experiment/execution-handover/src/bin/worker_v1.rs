fn main() {
    if let Err(error) = execution_handover::run_worker("v1") {
        eprintln!("execution-handover worker v1: {error}");
        std::process::exit(2);
    }
}
