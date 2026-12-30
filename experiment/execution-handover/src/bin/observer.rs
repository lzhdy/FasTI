use std::path::PathBuf;

fn main() {
    let mut directory = None;
    let mut args = std::env::args().skip(1);
    if args.next().as_deref() != Some("serve") {
        eprintln!("用法：handover-observer serve --dir DIR");
        std::process::exit(2);
    }
    while let Some(arg) = args.next() {
        if arg == "--dir" {
            match args.next() {
                Some(value) => directory = Some(PathBuf::from(value)),
                None => {
                    eprintln!("--dir 缺少值");
                    std::process::exit(2);
                }
            }
        } else {
            eprintln!("未知参数 {arg:?}");
            std::process::exit(2);
        }
    }
    let Some(directory) = directory else {
        eprintln!("需要 --dir");
        std::process::exit(2);
    };
    if let Err(error) = execution_handover::run_observer(directory) {
        eprintln!("handover-observer: {error}");
        std::process::exit(2);
    }
}
