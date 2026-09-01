use std::{
    env,
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

fn run() -> Result<(), (u8, String)> {
    let mut args = env::args_os().skip(1);
    let mut parent = PathBuf::from("scratch");
    let mut required = Vec::new();
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--scratch-parent") => {
                parent = PathBuf::from(
                    args.next()
                        .ok_or((2, "--scratch-parent needs a path".to_owned()))?,
                );
            }
            Some("--require") => {
                required.push(
                    args.next()
                        .and_then(|value| value.into_string().ok())
                        .ok_or((2, "--require needs a UTF-8 capability name".to_owned()))?,
                );
            }
            Some("--help") => {
                println!(
                    "env-report [--scratch-parent EXISTING_PRIVATE_DIR] [--require CAPABILITY]...\nDefault parent: ./scratch (must exist)\nCapabilities: buffered-file, directory-sync, avx2, direct-io, io-uring\nExit: 0 report/requirements passed, 2 usage error, 3 unsupported, 1 I/O error"
                );
                return Ok(());
            }
            _ => return Err((2, format!("unknown argument {arg:?}; use --help"))),
        }
    }
    let report = stratum_lab::environment_report(&parent).map_err(|error| (1, format!("environment report failed: {error}; create a private scratch parent and pass --scratch-parent PATH")))?;
    io::stdout()
        .lock()
        .write_all(report.as_text().as_bytes())
        .map_err(|error| (1, error.to_string()))?;
    for name in required {
        report.require(&name).map_err(|error| (3, error))?;
    }
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err((code, error)) => {
            eprintln!("{error}");
            ExitCode::from(code)
        }
    }
}
