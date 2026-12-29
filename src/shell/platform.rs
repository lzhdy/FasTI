use std::io::{self, Read};
use std::process::{Child, Command, ExitStatus, Stdio};

#[cfg(unix)]
use std::os::{fd::AsRawFd, unix::process::CommandExt};
#[cfg(windows)]
use std::{
    io::Write,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
};

#[cfg(unix)]
pub fn command(script: &str) -> io::Result<Command> {
    let mut command = Command::new("/bin/sh");
    environment(&mut command);
    command
        .arg("-c")
        .arg(script)
        .stdin(Stdio::null())
        .process_group(0);
    Ok(command)
}

#[cfg(windows)]
pub fn command(script: &str) -> io::Result<Command> {
    let windows = std::env::var_os("SystemRoot")
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "缺少 SystemRoot"))?;
    let program =
        std::path::PathBuf::from(windows).join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
    let mut command = Command::new(program);
    environment(&mut command);
    // Wait until the parent has assigned the process to the job before running user code.
    command
        .args(["-NoLogo", "-NoProfile", "-NonInteractive", "-Command"])
        .arg(concat!(
            "if ([Console]::In.ReadLine() -ne 'run') { exit 1 }; ",
            "[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false); ",
            "$script = $env:FASTI_SHELL_SCRIPT; Remove-Item Env:FASTI_SHELL_SCRIPT; ",
            "& ([ScriptBlock]::Create($script)); ",
            "$ok = $?; if ($LASTEXITCODE) { exit $LASTEXITCODE }; if (!$ok) { exit 1 }",
        ))
        .env("FASTI_SHELL_SCRIPT", script)
        .stdin(Stdio::piped());
    Ok(command)
}

fn environment(command: &mut Command) {
    command.env_clear();
    for name in [
        "PATH",
        "SystemRoot",
        "WINDIR",
        "TEMP",
        "TMP",
        "TMPDIR",
        "PATHEXT",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
}

pub struct ChildGroup {
    pub process: Child,
    #[cfg(windows)]
    job: OwnedHandle,
    stopped: bool,
}

impl ChildGroup {
    #[cfg(unix)]
    pub fn spawn(mut command: Command) -> io::Result<Self> {
        Ok(Self {
            process: command.spawn()?,
            stopped: false,
        })
    }

    #[cfg(windows)]
    pub fn spawn(mut command: Command) -> io::Result<Self> {
        use windows_sys::Win32::System::JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
            SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        };
        // SAFETY: the null pointers request an unnamed job with default security attributes.
        let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the successful call returned a handle owned by this process.
        let job = unsafe { OwnedHandle::from_raw_handle(handle) };
        let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: info is the correctly sized structure for this information class.
        if unsafe {
            SetInformationJobObject(
                job.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                std::ptr::from_ref(&info).cast(),
                size_of_val(&info) as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        let mut process = command.spawn()?;
        // SAFETY: both handles are valid and owned until the API returns.
        if unsafe { AssignProcessToJobObject(job.as_raw_handle(), process.as_raw_handle()) } == 0 {
            let error = io::Error::last_os_error();
            let _ = process.kill();
            let _ = process.wait();
            return Err(error);
        }
        let mut group = Self {
            process,
            job,
            stopped: false,
        };
        group
            .process
            .stdin
            .take()
            .expect("piped stdin")
            .write_all(b"run\n")?;
        Ok(group)
    }

    pub fn stop(&mut self) -> io::Result<ExitStatus> {
        if !self.stopped {
            self.terminate_group();
            // Also stop the original child if it has left the group.
            let _ = self.process.kill();
            self.stopped = true;
        }
        self.process.wait()
    }

    #[cfg(unix)]
    pub fn exited(&mut self) -> io::Result<bool> {
        // Observe the exit without reaping, keeping the PID reserved until group cleanup.
        // SAFETY: zeroed siginfo is valid input and waitid initializes it on success.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let result = unsafe {
            libc::waitid(
                libc::P_PID,
                self.process.id() as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if result == -1 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: on a successful wait for a child, the PID is the valid siginfo member.
        Ok(unsafe { info.si_pid() } != 0)
    }

    #[cfg(windows)]
    pub fn exited(&mut self) -> io::Result<bool> {
        Ok(self.process.try_wait()?.is_some())
    }

    #[cfg(unix)]
    fn terminate_group(&self) {
        // SAFETY: process_group(0) uses the child's PID as its group ID. A negative PID
        // sends the signal to that group rather than to the host process group.
        unsafe { libc::kill(-(self.process.id() as libc::pid_t), libc::SIGKILL) };
    }

    #[cfg(windows)]
    fn terminate_group(&self) {
        use windows_sys::Win32::System::JobObjects::TerminateJobObject;
        // SAFETY: the job handle remains valid until the guard is dropped.
        unsafe { TerminateJobObject(self.job.as_raw_handle(), 1) };
    }
}

impl Drop for ChildGroup {
    fn drop(&mut self) {
        if !self.stopped {
            let _ = self.stop();
        }
    }
}

#[cfg(unix)]
pub trait Pipe: AsRawFd {}
#[cfg(windows)]
pub trait Pipe: AsRawHandle {}
impl Pipe for std::process::ChildStdout {}
impl Pipe for std::process::ChildStderr {}

#[cfg(unix)]
pub fn prepare_pipe(pipe: &impl Pipe) -> io::Result<()> {
    let fd = pipe.as_raw_fd();
    // SAFETY: fd is a live read end of a child pipe.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
pub fn read_available(pipe: &mut (impl Read + Pipe), buffer: &mut [u8]) -> io::Result<usize> {
    match pipe.read(buffer) {
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            Ok(0)
        }
        result => result,
    }
}

#[cfg(windows)]
pub fn prepare_pipe(_: &impl Pipe) -> io::Result<()> {
    Ok(())
}

#[cfg(windows)]
pub fn read_available(pipe: &mut (impl Read + Pipe), buffer: &mut [u8]) -> io::Result<usize> {
    use windows_sys::Win32::Foundation::ERROR_BROKEN_PIPE;
    use windows_sys::Win32::System::Pipes::PeekNamedPipe;
    let mut available = 0;
    // SAFETY: the handle is a live pipe and available points to a writable DWORD.
    let result = unsafe {
        PeekNamedPipe(
            pipe.as_raw_handle(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            &mut available,
            std::ptr::null_mut(),
        )
    };
    if result == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) {
            return Ok(0);
        }
        return Err(error);
    }
    let count = buffer.len().min(available as usize);
    if count == 0 {
        return Ok(0);
    }
    pipe.read(&mut buffer[..count])
}
