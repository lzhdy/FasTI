//! Process-tree and pipe helpers for the optional script executor.
//! A separate process group or Job Object is cleanup, not a security sandbox.

use std::io::{self, Read};
use std::process::{Child, ChildStdin, Command, ExitStatus};

#[cfg(windows)]
use std::io::Write;
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(windows)]
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};

pub(crate) fn apply_environment(command: &mut Command) {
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

pub(crate) struct ChildGroup {
    pub process: Child,
    pub stdin: Option<ChildStdin>,
    #[cfg(windows)]
    job: OwnedHandle,
    stopped: bool,
}

impl ChildGroup {
    /// Spawn a piped-stdin child. On Windows the child is placed in a
    /// kill-on-close Job Object before an optional line handshake is sent.
    pub(crate) fn spawn(mut command: Command, handshake: Option<&[u8]>) -> io::Result<Self> {
        #[cfg(unix)]
        {
            let _ = handshake;
            let mut process = command.spawn()?;
            let stdin = process.stdin.take();
            Ok(Self {
                process,
                stdin,
                stopped: false,
            })
        }
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
                SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
                JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            };
            // SAFETY: null pointers request an unnamed job with default security attributes.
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
            if unsafe { AssignProcessToJobObject(job.as_raw_handle(), process.as_raw_handle()) }
                == 0
            {
                let error = io::Error::last_os_error();
                let _ = process.kill();
                let _ = process.wait();
                return Err(error);
            }
            let mut stdin = process.stdin.take();
            if let Some(bytes) = handshake {
                let input = stdin
                    .as_mut()
                    .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "缺少脚本输入管道"))?;
                input.write_all(bytes)?;
                input.flush()?;
            }
            Ok(Self {
                process,
                stdin,
                job,
                stopped: false,
            })
        }
    }

    pub(crate) fn stop(&mut self) -> io::Result<ExitStatus> {
        if !self.stopped {
            self.terminate_group();
            // Also stop the original child if it left the group.
            let _ = self.process.kill();
            self.stopped = true;
        }
        self.process.wait()
    }

    #[cfg(unix)]
    pub(crate) fn exited(&mut self) -> io::Result<bool> {
        // Observe exit without reaping, keeping the PID reserved until group cleanup.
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
    pub(crate) fn exited(&mut self) -> io::Result<bool> {
        Ok(self.process.try_wait()?.is_some())
    }

    #[cfg(unix)]
    fn terminate_group(&self) {
        // SAFETY: process_group(0) uses the child's PID as its group ID.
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
pub(crate) trait Pipe: AsRawFd {}
#[cfg(windows)]
pub(crate) trait Pipe: AsRawHandle {}
impl Pipe for std::process::ChildStdout {}
impl Pipe for std::process::ChildStderr {}

#[cfg(unix)]
pub(crate) fn prepare_pipe(pipe: &impl Pipe) -> io::Result<()> {
    let fd = pipe.as_raw_fd();
    // SAFETY: fd is a live read end of a child pipe.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
pub(crate) fn read_available(
    pipe: &mut (impl Read + Pipe),
    buffer: &mut [u8],
) -> io::Result<usize> {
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
pub(crate) fn prepare_pipe(_: &impl Pipe) -> io::Result<()> {
    Ok(())
}

#[cfg(windows)]
pub(crate) fn read_available(
    pipe: &mut (impl Read + Pipe),
    buffer: &mut [u8],
) -> io::Result<usize> {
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
