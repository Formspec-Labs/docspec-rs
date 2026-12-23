//! Starts function programs with a clean environment, a time limit and kept error text.
// Rust guideline compliant 2026-02-21
use super::WorkDir;
use crate::{Error, Result};
use std::{
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};

/// How much of a failed program's error output a refusal quotes.
const QUOTED_BYTES: u64 = 4096;

/// How to start one function from its private copy of the code.
#[derive(Debug, Clone)]
pub(super) struct Program {
    pub(super) name: String,
    pub(super) command: Vec<String>,
    pub(super) directory: PathBuf,
    pub(super) environment: Vec<String>,
    pub(super) timeout: Duration,
    /// Keeps `directory` until the last run ends.
    pub(super) work: Arc<WorkDir>,
}

impl Program {
    /// Builds the command, whose one extra argument is the request file.
    pub(super) fn command(&self, request: &Path, errors: &Path) -> Result<Command> {
        let program = Path::new(&self.command[0]);
        let mut command = if program.is_relative() && program.components().count() > 1 {
            Command::new(self.directory.join(program))
        } else {
            Command::new(program)
        };
        command
            .args(&self.command[1..])
            .arg(request)
            .current_dir(&self.directory)
            .env_clear()
            .env(
                "PYTHONPATH",
                std::env::join_paths([&self.work.helpers(), &self.directory])
                    .map_err(|error| Error::refusal("invalid_path", error.to_string()))?,
            )
            .stderr(std::fs::File::create(errors)?);
        for name in std::iter::once("PATH").chain(self.environment.iter().map(String::as_str)) {
            let value = std::env::var_os(name).ok_or_else(|| {
                Error::refusal(
                    "missing_environment",
                    format!(
                        "function {:?} needs environment variable {name}, which is not set",
                        self.name
                    ),
                )
            })?;
            command.env(name, value);
        }
        Ok(command)
    }

    /// Runs the program to its end, blocking the calling thread.
    pub(super) fn run(&self, request: &Path) -> Result<()> {
        let errors = request.with_extension("stderr");
        let mut child = self
            .command(request, &errors)?
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .map_err(|error| self.failed(&format!("did not start: {error}"), &errors))?;
        let started = Instant::now();
        let mut pause = Duration::from_millis(1);
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            if started.elapsed() >= self.timeout {
                child.kill()?;
                child.wait()?;
                return Err(self.timed_out(&errors));
            }
            std::thread::sleep(pause);
            pause = (pause * 2).min(Duration::from_millis(50));
        };
        if status.success() {
            Ok(())
        } else {
            Err(self.failed(&format!("ended with {status}"), &errors))
        }
    }

    pub(super) fn timed_out(&self, errors: &Path) -> Error {
        self.failed(
            &format!("was stopped after {} seconds", self.timeout.as_secs()),
            errors,
        )
        .with_code("function_timeout")
    }

    /// A failure that quotes the end of what the program wrote to standard error.
    pub(super) fn failed(&self, what: &str, errors: &Path) -> Error {
        let text = tail(errors).unwrap_or_default();
        let text = text.trim();
        let quoted = if text.is_empty() {
            String::new()
        } else {
            format!(". Its error output ends:\n{text}")
        };
        Error::refusal(
            "function_failed",
            format!("function {:?} {what}{quoted}", self.name),
        )
    }
}

fn tail(path: &Path) -> std::io::Result<String> {
    let mut file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    file.seek(SeekFrom::Start(size.saturating_sub(QUOTED_BYTES)))?;
    let mut bytes = Vec::new();
    file.take(QUOTED_BYTES).read_to_end(&mut bytes)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}
