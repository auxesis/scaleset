//! What the listener logs, against the emulator.
//!
//! Keep this file to one test. `tracing` caches, for the whole process,
//! whether each call site is enabled. A test on another thread, with no
//! subscriber, can turn a call site off before this test reaches it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use scaleset::listener::{Event, Listener, Scaler};
use scaleset::testing::{Emulator, Endpoint, Fault, JobState};
use scaleset::{BoxError, RunnerScaleSetSpec};

const WAIT: Duration = Duration::from_secs(10);

/// Handles every event by doing nothing.
struct Noop;

impl Scaler for Noop {
    type Error = BoxError;

    async fn scale(&mut self, _: Event<'_>) -> Result<(), BoxError> {
        Ok(())
    }
}

/// Collects what the crate logs.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("lock poisoned").clone()).expect("logs are UTF-8")
    }
}

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("lock poisoned")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_failed_step_logs_its_cause() {
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    // The test runs on one thread, so the listener logs to this subscriber.
    let _guard = tracing::subscriber::set_default(subscriber);

    let emu = Emulator::builder()
        .long_poll(Duration::from_millis(50))
        .start()
        .await;
    let client = emu.client();
    let id = client
        .create_runner_scale_set(&RunnerScaleSetSpec::new("linux"))
        .await
        .expect("scale set is created")
        .id;
    // Beyond the client's own retries: one acquisition fails outright.
    emu.inject(Fault::status(Endpoint::AcquireJobs, 400).times(1));
    emu.queue_job(id, ["linux"]);
    let assigned = emu.wait_until(WAIT, |s| {
        s.queues_drained() && s.jobs_in(id, JobState::Assigned).count() == 1
    });
    Listener::new(client, id, 10)
        .owner("test")
        .backoff(Duration::from_millis(5), Duration::from_millis(20))
        .run(&mut Noop, async {
            assigned.await;
        })
        .await
        .expect("listener exits cleanly");

    let text = logs.text();
    let warning = text
        .lines()
        .find(|line| line.contains("listener step failed, retrying"))
        .unwrap_or_else(|| panic!("no warning in: {text}"));
    // The listener's own error says only that the session kept failing. Its
    // source names the request and the status.
    assert!(
        warning.contains("the message session kept failing"),
        "{warning}"
    );
    assert!(warning.contains("acquirejobs"), "{warning}");
    assert!(warning.contains("status=400"), "{warning}");
}
