//! Bounded resident request lifecycle. The existing Job owns the process,
//! GPU lease, cancellation and reaping. No second scheduler or worker queue.
use super::*;

pub(super) const MAILBOX_LIMIT: usize = 64 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SessionSpec {
    pub capacity: u16,
    pub idle_ms: u64,
    pub first: Value,
}
impl SessionSpec {
    pub fn valid(&self) -> bool {
        (1..=128).contains(&self.capacity)
            && (1000..=30000).contains(&self.idle_ms)
            && self.first.is_object()
            && crate::storage::encode_json(&self.first, MAILBOX_LIMIT - 128).is_ok()
    }
}

pub(super) struct Session {
    first: Option<Value>,
    idle_since: Option<Instant>,
    close_sent: Option<Instant>,
}
impl Session {
    pub fn new(spec: SessionSpec) -> Self {
        Self {
            first: Some(spec.first),
            idle_since: None,
            close_sent: None,
        }
    }
}

fn publish(dir: &Path, index: usize, payload: Value) -> io::Result<()> {
    if !payload.is_object() {
        return Err(invalid("session input must be a JSON object"));
    }
    crate::storage::persist_json(
        &dir.join("session-request.json"),
        &json!({"index": index, "payload": payload}),
        MAILBOX_LIMIT,
    )
}

impl Job {
    pub(super) fn prepare_session(&mut self, command: &mut Command) -> io::Result<()> {
        let Some(s) = &mut self.session else {
            return Ok(());
        };
        let e = self.row.evidence.resident_session.as_ref().unwrap();
        publish(
            &self.row.log_dir,
            0,
            s.first
                .take()
                .ok_or_else(|| invalid("missing initial request"))?,
        )?;
        command
            .env("AI_RUNTIME_SESSION_DIR", &self.row.log_dir)
            .env("AI_RUNTIME_SESSION_CAPACITY", e.capacity.to_string())
            .env("AI_RUNTIME_SESSION_IDLE_MS", e.idle_ms.to_string());
        Ok(())
    }
    pub(super) fn session_idle(&self) -> bool {
        self.row
            .evidence
            .resident_session
            .as_ref()
            .is_some_and(|e| {
                self.row
                    .evidence
                    .request_progress_status
                    .as_deref()
                    .is_some_and(|s| s != "invalid")
                    && self
                        .row
                        .evidence
                        .request_progress
                        .as_ref()
                        .is_some_and(|p| p.completed.len() == e.submitted_us.len())
            })
    }
    pub(super) fn session_send(&mut self, payload: Value, competing: bool) -> io::Result<()> {
        if self.row.state != State::Running || !self.session_idle() {
            return Err(invalid("session not ready for another request"));
        }
        let s = self
            .session
            .as_mut()
            .ok_or_else(|| invalid("not a resident session"))?;
        let e = self.row.evidence.resident_session.as_mut().unwrap();
        if competing
            || e.close_reason.is_some()
            || e.submitted_us.len() >= usize::from(e.capacity)
            || s.idle_since
                .is_some_and(|t| t.elapsed() >= Duration::from_millis(e.idle_ms))
        {
            return Err(invalid("session is draining or exhausted"));
        }
        let offset = self
            .row
            .submitted
            .elapsed()
            .as_micros()
            .min(u64::MAX as u128) as u64;
        publish(&self.row.log_dir, e.submitted_us.len(), payload)?;
        e.submitted_us.push(offset);
        s.idle_since = None;
        Ok(())
    }
    pub(super) fn session_close(&mut self, reason: &str) -> io::Result<()> {
        let e = self
            .row
            .evidence
            .resident_session
            .as_mut()
            .ok_or_else(|| invalid("not a resident session"))?;
        if e.close_reason.is_none() {
            e.close_reason = Some(reason.into());
        }
        Ok(())
    }
    pub(super) fn tick_session(&mut self, competing: bool, risky: bool) {
        if self.session.is_none() || self.row.state != State::Running {
            return;
        }
        if self.row.evidence.request_progress_status.as_deref() == Some("invalid") {
            let _ = self.session_close("invalid_report");
            self.cancel();
            return;
        }
        if competing || risky {
            let _ = self.session_close(if risky {
                "host_risk"
            } else {
                "competing_gpu_job"
            });
        }
        if !self.session_idle() {
            return;
        }
        let s = self.session.as_mut().unwrap();
        let e = self.row.evidence.resident_session.as_mut().unwrap();
        let now = Instant::now();
        let idle = *s.idle_since.get_or_insert(now);
        if e.close_reason.is_none() {
            if e.submitted_us.len() == usize::from(e.capacity) {
                e.close_reason = Some("capacity".into());
            } else if now.duration_since(idle) >= Duration::from_millis(e.idle_ms) {
                e.close_reason = Some("idle_timeout".into());
            }
        }
        if e.close_reason.is_some() {
            if let Some(sent) = s.close_sent {
                if sent.elapsed() >= Duration::from_secs(2) {
                    self.cancel();
                }
            } else if crate::storage::persist_json(
                &self.row.log_dir.join("session-close.json"),
                &true,
                16,
            )
            .is_ok()
            {
                s.close_sent = Some(now);
            } else {
                self.cancel();
            }
        }
    }
    pub(super) fn finish_session(&mut self) {
        if self.session.take().is_some() {
            if let Some(e) = &mut self.row.evidence.resident_session
                && e.close_reason.is_none()
            {
                e.close_reason = Some(
                    if e.submitted_us.len() == usize::from(e.capacity)
                        && self.row.evidence.request_progress_status.as_deref() == Some("complete")
                    {
                        "capacity"
                    } else {
                        "worker_exit"
                    }
                    .into(),
                );
            }
            let _ = fs::remove_file(self.row.log_dir.join("session-request.json"));
            let _ = fs::remove_file(self.row.log_dir.join("session-close.json"));
        }
    }
}
