//! Single owner of live jobs and the measured-memory table.
use super::*;
use crate::scheduler::fits;

pub(super) struct Runtime {
    jobs: BTreeMap<u64, Job>,
    completed: BTreeMap<u64, JobRow>,
    lease: Option<GpuLease>,
    memory: MemoryTable,
    origin: Instant,
    next: u64,
    stopping: bool,
    shutdown_reply: Option<Reply>,
    sampler: Sampler,
    last_host_sample: Option<Instant>,
    gpu_swapout_start: Option<u64>,
    memory_risk: bool,
}
impl Runtime {
    pub(super) fn new(memory: MemoryTable) -> Self {
        Self {
            jobs: BTreeMap::new(),
            completed: BTreeMap::new(),
            lease: None,
            memory,
            origin: Instant::now(),
            next: 1,
            stopping: false,
            shutdown_reply: None,
            sampler: Sampler::new(),
            last_host_sample: None,
            gpu_swapout_start: None,
            memory_risk: false,
        }
    }
    fn retire_finished(&mut self) {
        let ids: Vec<_> = self
            .jobs
            .values()
            .filter(|j| j.row.state.terminal())
            .map(|j| j.row.id)
            .collect();
        for id in ids {
            let job = self.jobs.remove(&id).unwrap();
            if let Some(mib) = job.row.evidence.observed_peak_mib {
                self.memory.observed(&job.row.label, mib);
            }
            self.completed.insert(id, job.into_completed());
        }
    }
    pub(super) fn has_children(&self) -> bool {
        self.jobs.values().any(|j| j.child.is_some())
    }
    pub(super) fn has_cancellations(&self) -> bool {
        self.jobs.values().any(|j| j.row.state == State::Cancelling)
    }
    pub(super) fn stop(&mut self) {
        self.stopping = true;
        for j in self.jobs.values_mut() {
            j.cancel();
        }
    }
    pub(super) fn acknowledge_shutdown(&mut self) -> bool {
        if !self.stopping || !self.jobs.is_empty() {
            return false;
        }
        if let Some(reply) = self.shutdown_reply.take() {
            let _ = reply.send(ok(json!({"stopped":true})));
        }
        true
    }
    pub(super) fn reap(&mut self) -> io::Result<()> {
        if self.has_children() {
            if self
                .last_host_sample
                .is_none_or(|t| t.elapsed() >= Duration::from_millis(200))
            {
                let s = self.sampler.sample();
                self.last_host_sample = Some(Instant::now());
                if self.lease.is_some()
                    && (s.memory_pressure_raw != Some(1)
                        || self
                            .gpu_swapout_start
                            .zip(s.swapout_pages)
                            .is_some_and(|(a, b)| b > a))
                {
                    self.memory_risk = true;
                }
                for j in self.jobs.values_mut() {
                    if j.child.is_some()
                        && let Some(r) = &mut j.recorder
                    {
                        r.observe_host(s);
                    }
                }
            }
        } else {
            self.last_host_sample = None;
            self.sampler.reset_cpu_baseline();
        }
        for j in self.jobs.values_mut() {
            j.reap(&mut self.sampler)?;
            if j.row.state == State::Cancelling
                && j.cancel_at
                    .is_some_and(|t| t.elapsed() >= Duration::from_secs(2))
                && let Some(child) = &j.child
            {
                crate::kernel::signal_group(child, libc::SIGKILL);
            }
        }
        self.retire_finished();
        if !self
            .jobs
            .values()
            .any(|j| j.row.resource.uses_gpu() && j.child.is_some())
        {
            self.lease = None;
            self.gpu_swapout_start = None;
            self.memory_risk = false;
        }
        Ok(())
    }
    pub(super) fn handle(
        &mut self,
        Envelope { request, reply }: Envelope,
        dir: &Path,
        session: &Path,
        policy_path: Option<&Path>,
    ) {
        let value = match request {
            Request::Submit {
                argv,
                cwd,
                resource,
                priority,
                record,
                environment,
            } => {
                if self.stopping {
                    error("broker stopping")
                } else if argv.is_empty()
                    || argv[0].is_empty()
                    || argv.iter().any(|a| a.contains('\0'))
                    || !cwd.is_absolute()
                    || priority > 9
                    || record.as_ref().is_some_and(|r| !valid_label(r))
                    || environment.as_ref().is_some_and(|v| {
                        v.iter().any(|(k, v)| {
                            k.is_empty() || k.contains(['=', '\0']) || v.contains('\0')
                        })
                    })
                {
                    error("invalid job")
                } else if self.jobs.len() >= MAX_JOBS {
                    error("queue full")
                } else {
                    let label = record.unwrap_or_else(|| "unclassified".into());
                    if resource.uses_gpu()
                        && self
                            .memory
                            .need(&label)
                            .is_some_and(|m| m > self.memory.memory_budget_mib)
                    {
                        let _ = reply.send(error("model memory exceeds configured memory budget"));
                        return;
                    }
                    let id = self.next;
                    self.next += 1;
                    let recorder =
                        match Recorder::with_source(dir, &label, resource.label(), "broker") {
                            Ok(r) => r,
                            Err(e) => {
                                let _ = reply.send(error(e));
                                return;
                            }
                        };
                    let now = Instant::now();
                    let job = Job {
                        row: JobRow {
                            id,
                            resource,
                            priority,
                            label,
                            state: State::Queued,
                            origin: self.origin,
                            submitted: now,
                            started: None,
                            ended: None,
                            exit_code: None,
                            signal: None,
                            message: None,
                            log_dir: session.join(id.to_string()),
                            evidence: BrokerEvidence::default(),
                            waiting: Some(("scheduling", now)),
                        },
                        argv,
                        cwd,
                        environment,
                        child: None,
                        waiters: Vec::new(),
                        cancel_at: None,
                        recorder: Some(recorder),
                        peak_rss: None,
                    };
                    let view = job.view();
                    if self.jobs.len() + self.completed.len() >= MAX_JOBS {
                        self.completed.pop_first();
                    }
                    self.jobs.insert(id, job);
                    ok(view)
                }
            }
            Request::Jobs => {
                let mut rows: Vec<_> = self
                    .jobs
                    .values()
                    .map(|j| &j.row)
                    .chain(self.completed.values())
                    .collect();
                rows.sort_unstable_by_key(|j| j.id);
                ok(Value::Array(rows.into_iter().map(JobRow::view).collect()))
            }
            Request::Job { id } => self
                .jobs
                .get(&id)
                .map(|j| &j.row)
                .or_else(|| self.completed.get(&id))
                .map(|j| ok(j.view()))
                .unwrap_or_else(|| error("unknown job")),
            Request::Wait { id } => {
                for j in self.jobs.values_mut() {
                    j.waiters
                        .retain(|w| !w.disconnected.load(Ordering::Relaxed));
                }
                let count = self.jobs.values().map(|j| j.waiters.len()).sum::<usize>();
                if let Some(row) = self.completed.get(&id) {
                    ok(row.view())
                } else if let Some(j) = self.jobs.get_mut(&id) {
                    if let Some(v) = j.row.wait_result() {
                        v
                    } else if count < 48 {
                        j.waiters.push(reply);
                        return;
                    } else {
                        error("too many outstanding waits")
                    }
                } else {
                    error("unknown job")
                }
            }
            Request::Cancel { id } => {
                if let Some(j) = self.jobs.get_mut(&id) {
                    j.cancel();
                    let value = ok(j.view());
                    self.retire_finished();
                    value
                } else {
                    self.completed
                        .get(&id)
                        .map(|j| ok(j.view()))
                        .unwrap_or_else(|| error("unknown job"))
                }
            }
            Request::Policy => ok(
                json!({"memory_budget_mib":self.memory.memory_budget_mib,"models":self.memory.models,
                "memory_pressure_blocked":self.memory_risk}),
            ),
            Request::Reload => {
                if self.stopping || !self.jobs.is_empty() {
                    error("reload requires an idle broker")
                } else {
                    match MemoryTable::load(dir, policy_path) {
                        Ok(next) => {
                            self.memory = next;
                            ok(
                                json!({"reloaded":true,"memory_budget_mib":self.memory.memory_budget_mib,"models":self.memory.models.len()}),
                            )
                        }
                        Err(e) => error(e),
                    }
                }
            }
            Request::Shutdown => {
                if !self.jobs.is_empty() {
                    error("jobs outstanding; cancel or wait first")
                } else if self.stopping {
                    error("broker stopping")
                } else {
                    self.stopping = true;
                    self.shutdown_reply = Some(reply);
                    return;
                }
            }
        };
        let _ = reply.send(value);
    }

    /// Start the oldest fitting job, respecting explicit priority first.
    /// No per-model scheduling policy, timers, stages or qualification.
    pub(super) fn schedule(&mut self, dir: &Path, fd: i32) -> io::Result<bool> {
        if self.stopping {
            return Ok(false);
        }
        let mut retry = false;
        for resource in [Resource::Gpu, Resource::Cpu] {
            loop {
                let mut queued: Vec<_> = self
                    .jobs
                    .values()
                    .filter(|j| j.row.resource == resource && j.row.state == State::Queued)
                    .map(|j| (j.row.id, j.row.priority))
                    .collect();
                queued.sort_unstable_by_key(|&(id, priority)| (std::cmp::Reverse(priority), id));
                if queued.is_empty() {
                    break;
                }
                let active: Vec<_> = self
                    .jobs
                    .values()
                    .filter(|j| j.child.is_some() && j.row.resource == resource)
                    .collect();
                let running = active.len();
                let mut chosen = None;
                if resource == Resource::Cpu {
                    if running < 2 {
                        chosen = Some(queued[0].0);
                    } else {
                        for (id, _) in queued {
                            self.jobs.get_mut(&id).unwrap().wait_for("cpu_busy");
                        }
                        break;
                    }
                } else {
                    let s = self.sampler.sample();
                    if self
                        .gpu_swapout_start
                        .zip(s.swapout_pages)
                        .is_some_and(|(a, b)| b > a)
                    {
                        self.memory_risk = true;
                    }
                    let active_need: Vec<_> = active
                        .iter()
                        .map(|j| {
                            j.row
                                .evidence
                                .expected_mib
                                .map(|m| m.max(j.recorder.as_ref().map_or(0, Recorder::peak_mib)))
                        })
                        .collect();
                    let managed = active
                        .iter()
                        .map(|j| j.recorder.as_ref().map_or(0, Recorder::current_mib))
                        .sum();
                    let capacity = self
                        .memory
                        .capacity(s, managed)
                        .filter(|_| !self.memory_risk);
                    for (id, _) in queued {
                        let need = self.memory.need(&self.jobs[&id].row.label);
                        if need.is_some_and(|m| m > self.memory.memory_budget_mib) {
                            let j = self.jobs.get_mut(&id).unwrap();
                            j.finish(
                                State::Failed,
                                1,
                                None,
                                Some("model memory exceeds configured memory budget".into()),
                            );
                            continue;
                        }
                        let reason = match capacity {
                            None => "memory_pressure",
                            Some(n) if fits(&active_need, need, n) => {
                                chosen = Some(id);
                                break;
                            }
                            Some(_)
                                if need.is_none() || active_need.iter().any(Option::is_none) =>
                            {
                                "unknown_memory"
                            }
                            Some(_) => "memory",
                        };
                        self.jobs.get_mut(&id).unwrap().wait_for(reason);
                    }
                    if chosen.is_none() {
                        retry = true;
                        break;
                    }
                    if self.lease.is_none() {
                        let lease = GpuLease::open(dir)?;
                        if !lease.acquire(true)? {
                            self.jobs
                                .get_mut(&chosen.unwrap())
                                .unwrap()
                                .wait_for("external_gpu");
                            retry = true;
                            break;
                        }
                        self.lease = Some(lease);
                        self.gpu_swapout_start = s.swapout_pages;
                    }
                }
                let Some(id) = chosen else {
                    break;
                };
                let job = self.jobs.get_mut(&id).unwrap();
                if resource.uses_gpu() {
                    job.row.evidence.expected_mib = self.memory.need(&job.row.label);
                }
                if let Err(e) = launch(job, fd, running + 1, &mut self.sampler, self.lease.as_ref())
                {
                    if let Some(child) = job.child.take() {
                        crate::kernel::kill_and_reap_group(child);
                    }
                    job.finish(
                        State::Failed,
                        if e.kind() == io::ErrorKind::NotFound {
                            127
                        } else {
                            126
                        },
                        None,
                        Some(e.to_string()),
                    );
                } else if resource.uses_gpu() {
                    for j in self
                        .jobs
                        .values_mut()
                        .filter(|j| j.row.resource.uses_gpu() && j.child.is_some())
                    {
                        j.row.evidence.peak_gpu_children = Some(
                            j.row
                                .evidence
                                .peak_gpu_children
                                .unwrap_or(0)
                                .max(running + 1),
                        );
                    }
                }
            }
        }
        self.retire_finished();
        if !self
            .jobs
            .values()
            .any(|j| j.row.resource.uses_gpu() && j.child.is_some())
        {
            self.lease = None;
        }
        Ok(retry)
    }
}
