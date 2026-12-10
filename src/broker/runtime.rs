//! Single owner of live broker state. Transport dispatches requests and wakes this runtime.
use super::*;

pub(super) struct Runtime {
    // Field order matters: drop/reap children before releasing their GPU lease.
    jobs: BTreeMap<u64, Job>,
    completed: BTreeMap<u64, JobRow>,
    lease: Option<GpuLease>,
    active_policy: Option<Policy>,
    policy_generation: u64,
    memory_at_group_start: Option<MemoryHeadroom>,
    origin: Instant,
    next: u64,
    stopping: bool,
    shutdown_reply: Option<Reply>,
    recovery_cohort: RecoveryCohort,
    host_sampler: Sampler,
    last_host_sample: Option<Instant>,
    host_risk: HostRisk,
}
impl Runtime {
    pub(super) fn new(active_policy: Option<Policy>) -> Self {
        Self {
            jobs: BTreeMap::new(),
            completed: BTreeMap::new(),
            lease: None,
            active_policy,
            policy_generation: 1,
            memory_at_group_start: None,
            origin: Instant::now(),
            next: 1,
            stopping: false,
            shutdown_reply: None,
            recovery_cohort: RecoveryCohort::default(),
            host_sampler: Sampler::new(),
            last_host_sample: None,
            host_risk: HostRisk::default(),
        }
    }
    // Terminal rows are queryable but never revisited by sampling or admission.
    fn retire_finished(&mut self) {
        let ids: Vec<_> = self
            .jobs
            .values()
            .filter(|j| j.row.state.terminal())
            .map(|j| j.row.id)
            .collect();
        for id in ids {
            self.completed
                .insert(id, self.jobs.remove(&id).unwrap().into_completed());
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
        for job in self.jobs.values_mut() {
            job.cancel();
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
        let Self {
            jobs,
            lease,
            active_policy,
            memory_at_group_start,
            recovery_cohort,
            host_sampler,
            last_host_sample,
            host_risk,
            ..
        } = self;
        if jobs.values().any(|j| j.child.is_some()) {
            if last_host_sample.is_none_or(|t| t.elapsed() >= Duration::from_millis(200)) {
                let snapshot = host_sampler.sample();
                *last_host_sample = Some(Instant::now());
                if jobs
                    .values()
                    .any(|j| j.row.resource.uses_gpu() && j.child.is_some())
                {
                    host_risk.observe(snapshot, *memory_at_group_start);
                }
                for job in jobs.values_mut().filter(|j| j.child.is_some()) {
                    if let Some(recorder) = &mut job.recorder {
                        recorder.observe_host(snapshot);
                    }
                }
            }
        } else {
            *last_host_sample = None;
            host_sampler.reset_cpu_baseline();
        }
        for job in jobs.values_mut() {
            job.reap(
                active_policy
                    .as_mut()
                    .filter(|p| p.config.adaptive_memory)
                    .map(|p| (p, &mut *recovery_cohort)),
                host_sampler,
                host_risk,
                *memory_at_group_start,
            )?;
            if job.row.state == State::Cancelling
                && job
                    .cancel_at
                    .is_some_and(|t| t.elapsed() >= Duration::from_secs(2))
                && let Some(child) = &job.child
            {
                crate::kernel::signal_group(child, libc::SIGKILL);
            }
        }
        if !jobs
            .values()
            .any(|j| j.row.resource.uses_gpu() && j.child.is_some())
        {
            *lease = None;
            *recovery_cohort = RecoveryCohort::default();
            *host_risk = HostRisk::default();
            if let Some(p) = active_policy.as_mut() {
                p.learning.drain_after_risk = false;
            }
        }
        self.retire_finished();
        Ok(())
    }
    pub(super) fn handle(
        &mut self,
        Envelope { request, reply }: Envelope,
        dir: &Path,
        session: &Path,
        policy_path: Option<&Path>,
    ) {
        let Self {
            jobs,
            active_policy,
            completed,
            policy_generation,
            memory_at_group_start,
            origin,
            next,
            stopping,
            shutdown_reply,
            host_risk,
            ..
        } = self;
        let policy = active_policy.as_ref();
        let value = match request {
            Request::Submit {
                argv,
                cwd,
                resource,
                priority,
                class,
                record,
                environment,
                resident_session,
            } => {
                if *stopping {
                    error("broker stopping")
                } else if argv.is_empty()
                    || argv[0].is_empty()
                    || argv.iter().any(|a| a.contains('\0'))
                    || !cwd.is_absolute()
                    || priority > 9
                    || environment.as_ref().is_some_and(|vars| {
                        vars.iter().any(|(k, v)| {
                            k.is_empty() || k.contains(['=', '\0']) || v.contains('\0')
                        })
                    })
                {
                    error("invalid job")
                } else if resident_session.as_ref().is_some_and(|s| {
                    !s.valid()
                        || resource != Resource::Gpu
                        || record.is_none()
                        || class.as_deref().is_some_and(|c| {
                            !valid_label(c)
                                || policy.is_none_or(|p| {
                                    p.config.admission != crate::planner::Admission::MemoryFirst
                                        || p.profile(c)
                                            .is_none_or(|v| v.peak_mib > p.config.memory_budget_mib)
                                })
                        })
                }) {
                    error("invalid resident session")
                } else if record.as_ref().is_some_and(|r| !valid_label(r)) {
                    error("invalid record label")
                } else if class.as_ref().is_some_and(|c| {
                    !resource.uses_gpu()
                        || !valid_label(c)
                        || policy.is_none_or(|p| {
                            p.profile(c).is_none()
                                || p.learning.automatic.contains_key(c)
                                || (resource == Resource::Cooperative
                                    && p.config.admission != crate::planner::Admission::MemoryFirst)
                        })
                }) {
                    error("unknown GPU class or missing policy")
                } else {
                    if jobs.len() >= MAX_JOBS {
                        error("queue full")
                    } else {
                        // Explicit policy profiles override automatic learning.
                        // Unobserved configurations start with solo observation.
                        let class = class.or_else(|| {
                            if resource != Resource::Gpu || resident_session.is_some() {
                                return None;
                            }
                            record
                                .as_ref()
                                .filter(|label| {
                                    policy.is_some_and(|p| {
                                        p.profile(label).is_some()
                                            && !p.learning.automatic.contains_key(*label)
                                    })
                                })
                                .cloned()
                        });
                        let automatic_key = if resource == Resource::Gpu
                            && resident_session.is_none()
                            && class.is_none()
                            && policy.is_some_and(|p| p.config.adaptive_memory)
                        {
                            record.as_deref().and_then(|label| {
                                crate::planner::workload_key(
                                    label,
                                    &argv,
                                    &cwd,
                                    environment.as_ref(),
                                )
                            })
                        } else {
                            None
                        };
                        let class = class.or_else(|| {
                            automatic_key
                                .as_deref()
                                .and_then(|key| policy?.learned_class(key))
                        });
                        let id = *next;
                        *next += 1;
                        let label = record
                            .as_deref()
                            .or(class.as_deref().filter(|c| valid_label(c)))
                            .unwrap_or("unclassified");
                        let label = label.to_owned();
                        let recorder =
                            match Recorder::with_source(dir, &label, resource.label(), "broker") {
                                Ok(r) => r,
                                Err(e) => {
                                    let _ = reply.send(error(e));
                                    return;
                                }
                            };
                        let submitted = Instant::now();
                        let job = Job {
                            row: JobRow {
                                id,
                                resource,
                                priority,
                                class,
                                label,
                                state: State::Queued,
                                origin: *origin,
                                submitted,
                                started: None,
                                ended: None,
                                exit_code: None,
                                signal: None,
                                message: None,
                                log_dir: session.join(id.to_string()),
                                evidence: BrokerEvidence {
                                    automatic_key,
                                    resident_session: resident_session.as_ref().map(|s| {
                                        crate::history::ResidentSessionEvidence {
                                            capacity: s.capacity,
                                            idle_ms: s.idle_ms,
                                            submitted_us: vec![0],
                                            close_reason: None,
                                        }
                                    }),
                                    ..Default::default()
                                },
                                waiting: Some(("scheduling", submitted)),
                            },
                            argv,
                            cwd,
                            environment,
                            child: None,
                            waiters: Vec::new(),
                            cancel_at: None,
                            recorder: Some(recorder),
                            peak_rss: None,
                            unknown_blocker: None,
                            session: resident_session.map(Session::new),
                        };
                        let view = job.view();
                        if jobs.len() + completed.len() >= MAX_JOBS {
                            completed.pop_first();
                        }
                        jobs.insert(id, job);
                        ok(view)
                    }
                }
            }
            Request::ReservePhase {
                id,
                pid,
                requested_mib,
                metal_bytes,
            } => phase::renegotiate(
                jobs,
                policy,
                host_risk,
                *memory_at_group_start,
                phase::Demand {
                    id,
                    pid,
                    requested_mib,
                    metal_bytes,
                },
            ),
            Request::SessionSend { id, payload } => {
                let competing = jobs.values().any(|j| {
                    j.row.id != id && j.row.resource.uses_gpu() && j.row.state == State::Queued
                });
                match jobs.get_mut(&id) {
                    Some(j) => {
                        let risky = host_risk.reason().is_some()
                            || policy.is_some_and(|p| j.reservation_exceeded(p));
                        match j.session_send(payload, competing || risky) {
                            Ok(()) => ok(j.view()),
                            Err(e) => error(e),
                        }
                    }
                    None => error("unknown or finished session"),
                }
            }
            Request::SessionClose { id } => match jobs.get_mut(&id) {
                Some(j) => match j.session_close("client_close") {
                    Ok(()) => ok(j.view()),
                    Err(e) => error(e),
                },
                None => error("unknown or finished session"),
            },
            Request::Jobs => {
                let mut rows: Vec<_> = jobs
                    .values()
                    .map(|j| &j.row)
                    .chain(completed.values())
                    .collect();
                rows.sort_unstable_by_key(|j| j.id);
                ok(Value::Array(rows.into_iter().map(JobRow::view).collect()))
            }
            Request::Job { id } => jobs
                .get(&id)
                .map(|j| &j.row)
                .or_else(|| completed.get(&id))
                .map(|j| ok(j.view()))
                .unwrap_or_else(|| error("unknown job")),
            Request::Wait { id, request_index } => {
                for job in jobs.values_mut() {
                    job.waiters
                        .retain(|w| !w.reply.disconnected.load(Ordering::Relaxed));
                }
                let wait_count = jobs.values().map(|j| j.waiters.len()).sum::<usize>();
                if let Some(j) = completed.get(&id) {
                    let _ = reply.send(
                        j.wait_result(request_index)
                            .unwrap_or_else(|| error("invalid completed state")),
                    );
                    return;
                }
                match jobs.get_mut(&id) {
                    Some(j) => {
                        if let Some(value) = j.row.wait_result(request_index) {
                            value
                        } else if wait_count < 48 {
                            j.waiters.push(Waiter {
                                reply,
                                request_index,
                            });
                            return;
                        } else {
                            error("too many outstanding waits")
                        }
                    }
                    None => error("unknown job"),
                }
            }
            Request::Cancel { id } => match jobs.get_mut(&id) {
                Some(j) => {
                    j.cancel();
                    let result = ok(j.view());
                    if j.row.state.terminal() {
                        completed.insert(id, jobs.remove(&id).unwrap().into_completed());
                    }
                    result
                }
                None => completed
                    .get(&id)
                    .map(|j| ok(j.view()))
                    .unwrap_or_else(|| error("unknown job")),
            },
            Request::Policy => ok(match policy {
                Some(p) => {
                    json!({"policy_generation":policy_generation,"adaptive_memory":p.config.adaptive_memory,
                    "drain_after_risk":p.learning.drain_after_risk,"checkpoint_error":p.learning.checkpoint_error,"observed_host_risk":host_risk.reason(),"max_gpu_jobs":p.config.max_gpu_jobs,
                    "memory_budget_mib":p.config.memory_budget_mib,"reserve_free_mib":p.config.reserve_free_mib,"cache_credit_pct":p.config.cache_credit_pct,"live_reservation_credit_pct":p.config.live_reservation_credit_pct,"profiles":p.profiles(),"automatic":p.learning.automatic})
                }
                None => Value::Null,
            }),
            Request::Reload => {
                if *stopping || !jobs.is_empty() {
                    error("reload requires an idle broker")
                } else if let Some(path) = policy_path {
                    match active_policy
                        .as_mut()
                        .filter(|p| p.learning.checkpoint_error)
                        .map_or(Ok(()), Policy::save_checkpoint)
                        .and_then(|_| Policy::load_for_broker(path, dir))
                    {
                        Ok(next) => {
                            *policy_generation = policy_generation.saturating_add(1);
                            let result = ok(
                                json!({"reloaded":true,"policy_generation":policy_generation,
                                "max_gpu_jobs":next.config.max_gpu_jobs,"memory_budget_mib":next.config.memory_budget_mib,
                                "live_reservation_credit_pct":next.config.live_reservation_credit_pct}),
                            );
                            *active_policy = Some(next);
                            *memory_at_group_start = None;
                            result
                        }
                        Err(e) => error(e),
                    }
                } else {
                    error("broker started without --policy")
                }
            }
            Request::Shutdown => {
                if !jobs.is_empty() {
                    error("jobs outstanding; cancel or wait first")
                } else if *stopping {
                    error("broker stopping")
                } else if let Err(e) = active_policy
                    .as_mut()
                    .filter(|p| p.learning.checkpoint_error)
                    .map_or(Ok(()), Policy::save_checkpoint)
                {
                    error(format!("adaptive checkpoint not saved: {e}"))
                } else {
                    *stopping = true;
                    *shutdown_reply = Some(reply);
                    return;
                }
            }
        };
        let _ = reply.send(value);
    }
    pub(super) fn schedule(&mut self, dir: &Path, fd: i32) -> io::Result<bool> {
        let Self {
            jobs,
            lease,
            active_policy,
            policy_generation,
            memory_at_group_start,
            recovery_cohort,
            host_sampler,
            host_risk,
            stopping,
            ..
        } = self;
        let policy = active_policy.as_ref();
        // A completion can promote jobs that were already queued.
        for j in jobs.values_mut().filter(|j| j.row.state == State::Queued) {
            if let Some(key) = j.row.evidence.automatic_key.as_deref() {
                let class = policy.filter(|p| p.is_learned(key)).map(|_| key);
                if j.row.class.as_deref() != class {
                    j.row.class = class.map(str::to_owned);
                }
            }
        }
        let mut blocked = false;
        if !*stopping {
            for resource in [Resource::Gpu, Resource::Cpu] {
                let limit = if resource == Resource::Gpu {
                    policy.map_or(1, |p| p.config.max_gpu_jobs)
                } else {
                    2
                };
                let mut running = jobs
                    .values()
                    .filter(|j| {
                        j.child.is_some() && j.row.resource.uses_gpu() == resource.uses_gpu()
                    })
                    .count();
                loop {
                    let AdmissionGrant {
                        id,
                        allocated_credit,
                    } = match select_next(
                        jobs,
                        resource,
                        running,
                        limit,
                        policy,
                        host_risk,
                        *memory_at_group_start,
                    ) {
                        Selection::Empty | Selection::Blocked => break,
                        Selection::Retry => continue,
                        Selection::Ready(grant) => grant,
                    };
                    if resource == Resource::Gpu && lease.is_none() {
                        let candidate = GpuLease::open(dir)?;
                        if !candidate.acquire(true)? {
                            blocked = true;
                            mark_waiting(jobs, resource, id, "external_lease", true);
                            break;
                        }
                        *lease = Some(candidate);
                    }
                    if resource == Resource::Gpu && running == 0 {
                        *host_risk = HostRisk::default();
                        *memory_at_group_start = policy
                            .filter(|p| {
                                p.config.admission == crate::planner::Admission::MemoryFirst
                            })
                            .and_then(|_| crate::telemetry::memory_headroom());
                    }
                    let job = jobs.get_mut(&id).unwrap();
                    if resource == Resource::Gpu {
                        job.row.evidence.policy_generation = policy.map(|_| *policy_generation);
                        job.row.evidence.live_reservation_credit_mib = allocated_credit;
                        job.row.evidence.class =
                            job.row.class.as_ref().filter(|c| valid_label(c)).cloned();
                        let profile =
                            policy.and_then(|p| p.profile(job.row.evidence.class.as_deref()?));
                        job.row.evidence.declared_peak_mib = profile.as_ref().map(|p| p.peak_mib);
                        job.row.evidence.cache_at_start = profile
                            .filter(|p| !p.cache_files.is_empty())
                            .map(|p| crate::cache::probe(p.cache_files));
                    }
                    if let Err(e) = launch(job, dir, fd, running + 1, host_sampler, lease.as_ref())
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
                            None,
                        );
                    }
                    if job.child.is_some() {
                        running += 1;
                        if resource == Resource::Gpu {
                            if policy.is_some_and(|p| p.config.adaptive_memory) {
                                recovery_cohort.start(
                                    if job.session.is_some()
                                        || job.row.resource == Resource::Cooperative
                                    {
                                        None
                                    } else {
                                        job.recorder.as_ref().and(job.row.class.as_deref())
                                    },
                                    job.row.started.unwrap_or_else(Instant::now),
                                );
                                recovery_cohort.set_initial_gpu(
                                    job.recorder.as_ref().and_then(Recorder::start_gpu_pct),
                                );
                                job.row.evidence.occupancy_stamp = recovery_cohort.stamp();
                            }
                            for active in jobs
                                .values_mut()
                                .filter(|j| j.row.resource.uses_gpu() && j.child.is_some())
                            {
                                active.row.evidence.peak_gpu_children = Some(
                                    active
                                        .row
                                        .evidence
                                        .peak_gpu_children
                                        .unwrap_or(0)
                                        .max(running),
                                );
                            }
                        }
                    }
                    // Re-evaluate the next candidate in this same scheduling pass.
                }
            }
        }
        // Give the ordinary admission policy the first opportunity to admit
        // competing work. A qualified resident keeps its full reservation
        // even while idle. Drain only if GPU work remains waiting or risk
        // is observed; unknown sessions still exclude every other GPU job.
        let competing = jobs
            .values()
            .any(|j| j.row.resource.uses_gpu() && j.row.state == State::Queued);
        for j in jobs
            .values_mut()
            .filter(|j| j.child.is_some() && j.session.is_some())
        {
            if policy.is_some_and(|p| j.reservation_exceeded(p)) {
                let _ = j.session_close("reservation_exceeded");
            }
            j.tick_session(competing, host_risk.reason().is_some());
        }
        if !jobs
            .values()
            .any(|j| j.row.resource.uses_gpu() && j.child.is_some())
        {
            *lease = None;
        }
        self.retire_finished();
        Ok(blocked)
    }
}
