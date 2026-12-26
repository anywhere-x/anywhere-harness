use std::{
    collections::HashSet,
    io::{self, Write},
    sync::{Arc, RwLock},
    time::Duration,
};

use anywhere_engine_store::store::background_process::{
    BackgroundProcessIdentity, BackgroundProcessObservation,
};
use tokio::{sync::watch, task::JoinHandle, time::{Instant, sleep}};

use super::{CLOSE_FAILED, LocalDevice, LocalRuntime, LocalRuntimeSettings, ProcessLog};
use crate::shutdown;

pub(crate) struct LocalRuntimeSlot(RwLock<RuntimeState>);

struct RuntimeState {
    current: Arc<LocalRuntime>,
    retired: HashSet<Arc<str>>,
}

impl LocalRuntimeSlot {
    pub(crate) fn new(runtime: Arc<LocalRuntime>) -> Self {
        Self(RwLock::new(RuntimeState { current: runtime, retired: HashSet::new() }))
    }

    pub(crate) fn current(&self) -> Arc<LocalRuntime> {
        Arc::clone(&self.0.read().expect("Local Runtime slot").current)
    }

    pub(in crate::device_tools) fn retired_process(
        &self,
        device: &LocalDevice,
        identity: &BackgroundProcessIdentity,
    ) -> Option<BackgroundProcessObservation> {
        let stable = identity.stable_device_id.as_deref()?;
        let runtime = identity.runtime_instance_id.as_deref()?;
        device.require_process_access("process.status").ok()?;
        let state = self.0.read().expect("Local Runtime slot");
        // Only the supervisor's confirmed reaps count. A different instance
        // or an unavailable device alone provides no retirement evidence.
        if !Arc::ptr_eq(&state.current, &device.runtime)
            || stable != device.device_id()
            || !state.retired.contains(runtime)
        {
            return None;
        }
        Some(BackgroundProcessObservation {
            process_id: identity.key.process_id.clone(),
            stable_device_id: stable.into(),
            runtime_instance_id: runtime.into(),
        })
    }

    /// Install the Runtime a recovery just started. Visible to the Device
    /// tool tests so they can drive the same replacement the supervisor does.
    pub(in crate::device_tools) fn replace(&self, replacement: Arc<LocalRuntime>) -> bool {
        let mut state = self.0.write().expect("Local Runtime slot");
        if replacement.runtime_instance_id == state.current.runtime_instance_id
            || state.retired.contains(&replacement.runtime_instance_id)
        {
            return false;
        }
        let old = std::mem::replace(&mut state.current, replacement);
        state.retired.insert(old.runtime_instance_id.clone());
        true
    }
}

pub(crate) struct LocalRuntimeSupervisor {
    slot: Arc<LocalRuntimeSlot>,
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<(), &'static str>>,
}

impl LocalRuntimeSupervisor {
    /// The error is owned: a refused start reports the path the host named.
    pub(crate) async fn start(
        settings: &LocalRuntimeSettings,
        log: Arc<ProcessLog>,
    ) -> Result<Self, String> {
        let runtime = LocalRuntime::start(settings, log.clone()).await?;
        let slot = Arc::new(LocalRuntimeSlot::new(runtime));
        let (stop, stopping) = watch::channel(false);
        let task = tokio::spawn(supervise(slot.clone(), settings.clone(), log, stopping));
        Ok(Self { slot, stop, task })
    }

    pub(crate) fn slot(&self) -> Arc<LocalRuntimeSlot> {
        self.slot.clone()
    }

    pub(crate) async fn close(self) -> Result<(), &'static str> {
        self.stop.send_replace(true);
        self.task.await.map_err(|_| CLOSE_FAILED)?
    }
}

async fn supervise(
    slot: Arc<LocalRuntimeSlot>,
    settings: LocalRuntimeSettings,
    log: Arc<ProcessLog>,
    mut stopping: watch::Receiver<bool>,
) -> Result<(), &'static str> {
    let mut runtime = slot.current();
    let mut started = Instant::now();
    let mut delay = Duration::from_secs(1);
    loop {
        tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => return runtime.close().await,
            result = runtime.join_channel() => {
                if let Err(error) = result {
                    log_event(&log, "local_device_recovery_failed reason=previous_exit_unconfirmed");
                    return Err(error);
                }
            }
        }

        if started.elapsed() >= Duration::from_secs(60) {
            delay = Duration::from_secs(1);
        }
        // A failed pairing ends this recovery attempt. Repeated exits after
        // successful pairing are paced, and can never overlap an old child.
        tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => return Ok(()),
            () = sleep(delay) => {}
        }
        let replacement = match LocalRuntime::start(&settings, log.clone()).await {
            Ok(replacement) => replacement,
            Err(error) => {
                log_event(&log, &format!("local_device_recovery_failed reason={error}"));
                return Ok(());
            }
        };
        if *stopping.borrow() {
            return replacement.close().await;
        }
        if !slot.replace(replacement.clone()) {
            log_event(&log, "local_device_recovery_failed reason=reused_runtime_instance");
            return replacement.close().await;
        }
        runtime = replacement;
        delay = (delay * 2).min(Duration::from_secs(30));
        started = Instant::now();
        log_event(&log, "local_device_recovered");
    }
}

pub(super) fn log_event(log: &ProcessLog, line: &str) {
    let _ = writeln!(io::stderr().lock(), "{line}");
    log.mirror(line);
}
