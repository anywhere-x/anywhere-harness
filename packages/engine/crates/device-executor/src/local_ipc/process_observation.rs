//! Private stdio workers for process observation and concurrent foreground execs.

pub(super) fn handles(operation: &str) -> bool {
    matches!(operation, "process.status" | "process.log" | "process.wait" | "exec.log")
        || (cfg!(windows) && operation == "exec.yield")
}

// Built wherever the Local command slice is: a long `exec` must not hold the
// private channel, or host EOF and later requests could not be observed.
#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
pub(super) use workers::Lane;

#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
mod workers {
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
            mpsc,
        },
        thread::{self, JoinHandle},
    };

    use super::super::{
        Fault, LocalDevice, Outcome, Request, files,
        observation_lane::{MAX_REQUEST_BYTES, Wake},
    };

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    use super::super::run::{Invocation, RunCommands};
    #[cfg(target_os = "windows")]
    use super::super::{windows_exec::WindowsShell, windows_process::{Launch, Processes}};

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    type Owner = Arc<RunCommands>;
    #[cfg(target_os = "windows")]
    type Owner = (Arc<WindowsShell>, Option<Arc<Processes>>);

    pub(in super::super) struct Lane {
        run: Option<Owner>,
        pending: HashMap<String, JoinHandle<()>>,
        sender: mpsc::Sender<Reply>,
        receiver: mpsc::Receiver<Reply>,
        wake: Wake,
        closed: Arc<AtomicBool>,
    }

    type Reply = (String, String, Outcome);

    impl Lane {
        pub(in super::super) fn new(run: Option<Owner>, wake: Wake) -> Self {
            let (sender, receiver) = mpsc::channel();
            Self {
                run,
                pending: HashMap::new(),
                sender,
                receiver,
                wake,
                closed: Arc::new(AtomicBool::new(false)),
            }
        }

        pub(in super::super) fn has_processes(&self) -> bool {
            self.run.is_some()
        }

        pub(in super::super) fn enqueue(
            &mut self,
            request: &Request<'_>,
            execute: impl FnOnce(&dyn Fn() -> bool) -> Outcome + Send + 'static,
        ) -> Result<(), Fault> {
            if self.pending.contains_key(&request.request_id) {
                return Err(Fault::rejected("REQUEST_CONFLICT", "Local request is already pending"));
            }
            let (sender, wake, closed) = (self.sender.clone(), self.wake.clone(), self.closed.clone());
            let id = request.request_id.clone();
            let operation = request.operation.clone();
            let worker = thread::Builder::new().name("local-device-operation".into()).spawn(move || {
                let outcome = execute(&|| closed.load(Ordering::Acquire));
                let _ = sender.send((id, operation, outcome));
                wake();
            }).map_err(|_| Fault::rejected("RESOURCE_EXHAUSTED", "Local operation worker is unavailable"))?;
            self.pending.insert(request.request_id.clone(), worker);
            Ok(())
        }

        // The dispatcher has already validated the enclosing device and Runtime.
        pub(in super::super) fn accept(
            &mut self,
            device: &LocalDevice,
            request: &Request<'_>,
            size: usize,
        ) -> Result<(), Fault> {
            let foreground = request.operation == "exec";
            if (!foreground && size > MAX_REQUEST_BYTES) || request.page.is_some() || !request.params.get().starts_with('{') {
                return Err(files::invalid("Invalid Local command or observation envelope"));
            }
            let run = self.run.clone().ok_or_else(|| files::unsupported("Local process operations are unavailable"))?;
            let device = device.clone();
            let id = request.request_id.clone();
            let operation = request.operation.clone();
            let params = request.params.to_owned();
            // The verified caller travels with the work: an `exec` registers
            // under its own subject and fingerprint, and a later `exec.log`
            // reaches that record by the same subject and the id in its params.
            // Only the foreground `exec` is projected; an observation's params
            // are its own and no record is located by them.
            let subject = request.subject()?;
            let fingerprint = foreground.then(|| request.fingerprint()).transpose()?;
            #[cfg(target_os = "windows")]
            let device_closed = self.closed.clone();
            self.enqueue(request, move |cancelled| {
                #[cfg(any(target_os = "macos", target_os = "linux"))]
                let outcome = run.dispatch(
                    Invocation {
                        subject: device.runtime_instance_id(),
                        foreground_subject: subject.as_str(),
                        device: &device,
                        request_id: &id,
                        fingerprint: fingerprint.as_deref(),
                        follow: true,
                        operation: &operation,
                        params: &params,
                        // The private Local IPC carries no host directory
                        // policy: a launch here is exactly what it was before.
                        sandbox_denials: &[],
                    },
                    &|| Ok(()),
                    cancelled,
                );
                #[cfg(target_os = "windows")]
                let outcome = {
                    let (shell, processes) = run;
                    let call = super::super::exec_control::Call { subject: &subject, request_id: &id };
                    let result = if foreground {
                        shell.execute(
                            &params, &WindowsShell::ceiling(), processes.as_deref(),
                            Launch::local(&device_closed, cancelled).handover(),
                            &|| Ok(()), cancelled,
                            Some((call, fingerprint.as_deref())),
                        )
                    } else if operation == "exec.log" {
                        shell.executions.read_output(call, &params, &|| Ok(()), cancelled)
                    } else if operation == "exec.yield" {
                        shell.executions.request_yield(call, &params, &|| Ok(()))
                    } else if let Some(processes) = processes {
                        processes.operate(
                            &operation, &params,
                            device.runtime_instance_id(), cancelled,
                        )
                    } else {
                        Err(files::unsupported("Local process observation is unavailable"))
                    };
                    result.map_or_else(Outcome::from, |result| Outcome::Completed {
                        result, result_certainty: super::super::Certainty::Known, page: None,
                    })
                };
                outcome
            })
        }

        pub(in super::super) fn ready(&mut self) -> Option<Reply> {
            let reply = self.receiver.try_recv().ok()?;
            if let Some(worker) = self.pending.remove(&reply.0) {
                let _ = worker.join();
            }
            // The inbox coalesces wakeups. Give commands priority before
            // checking for additional completed observations.
            (self.wake)();
            Some(reply)
        }
        pub(in super::super) fn stop(&mut self) {
            self.closed.store(true, Ordering::Release);
            for (_, worker) in self.pending.drain() {
                let _ = worker.join();
            }
        }
    }

    impl Drop for Lane {
        fn drop(&mut self) {
            self.stop();
        }
    }
}
