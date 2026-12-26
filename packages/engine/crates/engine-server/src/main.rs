mod admin;
mod ai_review;
mod archive;
mod assembly;
mod bench_trace;
mod bus_publication;
mod cli;
#[cfg(test)]
#[path = "commit_budget_tests.rs"]
mod commit_budget;
mod committed_docs;
mod config;
mod database;
mod device_contract;
mod device_endpoint;
mod device_endpoint_engine;
mod device_tools;
mod engine_store;
mod http;
mod identity;
mod maintenance;
mod message_bus;
mod notify;
mod observe;
mod observed_store;
mod pre_compact;
mod process_log;
mod product_device;
mod realtime;
mod recovery;
mod redis_observation;
mod run_live;
mod scheduler;
mod secrets;
mod session_processes;
mod sessions;
mod shutdown;
mod stop_observation;
mod storage;
mod subagent_tools;

use std::{
    env,
    net::SocketAddr,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use rand::{RngCore, rngs::OsRng};
use tokio::{
    net::TcpListener,
    runtime,
    sync::{Semaphore, watch},
    task::spawn_blocking,
    time::timeout,
};
use zeroize::Zeroizing;

use crate::{
    archive::ArchivePolicy,
    assembly::{StartupAuthority, StoreProbes},
    bench_trace::Trace,
    bus_publication::Publications,
    cli::Cli,
    config::{Config, DeploymentMode, LocalRuntimeSettings, MasterKeys},
    device_endpoint_engine::EngineBroker,
    device_tools::{DeviceTools, LocalRuntimeSlot, LocalRuntimeSupervisor, ProcessDevices},
    engine_store::EngineStore,
    identity::Identity,
    maintenance::ProgressRetirements,
    message_bus::SharedMessageBus,
    process_log::ProcessLog,
    recovery::{LocalRecovery, RecoveryBarrier},
    scheduler::{LocalWakeSender, Scheduler, SchedulerResources},
    secrets::{MasterKeyring, SecretCodec},
};

pub(crate) struct AppState<S> {
    pub(crate) store: S,
    pub(crate) shutdown: watch::Receiver<bool>,
    pub(crate) secrets: Arc<SecretCodec>,
    pub(crate) secret_slots: Arc<Semaphore>,
    pub(crate) secret_preparation: sessions::SecretPreparation,
    pub(crate) media_slots: Arc<Semaphore>,
    pub(crate) device_tools: DeviceTools,
    pub(crate) device_endpoint: Option<EngineBroker<S>>,
    pub(crate) scheduler: Scheduler,
    pub(crate) deployment_mode: DeploymentMode,
    pub(crate) bus: SharedMessageBus,
    pub(crate) publications: Publications,
    pub(crate) retirements: ProgressRetirements,
    pub(crate) delivery_wake: maintenance::DeliveryWake,
    #[allow(dead_code, reason = "reserved for the product abandonment endpoint")]
    pub(crate) background_process_cancellation: maintenance::background_process::BackgroundProcessCancellation,
    pub(crate) trace: Option<Arc<Trace>>,
    pub(crate) archive: ArchivePolicy,
    pub(crate) local_devices_allowed: bool,
    pub(crate) local_runtime: Option<Arc<LocalRuntimeSlot>>,
    recovery: RecoveryBarrier,
    mode_guard: Option<bool>,
    identity: Identity,
    registration_requested: bool,
    admin: Option<admin::AdminRouter>,
    probes: Box<dyn StoreProbes>,
    worker_threads: usize,
}

struct Node {
    id: Arc<str>,
    log: Arc<ProcessLog>,
    mirror_process_log: bool,
    session_idle_retry_interval: Duration,
    listener: TcpListener,
    address: SocketAddr,
    stop: watch::Sender<bool>,
    stopping: watch::Receiver<bool>,
    identity: Identity,
    secrets: Arc<SecretCodec>,
    registration_requested: bool,
    local_devices_allowed: bool,
    local_runtime_settings: Option<LocalRuntimeSettings>,
    deployment_mode: DeploymentMode,
    device_rpc_url: Option<String>,
    archive: ArchivePolicy,
    admin: Option<crate::config::AdminSettings>,
    max_active_runs: usize,
    secret_preparation_slots: usize,
}

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1).peekable();
    if args.peek().is_some_and(|arg| arg == "db") {
        return match database::run(args.skip(1).collect()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(message) => fail(&message),
        };
    }
    match Cli::parse(args) {
        Ok(Some(cli)) => match start(cli) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => fail(&error),
        },
        Ok(None) => {
            print!("{}", cli::USAGE);
            ExitCode::SUCCESS
        }
        Err(error) => fail(error),
    }
}

fn fail(message: &str) -> ExitCode {
    eprintln!("Engine failed: {message}");
    ExitCode::from(2)
}

fn start(cli: Cli) -> Result<(), String> {
    let config = Config::load(&cli)?;
    // The commit gate's type registry is a startup precondition (J-07): a
    // shipped engine refuses to run, with a reason, before accepting requests
    // when the contract it carries is malformed or disagrees with the gate.
    anywhere_engine_store::store::journal_registry::validate_startup()?;
    let mut identity = [0; 16];
    OsRng.try_fill_bytes(&mut identity).map_err(|_| "cannot generate node identity")?;
    let id: Arc<str> = format!("n-{:032x}", u128::from_be_bytes(identity)).into();
    let log = Arc::new(ProcessLog::open(config.log_dir.as_deref(), &id)?);
    let mut local_guard = None;
    let mut runtime_builder = runtime::Builder::new_multi_thread();
    // Run polling nests the driver, commit gate and SQL provider. The MySQL
    // commit path needs more than Tokio's default 2 MiB in a debug build.
    runtime_builder
        .enable_all()
        .max_blocking_threads(32)
        .thread_stack_size(4 * 1024 * 1024);
    let runtime = runtime_builder
        .build()
        .map_err(|_| "cannot initialize Tokio runtime")?;
    let result = runtime.block_on(run(config, cli.parent_control, id, Arc::clone(&log), &mut local_guard));
    drop(runtime);
    drop(local_guard);
    if let Err(error) = &result {
        log.mirror(&format!("Engine failed: {error}"));
    }
    result
}

async fn run(
    config: Config,
    parent_control: bool,
    id: Arc<str>,
    log: Arc<ProcessLog>,
    local_guard: &mut Option<Arc<LocalRecovery>>,
) -> Result<(), String> {
    let (stop, mut stopping) = watch::channel(false);
    shutdown::install(stop.clone(), parent_control)
        .map_err(|_| "cannot install shutdown handlers")?;
    let listener = tokio::select! {
        biased;
        _ = shutdown::wait(&mut stopping) => return Ok(()),
        listen = timeout(Duration::from_secs(5), TcpListener::bind((config.host.as_str(), config.port))) => {
            listen.map_err(|_| "HTTP listener setup timed out")?
                .map_err(|_| "cannot bind HTTP listener")?
        }
    };
    let address = listener.local_addr().map_err(|_| "cannot determine HTTP listener address")?;
    let registration_requested = config.registration_requested;
    let (identity, secrets) = initialize_identity(
        config.transport_private_key_pem,
        config.master_keys,
        registration_requested,
        address,
    ).await?;
    if *stopping.borrow() {
        return Ok(());
    }
    let node = Node {
        id,
        log,
        mirror_process_log: config.log_dir.is_some(),
        session_idle_retry_interval: config.session_idle_retry_interval,
        listener,
        address,
        stop,
        stopping,
        identity,
        secrets,
        registration_requested,
        local_devices_allowed: config.local_devices_allowed,
        local_runtime_settings: config.local_runtime,
        deployment_mode: config.deployment_mode,
        device_rpc_url: config.device_rpc_url,
        archive: ArchivePolicy {
            retention_seconds: config.archive_retention_s,
            allow_delete: config.allow_archive_delete,
        },
        admin: config.admin,
        max_active_runs: config.max_active_runs,
        secret_preparation_slots: config.secret_preparation_slots,
    };
    assembly::run(config.deployment_mode, config.store, config.bus, node, local_guard).await
}

async fn initialize_identity(
    transport_pem: Option<String>,
    master_keys: Option<MasterKeys>,
    registration_requested: bool,
    address: SocketAddr,
) -> Result<(Identity, Arc<SecretCodec>), String> {
    let transport = Zeroizing::new(transport_pem);
    spawn_blocking(move || {
        let identity = Identity::new(transport.as_deref(), registration_requested, address)
            .map_err(|error| error.to_string())?;
        let keyring = master_keys.map(|keys| {
            let entries = Zeroizing::new(keys.keys);
            MasterKeyring::from_base64(
                entries.iter().map(|(id, key)| (id.as_str(), key.as_str())),
                &keys.active,
            )
        }).transpose().map_err(|error| error.to_string())?;
        let secrets = SecretCodec::new(identity.transport_private_key(), keyring)
            .map_err(|error| error.to_string())?;
        Ok((identity, Arc::new(secrets)))
    }).await.map_err(|_| "cannot initialize engine identity")?
}

async fn serve_node<S: EngineStore>(
    node: Node,
    store: S,
    bus: SharedMessageBus,
    probes: Box<dyn StoreProbes>,
    authority: StartupAuthority,
    admin: Option<admin::AdminRouter>,
    patrol_openings: usize,
) -> Result<(), String> {
    if *node.stopping.borrow() {
        bus.close();
        return Ok(());
    }
    let device_tools = DeviceTools::new()?;
    let device_endpoint = device_endpoint_engine::start(
        store.clone(),
        node.secrets.clone(),
        node.deployment_mode,
        node.id.to_string(),
        node.address,
        node.device_rpc_url.as_deref(),
        node.stopping.clone(),
    ).map_err(|_| "cannot initialize reverse Device transport")?;
    let device_tools = match &device_endpoint {
        Some(broker) => device_tools.with_reverse(broker.clone()),
        None => device_tools,
    };
    let mode_guard = authority.mode_guard();
    let local_runtime = match (mode_guard, node.local_devices_allowed, &node.local_runtime_settings) {
        (Some(true), true, Some(settings)) => {
            let mut stopping = node.stopping.clone();
            tokio::select! {
                biased;
                () = shutdown::wait(&mut stopping) => {
                    bus.close();
                    return Ok(());
                }
                runtime = LocalRuntimeSupervisor::start(settings, node.log.clone()) => Some(runtime?),
            }
        }
        _ => None,
    };
    let device_tools = match &local_runtime {
        Some(runtime) => device_tools.with_local_slot(runtime.slot()),
        None => device_tools,
    };
    let (recovery, recovery_task) = authority.install(
        node.stopping.clone(), node.stop.clone(), Arc::clone(&node.log),
    );
    let expiry_worker = maintenance::start_archive_expiry(
        store.clone(), recovery.clone(), node.stopping.clone(),
    );
    let (local_wakes, pending_wakes) = LocalWakeSender::channel(node.max_active_runs);
    let (publications, publisher) = Publications::start_with_directory(
        store.clone(), bus.clone(), node.stopping.clone(), local_wakes.clone(),
    );
    let (publications, idle_events) = publications.with_session_idle();
    let session_idle_worker = notify::start_session_idle(
        store.clone(), node.secrets.clone(), node.mirror_process_log.then(|| node.log.clone()),
        idle_events, node.stopping.clone(), node.session_idle_retry_interval,
    )?;
    let trace = Trace::from_env(&node.id);
    let workflow_trace = trace.clone().filter(|trace| trace.workflow());
    let (inbox_waits, inbox_wait_worker) = maintenance::start_inbox_wait_observer(
        store.clone(), publications.clone(), recovery.clone(), node.stopping.clone(), workflow_trace.clone(), S::PARALLEL_SESSIONS,
    );
    let publications = publications.with_inbox_waits(inbox_waits);
    let process_devices = ProcessDevices::new(store.clone(), device_tools.clone(), node.secrets.clone());
    let (background_processes, process_worker) = maintenance::start_background_processes(
        store.clone(), process_devices, publications.clone(), recovery.clone(), node.stopping.clone(),
    );
    let (retirements, retirement_worker) = maintenance::start_progress_retirement(
        store.clone(), bus.clone(), node.stopping.clone(),
    );
    let (delivery_wake, delivery_worker) = maintenance::start_delivery_pump(
        store.clone(), publications.clone(), bus.clone(), retirements.clone(), recovery.clone(), node.stopping.clone(), Arc::clone(&node.id),
        workflow_trace.clone(),
    );
    let block_patrol = maintenance::start_block_patrol(
        store.clone(), publications.clone(), recovery.clone(), node.stopping.clone(), workflow_trace,
    );
    let endpoint_cleanup = device_endpoint.as_ref().map(|_| {
        device_endpoint_engine::start_cleanup(store.clone(), node.stopping.clone())
    });
    let scheduler = Scheduler::start(
        store.clone(),
        SchedulerResources {
            log: node.log.clone(),
            patrol_openings,
            secrets: node.secrets.clone(),
            bus: bus.clone(),
            publications: publications.clone(),
            retirements: retirements.clone(),
            delivery_wake: delivery_wake.clone(),
            background_process_wake: background_processes.wake(),
            trace: trace.clone(),
            device_tools: device_tools.clone(),
            local_wakes: (local_wakes, pending_wakes),
        },
        node.stopping.clone(),
        recovery.clone(),
        Arc::clone(&node.id),
    );
    let mut dispatcher = None;
    let result = match scheduler {
        Ok((scheduler, worker)) => {
            dispatcher = Some(worker);
            let state = Arc::new(AppState {
                store,
                shutdown: node.stopping,
                secrets: node.secrets,
                secret_slots: Arc::new(Semaphore::new(node.secret_preparation_slots)),
                secret_preparation: sessions::SecretPreparation::new(node.max_active_runs),
                media_slots: Arc::new(Semaphore::new(2)),
                device_tools,
                device_endpoint: device_endpoint.clone(),
                scheduler,
                deployment_mode: node.deployment_mode,
                bus: bus.clone(),
                publications,
                retirements,
                delivery_wake,
                background_process_cancellation: background_processes.cancellation(),
                trace: trace.clone(),
                archive: node.archive,
                local_devices_allowed: node.local_devices_allowed,
                local_runtime: local_runtime.as_ref().map(LocalRuntimeSupervisor::slot),
                recovery,
                mode_guard,
                identity: node.identity,
                registration_requested: node.registration_requested,
                admin,
                probes,
                worker_threads: runtime::Handle::current().metrics().num_workers(),
            });
            let announcement = node.log.announcement(&format!("Engine started: http://{}", node.address));
            let serving = if announcement.is_ok() {
                http::serve(node.listener, state.clone(), node.stop.clone(), &node.log).await
                    .map_err(|error| match error.kind() {
                        std::io::ErrorKind::TimedOut => http::SHUTDOWN_INCOMPLETE,
                        _ => "HTTP listener stopped unexpectedly",
                    })
            } else {
                Err("cannot write startup announcement")
            };
            node.stop.send_replace(true);
            state.probes.wait_idle().await;
            serving
        }
        Err(error) => Err(error),
    };
    node.stop.send_replace(true);
    background_processes.close();
    let dispatched = match dispatcher {
        Some(worker) => worker.await.map_err(|_| "advancement dispatcher stopped unexpectedly"),
        None => Ok(()),
    };
    // Run observers need the old bus binding while draining MCP notices.
    bus.close();
    let processes_drained = process_worker.await.map_err(|_| "background process maintenance stopped unexpectedly");
    // Also drain if the patrol itself failed before joining its observers.
    background_processes.drained().await;
    let device_closed = match local_runtime {
        Some(runtime) => runtime.close().await,
        None => Ok(()),
    };
    let endpoints_closed = match device_endpoint {
        Some(broker) => timeout(Duration::from_secs(5), broker.drain()).await
            .map_err(|_| "reverse Device transport did not drain"),
        None => Ok(()),
    };
    let endpoints_cleaned = match endpoint_cleanup {
        Some(task) => task.await.map_err(|_| "reverse Device cleanup stopped unexpectedly"),
        None => Ok(()),
    };
    let published = publisher.join().await;
    let delivered = delivery_worker.await.map_err(|_| "delivery maintenance stopped unexpectedly");
    let idle_delivered = session_idle_worker.await
        .map_err(|_| "session idle publisher stopped unexpectedly");
    let expired = expiry_worker.await.map_err(|_| "archive maintenance stopped unexpectedly");
    let observed_inbox = inbox_wait_worker.await.map_err(|_| "inbox wait observer stopped unexpectedly");
    let patrolled = block_patrol.await.map_err(|_| "block maintenance stopped unexpectedly");
    let retired = retirement_worker.await.map_err(|_| "progress maintenance stopped unexpectedly");
    if let Some(trace) = trace.filter(|trace| trace.workflow()) {
        trace.flush();
    }
    let recovered = match recovery_task {
        Some(task) => task.await.map_err(|_| "startup recovery stopped unexpectedly".to_owned())?
            .map_err(|error| error.to_string()),
        None => Ok(()),
    };
    result
        .and(dispatched)
        .and(processes_drained)
        .and(device_closed)
        .and(endpoints_closed)
        .and(endpoints_cleaned)
        .and(published)
        .and(delivered)
        .and(idle_delivered)
        .and(expired)
        .and(observed_inbox)
        .and(patrolled)
        .and(retired)
        .map_err(str::to_owned)
        .and(recovered)
}
