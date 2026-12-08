//! Test-only backend selection and ownership of the original listener/timer/store.

use std::{future::Future, io, path::Path, sync::Arc, thread, time::Duration};

use domain::{CommandKind, CommandOutcome, EntityPath, NamespaceName, ReceiveMode};
use protocol_amqp::{AmqpListenerExit, AmqpListenerService};
use server::{Broker, BrokerHandle, Shutdown, TimerWorker};
use storage::{FjallStore, StateStore};

#[derive(Clone, Copy, Debug)]
pub enum Backend {
    Memory,
    Fjall,
}

impl Backend {
    pub fn name(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Fjall => "fjall",
        }
    }
}

pub struct Timer {
    stop: Arc<Shutdown>,
    original: thread::JoinHandle<()>,
}

impl Timer {
    pub fn start(broker: BrokerHandle) -> io::Result<Self> {
        let controlled = super::diagnostic_controls::timer_lag()?.is_some();
        let stop = Arc::new(Shutdown::default());
        let worker_stop = Arc::clone(&stop);
        let original = thread::Builder::new()
            .name("sdk-matrix-timer".into())
            .spawn(move || {
                let worker = TimerWorker::new(&broker);
                let interval = Duration::from_millis(25);
                if controlled {
                    // Retain/join this exact worker thread; only this explicit
                    // diagnostic probe withholds sweeps, never the broker clock.
                    while !worker_stop.is_signalled() {
                        thread::sleep(interval);
                        if worker_stop.is_signalled() {
                            break;
                        }
                        if !super::diagnostic_controls::timer_held() {
                            let report = worker.sweep_once().expect("controlled timer sweep");
                            if !report.is_idle() {
                                super::diagnostics::emit(
                                    "CONTROL timer-sweep NOT-QUALIFICATION",
                                    format!("{report:?}"),
                                );
                            }
                        }
                    }
                } else {
                    worker.run(interval, &worker_stop);
                }
            })?;
        Ok(Self { stop, original })
    }

    async fn join(self) -> io::Result<()> {
        self.stop.signal();
        tokio::task::spawn_blocking(move || self.original.join())
            .await
            .map_err(io::Error::other)?
            .map_err(|_| io::Error::other("the original SDK matrix timer panicked"))
    }
}

/// Borrow the retained service while the controlled SDK child runs. No detached
/// accept task or replacement resources are used as shutdown evidence.
pub async fn serve<T, B: protocol_amqp::Broker>(
    service: &mut AmqpListenerService<B>,
    child: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    tokio::select! {
        result = child => result,
        () = service.serve() => Err(io::Error::other("SDK listener stopped before the child finished")),
    }
}

/// Stop admission, finish/join the original protocol task family, then signal
/// and join the original timer. Errors are returned only after both finish.
/// These cooperative joins are not a universal finite-progress guarantee.
pub async fn quiesce<B: protocol_amqp::Broker>(
    mut service: AmqpListenerService<B>,
    timer: Timer,
) -> io::Result<()> {
    service.retirement_handle().request();
    service.serve().await;
    service.finish().await;
    let exit = service.take_exit();
    drop(service);
    let timer_result = timer.join().await;
    timer_result?;
    match exit {
        Some(AmqpListenerExit::Complete(Ok(()))) => Ok(()),
        Some(AmqpListenerExit::Complete(Err(error))) => Err(io::Error::other(error.to_string())),
        Some(AmqpListenerExit::ReportOnly(_)) => Err(io::Error::other(
            "the original SDK listener task family panicked",
        )),
        None => Err(io::Error::other(
            "SDK listener did not yield its terminal outcome",
        )),
    }
}

pub fn empty(broker: &Broker, entity: EntityPath) -> Result<(), Box<dyn std::error::Error>> {
    let outcome = broker.handle().submit_blocking(
        NamespaceName::new("tenant")?,
        entity.clone(),
        CommandKind::Receive {
            mode: ReceiveMode::ReceiveAndDelete,
            lock_duration_millis: None,
            session: None,
        },
    )?;
    if outcome != CommandOutcome::Received(None) {
        return Err(
            format!("native SDK postcondition: {entity:?} was not empty: {outcome:?}").into(),
        );
    }
    Ok(())
}

/// Called only after the original protocol/timer joins and native postconditions.
/// Dropping Broker explicitly joins its owner; the retained store clone is used
/// for a quiescent logical snapshot, then dropped before opening the same path.
pub async fn finish<S: StateStore>(
    broker: Broker,
    store: S,
    directory: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    tokio::task::spawn_blocking(move || drop(broker)).await?;
    let snapshot = store.snapshot();
    drop(store);
    let snapshot = snapshot?;
    if let Some(directory) = directory {
        let reopened = FjallStore::open(directory)?;
        assert_eq!(
            snapshot,
            reopened.snapshot()?,
            "logical records changed across reopen"
        );
        drop(reopened);
        println!(
            "SDK_DURABLE_REOPEN_VERIFIED original listener/timer/broker joined; stores dropped; logical records equal"
        );
    }
    Ok(())
}

// The SDK child reaper and socket identity observation are Linux-only.
#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::super::{child, require_success};
    use super::*;
    use domain::{QueueConfig, StateMachine};
    use rustix::{
        fs::fstat,
        io::{FdFlags, fcntl_getfd},
        net::sockopt::socket_acceptconn,
        process::{Pid, WaitId, WaitIdOptions, waitid},
    };
    use server::{LocalProposer, SystemClock};
    use std::{fs, net::SocketAddr, path::PathBuf, process::Command};
    use storage::MemoryStore;
    use tokio::net::{TcpListener, TcpSocket};

    fn listener_at(address: SocketAddr) -> TcpListener {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_reuseport(true).unwrap();
        socket.bind(address).unwrap();
        socket.listen(1).unwrap()
    }

    fn socket_identity(socket: &TcpListener) -> PathBuf {
        assert!(fcntl_getfd(socket).unwrap().contains(FdFlags::CLOEXEC));
        PathBuf::from(format!("socket:[{}]", fstat(socket).unwrap().st_ino))
    }

    fn owns_socket(identity: &Path) -> io::Result<bool> {
        // Inspect this process's descriptor table without holding a new
        // reference. Match the socket inode, including any duplicated fd.
        // A sibling's fork can hold a transient reference until exec; that
        // isn't a listener descriptor retained by this fixture's process.
        for entry in fs::read_dir("/proc/self/fd")? {
            match fs::read_link(entry?.path()) {
                Ok(target) if target == identity => return Ok(true),
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        Ok(false)
    }

    async fn failed_child_still_joins<S: StateStore>(store: S, directory: Option<&Path>) {
        let broker = Broker::spawn(LocalProposer::new(
            StateMachine::new(store.clone()),
            SystemClock,
        ));
        broker
            .handle()
            .submit_blocking(
                NamespaceName::new("tenant").unwrap(),
                EntityPath::new("retained").unwrap(),
                CommandKind::CreateQueue {
                    config: QueueConfig::default(),
                },
            )
            .unwrap();
        assert!(!store.snapshot().unwrap().entries().is_empty());
        let socket = listener_at("127.0.0.1:0".parse().unwrap());
        let address = socket.local_addr().unwrap();
        let original = socket_identity(&socket);
        // Keep another listener at the address across cleanup. This models a
        // reused address without racing a rebind against other test threads.
        let other = listener_at(address);
        let replacement = socket_identity(&other);
        assert_ne!(original, replacement);
        assert!(owns_socket(&original).unwrap());
        assert!(owns_socket(&replacement).unwrap());
        let mut service = protocol_amqp::AmqpListener::new(
            broker.handle(),
            NamespaceName::new("tenant").unwrap(),
        )
        .into_tcp_service(socket);
        let timer = Timer::start(broker.handle()).unwrap();
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "printf '%s\\n' \"$$\"; exit 23"]);
        let mut output = None;
        let failed = serve(&mut service, async {
            let observed = child::run(
                command,
                child::Limits {
                    deadline: Duration::from_secs(5),
                    stream_bytes: 1024,
                },
            )
            .await?;
            let result = require_success("custody control", &observed);
            output = Some(observed);
            result
        })
        .await;
        quiesce(service, timer).await.unwrap();
        assert!(failed.is_err());
        let output = output.unwrap();
        assert_eq!(output.status.code(), Some(23));
        let pid = std::str::from_utf8(&output.stdout).unwrap().trim();
        let pid = Pid::from_raw(pid.parse().unwrap()).unwrap();
        assert!(
            matches!(
                waitid(
                    WaitId::Pid(pid),
                    WaitIdOptions::EXITED | WaitIdOptions::NOHANG
                ),
                Err(rustix::io::Errno::CHILD)
            ),
            "original failed child was reaped"
        );
        assert!(
            !owns_socket(&original).unwrap(),
            "a descriptor for the original listener {original:?} remains open"
        );
        assert!(owns_socket(&replacement).unwrap());
        // Query the replacement itself: a TCP probe through SO_REUSEPORT
        // could be routed to a sibling child's transient pre-exec copy.
        assert_eq!(other.local_addr().unwrap(), address);
        assert!(socket_acceptconn(&other).unwrap());
        finish(broker, store, directory).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn memory_failed_child_cleanup() {
        failed_child_still_joins(MemoryStore::default(), None).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fjall_failed_child_cleanup_and_nonempty_logical_reopen() {
        let directory = tempfile::tempdir().unwrap();
        failed_child_still_joins(
            FjallStore::open(directory.path()).unwrap(),
            Some(directory.path()),
        )
        .await;
    }
}
