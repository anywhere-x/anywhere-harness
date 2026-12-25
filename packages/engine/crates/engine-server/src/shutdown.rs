use std::io;

use tokio::sync::watch;

pub(crate) fn install(stop: watch::Sender<bool>, parent_control: bool) -> io::Result<()> {
    install_signals(stop.clone())?;
    if parent_control {
        // A detached native reader can remain blocked on stdin while POSIX SIGTERM shuts down.
        // Tokio's blocking pool must remain joinable during that shutdown.
        std::thread::Builder::new()
            .name("engine-parent-control".into())
            .spawn(move || {
                use std::io::{BufRead, Read};
                let mut frame = Vec::new();
                // One bounded frame. The SDK sends `shutdown\n`; EOF, malformed input,
                // and read failure also withdraw admission when the control channel is enabled.
                let _ = io::stdin().lock().take(10).read_until(b'\n', &mut frame);
                stop.send_replace(true);
            })?;
    }
    Ok(())
}

#[cfg(unix)]
fn install_signals(stop: watch::Sender<bool>) -> io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = interrupt.recv() => {}
        }
        stop.send_replace(true);
    });
    Ok(())
}

#[cfg(windows)]
fn install_signals(stop: watch::Sender<bool>) -> io::Result<()> {
    let mut interrupt = tokio::signal::windows::ctrl_c()?;
    tokio::spawn(async move {
        interrupt.recv().await;
        stop.send_replace(true);
    });
    Ok(())
}

pub(crate) async fn wait(stopping: &mut watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stopping| *stopping).await;
}
