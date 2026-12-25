use crate::terminal_guard;
use basis_server_core::ServerState;
use crossterm::{
    cursor,
    event::{self, Event, KeyCode},
    execute,
    terminal::{self, ClearType},
};
use std::{
    io::{self, Write},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use tracing::info;

const DIAGNOSTIC_TARGET: &str = "basis_server_console::diagnostics";

pub(crate) fn console_log_filter(level: &str) -> tracing_subscriber::EnvFilter {
    tracing_subscriber::EnvFilter::new(level).add_directive(
        "basis_server_console::diagnostics=info"
            .parse()
            .expect("static diagnostic log directive"),
    )
}

pub(crate) fn start_output_worker(
    server: ServerState,
    running: Arc<AtomicBool>,
    status_interval: Option<Duration>,
) -> io::Result<(std::sync::mpsc::Sender<()>, thread::JoinHandle<()>)> {
    let (stop, rx) = std::sync::mpsc::channel();
    let worker = thread::Builder::new()
        .name("Console-Output".into())
        .spawn(move || {
            let mut last_capture = None;
            let mut last_status = Instant::now();
            while running.load(Ordering::Relaxed) {
                // The stop channel wakes even a long status interval promptly.
                if !matches!(
                    rx.recv_timeout(Duration::from_secs(1)),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                ) {
                    break;
                }
                if !running.load(Ordering::Relaxed) {
                    break;
                }
                if let Some(snapshot) = server.avatar_sync.bsr_profile_snapshot() {
                    if last_capture != Some(snapshot.captured_at) {
                        last_capture = Some(snapshot.captured_at);
                        // Formatting and sink writes belong to this thread,
                        // never the avatar tick or Tokio runtime workers.
                        info!(target: DIAGNOSTIC_TARGET, profile = ?snapshot, "BSR Profile");
                    }
                }
                if status_interval.is_some_and(|interval| last_status.elapsed() >= interval) {
                    info!(target: DIAGNOSTIC_TARGET, "{}", server.status_text_with_detail(true));
                    last_status = Instant::now();
                }
            }
        })?;
    Ok((stop, worker))
}

pub(crate) fn run_live_status(
    server: &ServerState,
    running: &AtomicBool,
    terminal_view: &terminal_guard::LiveViewCoordinator,
) {
    let Some(view_guard) = terminal_view.begin_view(|| {
        let mut terminal_guard = terminal_guard::TerminalGuard::new();
        let _ = terminal_guard.enable_raw_mode();
        Box::new(move || drop(terminal_guard))
    }) else {
        return;
    };
    let mut stdout = io::stdout();
    let mut verbose = false;
    let mut rendered_rows = 0u16;
    println!();

    loop {
        if !running.load(Ordering::SeqCst) {
            break;
        }
        if rendered_rows > 0 {
            move_to_render_start(&mut stdout, rendered_rows);
            clear_rendered_rows(&mut stdout, rendered_rows);
            move_to_render_start(&mut stdout, rendered_rows);
        }

        let text = format!(
            "{}\n\n[q] quit  [v] {} verbose",
            server.status_text_with_detail(verbose),
            if verbose { "hide" } else { "show" }
        );
        let next_rows = physical_row_count(&text);
        let line_count = text.lines().count();
        for (index, line) in text.lines().enumerate() {
            let _ = execute!(
                stdout,
                cursor::MoveToColumn(0),
                terminal::Clear(ClearType::CurrentLine)
            );
            print!("{line}");
            if index + 1 < line_count {
                println!();
            }
        }
        rendered_rows = next_rows;
        let _ = stdout.flush();

        match event::poll(std::time::Duration::from_millis(500)) {
            Ok(true) if !running.load(Ordering::SeqCst) => break,
            Ok(true) => match event::read() {
                Ok(Event::Key(key))
                    if matches!(
                        key.kind,
                        crossterm::event::KeyEventKind::Press
                            | crossterm::event::KeyEventKind::Repeat
                    ) =>
                {
                    match key.code {
                        KeyCode::Char('c')
                            if key
                                .modifiers
                                .contains(crossterm::event::KeyModifiers::CONTROL) =>
                        {
                            running.store(false, Ordering::SeqCst);
                            break;
                        }
                        KeyCode::Char('q') | KeyCode::Esc => break,
                        KeyCode::Char('v') => verbose = !verbose,
                        _ => {}
                    }
                }
                Ok(_) => {}
                Err(_) => break,
            },
            Ok(false) => {}
            Err(_) => break,
        }
    }

    drop(view_guard);
    println!();
}

fn move_to_render_start(stdout: &mut io::Stdout, rendered_rows: u16) {
    let _ = execute!(stdout, cursor::MoveToColumn(0));
    if rendered_rows > 1 {
        let _ = execute!(stdout, cursor::MoveUp(rendered_rows - 1));
    }
}

fn clear_rendered_rows(stdout: &mut io::Stdout, rendered_rows: u16) {
    for row in 0..rendered_rows {
        let _ = execute!(
            stdout,
            cursor::MoveToColumn(0),
            terminal::Clear(ClearType::CurrentLine)
        );
        if row + 1 < rendered_rows {
            let _ = execute!(stdout, cursor::MoveDown(1));
        }
    }
}

fn physical_row_count(text: &str) -> u16 {
    let width = terminal::size()
        .map(|(width, _)| width.saturating_sub(1).max(1))
        .unwrap_or(79) as usize;
    text.lines()
        .map(|line| {
            let chars = line.chars().count();
            ((chars / width) + 1) as u16
        })
        .sum::<u16>()
        .max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use basis_protocol::config::ServerConfig;

    #[test]
    fn requested_diagnostics_survive_warn_and_off_log_filters() {
        #[derive(Clone)]
        struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);
        impl io::Write for Capture {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        for level in ["warn", "off"] {
            let output = Arc::new(std::sync::Mutex::new(Vec::new()));
            let writer = Capture(output.clone());
            let subscriber = tracing_subscriber::fmt()
                .with_env_filter(console_log_filter(level))
                .with_writer(move || writer.clone())
                .without_time()
                .with_ansi(false)
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                info!(target: DIAGNOSTIC_TARGET, "requested profile marker");
                info!(target: DIAGNOSTIC_TARGET, "requested status marker");
                info!(target: "basis_server_console", "ordinary info marker");
            });
            let text = String::from_utf8(output.lock().unwrap().clone()).unwrap();
            assert!(text.contains("requested profile marker"), "{level}: {text}");
            assert!(text.contains("requested status marker"), "{level}: {text}");
            assert!(!text.contains("ordinary info marker"), "{level}: {text}");
        }
    }

    #[tokio::test]
    async fn stopping_output_worker_does_not_wait_for_status_interval() {
        let config = ServerConfig {
            has_file_support: false,
            use_auth: false,
            set_port: 0,
            ..ServerConfig::default()
        };
        let (server, _shutdown_tx) = ServerState::start(config, &std::env::temp_dir())
            .await
            .unwrap();
        let (stop, worker) = start_output_worker(
            server.clone(),
            Arc::new(AtomicBool::new(true)),
            Some(Duration::from_secs(3600)),
        )
        .unwrap();
        stop.send(()).unwrap();
        tokio::time::timeout(
            Duration::from_secs(1),
            tokio::task::spawn_blocking(move || worker.join()),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), server.shutdown())
            .await
            .unwrap()
            .unwrap();
    }
}
