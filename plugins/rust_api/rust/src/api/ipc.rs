use crate::frb_generated::StreamSink;
use flutter_rust_bridge::for_generated::SseCodec;
use flutter_rust_bridge::frb;
use interprocess::local_socket::prelude::*;
use interprocess::local_socket::{GenericFilePath, ListenerNonblockingMode, ListenerOptions};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::io::RawFd;
#[cfg(unix)]
use std::path::Path;

#[cfg(windows)]
use std::os::windows::io::{AsHandle, AsRawHandle};

macro_rules! ipc_debug {
    ($($arg:tt)*) => {
        #[cfg(debug_assertions)]
        eprintln!($($arg)*);
    };
}

static RUNNING: AtomicBool = AtomicBool::new(false);
static CONNECTED: AtomicBool = AtomicBool::new(false);
static RESTARTING: AtomicBool = AtomicBool::new(false);
static LAST_ERROR: Mutex<Option<String>> = Mutex::new(None);
static GENERATION: AtomicU64 = AtomicU64::new(0);
static LIFECYCLE: Mutex<()> = Mutex::new(());
#[cfg(unix)]
static SHUTDOWN_FD: Mutex<Option<(u64, RawFd)>> = Mutex::new(None);
#[cfg(windows)]
static SHUTDOWN_HANDLE: Mutex<Option<(u64, usize)>> = Mutex::new(None);

struct ServerState {
    tx: Option<Sender<Vec<u8>>>,
    handle: Option<thread::JoinHandle<()>>,
    name: Option<String>,
}

static STATE: Mutex<ServerState> = Mutex::new(ServerState {
    tx: None,
    handle: None,
    name: None,
});

const TYPE_READY: u8 = 0x00;
const TYPE_CONNECTED: u8 = 0x01;
const TYPE_DISCONNECTED: u8 = 0x02;
const TYPE_DATA: u8 = 0x03;
const TYPE_ERROR: u8 = 0x04;

fn make_frame(ty: u8, payload: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(1 + payload.len());
    v.push(ty);
    v.extend_from_slice(payload);
    v
}

fn cleanup_socket(path: &str) {
    #[cfg(unix)]
    {
        if Path::new(path).exists() {
            let _ = std::fs::remove_file(path);
        }
    }
    #[cfg(windows)]
    {
        let _ = path;
    }
}

#[frb]
pub fn restart_ipc_server(name: String, sink: StreamSink<Vec<u8>, SseCodec>) -> Result<(), String> {
    let (new_gen, old_handle) = {
        let _guard = LIFECYCLE
            .lock()
            .map_err(|e| format!("Lifecycle lock poisoned: {e}"))?;
        let new_gen = GENERATION.fetch_add(1, Ordering::SeqCst) + 1;
        RESTARTING.store(true, Ordering::SeqCst);
        RUNNING.store(false, Ordering::SeqCst);
        CONNECTED.store(false, Ordering::SeqCst);
        shutdown_old_fd();
        let (old_handle, old_name) = STATE
            .lock()
            .map(|mut guard| {
                guard.tx = None;
                (guard.handle.take(), guard.name.take())
            })
            .unwrap_or((None, None));
        if let Some(old_name) = old_name {
            cleanup_socket(&old_name);
        }
        cleanup_socket(&name);
        (new_gen, old_handle)
    };
    ipc_debug!("[IPC] restart_ipc_server: gen={new_gen}, name={name}");

    if let Some(handle) = old_handle {
        join_server_thread(handle, "restart_ipc_server");
    }

    if !with_current_gen(new_gen, || {
        RESTARTING.store(false, Ordering::SeqCst);
        RUNNING.store(true, Ordering::SeqCst);
    }) {
        return Err("IPC restart superseded".into());
    }
    ipc_debug!("[IPC] restart_ipc_server: RUNNING=true, spawning io_loop");

    let server_name = name.clone();
    let handle = thread::Builder::new()
        .name("ipc-server".into())
        .spawn(move || io_loop(name, sink, new_gen))
        .map_err(|e| {
            with_current_gen(new_gen, || RUNNING.store(false, Ordering::SeqCst));
            ipc_debug!("[IPC] restart_ipc_server: spawn failed: {e}");
            format!("Failed to spawn thread: {e}")
        })?;

    let mut handle = Some(handle);
    if !with_current_gen(new_gen, || {
        if let Ok(mut guard) = STATE.lock() {
            guard.handle = handle.take();
            guard.name = Some(server_name);
        }
    }) || handle.is_some()
    {
        if let Some(handle) = handle {
            join_server_thread(handle, "superseded restart_ipc_server");
        }
        return Err("IPC restart superseded".into());
    }
    ipc_debug!("[IPC] restart_ipc_server: done, thread spawned");

    Ok(())
}

#[cfg(unix)]
fn shutdown_old_fd() {
    if let Ok(mut guard) = SHUTDOWN_FD.lock() {
        if let Some((_, fd)) = guard.take() {
            ipc_debug!("[IPC] shutdown_old_fd: shutting down fd={fd}");
            if unsafe { libc::shutdown(fd, libc::SHUT_RDWR) } != 0 {
                ipc_debug!(
                    "[IPC] shutdown_old_fd: shutdown failed: {}",
                    io::Error::last_os_error()
                );
            }
        }
    }
}

#[cfg(windows)]
fn shutdown_old_fd() {
    use windows_sys::Win32::System::IO::CancelIoEx;

    if let Ok(mut guard) = SHUTDOWN_HANDLE.lock() {
        if let Some((_, handle)) = guard.take() {
            ipc_debug!("[IPC] shutdown_old_fd: cancelling handle={handle}");
            unsafe {
                CancelIoEx(handle as _, std::ptr::null());
            }
        }
    }
}

#[frb]
pub fn stop_ipc_server() -> Result<(), String> {
    let (old_handle, _old_name) = {
        let _guard = LIFECYCLE
            .lock()
            .map_err(|e| format!("Lifecycle lock poisoned: {e}"))?;
        ipc_debug!(
            "[IPC] stop_ipc_server: RUNNING={}",
            RUNNING.load(Ordering::SeqCst)
        );
        if !RUNNING.load(Ordering::SeqCst) && !RESTARTING.load(Ordering::SeqCst) {
            return Err("IPC server is not running".into());
        }
        GENERATION.fetch_add(1, Ordering::SeqCst);
        RESTARTING.store(false, Ordering::SeqCst);
        RUNNING.store(false, Ordering::SeqCst);
        CONNECTED.store(false, Ordering::SeqCst);
        shutdown_old_fd();
        let old = STATE
            .lock()
            .map(|mut guard| {
                guard.tx = None;
                (guard.handle.take(), guard.name.take())
            })
            .unwrap_or((None, None));
        if let Some(old_name) = old.1.as_ref() {
            cleanup_socket(old_name);
        }
        old
    };
    if let Some(handle) = old_handle {
        join_server_thread(handle, "stop_ipc_server");
    }
    Ok(())
}

fn join_server_thread(handle: thread::JoinHandle<()>, operation: &'static str) {
    let _ = thread::Builder::new()
        .name("ipc-server-reaper".into())
        .spawn(move || {
            ipc_debug!("[IPC] {operation}: joining old thread...");
            let _ = handle.join();
            ipc_debug!("[IPC] {operation}: old thread joined");
        });
}

#[frb]
pub fn ipc_server_status() -> bool {
    RUNNING.load(Ordering::SeqCst)
}

#[frb]
pub fn is_ipc_connected() -> bool {
    CONNECTED.load(Ordering::SeqCst)
}

#[frb]
pub fn send_ipc_message(data: Vec<u8>) -> Result<(), String> {
    if !CONNECTED.load(Ordering::SeqCst) {
        return Err("IPC client is not connected".into());
    }
    if let Ok(mut guard) = LAST_ERROR.lock() {
        if let Some(err) = guard.take() {
            ipc_debug!("[IPC] send_ipc_message: returning cached error: {err}");
            return Err(err);
        }
    }
    let guard = STATE.lock().map_err(|e| format!("Lock poisoned: {e}"))?;
    let tx = guard.tx.as_ref().ok_or("IPC server is not running")?;
    tx.send(data).map_err(|e| format!("Failed to send: {e}"))
}

fn write_frame(mut writer: impl Write, data: &[u8]) -> io::Result<()> {
    let len = data.len() as u32;
    writer.write_all(&len.to_le_bytes())?;
    writer.write_all(data)?;
    writer.flush()
}

fn read_frame(mut reader: impl Read) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf)?;
    let len = u32::from_le_bytes(len_buf) as usize;
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload)?;
    Ok(payload)
}

fn is_current_gen(gen: u64) -> bool {
    GENERATION.load(Ordering::SeqCst) == gen
}

fn with_current_gen(gen: u64, update: impl FnOnce()) -> bool {
    let Ok(_guard) = LIFECYCLE.lock() else {
        return false;
    };
    if !is_current_gen(gen) {
        return false;
    }
    update();
    true
}

fn save_shutdown_fd(stream: &LocalSocketStream, gen: u64) -> bool {
    let Ok(_lifecycle) = LIFECYCLE.lock() else {
        return false;
    };
    if !RUNNING.load(Ordering::SeqCst) || !is_current_gen(gen) {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        use std::os::unix::io::AsFd;
        let LocalSocketStream::UdSocket(ref s) = stream;
        if let Ok(mut guard) = SHUTDOWN_FD.lock() {
            *guard = Some((gen, s.as_fd().as_raw_fd()));
            return true;
        }
    }
    #[cfg(windows)]
    {
        let LocalSocketStream::NamedPipe(ref stream) = stream;
        if let Ok(mut guard) = SHUTDOWN_HANDLE.lock() {
            *guard = Some((gen, stream.as_handle().as_raw_handle() as usize));
            return true;
        }
    }
    false
}

fn clear_shutdown_fd(gen: u64) {
    #[cfg(unix)]
    {
        if let Ok(mut guard) = SHUTDOWN_FD.lock() {
            if guard.as_ref().is_some_and(|(owner, _)| *owner == gen) {
                *guard = None;
            }
        }
    }
    #[cfg(windows)]
    {
        if let Ok(mut guard) = SHUTDOWN_HANDLE.lock() {
            if guard.as_ref().is_some_and(|(owner, _)| *owner == gen) {
                *guard = None;
            }
        }
    }
}

fn io_loop(name: String, sink: StreamSink<Vec<u8>, SseCodec>, gen: u64) {
    ipc_debug!("[IPC] io_loop[{gen}]: started");

    let fs_name = match name.clone().to_fs_name::<GenericFilePath>() {
        Ok(n) => n,
        Err(e) => {
            ipc_debug!("[IPC] io_loop[{gen}]: name error: {e}");
            let _ = sink.add(make_frame(
                TYPE_ERROR,
                format!("name error: {e}").as_bytes(),
            ));
            with_current_gen(gen, || RUNNING.store(false, Ordering::SeqCst));
            return;
        }
    };

    let listener = match ListenerOptions::new().name(fs_name).create_sync() {
        Ok(l) => l,
        Err(e) => {
            ipc_debug!("[IPC] io_loop[{gen}]: bind error: {e}");
            let _ = sink.add(make_frame(
                TYPE_ERROR,
                format!("bind error: {e}").as_bytes(),
            ));
            with_current_gen(gen, || RUNNING.store(false, Ordering::SeqCst));
            return;
        }
    };

    if let Err(e) = listener.set_nonblocking(ListenerNonblockingMode::Accept) {
        ipc_debug!("[IPC] io_loop[{gen}]: set_nonblocking error: {e}");
        let _ = sink.add(make_frame(
            TYPE_ERROR,
            format!("set_nonblocking error: {e}").as_bytes(),
        ));
        with_current_gen(gen, || RUNNING.store(false, Ordering::SeqCst));
        return;
    }

    ipc_debug!("[IPC] io_loop[{gen}]: listener bound, sending TYPE_READY");
    let _ = sink.add(make_frame(TYPE_READY, &[]));

    while RUNNING.load(Ordering::SeqCst) && is_current_gen(gen) {
        let stream = match listener.accept() {
            Ok(s) => {
                ipc_debug!("[IPC] io_loop[{gen}]: client accepted");
                s
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(100));
                continue;
            }
            Err(e) => {
                ipc_debug!("[IPC] io_loop[{gen}]: accept error: {e}");
                if RUNNING.load(Ordering::SeqCst) {
                    let _ = sink.add(make_frame(
                        TYPE_ERROR,
                        format!("accept error: {e}").as_bytes(),
                    ));
                }
                break;
            }
        };

        if let Err(e) = stream.set_nonblocking(false) {
            ipc_debug!("[IPC] io_loop[{gen}]: set_nonblocking(false) error: {e}");
            let _ = sink.add(make_frame(
                TYPE_ERROR,
                format!("stream nonblocking error: {e}").as_bytes(),
            ));
            continue;
        }

        if !save_shutdown_fd(&stream, gen) {
            break;
        }

        let (tx, rx) = mpsc::channel::<Vec<u8>>();
        let mut tx = Some(tx);
        if !with_current_gen(gen, || {
            if RUNNING.load(Ordering::SeqCst) {
                if let Ok(mut guard) = STATE.lock() {
                    guard.tx = tx.take();
                }
            }
        }) || tx.is_some()
        {
            clear_shutdown_fd(gen);
            break;
        }

        if !RUNNING.load(Ordering::SeqCst) || !is_current_gen(gen) {
            clear_shutdown_fd(gen);
            break;
        }

        ipc_debug!("[IPC] io_loop[{gen}]: client connected, sending TYPE_CONNECTED");
        if !with_current_gen(gen, || CONNECTED.store(true, Ordering::SeqCst)) {
            clear_shutdown_fd(gen);
            break;
        }
        if sink.add(make_frame(TYPE_CONNECTED, &[])).is_err() {
            ipc_debug!("[IPC] io_loop[{gen}]: sink closed on TYPE_CONNECTED");
            with_current_gen(gen, || CONNECTED.store(false, Ordering::SeqCst));
            break;
        }

        let (recv_half, send_half) = stream.split();
        let running = Arc::new(AtomicBool::new(true));
        let wr = Arc::clone(&running);

        let (err_tx, err_rx) = mpsc::channel::<String>();

        let writer = thread::spawn(move || {
            let mut sender = send_half;
            while wr.load(Ordering::SeqCst) {
                match rx.recv() {
                    Ok(data) => {
                        if let Err(e) = write_frame(&mut sender, &data) {
                            let _ = err_tx.send(format!("write error: {e}"));
                            break;
                        }
                    }
                    Err(mpsc::RecvError) => break,
                }
            }
            wr.store(false, Ordering::SeqCst);
        });

        let mut receiver = recv_half;
        loop {
            if !RUNNING.load(Ordering::SeqCst) || !is_current_gen(gen) {
                break;
            }
            match read_frame(&mut receiver) {
                Ok(data) => {
                    if sink.add(make_frame(TYPE_DATA, &data)).is_err() {
                        ipc_debug!("[IPC] io_loop[{gen}]: sink closed on TYPE_DATA");
                        break;
                    }
                }
                Err(e) => {
                    ipc_debug!("[IPC] io_loop[{gen}]: read error: {e}");
                    let _ = sink.add(make_frame(
                        TYPE_ERROR,
                        format!("read error: {e}").as_bytes(),
                    ));
                    break;
                }
            }
        }

        running.store(false, Ordering::SeqCst);

        clear_shutdown_fd(gen);

        with_current_gen(gen, || {
            if let Ok(mut guard) = STATE.lock() {
                guard.tx = None;
            }
        });
        writer.join().ok();

        if let Ok(msg) = err_rx.try_recv() {
            ipc_debug!("[IPC] io_loop[{gen}]: writer error: {msg}");
            with_current_gen(gen, || {
                if let Ok(mut guard) = LAST_ERROR.lock() {
                    *guard = Some(msg.clone());
                }
            });
            let _ = sink.add(make_frame(TYPE_ERROR, msg.as_bytes()));
        }

        ipc_debug!("[IPC] io_loop[{gen}]: disconnected, sending TYPE_DISCONNECTED");
        with_current_gen(gen, || CONNECTED.store(false, Ordering::SeqCst));
        if sink.add(make_frame(TYPE_DISCONNECTED, &[])).is_err() {
            ipc_debug!("[IPC] io_loop[{gen}]: sink closed on TYPE_DISCONNECTED");
            break;
        }
    }

    ipc_debug!(
        "[IPC] io_loop[{gen}]: exiting (RUNNING={})",
        RUNNING.load(Ordering::SeqCst)
    );
    clear_shutdown_fd(gen);
    if !with_current_gen(gen, || {
        ipc_debug!("[IPC] io_loop[{gen}]: is current gen, cleaning up");
        RUNNING.store(false, Ordering::SeqCst);
        if let Ok(mut guard) = STATE.lock() {
            guard.tx = None;
            guard.handle = None;
            guard.name = None;
        }
        cleanup_socket(&name);
    }) {
        ipc_debug!(
            "[IPC] io_loop[{gen}]: stale gen (current={}), skipping cleanup",
            GENERATION.load(Ordering::SeqCst)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{clear_shutdown_fd, read_frame, write_frame};

    #[test]
    fn frame_round_trip() {
        let mut bytes = Vec::new();
        write_frame(&mut bytes, b"payload").unwrap();

        let frame = read_frame(bytes.as_slice()).unwrap();

        assert_eq!(frame, b"payload");
    }

    #[test]
    fn truncated_frame_returns_error() {
        let bytes = [5, 0, 0, 0, 1, 2];

        assert!(read_frame(bytes.as_slice()).is_err());
    }

    #[test]
    fn stale_generation_does_not_clear_shutdown_handle() {
        #[cfg(unix)]
        let state = &super::SHUTDOWN_FD;
        #[cfg(windows)]
        let state = &super::SHUTDOWN_HANDLE;

        *state.lock().unwrap() = Some((2, 1));

        clear_shutdown_fd(1);
        assert_eq!(*state.lock().unwrap(), Some((2, 1)));

        clear_shutdown_fd(2);
        assert_eq!(*state.lock().unwrap(), None);
    }
}
