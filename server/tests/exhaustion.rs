//! What a client on the network can use up. Linux only: out of descriptors, it
//! leaves a connection queued, where macOS drops it.
#![cfg(target_os = "linux")]

use std::fs::File;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use rs_matter_server::ws::testing::test_start;
use socket2::{Domain, Socket, Type};

/// Both tests count this process's descriptors.
static ALONE: Mutex<()> = Mutex::new(());

const HEALTH: &[u8] = b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n";

fn cpu_time() -> Duration {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    [usage.ru_utime, usage.ru_stime]
        .map(|t| Duration::new(t.tv_sec as u64, t.tv_usec as u32 * 1000))
        .iter()
        .sum()
}

#[test]
fn running_out_of_descriptors_does_not_spin() {
    let _alone = ALONE.lock().unwrap();
    let server = futures_lite::future::block_on(test_start());
    let address: SocketAddr = ([127, 0, 0, 1], server.port()).into();
    let client = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();

    let mut original: libc::rlimit = unsafe { std::mem::zeroed() };
    unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut original) };
    let limit = libc::rlimit {
        rlim_cur: 64,
        ..original
    };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
    let files: Vec<File> = std::iter::from_fn(|| File::open("/dev/null").ok()).collect();
    client.connect(&address.into()).unwrap();

    let before = cpu_time();
    thread::sleep(Duration::from_millis(500));
    let used = cpu_time() - before;
    assert!(used < Duration::from_millis(100), "used {used:?} of 500 ms");

    // The client was only waiting.
    drop(files);
    unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &original) };
    let mut client = TcpStream::from(client);
    client.write_all(HEALTH).unwrap();
    let mut answer = String::new();
    client.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
}

#[test]
fn a_client_that_sends_nothing_and_one_too_many_are_dropped() {
    let _alone = ALONE.lock().unwrap();
    let server = futures_lite::future::block_on(test_start());
    let connect = || {
        let client = TcpStream::connect(("127.0.0.1", server.port())).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(8)))
            .unwrap();
        client
    };
    let mut silent: Vec<TcpStream> = (0..128).map(|_| connect()).collect();
    thread::sleep(Duration::from_millis(500));

    let ask = || {
        let mut client = connect();
        let _ = client.write_all(HEALTH);
        let mut answer = String::new();
        let _ = client.read_to_string(&mut answer);
        answer
    };
    assert_eq!(ask(), "", "served one more than the limit");

    let closed = silent[0].read(&mut [0; 1]).expect("closed, not timed out");
    assert_eq!(closed, 0);
    thread::sleep(Duration::from_millis(500));
    assert!(ask().starts_with("HTTP/1.1 200"));
}
