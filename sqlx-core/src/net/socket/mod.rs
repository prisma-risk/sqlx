use std::future::Future;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use crate::io::ReadBuf;
use crate::net::SocketHost;
pub use buffered::{BufferedSocket, WriteBuffer};
use bytes::BufMut;
use cfg_if::cfg_if;

mod buffered;
mod tcp;

pub use tcp::{TcpKeepalive, TcpOptions};

pub trait Socket: Send + Sync + Unpin + 'static {
    fn try_read(&mut self, buf: &mut dyn ReadBuf) -> io::Result<usize>;

    fn try_write(&mut self, buf: &[u8]) -> io::Result<usize>;

    fn poll_read_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

    fn poll_write_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // `flush()` is a no-op for TCP/UDS
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

    fn read<'a, B: ReadBuf>(&'a mut self, buf: &'a mut B) -> Read<'a, Self, B>
    where
        Self: Sized,
    {
        Read { socket: self, buf }
    }

    fn write<'a>(&'a mut self, buf: &'a [u8]) -> Write<'a, Self>
    where
        Self: Sized,
    {
        Write { socket: self, buf }
    }

    fn flush(&mut self) -> Flush<'_, Self>
    where
        Self: Sized,
    {
        Flush { socket: self }
    }

    fn shutdown(&mut self) -> Shutdown<'_, Self>
    where
        Self: Sized,
    {
        Shutdown { socket: self }
    }
}

pub struct Read<'a, S: ?Sized, B> {
    socket: &'a mut S,
    buf: &'a mut B,
}

impl<S: ?Sized, B> Future for Read<'_, S, B>
where
    S: Socket,
    B: ReadBuf,
{
    type Output = io::Result<usize>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;

        while this.buf.has_remaining_mut() {
            match this.socket.try_read(&mut *this.buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    ready!(this.socket.poll_read_ready(cx))?;
                }
                ready => return Poll::Ready(ready),
            }
        }

        Poll::Ready(Ok(0))
    }
}

pub struct Write<'a, S: ?Sized> {
    socket: &'a mut S,
    buf: &'a [u8],
}

impl<S: ?Sized> Future for Write<'_, S>
where
    S: Socket,
{
    type Output = io::Result<usize>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;

        while !this.buf.is_empty() {
            match this.socket.try_write(this.buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    ready!(this.socket.poll_write_ready(cx))?;
                }
                ready => return Poll::Ready(ready),
            }
        }

        Poll::Ready(Ok(0))
    }
}

pub struct Flush<'a, S: ?Sized> {
    socket: &'a mut S,
}

impl<S: Socket + ?Sized> Future for Flush<'_, S> {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.socket.poll_flush(cx)
    }
}

pub struct Shutdown<'a, S: ?Sized> {
    socket: &'a mut S,
}

impl<S: ?Sized> Future for Shutdown<'_, S>
where
    S: Socket,
{
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.socket.poll_shutdown(cx)
    }
}

pub trait WithSocket {
    type Output;

    fn with_socket<S: Socket>(self, socket: S) -> impl Future<Output = Self::Output> + Send;
}

pub struct SocketIntoBox;

impl WithSocket for SocketIntoBox {
    type Output = Box<dyn Socket>;

    async fn with_socket<S: Socket>(self, socket: S) -> Self::Output {
        Box::new(socket)
    }
}

impl<S: Socket + ?Sized> Socket for Box<S> {
    fn try_read(&mut self, buf: &mut dyn ReadBuf) -> io::Result<usize> {
        (**self).try_read(buf)
    }

    fn try_write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (**self).try_write(buf)
    }

    fn poll_read_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (**self).poll_read_ready(cx)
    }

    fn poll_write_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (**self).poll_write_ready(cx)
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (**self).poll_flush(cx)
    }

    fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (**self).poll_shutdown(cx)
    }
}

pub async fn connect_tcp<Ws: WithSocket>(
    host: SocketHost<'_>,
    port: u16,
    with_socket: Ws,
) -> crate::Result<Ws::Output> {
    connect_tcp_with(host, port, &TcpOptions::default(), with_socket).await
}

/// Connect a TCP socket to `host` and `port` and apply `options` to it before `with_socket` sees
/// it.
pub async fn connect_tcp_with<Ws: WithSocket>(
    host: SocketHost<'_>,
    port: u16,
    options: &TcpOptions,
    with_socket: Ws,
) -> crate::Result<Ws::Output> {
    #[cfg(feature = "_rt-tokio")]
    if crate::rt::rt_tokio::available() {
        use tokio::net::TcpStream;

        let socket = match host.try_as_ip() {
            Ok(addr) => TcpStream::connect((addr, port)).await?,
            Err(host) => TcpStream::connect((host, port)).await?,
        };

        socket.set_nodelay(true)?;
        options.apply(socket2::SockRef::from(&socket))?;
        return Ok(with_socket.with_socket(socket).await);
    }

    cfg_if! {
        if #[cfg(feature = "_rt-async-io")] {
            let socket = connect_tcp_async_io(host, port, options).await?;
            Ok(with_socket.with_socket(socket).await)
        } else {
            crate::rt::missing_rt((host.try_as_ip(), port, options, with_socket))
        }
    }
}

/// Open a TCP socket to `host` and `port`.
///
/// If `host` is a hostname, attempt to connect to each address it resolves to.
///
/// This implements the same behavior as [`tokio::net::TcpStream::connect()`] and additionally sets the `TCP_NODELAY` flag.
/// It also applies `options` after the connection succeeds.
#[cfg(feature = "_rt-async-io")]
async fn connect_tcp_async_io(
    host: SocketHost<'_>,
    port: u16,
    options: &TcpOptions,
) -> crate::Result<impl Socket> {
    use async_io::Async;
    use std::net::{TcpStream, ToSocketAddrs};

    let host: Box<str> = match host.try_as_ip() {
        Ok(addr) => {
            let socket = Async::<TcpStream>::connect((addr, port)).await?;
            socket.get_ref().set_nodelay(true)?;
            options.apply(socket2::SockRef::from(socket.get_ref()))?;
            return Ok(socket);
        }
        Err(host) => host.into(),
    };

    let addresses =
        crate::rt::spawn_blocking(move || ToSocketAddrs::to_socket_addrs(&(&host[..], port)))
            .await?;

    let mut last_err = None;

    // Loop through all the Socket Addresses that the hostname resolves to
    for socket_addr in addresses {
        match Async::<TcpStream>::connect(socket_addr).await {
            Ok(stream) => {
                stream.get_ref().set_nodelay(true)?;
                options.apply(socket2::SockRef::from(stream.get_ref()))?;
                return Ok(stream);
            }
            Err(e) => last_err = Some(e),
        }
    }

    // If we reach this point, it means we failed to connect to any of the addresses.
    // Return the last error we encountered, or a custom error if the hostname didn't resolve to any address.
    Err(last_err
        .unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "Hostname did not resolve to any addresses",
            )
        })
        .into())
}

#[cfg(all(
    target_os = "linux",
    test,
    any(feature = "_rt-tokio", feature = "_rt-async-io")
))]
mod tests {
    use super::{
        connect_tcp, connect_tcp_with, Socket, SocketHost, TcpKeepalive, TcpOptions, WithSocket,
    };
    use socket2::SockRef;
    use std::any::Any;
    use std::net::TcpListener;
    use std::time::Duration;

    struct CaptureSocket;

    impl WithSocket for CaptureSocket {
        type Output = Box<dyn Any + Send>;

        async fn with_socket<S: Socket>(self, socket: S) -> Self::Output {
            Box::new(socket)
        }
    }

    async fn connect_with_options(host: SocketHost<'_>, port: u16) -> Box<dyn Any + Send> {
        let keepalive = TcpKeepalive::new(Duration::from_secs(30))
            .interval(Duration::from_secs(10))
            .retries(3);
        let options = TcpOptions::default()
            .keepalive(Some(keepalive))
            .user_timeout(Some(Duration::from_secs(60)));

        connect_tcp_with(host, port, &options, CaptureSocket)
            .await
            .unwrap()
    }

    fn assert_tcp_options(socket: SockRef<'_>) {
        assert!(socket.tcp_nodelay().unwrap());
        assert!(socket.keepalive().unwrap(), "SO_KEEPALIVE is off");
        assert_eq!(
            socket.tcp_keepalive_time().unwrap(),
            Duration::from_secs(30)
        );
        assert_eq!(
            socket.tcp_keepalive_interval().unwrap(),
            Duration::from_secs(10)
        );
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), 3);
        assert_eq!(
            socket.tcp_user_timeout().unwrap(),
            Some(Duration::from_secs(60))
        );
    }

    fn assert_default_tcp_options(socket: SockRef<'_>) {
        assert!(socket.tcp_nodelay().unwrap());
        assert!(!socket.keepalive().unwrap());
        assert_eq!(socket.tcp_user_timeout().unwrap(), None);
    }

    #[cfg(feature = "_rt-tokio")]
    #[test]
    fn connect_tcp_with_applies_options_on_tokio() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let socket = runtime.block_on(connect_with_options(addr.ip().into(), addr.port()));
        let socket = socket.downcast_ref::<tokio::net::TcpStream>().unwrap();
        assert_tcp_options(SockRef::from(socket));

        let socket = runtime
            .block_on(connect_tcp(addr.ip().into(), addr.port(), CaptureSocket))
            .unwrap();
        let socket = socket.downcast_ref::<tokio::net::TcpStream>().unwrap();
        assert_default_tcp_options(SockRef::from(socket));
    }

    #[cfg(feature = "_rt-async-io")]
    #[test]
    fn connect_tcp_with_applies_options_on_async_io() {
        use async_io::{block_on, Async};
        use std::net::TcpStream;

        let listener = TcpListener::bind(("localhost", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let hosts = [
            addr.ip().into(),
            // The hostname route needs an executor for spawn_blocking.
            #[cfg(any(
                feature = "_rt-async-global-executor",
                feature = "_rt-async-std",
                feature = "_rt-smol",
            ))]
            SocketHost::Str("localhost"),
        ];
        for host in hosts {
            let socket = block_on(connect_with_options(host, addr.port()));
            let socket = socket.downcast_ref::<Async<TcpStream>>().unwrap();
            assert_eq!(socket.get_ref().peer_addr().unwrap(), addr);
            assert_tcp_options(SockRef::from(socket.get_ref()));
        }

        let socket = block_on(connect_tcp(addr.ip().into(), addr.port(), CaptureSocket)).unwrap();
        let socket = socket.downcast_ref::<Async<TcpStream>>().unwrap();
        assert_default_tcp_options(SockRef::from(socket.get_ref()));
    }
}

/// Connect a Unix Domain Socket at the given path.
///
/// Returns an error if Unix Domain Sockets are not supported on this platform.
pub async fn connect_uds<P: AsRef<Path>, Ws: WithSocket>(
    path: P,
    with_socket: Ws,
) -> crate::Result<Ws::Output> {
    #[cfg(unix)]
    {
        #[cfg(feature = "_rt-tokio")]
        if crate::rt::rt_tokio::available() {
            use tokio::net::UnixStream;

            let stream = UnixStream::connect(path).await?;

            return Ok(with_socket.with_socket(stream).await);
        }

        cfg_if! {
            if #[cfg(feature = "_rt-async-io")] {
                use async_io::Async;
                use std::os::unix::net::UnixStream;

                let stream = Async::<UnixStream>::connect(path).await?;

                Ok(with_socket.with_socket(stream).await)
            } else {
                crate::rt::missing_rt((path, with_socket))
            }
        }
    }

    #[cfg(not(unix))]
    {
        drop((path, with_socket));

        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Unix domain sockets are not supported on this platform",
        )
        .into())
    }
}
