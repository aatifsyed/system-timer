//! Async timers built on [`SystemTime`].
//!
//! [`tokio::time::Sleep`] operates on [`Instant`](std::time::Instant)s,
//! which are inconvenient when one wants to schedule timers according to wall-clock time.
//!
//! Implemented using [`libc::timerfd_create`] et al.

use std::{
    ffi::c_void,
    fmt,
    future::poll_fn,
    io,
    mem::{self, MaybeUninit},
    num::TryFromIntError,
    ops::Neg,
    os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, IntoRawFd, OwnedFd, RawFd},
    pin::Pin,
    ptr,
    task::{Context, Poll, ready},
    time::{Duration, SystemTime},
};

use futures_core::Stream;
use pin_project_lite::pin_project;

pin_project! {
    #[derive(Debug)]
    /// Completes after a given [`SystemTime`].
    pub struct Deadline<T> {
        inner: T
    }
}

impl<T: ReactorFd> Deadline<T> {
    /// # Panics
    /// - If `at` is [`SystemTime::UNIX_EPOCH`].
    /// - If the OS returns an error,
    ///   i.e if there are too many open file descriptors.
    pub fn new(at: SystemTime) -> Self {
        Self::try_new(at).unwrap()
    }
    pub fn try_new(at: SystemTime) -> io::Result<Self> {
        let fd = TimerFd::try_new()?;
        fd.set_timing(TimerFdSpec {
            initial_expiration: Some(at),
            interval: None,
        })?;
        Ok(Deadline {
            inner: ReactorFd::register(fd)?,
        })
    }
    /// Change the deadline, reusing the underlying file descriptor.
    ///
    /// There is a race condition if this future is [`Pending`][Poll::Pending],
    /// in the application,
    /// but the OS is popping the timer.
    ///
    /// In that case, the future will complete with the previous deadline.
    ///
    /// There is no race if the future is [`Ready`][Poll::Ready].
    ///
    /// # Panics
    /// - If `to` is [`SystemTime::UNIX_EPOCH`].
    pub fn race_reset(&self, to: SystemTime) {
        self.inner.get_ref().set_timing(TimerFdSpec {
            initial_expiration: Some(to),
            interval: None,
        });
    }
}

impl<T: ReactorFd> Future for Deadline<T> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Self { ref inner } = *self;
        ready!(inner.poll_readable(cx)).unwrap();
        Poll::Ready(())
    }
}

impl<T: ReactorFd> Future for &Deadline<T> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = &self.inner;
        ready!(inner.poll_readable(cx)).unwrap();
        Poll::Ready(())
    }
}

pin_project! {
    /// Tick every [`Duration`] since creation.
    /// Bursts.
    #[derive(Debug)]
    pub struct Interval<T> {
        missed_ticks: u64,
        #[pin] inner: T,
    }
}

impl<T: ReactorFd> Interval<T> {
    /// # Panics
    /// - If `every` is [`Duration::ZERO`].
    /// - If the OS returns an error,
    ///   i.e if there are too many open file descriptors.
    pub fn new(every: Duration) -> Self {
        Self::try_new(every).unwrap()
    }
    /// # Panics
    /// - If `every` is [`SystemTime::Duration::ZERO`].
    pub fn try_new(every: Duration) -> io::Result<Self> {
        Ok(Self {
            missed_ticks: 0,
            inner: {
                let fd = TimerFd::try_new()?;
                fd.set_timing(TimerFdSpec {
                    initial_expiration: None,
                    interval: Some(every),
                });
                ReactorFd::register(fd)?
            },
        })
    }
    pub fn poll_tick(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        loop {
            if let Some(new) = this.missed_ticks.checked_sub(1) {
                *this.missed_ticks = new;
                return Poll::Ready(());
            }
            match ready!(this.inner.poll_read(cx)) {
                Ok(new) => *this.missed_ticks = new,
                Err(e) => panic!("io error on TimerFd: {e:?}"),
            }
        }
    }
    pub async fn tick(&mut self)
    where
        T: Unpin,
    {
        poll_fn(move |cx| Pin::new(&mut *self).poll_tick(cx)).await
    }
}

impl<T: ReactorFd> Stream for Interval<T> {
    type Item = ();
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_tick(cx).map(Some)
    }
}

pin_project! {
    /// Tick every [`Duration`] since creation.
    /// Bursts.
    #[derive(Debug)]
    pub struct IntervalAfter<T> {
        #[pin] wrapped: Interval<T>
    }
}

impl<T: ReactorFd> IntervalAfter<T> {
    pub fn new(after: SystemTime, every: Duration) -> Self {
        Self::try_new(after, every).unwrap()
    }
    pub fn try_new(after: SystemTime, every: Duration) -> io::Result<Self> {
        Ok(Self {
            wrapped: Interval {
                missed_ticks: 0,
                inner: {
                    let fd = TimerFd::try_new()?;
                    fd.set_timing(TimerFdSpec {
                        initial_expiration: Some(after),
                        interval: Some(every),
                    });
                    ReactorFd::register(fd)?
                },
            },
        })
    }
    pub fn poll_tick(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.project().wrapped.poll_tick(cx)
    }
    pub async fn tick(&mut self)
    where
        T: Unpin,
    {
        poll_fn(move |cx| Pin::new(&mut *self).poll_tick(cx)).await
    }
}

impl<T: ReactorFd> Stream for IntervalAfter<T> {
    type Item = ();
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_tick(cx).map(Some)
    }
}

/// Async-runtime managed file descriptors.
///
/// You shouldn't implement this yourself unless integrating with a custom runtime.
pub trait ReactorFd {
    fn register(fd: TimerFd) -> io::Result<Self>
    where
        Self: Sized;
    fn get_ref(&self) -> &TimerFd;
    fn poll_readable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
    fn poll_read(&self, cx: &mut Context<'_>) -> Poll<io::Result<u64>>;
}

#[cfg(feature = "tokio")]
impl ReactorFd for tokio::io::unix::AsyncFd<TimerFd> {
    fn register(fd: TimerFd) -> io::Result<Self> {
        tokio::io::unix::AsyncFd::new(fd)
    }
    fn get_ref(&self) -> &TimerFd {
        self.get_ref()
    }
    fn poll_readable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut guard = ready!(self.poll_read_ready(cx)?);
        guard.retain_ready();
        Poll::Ready(Ok(()))
    }
    fn poll_read(&self, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        ready!(self.poll_readable(cx)?);
        Poll::Ready(Ok(read_missed(self.as_raw_fd())))
    }
}

#[cfg(feature = "async-io")]
impl ReactorFd for async_io::Async<TimerFd> {
    fn register(fd: TimerFd) -> io::Result<Self> {
        async_io::Async::new_nonblocking(fd)
    }
    fn get_ref(&self) -> &TimerFd {
        self.get_ref()
    }
    fn poll_readable(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_readable(cx)
    }
    fn poll_read(&self, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        ready!(self.poll_readable(cx)?);
        Poll::Ready(Ok(read_missed(self.as_raw_fd())))
    }
}

fn read_missed(fd: impl AsRawFd) -> u64 {
    let mut missed = MaybeUninit::<u64>::uninit();
    let count = mem::size_of_val(&missed);
    let n = unsafe { libc::read(fd.as_raw_fd(), missed.as_mut_ptr().cast::<c_void>(), count) };
    assert_eq!(n, count as isize, "{}", io::Error::last_os_error());
    unsafe { missed.assume_init() }
}

/// Low-level wrapper for a timer registered with the OS.
#[derive(Debug)]
pub struct TimerFd {
    fd: OwnedFd,
}

/// Specification for how a [`TimerFd`] should fire.
///
/// Fallible calls will return [`io::ErrorKind::InvalidInput`]
/// if these fields do not meet the documented requirements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Hash)]
pub struct TimerFdSpec {
    /// SHOULD NOT be <code>[Some]\([SystemTime::UNIX_EPOCH]\)</code>.
    pub initial_expiration: Option<SystemTime>,
    /// SHOULD NOT be <code>[Some]\([Duration::ZERO]\)</code>.
    /// [`Duration::as_secs`] SHOULD fit in an i64.
    pub interval: Option<Duration>,
}

impl TimerFdSpec {
    pub const DISABLED: Self = Self {
        initial_expiration: None,
        interval: None,
    };
    pub const fn is_disabled(&self) -> bool {
        matches!(*self, Self::DISABLED)
    }
    pub const fn is_enabled(&self) -> bool {
        !self.is_disabled()
    }
}

const TIMESPEC_ZERO: libc::timespec = libc::timespec {
    tv_sec: 0,
    tv_nsec: 0,
};

macro_rules! adhoc {
    ($expr:expr) => {{
        struct Adhoc;
        impl fmt::Debug for Adhoc {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(self, f)
            }
        }
        impl fmt::Display for Adhoc {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&$expr, f)
            }
        }
        impl std::error::Error for Adhoc {}
        Adhoc
    }};
}

impl TimerFd {
    /// Register a new [`TimerFd`] with the OS.
    ///
    /// Calls [`libc::timerfd_create`], with [`libc::TFD_NONBLOCK`].
    pub fn try_new() -> io::Result<Self> {
        let res = unsafe { libc::timerfd_create(libc::CLOCK_REALTIME, libc::TFD_NONBLOCK) };
        match res == -1 {
            false => Ok(Self {
                fd: unsafe { OwnedFd::from_raw_fd(res) },
            }),
            true => Err(io::Error::last_os_error()),
        }
    }
    /// Ask the OS what the current timer configuration is.
    ///
    /// Note that this MAY differ from the call to [`TimerFd::set_timing`]
    /// due to e.g rounding performed by the OS.
    ///
    /// # Panics
    /// - If [`libc::timerfd_gettime`] returns an error
    ///   (e.g you created a [`TimerFd`] [`FromRawFd`] with a bad file descriptor).
    pub fn timing(&self) -> TimerFdSpec {
        let Self { fd } = self;
        let mut out = MaybeUninit::uninit();
        let rc = unsafe { libc::timerfd_gettime(fd.as_raw_fd(), out.as_mut_ptr()) };
        assert_eq!(
            rc,
            0,
            "timerfd_gettime({fd:?}) threw {}",
            io::Error::last_os_error()
        );
        let libc::itimerspec {
            it_value,
            it_interval,
        } = unsafe { out.assume_init() };

        let initial_expiration = match it_value {
            libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            } => None,
            libc::timespec { tv_sec, tv_nsec } => {
                let mut instant = SystemTime::UNIX_EPOCH;
                match tv_sec.is_positive() {
                    true => instant += Duration::from_secs(tv_sec as u64),
                    false => instant -= Duration::from_secs(tv_sec.unsigned_abs()),
                }
                match tv_nsec.is_positive() {
                    true => instant += Duration::from_nanos(tv_sec as u64),
                    false => instant -= Duration::from_nanos(tv_sec.unsigned_abs()),
                }
                Some(instant)
            }
        };

        let interval = match it_interval {
            libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            } => None,
            libc::timespec { tv_sec, tv_nsec } => {
                let mut duration = Duration::ZERO;
                match tv_sec.is_positive() {
                    true => duration += Duration::from_secs(tv_sec as u64),
                    false => duration -= Duration::from_secs(tv_sec.unsigned_abs()),
                }
                match tv_nsec.is_positive() {
                    true => duration += Duration::from_nanos(tv_sec as u64),
                    false => duration -= Duration::from_nanos(tv_sec.unsigned_abs()),
                }
                Some(duration)
            }
        };

        TimerFdSpec {
            initial_expiration,
            interval,
        }
    }
    /// Reconfigure the timer with the OS.
    ///
    /// Returns an error if:
    /// - If <code>[TimerFdSpec::initial_expiration] == [Some]\([SystemTime::UNIX_EPOCH]\)</code>
    ///   (this is indistinguishable from [`None`] for the OS).
    /// - If [`TimerFdSpec::interval`]'s [`Duration::as_secs`] overflows an [`i64`].
    /// - If [`libc::timerfd_settime`] returns an error
    ///   (e.g you created a [`TimerFd`] [`FromRawFd`] with a bad file descriptor).
    pub fn set_timing(&self, to: TimerFdSpec) -> io::Result<()> {
        let Self { fd } = self;
        let TimerFdSpec {
            initial_expiration,
            interval,
        } = to;
        let it_value = match initial_expiration {
            Some(SystemTime::UNIX_EPOCH) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    adhoc!(
                        "due to platform limitations, `SystemTimer::UNIX_EPOCH` is not supported as a deadline"
                    ),
                ));
            }
            Some(time) => {
                let (neg, dur) = match time.duration_since(SystemTime::UNIX_EPOCH) {
                    Ok(pos) => (false, pos),
                    Err(e) => (true, e.duration()),
                };
                libc::timespec {
                    tv_sec: neg_if(
                        i64::try_from(dur.as_secs()).map_err(|e| {
                            io::Error::new(io::ErrorKind::InvalidInput, DurationOverflow(dur, e))
                        })?,
                        neg,
                    ),
                    tv_nsec: neg_if(i64::from(dur.subsec_nanos()), neg),
                }
            }
            None => TIMESPEC_ZERO,
        };
        let it_interval = match interval {
            Some(Duration::ZERO) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    adhoc!("`Duration::ZERO` is not supported as an interval"),
                ));
            }
            Some(dur) => libc::timespec {
                tv_sec: dur.as_secs().try_into().map_err(|e| {
                    io::Error::new(io::ErrorKind::InvalidInput, DurationOverflow(dur, e))
                })?,
                tv_nsec: i64::from(dur.subsec_nanos()),
            },
            None => TIMESPEC_ZERO,
        };
        let rc = unsafe {
            libc::timerfd_settime(
                fd.as_raw_fd(),
                libc::TFD_TIMER_ABSTIME,
                &libc::itimerspec {
                    it_interval,
                    it_value,
                },
                ptr::null_mut(),
            )
        };
        match rc {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

#[derive(Debug)]
struct DurationOverflow(Duration, TryFromIntError);

impl fmt::Display for DurationOverflow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_fmt(format_args!(
            "couldn't fit duration {:?} in a timespec",
            self.0
        ))
    }
}

impl std::error::Error for DurationOverflow {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.1)
    }
}

impl FromRawFd for TimerFd {
    unsafe fn from_raw_fd(fd: RawFd) -> Self {
        Self {
            fd: unsafe { OwnedFd::from_raw_fd(fd) },
        }
    }
}

impl IntoRawFd for TimerFd {
    fn into_raw_fd(self) -> RawFd {
        self.fd.into_raw_fd()
    }
}

impl AsRawFd for TimerFd {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

impl AsFd for TimerFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl From<TimerFd> for OwnedFd {
    fn from(value: TimerFd) -> Self {
        value.fd
    }
}

fn neg_if<T: Neg<Output = T>>(t: T, neg: bool) -> T {
    match neg {
        true => -t,
        false => t,
    }
}

#[cfg(test)]
mod tests {
    use assert_matches::assert_matches;

    use super::*;

    #[test]
    fn raw() {
        let mut timer = TimerFd::try_new().unwrap();
        let timing = timer.timing();
        assert_eq!(timing, TimerFdSpec::DISABLED);
        timer.set_timing(TimerFdSpec {
            initial_expiration: Some(SystemTime::now()),
            interval: Some(Duration::from_mins(60)),
        });
        assert_matches!(
            timer.timing(),
            TimerFdSpec {
                initial_expiration: Some(_),
                interval: Some(_)
            }
        );
    }

    #[tokio::test]
    async fn deadline() {
        let t0 = SystemTime::now();
        let duration = Duration::from_secs(5);
        Deadline::new(t0 + duration).await;
        assert!(t0.elapsed().unwrap() >= duration);
    }

    #[tokio::test]
    async fn interval_since() {
        let mut interval = IntervalAfter::new(
            SystemTime::UNIX_EPOCH + Duration::from_nanos(1),
            Duration::from_hours(1),
        );
        interval.tick().await;
        assert!(interval.wrapped.missed_ticks > 100);
    }
}
