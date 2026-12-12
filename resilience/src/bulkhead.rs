//! A bounded FIFO shared by blocking and asynchronous acquisitions.

use std::{
    collections::VecDeque,
    error::Error,
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

use crate::{
    cancel::{Cancellation, WakerRegistration},
    sync_util::lock,
};

#[derive(Debug)]
struct Ticket {
    id: u64,
    granted: AtomicBool,
    retired: AtomicBool,
}

#[derive(Debug)]
struct Waiter {
    ticket: Arc<Ticket>,
    waker: Waker,
}

#[derive(Debug, Default)]
struct State {
    in_flight: usize,
    queued: usize,
    next_id: u64,
    waiters: VecDeque<Waiter>,
}

impl State {
    // Keep in_flight unchanged while transferring ownership of the reservation.
    fn release(&mut self) -> Option<Waker> {
        if let Some(waiter) = self.waiters.pop_front() {
            waiter.ticket.granted.store(true, Ordering::Release);
            Some(waiter.waker)
        } else {
            self.in_flight -= 1;
            None
        }
    }
}

/// Maximum in-flight calls with a bounded FIFO shared by sync and async waiters.
///
/// Released slots are reserved for queued tickets, so new callers cannot barge.
#[derive(Clone, Debug)]
pub struct Bulkhead {
    max_in_flight: usize,
    max_queue: usize,
    state: Arc<Mutex<State>>,
}

impl Bulkhead {
    /// Builds a limiter. With zero in-flight capacity queued calls can only
    /// complete by cancellation; use zero queue as well for immediate rejection.
    #[must_use]
    pub fn new(max_in_flight: usize, max_queue: usize) -> Self {
        Self {
            max_in_flight,
            max_queue,
            state: Arc::new(Mutex::new(State::default())),
        }
    }

    /// Takes a free slot without joining the queue.
    #[must_use]
    pub fn try_acquire(&self) -> Option<Permit> {
        let mut state = lock(&self.state);
        if state.in_flight >= self.max_in_flight || !state.waiters.is_empty() {
            return None;
        }
        state.in_flight += 1;
        Some(self.permit())
    }

    /// Blocks the OS thread while queued. An outer cooperative timeout cannot
    /// wake that thread: use `cancel`, or the async API instead.
    /// Returns `None` on cancellation or a full queue.
    #[must_use]
    pub fn acquire(&self, cancel: &Cancellation) -> Option<Permit> {
        self.acquire_optional(Some(cancel))
    }

    pub(crate) fn acquire_optional(&self, cancel: Option<&Cancellation>) -> Option<Permit> {
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));
        let mut cx = Context::from_waker(&waker);
        let mut future = self.future(cancel);
        loop {
            if let Poll::Ready(result) = Pin::new(&mut future).poll(&mut cx) {
                return result.ok();
            }
            let mut notified = lock(&signal.notified);
            while !*notified {
                notified = signal
                    .available
                    .wait(notified)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            *notified = false;
        }
    }

    /// Acquires a slot asynchronously, without a cancellation registration.
    /// FIFO order begins at first poll, not future construction. `Full` is
    /// returned immediately on polling a full queue. Dropping abandons the ticket.
    /// With zero slots and no cancellation, a queued acquisition waits indefinitely.
    pub fn acquire_async(&self) -> BulkheadAcquire<'static> {
        self.future(None)
    }

    /// Acquires a slot asynchronously, observing caller cancellation.
    /// FIFO begins at first poll; a full queue returns `Full` immediately.
    /// Dropping the future abandons its ticket and transfers any reserved slot.
    pub fn acquire_async_with<'a>(&self, cancel: &'a Cancellation) -> BulkheadAcquire<'a> {
        self.future(Some(cancel))
    }

    fn future<'a>(&self, cancel: Option<&'a Cancellation>) -> BulkheadAcquire<'a> {
        BulkheadAcquire {
            bulkhead: self.clone(),
            cancel,
            ticket: None,
            registration: WakerRegistration::default(),
            done: false,
        }
    }

    fn permit(&self) -> Permit {
        Permit {
            state: Arc::clone(&self.state),
        }
    }
}

#[derive(Default)]
struct Signal {
    notified: Mutex<bool>,
    available: Condvar,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        *lock(&self.notified) = true;
        self.available.notify_one();
    }
}

/// Acquisition failed before the caller owned a permit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub enum BulkheadAcquireError {
    /// No slot or queue space was available.
    Full,
    /// Caller cancellation was observed.
    Cancelled,
}

impl fmt::Display for BulkheadAcquireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full => "bulkhead queue is full",
            Self::Cancelled => "bulkhead acquisition cancelled",
        })
    }
}
impl Error for BulkheadAcquireError {}

/// An owned in-flight slot. Dropping it transfers the slot to the oldest waiter.
#[derive(Debug)]
#[must_use = "dropping the permit releases the slot"]
pub struct Permit {
    state: Arc<Mutex<State>>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let wake = lock(&self.state).release();
        if let Some(wake) = wake {
            wake.wake();
        }
    }
}

/// A `Send` FIFO acquisition future. Dropping it also releases any reservation.
#[must_use = "futures do nothing until polled"]
pub struct BulkheadAcquire<'a> {
    bulkhead: Bulkhead,
    cancel: Option<&'a Cancellation>,
    ticket: Option<Arc<Ticket>>,
    registration: WakerRegistration<'a>,
    done: bool,
}

impl fmt::Debug for BulkheadAcquire<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BulkheadAcquire")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl Future for BulkheadAcquire<'_> {
    type Output = Result<Permit, BulkheadAcquireError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        assert!(!this.done, "acquisition polled after completion");
        if this.cancel.is_some_and(Cancellation::is_cancelled) {
            this.leave_queue();
            this.done = true;
            this.registration = WakerRegistration::default();
            return Poll::Ready(Err(BulkheadAcquireError::Cancelled));
        }
        // RawWaker::clone is arbitrary caller code: never run it under the queue
        // lock or after increasing queued without installing its ticket.
        let waker = cx.waker().clone();
        let mut state = lock(&this.bulkhead.state);
        if let Some(ticket) = &this.ticket {
            if ticket.retired.load(Ordering::Acquire) {
                drop(state);
                this.ticket = None;
                this.done = true;
                this.registration = WakerRegistration::default();
                return Poll::Ready(Err(BulkheadAcquireError::Cancelled));
            }
            if ticket.granted.load(Ordering::Acquire) {
                state.queued -= 1;
                ticket.retired.store(true, Ordering::Release);
                this.ticket = None;
                drop(state);
                this.done = true;
                this.registration = WakerRegistration::default();
                return Poll::Ready(Ok(this.bulkhead.permit()));
            }
            let waiter = state
                .waiters
                .iter_mut()
                .find(|w| w.ticket.id == ticket.id)
                .expect("queued ticket exists");
            let replaced = if waiter.waker.will_wake(cx.waker()) {
                None
            } else {
                Some(std::mem::replace(&mut waiter.waker, waker))
            };
            drop(state);
            drop(replaced);
        } else if state.in_flight < this.bulkhead.max_in_flight && state.waiters.is_empty() {
            state.in_flight += 1;
            drop(state);
            this.done = true;
            return Poll::Ready(Ok(this.bulkhead.permit()));
        } else {
            if state.queued >= this.bulkhead.max_queue {
                drop(state);
                this.done = true;
                return Poll::Ready(Err(BulkheadAcquireError::Full));
            }
            let ticket = Arc::new(Ticket {
                id: state.next_id,
                granted: AtomicBool::new(false),
                retired: AtomicBool::new(false),
            });
            state.next_id = state.next_id.checked_add(1).expect("ticket IDs exhausted");
            state.queued += 1;
            state.waiters.push_back(Waiter {
                ticket: Arc::clone(&ticket),
                waker,
            });
            this.ticket = Some(ticket);
            drop(state);
        }
        if let Some(cancel) = this.cancel {
            let state = Arc::clone(&this.bulkhead.state);
            let ticket = Arc::clone(
                this.ticket
                    .as_ref()
                    .expect("pending acquisition has a ticket"),
            );
            this.registration
                .update_with(cancel, cx.waker(), move || retire_ticket(&state, &ticket));
            if cancel.is_cancelled() {
                this.leave_queue();
                this.done = true;
                this.registration = WakerRegistration::default();
                return Poll::Ready(Err(BulkheadAcquireError::Cancelled));
            }
        }
        Poll::Pending
    }
}

impl BulkheadAcquire<'_> {
    fn leave_queue(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        retire_ticket(&self.bulkhead.state, &ticket);
    }
}

fn retire_ticket(shared: &Mutex<State>, ticket: &Ticket) {
    let (removed, wake) = {
        let mut state = lock(shared);
        if ticket.retired.swap(true, Ordering::AcqRel) {
            return;
        }
        state.queued -= 1;
        if ticket.granted.load(Ordering::Acquire) {
            (None, state.release())
        } else {
            let index = state
                .waiters
                .iter()
                .position(|w| w.ticket.id == ticket.id)
                .expect("queued ticket exists");
            (state.waiters.remove(index), None)
        }
    };
    drop(removed);
    if let Some(wake) = wake {
        wake.wake();
    }
}
impl Drop for BulkheadAcquire<'_> {
    fn drop(&mut self) {
        self.leave_queue();
    }
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<BulkheadAcquire<'_>>();
    assert_send::<Permit>();
};

#[cfg(test)]
mod tests {
    // Synchronizing on private queued state avoids timing-dependent sleeps when
    // proving FIFO between a blocked OS thread and explicitly polled futures.
    use super::*;
    use std::sync::{Weak, mpsc};

    fn poll(future: &mut BulkheadAcquire<'_>) -> Poll<Result<Permit, BulkheadAcquireError>> {
        Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
    }
    fn queued(bulkhead: &Bulkhead, count: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while lock(&bulkhead.state).queued != count {
            assert!(
                std::time::Instant::now() < deadline,
                "queue rendezvous timed out"
            );
            std::thread::yield_now();
        }
    }
    #[test]
    fn mixed_sync_async_tickets_share_one_fifo_and_cannot_barge() {
        let bulkhead = Bulkhead::new(1, 3);
        let held = bulkhead.try_acquire().unwrap();
        let mut first = bulkhead.acquire_async();
        assert!(poll(&mut first).is_pending());
        let worker = bulkhead.clone();
        let (release, resume) = mpsc::sync_channel(1);
        let (send, recv) = mpsc::sync_channel(0);
        let (finished, complete) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            let permit = worker.acquire(&Cancellation::new()).unwrap();
            send.send(()).unwrap();
            resume
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            drop(permit);
            finished.send(()).unwrap();
        });
        queued(&bulkhead, 2);
        let mut third = bulkhead.acquire_async();
        assert!(poll(&mut third).is_pending());
        drop(held);
        assert!(bulkhead.try_acquire().is_none());
        assert!(poll(&mut third).is_pending());
        let Poll::Ready(Ok(first)) = poll(&mut first) else {
            panic!("FIFO front not granted");
        };
        drop(first);
        recv.recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        assert!(bulkhead.try_acquire().is_none());
        assert!(poll(&mut third).is_pending());
        release.send(()).unwrap();
        complete
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        thread.join().unwrap();
        let Poll::Ready(Ok(third)) = poll(&mut third) else {
            panic!("sync release stranded async ticket");
        };
        drop(third);
        assert_eq!(lock(&bulkhead.state).queued, 0);
        assert!(bulkhead.try_acquire().is_some());
    }

    #[test]
    fn sync_cancellation_wakes_blocked_thread_and_removes_ticket() {
        let bulkhead = Bulkhead::new(0, 1);
        let cancel = Arc::new(Cancellation::new());
        let worker = bulkhead.clone();
        let token = cancel.clone();
        let (finished, complete) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            assert!(worker.acquire(&token).is_none());
            finished.send(()).unwrap();
        });
        queued(&bulkhead, 1);
        cancel.cancel();
        complete
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        thread.join().unwrap();
        assert_eq!(lock(&bulkhead.state).queued, 0);
        let mut next = bulkhead.acquire_async();
        assert!(poll(&mut next).is_pending());
    }

    struct ReentrantWake(Weak<Mutex<State>>);
    impl Wake for ReentrantWake {
        fn wake(self: Arc<Self>) {
            assert!(self.0.upgrade().unwrap().try_lock().is_ok());
        }
    }
    impl Drop for ReentrantWake {
        fn drop(&mut self) {
            assert!(self.0.upgrade().unwrap().try_lock().is_ok());
        }
    }
    #[test]
    fn replaced_waker_drop_and_grant_wake_are_outside_state_lock() {
        let bulkhead = Bulkhead::new(1, 1);
        let held = bulkhead.try_acquire().unwrap();
        let mut future = bulkhead.acquire_async();
        let waker = Waker::from(Arc::new(ReentrantWake(Arc::downgrade(&bulkhead.state))));
        assert!(
            Pin::new(&mut future)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        assert!(poll(&mut future).is_pending()); // replaces and destroys old waker
        let waker = Waker::from(Arc::new(ReentrantWake(Arc::downgrade(&bulkhead.state))));
        assert!(
            Pin::new(&mut future)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        drop(held); // invokes and destroys the new waker outside lock
        assert!(poll(&mut future).is_ready());
    }
}
