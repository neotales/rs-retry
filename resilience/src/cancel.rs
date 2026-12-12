//! Caller cancellation and the flag a synchronous timeout hands to an operation.

use std::{
    cell::Cell,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Waker,
    time::Instant,
};

use crate::clock::Clock;

/// A flag the caller sets to cancel an execution.
///
/// Cancellation is not a handled failure. Policies do not retry it, and a
/// breaker does not count it.
#[derive(Default)]
pub struct Cancellation {
    flag: AtomicBool,
    listeners: Mutex<Listeners>,
}

enum Listener {
    Callback(Arc<dyn Fn() + Send + Sync>),
    Waker(Waker),
}

#[derive(Default)]
struct Listeners {
    slots: Vec<Option<(u64, Listener)>>,
    free: Vec<usize>,
    generation: u64,
}

impl Cancellation {
    /// Creates a flag that is not cancelled.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            flag: AtomicBool::new(false),
            listeners: Mutex::new(Listeners {
                slots: Vec::new(),
                free: Vec::new(),
                generation: 0,
            }),
        }
    }

    /// Requests cancellation. In-flight work observes this on its next check.
    /// Listeners run outside the registry lock; an unwinding listener panic is
    /// contained so remaining listeners are still notified.
    pub fn cancel(&self) {
        let listeners = {
            let mut listeners = crate::sync_util::lock(&self.listeners);
            self.flag.store(true, Ordering::Release);
            std::mem::take(&mut *listeners).slots
        };
        for (_, listener) in listeners.into_iter().flatten() {
            let _ = catch_unwind(AssertUnwindSafe(move || match listener {
                Listener::Callback(callback) => callback(),
                Listener::Waker(waker) => waker.wake(),
            }));
        }
    }

    /// Reports whether [`Cancellation::cancel`] has been called.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    // Private listener/slab lifecycle is not reachable through public APIs.
    use super::*;
    use std::future::Future;
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;

    struct ReenterOnDrop {
        cancel: Arc<Cancellation>,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for ReenterOnDrop {
        fn drop(&mut self) {
            assert!(self.cancel.is_cancelled());
            // try_lock gives a deterministic failure instead of hanging if Drop
            // ever runs under the registry mutex again.
            assert!(self.cancel.listeners.try_lock().is_ok());
            assert!(self.cancel.listen(Arc::new(|| {})).is_none());
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn already_cancelled_listener_is_destroyed_outside_registry_lock() {
        let cancel = Arc::new(Cancellation::new());
        cancel.cancel();
        let dropped = Arc::new(AtomicUsize::new(0));
        let object = ReenterOnDrop {
            cancel: cancel.clone(),
            dropped: dropped.clone(),
        };
        assert!(
            cancel
                .listen(Arc::new(move || {
                    let _ = &object;
                }))
                .is_none()
        );
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn panicking_listener_does_not_skip_others_and_cancel_releases_all_capacity() {
        let cancel = Cancellation::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let panic = cancel
            .listen(Arc::new(|| panic!("injected listener panic")))
            .unwrap();
        let counter = calls.clone();
        let listener: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
        let weak = Arc::downgrade(&listener);
        let next = cancel.listen(listener).unwrap();
        cancel.cancel();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(weak.upgrade().is_none());
        let listeners = crate::sync_util::lock(&cancel.listeners);
        assert_eq!(listeners.slots.capacity(), 0);
        assert_eq!(listeners.free.capacity(), 0);
        drop(listeners);
        drop((panic, next)); // stale registrations after draining are harmless.
        cancel.cancel();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    struct ReentrantWake(Arc<Cancellation>);
    impl Wake for ReentrantWake {
        fn wake(self: Arc<Self>) {
            assert!(self.0.listeners.try_lock().is_ok());
        }
    }
    impl Drop for ReentrantWake {
        fn drop(&mut self) {
            assert!(self.0.listeners.try_lock().is_ok());
        }
    }
    #[test]
    fn stable_waker_reuses_registration_replacement_and_drop_release_weak_refs() {
        let cancel = Arc::new(Cancellation::new());
        let first = Arc::new(ReentrantWake(cancel.clone()));
        let weak = Arc::downgrade(&first);
        let waker = Waker::from(first);
        let mut registration = WakerRegistration::default();
        registration.update(&cancel, &waker);
        let generation = crate::sync_util::lock(&cancel.listeners).generation;
        for _ in 0..10_000 {
            registration.update(&cancel, &waker);
        }
        assert_eq!(
            crate::sync_util::lock(&cancel.listeners).generation,
            generation
        );
        drop(waker);
        registration.update(&cancel, Waker::noop());
        assert!(weak.upgrade().is_none()); // last Waker Drop reentered successfully.
        drop(registration);
        assert!(
            crate::sync_util::lock(&cancel.listeners)
                .slots
                .iter()
                .all(Option::is_none)
        );
    }

    #[test]
    fn direct_wakers_wake_outside_lock_and_panics_do_not_skip_callbacks() {
        struct Panics;
        impl Wake for Panics {
            fn wake(self: Arc<Self>) {
                panic!("injected waker panic");
            }
        }
        let cancel = Arc::new(Cancellation::new());
        let mut first = WakerRegistration::default();
        first.update_waker(&cancel, &Waker::from(Arc::new(Panics)));
        let mut second = WakerRegistration::default();
        second.update_waker(
            &cancel,
            &Waker::from(Arc::new(ReentrantWake(cancel.clone()))),
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let _callback = cancel.listen(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        cancel.cancel();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let generation = crate::sync_util::lock(&cancel.listeners).generation;
        second.update_waker(&cancel, Waker::noop());
        assert_eq!(
            crate::sync_util::lock(&cancel.listeners).generation,
            generation
        );
    }

    #[test]
    fn churn_reuses_one_slot_instead_of_growing_or_scanning_history() {
        let cancel = Cancellation::new();
        for _ in 0..10_000 {
            let registration = cancel.listen(Arc::new(|| {})).unwrap();
            assert_eq!(registration.index, 0);
            drop(registration);
        }
        let listeners = crate::sync_util::lock(&cancel.listeners);
        assert_eq!(listeners.slots.len(), 1);
        assert_eq!(listeners.free, [0]);
    }

    #[test]
    fn bulkhead_uncontended_fast_path_and_no_cancel_skip_registration() {
        let cancel = Cancellation::new();
        let bulkhead = crate::Bulkhead::new(1, 2);
        let mut cx = std::task::Context::from_waker(Waker::noop());
        let mut fast = bulkhead.acquire_async_with(&cancel);
        assert!(std::pin::Pin::new(&mut fast).poll(&mut cx).is_ready());
        assert_eq!(crate::sync_util::lock(&cancel.listeners).generation, 0);
        // No shared NEVER token exists; unrelated cancelless queues own only tickets.
        let held = bulkhead.try_acquire().unwrap();
        let mut queued = bulkhead.acquire_async();
        assert!(std::pin::Pin::new(&mut queued).poll(&mut cx).is_pending());
        assert_eq!(crate::sync_util::lock(&cancel.listeners).generation, 0);
        drop((queued, held));
    }

    #[test]
    fn default_pipeline_queued_bulkheads_never_register_on_shared_never_token() {
        let exec = crate::Exec::new();
        let baseline = crate::sync_util::lock(&exec.cancellation_flag().listeners).generation;
        let bulkhead = crate::Bulkhead::new(1, 1);
        let held = bulkhead.try_acquire().unwrap();
        let pipeline = crate::Pipeline::<(), ()>::new([crate::Policy::bulkhead(bulkhead)]);
        let mut future = Box::pin(pipeline.execute_async(
            |_| std::future::ready(Ok(())),
            &exec,
            |_| crate::Class::Handled,
            |_| {},
            || 0,
            |_| std::future::ready(()),
        ));
        assert!(
            future
                .as_mut()
                .poll(&mut std::task::Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(
            crate::sync_util::lock(&exec.cancellation_flag().listeners).generation,
            baseline
        );
        drop(future);
        drop(held);
    }
}

impl fmt::Debug for Cancellation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cancellation")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl Cancellation {
    pub(crate) fn listen(&self, listener: Arc<dyn Fn() + Send + Sync>) -> Option<Registration<'_>> {
        self.register(Listener::Callback(listener))
    }

    fn register(&self, listener: Listener) -> Option<Registration<'_>> {
        if self.is_cancelled() {
            return None;
        }
        let mut listeners = crate::sync_util::lock(&self.listeners);
        if self.is_cancelled() {
            drop(listeners);
            return None;
        }
        listeners.generation = listeners
            .generation
            .checked_add(1)
            .expect("listener generation exhausted");
        let generation = listeners.generation;
        let index = if let Some(index) = listeners.free.pop() {
            listeners.slots[index] = Some((generation, listener));
            index
        } else {
            let index = listeners.slots.len();
            listeners.slots.push(Some((generation, listener)));
            index
        };
        Some(Registration {
            cancellation: self,
            index,
            generation,
        })
    }
}

pub(crate) struct Registration<'a> {
    cancellation: &'a Cancellation,
    index: usize,
    generation: u64,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let removed = {
            let mut listeners = crate::sync_util::lock(&self.cancellation.listeners);
            if listeners
                .slots
                .get(self.index)
                .and_then(Option::as_ref)
                .is_some_and(|(generation, _)| *generation == self.generation)
            {
                let removed = listeners.slots[self.index].take();
                listeners.free.push(self.index);
                removed
            } else {
                None
            }
        };
        drop(removed);
    }
}

#[derive(Default)]
pub(crate) struct WakerRegistration<'a> {
    registration: Option<Registration<'a>>,
    waker: Option<Waker>,
}

impl<'a> WakerRegistration<'a> {
    pub(crate) fn update(&mut self, cancel: &'a Cancellation, waker: &Waker) {
        self.update_waker(cancel, waker);
    }

    pub(crate) fn update_waker(&mut self, cancel: &'a Cancellation, waker: &Waker) {
        if cancel.is_cancelled() {
            return;
        }
        if let Some(registration) = &self.registration {
            let mut listeners = crate::sync_util::lock(&cancel.listeners);
            if std::ptr::eq(registration.cancellation, cancel)
                && let Some(Some((generation, Listener::Waker(old)))) =
                    listeners.slots.get_mut(registration.index)
                && *generation == registration.generation
            {
                if old.will_wake(waker) {
                    return;
                }
                let old = std::mem::replace(old, waker.clone());
                drop(listeners);
                drop(old);
                return;
            }
        }
        self.registration = cancel.register(Listener::Waker(waker.clone()));
        self.waker = None;
    }

    pub(crate) fn update_with(
        &mut self,
        cancel: &'a Cancellation,
        waker: &Waker,
        before_wake: impl Fn() + Send + Sync + 'static,
    ) {
        if self.waker.as_ref().is_some_and(|old| old.will_wake(waker)) {
            return;
        }
        let wake = waker.clone();
        let registration = cancel.listen(Arc::new(move || {
            before_wake();
            wake.wake_by_ref();
        }));
        self.registration = registration;
        self.waker = Some(waker.clone());
    }
}

/// The flag a synchronous operation can inspect.
///
/// Sync timeout does not kill a thread. It passes this flag. A blocking closure
/// that never calls [`CancelFlag::is_cancelled`] or [`CancelFlag::is_timed_out`]
/// runs to completion, and the policy does not replace the result that closure
/// returned.
///
/// Async timeout is different: the policy drops the operation future when the
/// caller-supplied sleeper finishes. That drop is the cancel.
pub struct CancelFlag<'a> {
    deadline: Option<Instant>,
    clock: &'a dyn Clock,
    caller: &'a Cancellation,
    observed: &'a Cell<Option<u64>>,
    owner_id: u64,
}

impl fmt::Debug for CancelFlag<'_> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output
            .debug_struct("CancelFlag")
            .field("deadline", &self.deadline)
            .field("caller_cancelled", &self.caller.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl<'a> CancelFlag<'a> {
    pub(crate) fn new(
        deadline: Option<Instant>,
        clock: &'a dyn Clock,
        caller: &'a Cancellation,
        observed: &'a Cell<Option<u64>>,
        owner_id: u64,
    ) -> Self {
        Self {
            deadline,
            clock,
            caller,
            observed,
            owner_id,
        }
    }

    /// Reports whether the caller cancelled or a sync timeout deadline has passed.
    ///
    /// Seeing a passed deadline records that the operation noticed it. The sync
    /// timeout turns a non-success result into [`crate::Outcome::TimedOut`] only
    /// when this, or [`CancelFlag::is_timed_out`], was called after the deadline.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.caller.is_cancelled() || self.observe_deadline()
    }

    /// Reports whether the caller cancelled, ignoring any timeout deadline.
    #[must_use]
    pub fn is_caller_cancelled(&self) -> bool {
        self.caller.is_cancelled()
    }

    /// Reports whether a sync timeout deadline has passed, and records the look.
    #[must_use]
    pub fn is_timed_out(&self) -> bool {
        self.observe_deadline()
    }

    fn observe_deadline(&self) -> bool {
        let expired = self
            .deadline
            .is_some_and(|deadline| self.clock.now() >= deadline);
        if expired {
            self.observed.set(Some(self.owner_id));
        }
        expired
    }
}
