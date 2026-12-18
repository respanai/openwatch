use std::{collections::VecDeque, sync::Mutex};
use tokio::sync::Notify;

/// Bounded async queue that drops oldest non-critical items on overflow so terminal
/// errors and `state_ended` events are never silently lost.
pub(super) struct BoundedQueue<T> {
    inner: Mutex<QueueInner<T>>,
    notify: Notify,
}

struct QueueInner<T> {
    items: VecDeque<T>,
    capacity: usize,
    closed: bool,
}

impl<T> BoundedQueue<T> {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(QueueInner {
                items: VecDeque::with_capacity(capacity.min(64)),
                capacity: capacity.max(1),
                closed: false,
            }),
            notify: Notify::new(),
        }
    }

    pub(super) fn push_preserving<F>(&self, item: T, is_critical: F)
    where
        F: Fn(&T) -> bool,
    {
        let mut inner = self.inner.lock().unwrap();
        if inner.closed {
            return;
        }
        if inner.items.len() >= inner.capacity {
            if let Some(pos) = inner
                .items
                .iter()
                .position(|existing| !is_critical(existing))
            {
                inner.items.remove(pos);
            } else if is_critical(&item) {
                inner.items.pop_front();
            } else {
                return;
            }
        }
        inner.items.push_back(item);
        drop(inner);
        self.notify.notify_one();
    }

    pub(super) fn close(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.closed = true;
        drop(inner);
        self.notify.notify_waiters();
    }

    pub(super) async fn recv(&self) -> Option<T> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            {
                let mut inner = self.inner.lock().unwrap();
                if let Some(item) = inner.items.pop_front() {
                    return Some(item);
                }
                if inner.closed {
                    return None;
                }
                notified.as_mut().enable();
            }
            notified.await;
        }
    }
}

#[tokio::test]
async fn ordinary_items_cannot_evict_terminal_events() {
    let q = BoundedQueue::new(1);
    q.push_preserving("end", |x| *x == "end");
    q.push_preserving("start", |x| *x == "end");
    q.close();
    assert_eq!(q.recv().await, Some("end"));
    q.push_preserving("end", |x| *x == "end");
    assert_eq!(q.recv().await, None);
}
