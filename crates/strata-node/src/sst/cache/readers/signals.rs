//! Wake queued lookups only when a fill for their table changes.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use strata_substrate::ObjectPath;
use tokio::sync::watch;

use super::{Requests, locked};

type Active = Option<Arc<Requests>>;

#[derive(Default)]
pub(super) struct Signals(Mutex<BTreeMap<ObjectPath, watch::Sender<Active>>>);

pub(super) struct Subscription<'a> {
    signals: &'a Signals,
    path: &'a ObjectPath,
    receiver: Option<watch::Receiver<Active>>,
}

impl Signals {
    pub(super) fn subscribe<'a>(&'a self, path: &'a ObjectPath) -> Subscription<'a> {
        let receiver = locked(&self.0, |signals| {
            signals
                .entry(path.clone())
                .or_insert_with(|| watch::Sender::new(None))
                .subscribe()
        });
        Subscription {
            signals: self,
            path,
            receiver: Some(receiver),
        }
    }

    pub(super) fn start(&self, path: &ObjectPath, requests: &Arc<Requests>) {
        locked(&self.0, |signals| {
            signals
                .entry(path.clone())
                .or_insert_with(|| watch::Sender::new(None))
                .send_replace(Some(Arc::clone(requests)));
        });
    }

    pub(super) fn finish(&self, path: &ObjectPath) {
        locked(&self.0, |signals| {
            if let Some(signal) = signals.get(path) {
                signal.send_replace(None);
            }
            prune(signals, path);
        });
    }
}

impl Subscription<'_> {
    pub(super) fn current(&mut self) -> Active {
        self.receiver.as_mut()?.borrow_and_update().clone()
    }

    pub(super) async fn changed(&mut self) {
        if let Some(receiver) = &mut self.receiver {
            let _ = receiver.changed().await;
        }
    }
}

impl Drop for Subscription<'_> {
    fn drop(&mut self) {
        drop(self.receiver.take());
        locked(&self.signals.0, |signals| prune(signals, self.path));
    }
}

fn prune(signals: &mut BTreeMap<ObjectPath, watch::Sender<Active>>, path: &ObjectPath) {
    if signals
        .get(path)
        .is_some_and(|signal| signal.receiver_count() == 0 && signal.borrow().is_none())
    {
        signals.remove(path);
    }
}
