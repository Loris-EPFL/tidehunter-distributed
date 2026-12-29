use super::*;

impl OwnerSender {
    pub fn observe_full_park(&self, entered: mpsc::SyncSender<()>) {
        *self.capacity.full_park.lock() = Some(entered);
    }
}

impl OwnerReceiver {
    pub fn recv(&self) -> Result<OrderedCommand, mpsc::RecvError> {
        let result = self.receiver.recv();
        if result.is_ok() {
            self.notify_capacity();
        }
        result
    }
}
