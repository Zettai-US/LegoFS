//! Indexed name/inode ownership shared by typed namespace transactions.
use super::*;
pub(super) struct ReservationKeys {
    pub(super) names: Vec<(FileId, Vec<u8>)>,
    pub(super) inodes: Vec<FileId>,
}
impl ReservationKeys {
    pub(super) fn check(&self, state: &State, tx: TxId, owned: bool) -> Result<()> {
        for holder in self
            .names
            .iter()
            .map(|(parent, name)| {
                state
                    .name_reservations
                    .get(parent)
                    .and_then(|names| names.get(name))
            })
            .chain(
                self.inodes
                    .iter()
                    .map(|file| state.inode_reservations.get(file)),
            )
        {
            if holder.is_some_and(|owner| *owner != tx) || (owned && holder != Some(&tx)) {
                return Err(Error::Errno(libc::EBUSY));
            }
        }
        Ok(())
    }
    pub(super) fn reserve(&self, state: &mut State, tx: TxId) {
        for (parent, name) in &self.names {
            state
                .name_reservations
                .entry(*parent)
                .or_default()
                .insert(name.clone(), tx);
        }
        for file in &self.inodes {
            state.inode_reservations.insert(*file, tx);
        }
    }
    pub(super) fn release(&self, state: &mut State, tx: TxId) {
        for (parent, name) in &self.names {
            if let Some(names) = state.name_reservations.get_mut(parent) {
                if names.get(name) == Some(&tx) {
                    names.remove(name);
                }
                if names.is_empty() {
                    state.name_reservations.remove(parent);
                }
            }
        }
        for file in &self.inodes {
            if state.inode_reservations.get(file) == Some(&tx) {
                state.inode_reservations.remove(file);
            }
        }
    }
}
