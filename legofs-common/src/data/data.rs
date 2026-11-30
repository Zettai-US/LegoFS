/// Single block of file data. Block contents now live in the server-side
/// [`crate::backend::BlockBackend`]; this module keeps the canonical
/// `BLOCK_SIZE` constant the client and server agree on.
pub const BLOCK_SIZE: usize = 1 * 1024 * 1024;
