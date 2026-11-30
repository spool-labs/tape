use bytemuck::{Pod, Zeroable};
#[cfg(feature = "wincode")]
use wincode_derive::{SchemaRead, SchemaWrite};

use tape_crypto::address::Address;
use crate::bls::BlsPubkey;
use crate::types::network::NetworkAddress;
use crate::types::tls::NetworkTlsPubkey;

/// A group's entry for one spool: its holder, and the address and keys that
/// reach the holder.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Pod, Zeroable)]
#[cfg_attr(feature = "wincode", derive(SchemaRead, SchemaWrite))]
pub struct Spool {
    pub node: Address,
    pub bls_pubkey: BlsPubkey,
    pub network_address: NetworkAddress,
    pub network_tls: NetworkTlsPubkey,
}

impl Spool {
    pub fn new(
        node: Address,
        bls_pubkey: BlsPubkey,
        network_address: NetworkAddress,
        network_tls: NetworkTlsPubkey,
    ) -> Self {
        Spool { node, bls_pubkey, network_address, network_tls }
    }
}

#[cfg(test)]
mod tests {
    use core::mem::size_of;

    use super::*;

    const SPOOL_SIZE: usize = 256;

    // a spool entry is four byte arrays with no padding
    #[test]
    fn spool_size() {
        assert_eq!(size_of::<Spool>(), SPOOL_SIZE);
    }
}
