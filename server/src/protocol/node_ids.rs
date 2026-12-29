//! What a `node_id` can name (Matter Core § 2.5.5, Table 4).

use super::error::ApiError;
use super::model::TEST_NODE_START;

/// Who a command goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// One node, which may be an imported test node.
    Node(u64),
    Group(u16),
}

impl Target {
    /// Refuses an id that names neither a node nor a group.
    pub fn of(node_id: u64) -> Result<Self, ApiError> {
        const LAST_OPERATIONAL: u64 = 0xFFFF_FFEF_FFFF_FFFF;
        const NULL_GROUP: u64 = 0xFFFF_FFFF_FFFF_0000;
        const FIRST_GROUP: u64 = NULL_GROUP + 1;
        let class = match node_id {
            0 => "the Unspecified Node ID",
            1..=LAST_OPERATIONAL => return Ok(Self::Node(node_id)),
            NULL_GROUP => "the Null Group ID",
            FIRST_GROUP.. => return Ok(Self::Group(node_id as u16)),
            _ => match node_id >> 32 {
                0xFFFF_FFFB => "a PAKE key identifier",
                0xFFFF_FFFD => "a CASE Authenticated Tag",
                high if high == TEST_NODE_START >> 32 => return Ok(Self::Node(node_id)),
                _ => "a reserved Node ID",
            },
        };
        Err(ApiError::invalid_args(format!(
            "node_id {node_id} is {class} and cannot name a node"
        )))
    }

    /// Refuses a group too, for a command that needs one node's answer.
    pub fn node(node_id: u64) -> Result<u64, ApiError> {
        match Self::of(node_id)? {
            Self::Node(node_id) => Ok(node_id),
            Self::Group(group) => Err(ApiError::invalid_args(format!(
                "node_id {node_id} is group {group}, and this command needs one node"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_names_a_node_a_group_or_nothing() {
        for node_id in [1, 0xFFFF_FFEF_FFFF_FFFF, TEST_NODE_START + 7] {
            assert_eq!(Target::of(node_id).unwrap(), Target::Node(node_id));
        }
        assert_eq!(
            Target::of(0xFFFF_FFFF_FFFF_0102).unwrap(),
            Target::Group(0x0102)
        );
        assert!(Target::node(0xFFFF_FFFF_FFFF_0102).is_err());
        for nothing in [
            0,
            0xFFFF_FFF0_0000_0000,
            0xFFFF_FFFB_0000_0001,
            0xFFFF_FFFD_0001_0001,
            0xFFFF_FFFF_FFFF_0000,
        ] {
            assert_eq!(Target::of(nothing).unwrap_err().code.as_i64(), 8);
        }
    }
}
