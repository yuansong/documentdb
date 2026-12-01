/*-------------------------------------------------------------------------
 * Copyright (c) Microsoft Corporation.  All rights reserved.
 *
 * documentdb_gateway_core/src/configuration/version.rs
 *
 *-------------------------------------------------------------------------
 */

use bson::RawArrayBuf;

#[derive(Debug)]
pub enum Version {
    FourTwo,
    Five,
    Six,
    Seven,
    Eight,
}

impl Version {
    #[must_use]
    pub fn parse(val: &str) -> Option<Self> {
        match val {
            "4.2" => Some(Self::FourTwo),
            "5.0" => Some(Self::Five),
            "6.0" => Some(Self::Six),
            "7.0" => Some(Self::Seven),
            "8.0" => Some(Self::Eight),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_str(&self) -> &str {
        match self {
            Self::FourTwo => "4.2.0",
            Self::Five => "5.0.0",
            Self::Six => "6.0.0",
            Self::Seven => "7.0.0",
            Self::Eight => "8.0.0",
        }
    }

    #[must_use]
    pub const fn as_array(&self) -> [i32; 4] {
        match self {
            Self::FourTwo => [4, 2, 0, 0],
            Self::Five => [5, 0, 0, 0],
            Self::Six => [6, 0, 0, 0],
            Self::Seven => [7, 0, 0, 0],
            Self::Eight => [8, 0, 0, 0],
        }
    }

    #[must_use]
    pub fn as_bson_array(&self) -> RawArrayBuf {
        let mut array = RawArrayBuf::new();
        let versions = self.as_array();
        for v in versions {
            array.push(v);
        }
        array
    }

    #[must_use]
    pub const fn max_wire_protocol(&self) -> i32 {
        match self {
            Self::FourTwo => 8,
            Self::Five => 13,
            Self::Six => 17,
            Self::Seven => 21,
            Self::Eight => 25,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supported_versions_have_consistent_representations() {
        let cases = [
            ("4.2", "4.2.0", [4, 2, 0, 0], 8),
            ("5.0", "5.0.0", [5, 0, 0, 0], 13),
            ("6.0", "6.0.0", [6, 0, 0, 0], 17),
            ("7.0", "7.0.0", [7, 0, 0, 0], 21),
            ("8.0", "8.0.0", [8, 0, 0, 0], 25),
        ];

        for (input, display, array, max_wire_protocol) in cases {
            let version = Version::parse(input).expect("supported version should parse");

            assert_eq!(version.as_str(), display);
            assert_eq!(version.as_array(), array);
            assert_eq!(version.max_wire_protocol(), max_wire_protocol);
            assert_eq!(
                version.as_bson_array().as_bytes(),
                RawArrayBuf::from_iter(array).as_bytes()
            );
        }
    }

    /// MongoDB drivers in `loadBalanced=true` mode require a server version of
    /// at least 5.0 (wire protocol 13). The gateway advertises
    /// `maxWireVersion` from this enum, so guard that versions at/above 5.0
    /// clear the threshold while 4.2 is correctly below it. This is the wire
    /// counterpart of the `serviceId` field added to the hello response.
    #[test]
    fn load_balanced_min_wire_version_threshold() {
        const LOAD_BALANCED_MIN_WIRE_VERSION: i32 = 13;

        let below = Version::parse("4.2").expect("4.2 should parse");
        assert!(
            below.max_wire_protocol() < LOAD_BALANCED_MIN_WIRE_VERSION,
            "4.2 (wire {}) must be below the loadBalanced minimum",
            below.max_wire_protocol()
        );

        for input in ["5.0", "6.0", "7.0", "8.0"] {
            let version = Version::parse(input).expect("supported version should parse");
            assert!(
                version.max_wire_protocol() >= LOAD_BALANCED_MIN_WIRE_VERSION,
                "{input} (wire {}) must meet the loadBalanced minimum",
                version.max_wire_protocol()
            );
        }
    }

    #[test]
    fn unsupported_versions_do_not_parse() {
        for version in ["", "4", "4.0", "4.2.0", "9.0"] {
            assert!(Version::parse(version).is_none());
        }
    }
}
