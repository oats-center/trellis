// Each action keeps its own public enum. The API declares the payload types
// and their exact wire discriminators once.
macro_rules! action_error {
    ($name:ident, $($variant:ident),+) => {
        #[derive(Clone, Debug, PartialEq)]
        pub enum $name {
            $($variant(super::errors::$variant)),+
        }

        impl $name {
            /// Decode a declared error, leaving unknown discriminators unclaimed.
            pub fn decode(value: serde_json::Value) -> Result<Option<Self>, serde_json::Error> {
                use trellis_rs::generated::TrellisError;
                match value.get("type").and_then(serde_json::Value::as_str) {
                    $(Some(super::errors::$variant::TYPE) => {
                        serde_json::from_value(value).map(Self::$variant).map(Some)
                    },)+
                    _ => Ok(None),
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self {
                    $(Self::$variant(error) => std::fmt::Display::fmt(error, formatter)),+
                }
            }
        }
    };
}
