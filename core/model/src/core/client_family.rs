//! The client library that a process or a database belongs to.

/// The client library that installed a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::CodeCatalog)]
#[code_catalog(module = "send_in", values = "equal_text")]
pub enum ClientFamily {
    /// The Python client.
    Python,
    /// The Rust client.
    Rust,
    /// The TypeScript client. The Python and the Rust clients never write
    /// it.
    #[code_catalog(name = "TYPESCRIPT")]
    TypeScript,
}

impl ClientFamily {
    /// The stored value: `PYTHON`, `RUST` or `TYPESCRIPT`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Python => "PYTHON",
            Self::Rust => "RUST",
            Self::TypeScript => "TYPESCRIPT",
        }
    }

    /// Parse a stored value. The CHECK `perennial_client_family_family_known`
    /// holds the column to these three values; `None` for any other text,
    /// with no case folding.
    pub fn parse(stored: &str) -> Option<Self> {
        match stored {
            "PYTHON" => Some(Self::Python),
            "RUST" => Some(Self::Rust),
            "TYPESCRIPT" => Some(Self::TypeScript),
            _ => None,
        }
    }
}
