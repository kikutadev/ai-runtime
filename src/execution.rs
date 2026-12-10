//! Common execution resource contract for direct and queued launches.
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Resource {
    Gpu,
    Cpu,
    Cooperative,
}
impl Resource {
    pub(crate) fn parse(value: Option<&std::ffi::OsStr>) -> std::io::Result<Self> {
        match value.and_then(std::ffi::OsStr::to_str) {
            Some("gpu") => Ok(Self::Gpu),
            Some("cpu") => Ok(Self::Cpu),
            Some("cooperative") => Ok(Self::Cooperative),
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "expected gpu, cpu or cooperative",
            )),
        }
    }

    /// Both ordinary and cooperative GPU jobs consume a full-lifetime
    /// reservation under the broker. Direct cooperative mode is separate.
    pub(crate) fn uses_gpu(self) -> bool {
        self != Self::Cpu
    }

    pub(crate) fn configure(self, command: &mut std::process::Command) {
        ai_runtime::configure_engine(command, self == Self::Gpu, self == Self::Cooperative);
    }
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Gpu => "gpu",
            Self::Cpu => "cpu",
            Self::Cooperative => "cooperative",
        }
    }
}
pub(crate) fn valid_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 96
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
