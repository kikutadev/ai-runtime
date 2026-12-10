//! Common execution resource contract for direct and queued launches.
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Resource {
    Gpu,
    Cpu,
}
impl Resource {
    pub(crate) fn parse(value: Option<&std::ffi::OsStr>) -> std::io::Result<Self> {
        match value.and_then(std::ffi::OsStr::to_str) {
            Some("gpu") => Ok(Self::Gpu),
            Some("cpu") => Ok(Self::Cpu),
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "expected gpu or cpu",
            )),
        }
    }

    pub(crate) fn uses_gpu(self) -> bool {
        self != Self::Cpu
    }

    pub(crate) fn configure(self, command: &mut std::process::Command) {
        ai_runtime::configure_engine(command, self == Self::Gpu);
    }
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Gpu => "gpu",
            Self::Cpu => "cpu",
        }
    }
}
pub(crate) fn valid_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 96
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
