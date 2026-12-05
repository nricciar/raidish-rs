//! What a pool operation can fail with.

use super::*;

#[derive(Debug)]
pub enum FileSystemError {
    SerializationError(bincode::Error),
    DiskError(DiskError),
    RaidZError(RaidZError),
    /// Not enough free space (for what's said).
    NoSpace(String),
    NotFormatted,
    FileNotFound,
    ChecksumMismatch,
    InvalidMagic,
    DirectoryNotFound,
    NotADirectory,
    NotAFile,
    AlreadyExists,
    /// A directory (or the like) that still has entries.
    NotEmpty(String),
    InvalidArgument(String),
    /// Failed somewhere else (a remote committer) for an internal reason.
    Internal(String),
    /// The pool was formatted with a different layout than configured.
    TopologyMismatch(String),
    /// Refused because the target changed meanwhile, or is open for writing
    /// elsewhere (a compare-and-swap or object lease check failed).
    Conflict(String),
    /// Can't be done right now (no committer reachable); may be retried.
    Unavailable(String),
    /// A writer's blocks were stamped below the birth floor: rebuild them
    /// stamped with this TXG.
    Restamp(Txg),
}

impl fmt::Display for FileSystemError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileSystemError::SerializationError(err) => write!(f, "Serialization error: {}", err),
            FileSystemError::DiskError(err) => write!(f, "Disk error: {}", err),
            FileSystemError::RaidZError(err) => write!(f, "RaidZ error: {}", err),
            FileSystemError::TopologyMismatch(why) => write!(f, "topology mismatch: {}", why),
            FileSystemError::NoSpace(what) => write!(f, "No space left for {}", what),
            FileSystemError::NotEmpty(what) => write!(f, "{} isn't empty", what),
            FileSystemError::Internal(why) => write!(f, "Internal error: {}", why),
            FileSystemError::NotFormatted => write!(f, "Not formatted"),
            FileSystemError::FileNotFound => write!(f, "File not found"),
            FileSystemError::ChecksumMismatch => write!(f, "Checksum mismatch"),
            FileSystemError::InvalidMagic => write!(f, "Invalid magic"),
            FileSystemError::DirectoryNotFound => write!(f, "Directory not found"),
            FileSystemError::NotADirectory => write!(f, "Not a directory"),
            FileSystemError::NotAFile => write!(f, "Not a file"),
            FileSystemError::AlreadyExists => write!(f, "Already exists"),
            FileSystemError::InvalidArgument(msg) => write!(f, "Invalid argument: {}", msg),
            FileSystemError::Conflict(msg) => write!(f, "Conflict: {}", msg),
            FileSystemError::Unavailable(msg) => write!(f, "Unavailable: {}", msg),
            FileSystemError::Restamp(t) => {
                write!(f, "Stamped below the birth floor (now TXG {})", t)
            }
        }
    }
}

impl std::error::Error for FileSystemError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            FileSystemError::SerializationError(e) => Some(e),
            FileSystemError::DiskError(e) => Some(e),
            FileSystemError::RaidZError(e) => Some(e),
            _ => None,
        }
    }
}

impl FileSystemError {
    /// A fencing refusal (see `DiskError::is_fencing`): about who asked,
    /// not what's on disk.
    pub fn is_fencing(&self) -> bool {
        match self {
            FileSystemError::DiskError(e)
            | FileSystemError::RaidZError(RaidZError::DiskError(e)) => e.is_fencing(),
            _ => false,
        }
    }

    /// What sort of failure it is (see [`ErrorKind`]).
    pub fn kind(&self) -> ErrorKind {
        use FileSystemError as E;
        match self {
            E::FileNotFound | E::DirectoryNotFound => ErrorKind::NotFound,
            E::AlreadyExists => ErrorKind::Exists,
            E::NotEmpty(_) => ErrorKind::NotEmpty,
            E::NotADirectory => ErrorKind::NotDir,
            E::NotAFile => ErrorKind::NotFile,
            E::InvalidArgument(_) => ErrorKind::Invalid,
            E::Conflict(_) => ErrorKind::Conflict,
            E::Unavailable(_) | E::NotFormatted | E::Restamp(_) => ErrorKind::Unavailable,
            E::NoSpace(_) => ErrorKind::NoSpace,
            // Disks out of reach (or our epoch behind): try again later.
            E::DiskError(d) | E::RaidZError(crate::raidz::RaidZError::DiskError(d))
                if d.is_transient() =>
            {
                ErrorKind::Unavailable
            }
            E::RaidZError(crate::raidz::RaidZError::IncompleteStripe(_)) => ErrorKind::Unavailable,
            E::SerializationError(_)
            | E::DiskError(_)
            | E::RaidZError(_)
            | E::ChecksumMismatch
            | E::InvalidMagic
            | E::TopologyMismatch(_)
            | E::Internal(_) => ErrorKind::Internal,
        }
    }

    /// What it says, without its kind's prefix: what [`Self::from_kind`]
    /// takes back.
    pub fn message(&self) -> String {
        use FileSystemError as E;
        match self {
            E::NotEmpty(m)
            | E::InvalidArgument(m)
            | E::Conflict(m)
            | E::Unavailable(m)
            | E::NoSpace(m)
            | E::Internal(m)
            | E::TopologyMismatch(m) => m.clone(),
            e => e.to_string(),
        }
    }

    /// An error of `kind` saying `msg`, as reported from elsewhere: the
    /// variant `kind` names, so it matches as if it were local.
    pub fn from_kind(kind: ErrorKind, msg: String) -> Self {
        use FileSystemError as E;
        match kind {
            ErrorKind::NotFound => E::FileNotFound,
            ErrorKind::Exists => E::AlreadyExists,
            ErrorKind::NotEmpty => E::NotEmpty(msg),
            ErrorKind::NotDir => E::NotADirectory,
            ErrorKind::NotFile => E::NotAFile,
            ErrorKind::Invalid | ErrorKind::Forbidden => E::InvalidArgument(msg),
            ErrorKind::Conflict => E::Conflict(msg),
            ErrorKind::Unavailable => E::Unavailable(msg),
            ErrorKind::NoSpace => E::NoSpace(msg),
            ErrorKind::Internal => E::Internal(msg),
        }
    }
}

impl From<crate::types::NameError> for FileSystemError {
    fn from(e: crate::types::NameError) -> Self {
        FileSystemError::InvalidArgument(e.to_string())
    }
}

impl From<bincode::Error> for FileSystemError {
    fn from(error: bincode::Error) -> Self {
        FileSystemError::SerializationError(error)
    }
}

impl From<DiskError> for FileSystemError {
    fn from(error: DiskError) -> Self {
        FileSystemError::DiskError(error)
    }
}

impl From<RaidZError> for FileSystemError {
    fn from(error: RaidZError) -> Self {
        FileSystemError::RaidZError(error)
    }
}
