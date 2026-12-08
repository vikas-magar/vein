/// Maps a join output column to its input side without copying its values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputColumn {
    /// A column from the probe input.
    Probe(usize),
    /// A column from the build input.
    Build(usize),
}
