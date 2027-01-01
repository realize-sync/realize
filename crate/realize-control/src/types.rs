use anyhow::Result;
use realize_types::{Arena, Path};

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(crate) struct ArenaPath {
    pub(crate) arena: Arena,
    pub(crate) path: Path,
}

impl ArenaPath {
    pub(crate) fn new(arena: Arena, path: Path) -> Self {
        Self { arena, path }
    }

    /// Parse a transfer job path in the format `"[{arena}]/{path}"`.
    pub(crate) fn parse(input: &str) -> Result<ArenaPath> {
        let Some(rest) = input.strip_prefix('[') else {
            anyhow::bail!("Invalid path '{input}': expected format '[arena]/path'");
        };
        let Some((arena, path)) = rest.split_once("]/") else {
            anyhow::bail!("Invalid path '{input}': expected format '[arena]/path'");
        };
        if arena.is_empty() || arena.contains(['[', ']', '/']) || path.is_empty() {
            anyhow::bail!("Invalid path '{input}': expected format '[arena]/path'");
        }
        let path = Path::parse(path).map_err(|e| anyhow::anyhow!("Invalid path '{input}': {e}"))?;

        Ok(ArenaPath::new(Arena::from(arena), path))
    }
}

impl std::fmt::Display for ArenaPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}]/{}", self.arena, self.path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_valid_arenapath() -> anyhow::Result<()> {
        assert_eq!(
            ArenaPath::parse("[myarena]/foo")?,
            ArenaPath::new(Arena::from("myarena"), Path::parse("foo")?)
        );
        assert_eq!(
            ArenaPath::parse("[myarena]/dir/sub/file.txt")?,
            ArenaPath::new(Arena::from("myarena"), Path::parse("dir/sub/file.txt")?)
        );
        assert_eq!(
            ArenaPath::parse("[my-arena_1]/dir [1]/file.bin")?,
            ArenaPath::new(Arena::from("my-arena_1"), Path::parse("dir [1]/file.bin")?)
        );

        Ok(())
    }

    #[test]
    fn parse_invalid_arenapat() -> anyhow::Result<()> {
        for invalid in [
            "",
            "myarena/foo",
            "[myarena]",
            "[myarena]foo",
            "[]/foo",
            "[myarena]/",
            "[[myarena]]/foo",
            "[my/arena]/foo",
            "[myarena]//foo",
            "[myarena]/foo/../bar",
            "[myarena]/foo/./bar",
            "[myarena]/foo/",
            "[myarena]/.",
        ] {
            assert!(
                ArenaPath::parse(invalid).is_err(),
                "expected '{invalid}' to be rejected"
            );
        }

        Ok(())
    }
}
