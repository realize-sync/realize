use anyhow::Result;
use realize_types::{Arena, Path};

/// Parse a transfer job path in the format `"[{arena}]/{path}"`.
pub(crate) fn parse_arena_path(input: &str) -> Result<(Arena, Path)> {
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

    Ok((Arena::from(arena), path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_arena_path_valid() -> anyhow::Result<()> {
        assert_eq!(
            parse_arena_path("[myarena]/foo")?,
            (Arena::from("myarena"), Path::parse("foo")?)
        );
        assert_eq!(
            parse_arena_path("[myarena]/dir/sub/file.txt")?,
            (Arena::from("myarena"), Path::parse("dir/sub/file.txt")?)
        );
        assert_eq!(
            parse_arena_path("[my-arena_1]/dir [1]/file.bin")?,
            (Arena::from("my-arena_1"), Path::parse("dir [1]/file.bin")?)
        );

        Ok(())
    }

    #[test]
    fn parse_arena_path_invalid() -> anyhow::Result<()> {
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
                parse_arena_path(invalid).is_err(),
                "expected '{invalid}' to be rejected"
            );
        }

        Ok(())
    }
}
