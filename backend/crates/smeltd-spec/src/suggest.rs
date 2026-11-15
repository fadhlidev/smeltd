//! "Did you mean ...?" hints for typos in keys, kinds, ids and step types.
//!
//! Follows clap's approach: score every candidate with Jaro similarity from
//! `strsim` and keep the best one above 0.7. (Jaro, not Jaro-Winkler, because
//! the latter over-rewards long shared prefixes.)

/// Minimum Jaro similarity for a candidate to count as a likely typo.
const THRESHOLD: f64 = 0.7;

/// The candidate most similar to `input`, if any is close enough.
pub fn did_you_mean<'a, I>(input: &str, candidates: I) -> Option<&'a str>
where
    I: IntoIterator<Item = &'a str>,
{
    candidates
        .into_iter()
        .filter(|c| *c != input)
        .map(|c| (strsim::jaro(input, c), c))
        .filter(|(score, _)| *score > THRESHOLD)
        .max_by(|a, b| a.0.total_cmp(&b.0))
        .map(|(_, c)| c)
}

/// `" Did you mean \"x\"?"` when there is a close candidate, otherwise empty.
/// Meant to be appended to a summary sentence.
pub fn hint<'a, I>(input: &str, candidates: I) -> String
where
    I: IntoIterator<Item = &'a str>,
{
    did_you_mean(input, candidates)
        .map(|c| format!(" Did you mean \"{c}\"?"))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Close typos find their target, and the best match wins.
    #[test]
    fn finds_closest_candidate() {
        assert_eq!(did_you_mean("prt", ["from", "to", "port"]), Some("port"));
        assert_eq!(
            did_you_mean("Pipline", ["Pipeline", "Workflow"]),
            Some("Pipeline")
        );
        assert_eq!(
            did_you_mean("lnks", ["links", "layout", "nodes"]),
            Some("links")
        );
    }

    /// Unrelated input, exact matches and empty lists give no hint.
    #[test]
    fn ignores_unrelated_and_exact() {
        assert_eq!(did_you_mean("zzz", ["from", "to"]), None);
        assert_eq!(did_you_mean("port", ["port"]), None);
        assert_eq!(did_you_mean("x", []), None);
    }

    /// The hint is a ready-to-append sentence, or nothing.
    #[test]
    fn hint_formats_sentence() {
        assert_eq!(hint("prt", ["port"]), " Did you mean \"port\"?");
        assert_eq!(hint("zzz", ["port"]), "");
    }
}
